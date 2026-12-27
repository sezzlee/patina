use super::{CatalogKey, Refusal, VerifiedCatalog, discover};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};
use tokio::{
    sync::Mutex as Turn,
    time::{Instant, timeout},
};

const CAPACITY: usize = 128;
const PER_APPLICATION: usize = 32;
const MAX_BYTES: usize = 32 * 1024 * 1024;
const BUDGET: Duration = Duration::from_secs(10);

struct Entry {
    key: CatalogKey,
    turn: Arc<Turn<()>>,
    value: Option<(Instant, Arc<VerifiedCatalog>)>,
}

#[derive(Default)]
pub struct CatalogCache(Mutex<VecDeque<Entry>>);

impl CatalogCache {
    fn turn(&self, key: &CatalogKey) -> Result<Arc<Turn<()>>, Refusal> {
        let mut entries = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        entries.retain(|e| {
            Arc::strong_count(&e.turn) > 1
                || (e
                    .value
                    .as_ref()
                    .is_some_and(|(until, _)| *until > Instant::now())
                    && (e.key.application_id != key.application_id
                        || e.key.registration >= key.registration))
        });
        if let Some(turn) = entries
            .iter()
            .find(|e| e.key == *key)
            .map(|e| Arc::clone(&e.turn))
        {
            return Ok(turn);
        }
        let local = entries
            .iter()
            .filter(|e| e.key.application_id == key.application_id)
            .count()
            >= PER_APPLICATION;
        if local || entries.len() >= CAPACITY {
            // Evicting an active turn would allow a second fetch for the same key.
            let index = entries
                .iter()
                .rposition(|e| {
                    Arc::strong_count(&e.turn) == 1
                        && (!local || e.key.application_id == key.application_id)
                })
                .ok_or(Refusal::LimitExceeded)?;
            entries.remove(index);
        }
        let turn = Arc::default();
        entries.push_front(Entry {
            key: key.clone(),
            turn: Arc::clone(&turn),
            value: None,
        });
        Ok(turn)
    }

    pub async fn list(
        &self,
        key: &CatalogKey,
        url: &str,
        token: &str,
    ) -> Result<Arc<VerifiedCatalog>, Refusal> {
        self.get(key, |hit| discover(key, url, token, hit)).await
    }

    pub(super) async fn get<
        E: From<Refusal>,
        F: Future<Output = Result<(Arc<VerifiedCatalog>, Duration), E>>,
    >(
        &self,
        key: &CatalogKey,
        fetch: impl FnOnce(Option<Arc<VerifiedCatalog>>) -> F,
    ) -> Result<Arc<VerifiedCatalog>, E> {
        timeout(BUDGET, async {
            let turn = self.turn(key)?;
            let _guard = turn.lock().await;
            let now = Instant::now();
            // Remove before confirmation so cancellation, timeout and errors all invalidate the hit.
            let prior = self
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .iter_mut()
                .find(|e| e.key == *key)
                .and_then(|e| e.value.take())
                .filter(|(until, _)| *until > now);
            let until = prior.as_ref().map_or(now + super::MAX_AGE, |(end, _)| *end);
            let (catalog, ttl) = fetch(prior.map(|(_, value)| value)).await?;
            let until = until.min(now + ttl.min(super::MAX_AGE));
            if until > Instant::now() {
                let mut entries = self.0.lock().unwrap_or_else(PoisonError::into_inner);
                let index = entries
                    .iter()
                    .position(|e| e.key == *key)
                    .ok_or(Refusal::ListingFailed)?;
                let mut entry = entries.remove(index).ok_or(Refusal::ListingFailed)?;
                let mut bytes = catalog.bytes();
                for e in entries.iter_mut() {
                    if let Some((_, value)) = &e.value {
                        bytes += value.bytes();
                        if bytes > MAX_BYTES {
                            e.value = None;
                        }
                    }
                }
                entry.value = Some((until, Arc::clone(&catalog)));
                entries.push_front(entry);
            }
            Ok(catalog)
        })
        .await
        .map_err(|_| Refusal::LimitExceeded)?
    }
}

#[cfg(test)]
mod tests {
    use patina_contracts::{ApplicationId, SessionId};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use uuid::Uuid;

    use super::super::{CatalogScope, tests::offer, verify};
    use super::*;

    fn key() -> CatalogKey {
        CatalogKey {
            application_id: ApplicationId(Uuid::nil()),
            tenant_id: "tenant".into(),
            actor_id: "actor".into(),
            registration: 1,
            scope: CatalogScope::Session(SessionId(Uuid::nil())),
            digest: offer("private").0,
        }
    }

    #[test]
    fn listing_sends_exactly_one_scope_and_no_expected_digest() {
        use serde_json::json;
        let mut key = key();
        let mut expected = json!({"applicationId":Uuid::nil(),"registration":1,
            "tenantId":"tenant","actorId":"actor","sessionId":Uuid::nil()});
        for confirm in [false, true] {
            assert_eq!(
                super::super::params(&key, confirm)["_meta"]["patina/gateway"]["scope"],
                expected
            );
        }
        key.scope = CatalogScope::Workflow(Uuid::nil());
        expected.as_object_mut().unwrap().remove("sessionId");
        expected["gatewayScopeId"] = json!(Uuid::nil());
        assert_eq!(
            super::super::params(&key, true)["_meta"]["patina/gateway"]["scope"],
            expected
        );
    }

    #[tokio::test]
    async fn concurrent_misses_share_validation_but_every_grant_confirms_and_failure_evicts() {
        let key = key();
        let cache = CatalogCache::default();
        let lists = AtomicUsize::new(0);
        let lists = &lists;
        let key = &key;
        let fetch = |hit: Option<Arc<VerifiedCatalog>>| async move {
            tokio::task::yield_now().await;
            let catalog = if let Some(hit) = hit {
                hit
            } else {
                lists.fetch_add(1, Ordering::SeqCst);
                verify(offer("private").1, &key.digest)?
            };
            Ok::<_, Refusal>((catalog, super::super::MAX_AGE))
        };
        let (a, b) = tokio::join!(cache.get(key, fetch), cache.get(key, fetch));
        assert_eq!(a.unwrap().encoded(), b.unwrap().encoded());
        assert_eq!(lists.load(Ordering::SeqCst), 1);
        let denied = cache
            .get(key, |hit| async move {
                assert!(hit.is_some());
                Err(Refusal::Mismatch)
            })
            .await;
        assert!(matches!(denied, Err(Refusal::Mismatch)));
        cache.get(key, fetch).await.unwrap();
        assert_eq!(lists.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn simultaneous_actor_misses_return_only_their_own_descriptions() {
        let cache = CatalogCache::default();
        let fetch = async |actor: &str| {
            let (digest, tools) = offer(actor);
            let key = CatalogKey {
                actor_id: actor.into(),
                digest,
                ..key()
            };
            let result = cache
                .get(&key, |hit| {
                    assert!(hit.is_none());
                    let expected = &key.digest;
                    async move {
                        tokio::task::yield_now().await;
                        Ok::<_, Refusal>((verify(tools, expected)?, Duration::from_secs(60)))
                    }
                })
                .await
                .unwrap();
            let decoded: serde_json::Value = serde_json::from_str(result.encoded()).unwrap();
            assert_eq!(decoded["tools"][0]["description"], actor);
        };
        tokio::join!(fetch("left"), fetch("right"));
    }

    #[tokio::test]
    async fn no_hit_across_actor_tenant_application_session_registration_or_eviction() {
        let cache = CatalogCache::default();
        let first = key();
        let populate = |hit: Option<Arc<VerifiedCatalog>>| async move {
            assert!(hit.is_none());
            let (digest, tools) = offer("private");
            Ok::<_, Refusal>((verify(tools, &digest)?, Duration::from_secs(60)))
        };
        for mut current in [
            CatalogKey {
                actor_id: "other".into(),
                ..key()
            },
            CatalogKey {
                tenant_id: "other".into(),
                ..key()
            },
            CatalogKey {
                application_id: ApplicationId(Uuid::now_v7()),
                ..key()
            },
            CatalogKey {
                scope: CatalogScope::Session(SessionId(Uuid::now_v7())),
                ..key()
            },
            CatalogKey {
                scope: CatalogScope::Workflow(Uuid::nil()),
                ..key()
            },
            CatalogKey {
                registration: 2,
                ..key()
            },
        ] {
            let isolated = CatalogCache::default();
            isolated.get(&first, populate).await.unwrap();
            isolated.get(&current, populate).await.unwrap();
            let (digest, tools) = offer("other");
            current.digest.clone_from(&digest);
            let own = isolated
                .get(&current, |hit| async move {
                    assert!(hit.is_none());
                    Ok::<_, Refusal>((verify(tools, &digest)?, Duration::from_secs(60)))
                })
                .await
                .unwrap();
            assert!(!own.encoded().contains("private"));
        }
        for i in (0..=PER_APPLICATION).chain([0]) {
            let key = CatalogKey {
                actor_id: i.to_string(),
                ..key()
            };
            cache.get(&key, populate).await.unwrap();
        }
    }
}
