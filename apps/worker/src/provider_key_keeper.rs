use std::{sync::Arc, time::Duration};

use patina_contracts::admin::{ProviderKeyProvider, ProviderKeySecret};
use patina_providers::{
    key_check::{ProviderKeyVerifier, Verification},
    provider_key::ProviderKey,
};
use patina_store::{
    StoreError,
    provider_key_check::{
        ClaimedKeyCheck, KeyCheckOutcome, RecordedKeyCheck, claim_key_check, record_key_check,
    },
};
use serde::{Deserialize as _, de::value::StrDeserializer};
use sqlx::PgPool;
use tokio::{select, task::JoinSet, time::sleep};
use tokio_util::sync::CancellationToken;
use tracing::warn;

const KEEPER_POLL: Duration = Duration::from_secs(5);
const CONCURRENCY: usize = 4;

/// Checks stored API keys against their providers so the admin panel shows whether a key still
/// works and which models it can use.
#[derive(Clone)]
pub struct ProviderKeyKeeper {
    pool: PgPool,
    key: Arc<ProviderKey>,
    verifier: Arc<ProviderKeyVerifier>,
}

impl ProviderKeyKeeper {
    #[must_use]
    pub fn new(pool: PgPool, key: ProviderKey, verifier: ProviderKeyVerifier) -> Self {
        Self {
            pool,
            key: Arc::new(key),
            verifier: Arc::new(verifier),
        }
    }

    pub async fn run(&self, shutdown: CancellationToken) {
        let mut tasks = JoinSet::new();
        while !shutdown.is_cancelled() {
            while let Some(result) = tasks.try_join_next() {
                Self::log_failure(&result);
            }
            while tasks.len() < CONCURRENCY && !shutdown.is_cancelled() {
                match claim_key_check(&self.pool, self.key.id()).await {
                    Ok(Some(claimed)) => {
                        let keeper = self.clone();
                        tasks.spawn(async move { keeper.check(claimed).await });
                    }
                    Ok(None) => break,
                    Err(_) => {
                        warn!("provider key keeper store operation failed");
                        break;
                    }
                }
            }
            select! {
                () = shutdown.cancelled() => break,
                () = sleep(KEEPER_POLL) => {}
            }
        }
        while let Some(result) = tasks.join_next().await {
            Self::log_failure(&result);
        }
    }

    fn log_failure(result: &Result<Result<(), StoreError>, tokio::task::JoinError>) {
        if !matches!(result, Ok(Ok(()))) {
            warn!("provider key check failed");
        }
    }

    /// Runs one claimed check and records it. A lost lease means the key changed meanwhile, so
    /// its newer state wins.
    pub async fn check(&self, claimed: ClaimedKeyCheck) -> Result<(), StoreError> {
        let verification = self.verify(&claimed).await;
        let models = match &verification {
            Some(Verification::Valid(models)) => serde_json::to_value(models).ok(),
            _ => None,
        };
        let outcome = match &verification {
            Some(Verification::Valid(_)) => KeyCheckOutcome::Valid {
                models: models.as_ref(),
            },
            Some(Verification::Rejected) => KeyCheckOutcome::Rejected,
            Some(Verification::Unavailable | Verification::AddressNotAllowed) | None => {
                KeyCheckOutcome::Unavailable
            }
        };
        if record_key_check(&self.pool, &claimed, outcome).await? == RecordedKeyCheck::LeaseLost {
            warn!("provider key check lease was lost");
        }
        Ok(())
    }

    async fn verify(&self, claimed: &ClaimedKeyCheck) -> Option<Verification> {
        let provider = ProviderKeyProvider::from_storage(&claimed.provider)?;
        let opened =
            self.key
                .open_provider_key(&claimed.name, &claimed.key_id, &claimed.sealed_secret)?;
        let secret = ProviderKeySecret::deserialize(
            StrDeserializer::<serde::de::value::Error>::new(opened.as_str()),
        )
        .ok()?;
        Some(
            self.verifier
                .verify(provider, claimed.base_url.as_deref(), &secret)
                .await,
        )
    }
}
