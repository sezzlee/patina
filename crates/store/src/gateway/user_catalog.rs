use std::sync::Arc;

use patina_contracts::{ApplicationId, RunId, v1::FencedGrant};
use patina_tools::mcp::user_catalog::{CatalogCache, CatalogKey, Refusal, VerifiedCatalog};
use serde::Deserialize;
use serde_json::Value;
use sqlx::{PgConnection, PgPool, query, query_as, query_scalar};
use subtle::ConstantTimeEq;

use crate::{StoreError, sessions::ActorScope};

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
enum Matcher {
    Exact(String),
    Prefix(String),
}

impl Matcher {
    fn matches(&self, name: &str) -> bool {
        match self {
            Self::Exact(value) => name == value,
            Self::Prefix(value) => !value.is_empty() && name.starts_with(value),
        }
    }
}

#[derive(Default, Deserialize, PartialEq)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
struct Rules {
    deny: Vec<Matcher>,
    read: Vec<Matcher>,
    write: Vec<Matcher>,
    max_tools: Option<usize>,
    max_bytes: Option<usize>,
    max_discovery_ms: Option<u64>,
}

impl Rules {
    fn allows(&self, name: &str, write: bool) -> bool {
        let allow = if write { &self.write } else { &self.read };
        !self.deny.iter().any(|m| m.matches(name)) && allow.iter().any(|m| m.matches(name))
    }
}

#[derive(PartialEq)]
pub struct Pending {
    key: CatalogKey,
    url: String,
    ceiling: Value,
    rules: Rules,
    submission: String,
}

impl std::fmt::Debug for Pending {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Pending gateway catalog")
    }
}

pub struct Listed<'a> {
    grant: &'a FencedGrant,
    pending: Box<Pending>,
    catalog: Arc<VerifiedCatalog>,
}

impl Pending {
    pub async fn list<'a>(
        self: Box<Self>,
        cache: &CatalogCache,
        grant: &'a FencedGrant,
    ) -> Result<Listed<'a>, Refusal> {
        let start = std::time::Instant::now();
        let discovery = cache.list(&self.key, &self.url, grant.token());
        let result = if let Some(ms) = self.rules.max_discovery_ms {
            tokio::time::timeout(std::time::Duration::from_millis(ms), discovery)
                .await
                .unwrap_or(Err(Refusal::LimitExceeded))
        } else {
            discovery.await
        };
        tracing::info!(
            elapsed_ms = start.elapsed().as_millis(),
            count = result.as_ref().map_or(0, |c| c.definitions().len()),
            code = ?result.as_ref().err(),
            "gateway catalog discovery"
        );
        Ok(Listed {
            grant,
            pending: self,
            catalog: result?,
        })
    }
}

impl Listed<'_> {
    pub(crate) fn matches(&self, current: &Pending, grant: &FencedGrant) -> Result<(), Refusal> {
        // A confirmed cache hit belongs to the exact grant used for that request.
        if *self.pending != *current
            || self.grant.product_fence() != grant.product_fence()
            || self.grant.grant_generation() != grant.grant_generation()
            || !bool::from(
                self.grant
                    .token()
                    .as_bytes()
                    .ct_eq(grant.token().as_bytes()),
            )
        {
            return Err(Refusal::Mismatch);
        }
        let rules = &current.rules;
        if rules
            .max_tools
            .is_some_and(|max| self.catalog.definitions().len() > max)
            || rules
                .max_bytes
                .is_some_and(|max| self.catalog.encoded().len() > max)
        {
            return Err(Refusal::LimitExceeded);
        }
        Ok(())
    }

    pub(crate) fn candidates(
        &self,
    ) -> impl Iterator<Item = (&patina_tools::mcp::user_catalog::Definition, &Value)> {
        self.catalog
            .definitions()
            .iter()
            .filter(|tool| self.pending.rules.allows(&tool.name, tool.write))
            .map(|tool| (tool, &self.pending.ceiling))
    }

    pub(crate) async fn pin(&self, conn: &mut PgConnection, run: RunId) -> Result<(), StoreError> {
        let key = &self.pending.key;
        query(
            "INSERT INTO run_user_gateway_catalog
               (application_id,run_id,registration_generation,tenant_id,actor_id,session_id,digest,catalog)
             VALUES($1,$2,$3,$4,$5,$6,$7,$8)",
        )
        .bind(key.application_id.0)
        .bind(run.0)
        .bind(key.registration)
        .bind(&key.tenant_id)
        .bind(&key.actor_id)
        .bind(key.session_id.0)
        .bind(&key.digest)
        .bind(self.catalog.encoded())
        .execute(conn)
        .await?;
        Ok(())
    }
}

pub async fn pinned(
    pool: &PgPool,
    scope: ActorScope<'_>,
    run: RunId,
) -> Result<Option<String>, StoreError> {
    Ok(query_scalar(
        "SELECT catalog FROM run_user_gateway_catalog
        WHERE application_id=$1 AND run_id=$2 AND tenant_id=$3 AND actor_id=$4",
    )
    .bind(scope.application_id.0)
    .bind(run.0)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .fetch_optional(pool)
    .await?)
}

pub(crate) async fn per_user(
    conn: &mut PgConnection,
    app: ApplicationId,
) -> Result<bool, StoreError> {
    Ok(query_scalar(
        "SELECT user_catalog_rules IS NOT NULL FROM mcp_server_policy
         WHERE application_id=$1 FOR SHARE",
    )
    .bind(app.0)
    .fetch_optional(conn)
    .await?
    .unwrap_or(false))
}

pub(crate) enum Registration {
    Static,
    Dynamic(Box<Pending>),
    Refused(Refusal),
}

pub(crate) async fn registration(
    conn: &mut PgConnection,
    scope: ActorScope<'_>,
    run: &crate::runs::RunAdmission<'_>,
    registration: i64,
    digest: Option<&str>,
) -> Result<Registration, StoreError> {
    let row = query_as::<_, (i64, bool, Value, Option<Value>, String)>(
        "SELECT s.registration_generation,s.enabled,s.tool_ceiling,s.user_catalog_rules,a.tool_gateway_url
         FROM mcp_server_policy s JOIN application a ON a.id=s.application_id
         WHERE s.application_id=$1 FOR SHARE OF s",
    )
    .bind(scope.application_id.0)
    .fetch_optional(conn)
    .await?;
    let Some((generation, enabled, ceiling, Some(rules), url)) = row else {
        return Ok(if digest.is_some() {
            Registration::Refused(Refusal::Disabled)
        } else {
            Registration::Static
        });
    };
    let Some(digest) = digest else {
        return Ok(Registration::Refused(Refusal::MissingDigest));
    };
    if !enabled || generation != registration {
        return Ok(Registration::Refused(Refusal::Disabled));
    }
    let Ok(rules) = serde_json::from_value::<Rules>(rules) else {
        return Ok(Registration::Refused(Refusal::Disabled));
    };
    if rules
        .deny
        .iter()
        .chain(&rules.read)
        .chain(&rules.write)
        .any(|matcher| {
            let (Matcher::Exact(value) | Matcher::Prefix(value)) = matcher;
            value.is_empty() || value.len() > 512
        })
    {
        return Ok(Registration::Refused(Refusal::Disabled));
    }
    Ok(Registration::Dynamic(Box::new(Pending {
        key: CatalogKey {
            application_id: scope.application_id,
            registration,
            tenant_id: scope.tenant_id.into(),
            actor_id: scope.actor_id.into(),
            session_id: run.session_id,
            digest: digest.into(),
        },
        submission: run.idempotency_key.into(),
        url,
        ceiling,
        rules,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn user_catalog_rules_deny_first_and_separate_writes_from_anchored_reads() {
        let rules: Rules = serde_json::from_value(json!({
            "deny":[{"exact":"records.secret"},{"prefix":"admin."}],
            "read":[{"prefix":"records."},{"exact":"admin.get"}],
            "write":[{"exact":"records.set"},{"exact":"records.secret"}]
        }))
        .unwrap();
        assert!(rules.allows("records.get", false));
        assert!(rules.allows("records.set", true));
        for (name, write) in [
            ("records.get", true),
            ("xrecords.get", false),
            ("records.secret", false),
            ("records.secret", true),
            ("admin.get", false),
            ("records.set.other", true),
        ] {
            assert!(!rules.allows(name, write));
        }
        for write in [true, false] {
            assert!(!Rules::default().allows("records.get", write));
        }
    }
}
