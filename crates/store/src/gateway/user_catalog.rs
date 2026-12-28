use std::{collections::BTreeMap, sync::Arc};

use super::{GrantRow, LiveGateway, catalog, writes};
use crate::execution::RunFence;
use patina_contracts::{
    RunId,
    v1::{
        FencedGrant, GatewayCatalogTool, GatewayEffect, UnavailableTool, UnavailableToolReason,
        gateway_catalog_digest,
    },
};
use patina_runtime::authority::{Names, Permissions, Right};
use patina_tools::mcp::user_catalog::{
    CatalogCache, CatalogKey, CatalogScope, CatalogTools, Definition, Refusal, VerifiedCatalog,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, PgPool, query, query_as, query_scalar};
use subtle::ConstantTimeEq;

use crate::{StoreError, sessions::ActorScope};

mod settings;
pub use settings::*;

#[derive(Clone, Deserialize, Serialize, PartialEq)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub enum CatalogMatcher {
    Exact(String),
    Prefix(String),
}

impl CatalogMatcher {
    fn matches(&self, name: &str) -> bool {
        match self {
            Self::Exact(value) => name == value,
            Self::Prefix(value) => !value.is_empty() && name.starts_with(value),
        }
    }
}

#[derive(Clone, Default, Deserialize, Serialize, PartialEq)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct CatalogRules {
    deny: Vec<CatalogMatcher>,
    read: Vec<CatalogMatcher>,
    write: Vec<CatalogMatcher>,
    max_tools: Option<usize>,
    max_bytes: Option<usize>,
    max_discovery_ms: Option<u64>,
}

impl CatalogRules {
    pub(crate) fn parse(value: Value) -> Option<Self> {
        let rules: Self = serde_json::from_value(value).ok()?;
        if rules
            .deny
            .iter()
            .chain(&rules.read)
            .chain(&rules.write)
            .any(|matcher| {
                let (CatalogMatcher::Exact(value) | CatalogMatcher::Prefix(value)) = matcher;
                value.trim().is_empty() || value.len() > 512 || value.contains('\0')
            })
        {
            return None;
        }
        Some(rules)
    }

    fn within_limits(&self, catalog: &VerifiedCatalog) -> bool {
        self.max_tools
            .is_none_or(|max| catalog.definitions().len() <= max)
            && self
                .max_bytes
                .is_none_or(|max| catalog.encoded().len() <= max)
    }

    pub(crate) fn allows(&self, name: &str, write: bool) -> bool {
        let allow = if write { &self.write } else { &self.read };
        !self.deny.iter().any(|m| m.matches(name)) && allow.iter().any(|m| m.matches(name))
    }
}

#[derive(PartialEq)]
pub struct Pending {
    key: CatalogKey,
    url: String,
    ceiling: Value,
    rules: CatalogRules,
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
        if !current.rules.within_limits(&self.catalog) {
            return Err(Refusal::LimitExceeded);
        }
        Ok(())
    }

    pub fn tools(&self) -> Result<CatalogTools, Refusal> {
        CatalogTools::decode(self.catalog.encoded(), &self.pending.key.digest)
    }

    pub(crate) fn grant(
        &self,
        permissions: &mut Permissions,
        requested: Names,
        allows_gateway: impl Fn(&str, &Value) -> bool,
    ) -> Vec<UnavailableTool> {
        grant_tools(
            permissions,
            requested,
            self.pending.key.registration,
            &self.pending.rules,
            self.catalog.definitions(),
            |name, _, _| allows_gateway(name, &self.pending.ceiling),
        )
    }

    pub(crate) fn workflow(&self) -> Result<WorkflowOffer, Refusal> {
        Ok(WorkflowOffer {
            tools: self.tools()?,
            definitions: self.catalog.definitions().to_vec(),
            registration: self.pending.key.registration,
            ceiling: self.pending.ceiling.clone(),
            rules: self.pending.rules.clone(),
        })
    }

    pub(crate) async fn pin_root(
        &self,
        conn: &mut PgConnection,
        root: uuid::Uuid,
    ) -> Result<(), StoreError> {
        let key = &self.pending.key;
        let (sql, scope) = match key.scope {
            CatalogScope::Session(id) => (
                "INSERT INTO run_user_gateway_catalog
                 (application_id,run_id,registration_generation,tenant_id,actor_id,session_id,digest,catalog)
                 VALUES($1,$2,$3,$4,$5,$6,$7,$8)",
                id.0,
            ),
            CatalogScope::Workflow(id) => (
                "INSERT INTO workflow_user_gateway_catalog
                 (application_id,workflow_id,registration_generation,tenant_id,actor_id,gateway_scope_id,digest,catalog)
                 VALUES($1,$2,$3,$4,$5,$6,$7,$8)",
                id,
            ),
        };
        query(sql)
            .bind(key.application_id.0)
            .bind(root)
            .bind(key.registration)
            .bind(&key.tenant_id)
            .bind(&key.actor_id)
            .bind(scope)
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
        "SELECT catalog FROM run_gateway_catalog_pin
        WHERE application_id=$1 AND run_id=$2 AND tenant_id=$3 AND actor_id=$4",
    )
    .bind(scope.application_id.0)
    .bind(run.0)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .fetch_optional(pool)
    .await?)
}

fn grant_tools(
    permissions: &mut Permissions,
    requested: Names,
    registration: i64,
    rules: &CatalogRules,
    definitions: &[Definition],
    allows_gateway: impl Fn(&str, &str, bool) -> bool,
) -> Vec<UnavailableTool> {
    let mut missing: BTreeMap<_, _> = requested
        .into_iter()
        .map(|name| (name, UnavailableToolReason::NotOffered))
        .collect();
    let writes = permissions.gateway_write_right().is_some();
    for tool in definitions {
        if rules.allows(&tool.name, tool.write)
            && allows_gateway(&tool.name, &tool.digest, tool.write)
            && (!tool.write || writes)
        {
            permissions.rights.insert(Right::UserGateway {
                registration,
                write: tool.write,
                definition: tool.digest.clone(),
            });
            missing.remove(&tool.name);
        } else if let Some(reason) = missing.get_mut(&tool.name) {
            *reason = UnavailableToolReason::NotPermitted;
        }
    }
    missing
        .into_iter()
        .map(|(name, reason)| UnavailableTool { name, reason })
        .collect()
}

pub(crate) struct WorkflowOffer {
    pub tools: CatalogTools,
    pub registration: i64,
    pub ceiling: Value,
    pub rules: CatalogRules,
    pub definitions: Vec<Definition>,
}

impl WorkflowOffer {
    pub(crate) async fn inherited(
        tx: &mut PgConnection,
        run: RunFence,
    ) -> Result<Option<Self>, StoreError> {
        let Some((registration,text,digest,ceiling,rules)) = query_as::<_,(i64,String,String,Value,Value)>(
            "SELECT c.registration_generation,c.catalog,c.digest,p.tool_ceiling,p.user_catalog_rules
             FROM run_gateway_catalog_pin c JOIN mcp_server_policy p
             ON (p.application_id,p.registration_generation)=(c.application_id,c.registration_generation)
             WHERE (c.application_id,c.run_id)=($1,$2) AND p.enabled AND p.user_catalog_rules IS NOT NULL FOR SHARE OF p")
            .bind(run.application_id.0).bind(run.run_id.0).fetch_optional(tx).await? else {return Ok(None)};
        let Some(rules) = CatalogRules::parse(rules) else {
            return Ok(None);
        };
        let Ok(tools) = CatalogTools::decode(&text, &digest) else {
            return Ok(None);
        };
        if rules.max_tools.is_some_and(|n| tools.as_slice().len() > n)
            || rules.max_bytes.is_some_and(|n| text.len() > n)
        {
            return Ok(None);
        }
        let mut definitions = Vec::new();
        for tool in tools.as_slice() {
            definitions.push(Definition {
                name: tool.name.clone(),
                write: tool.effect == GatewayEffect::Write,
                digest: gateway_catalog_digest(std::slice::from_ref(tool))?,
            });
        }
        Ok(Some(Self {
            tools,
            registration,
            ceiling,
            rules,
            definitions,
        }))
    }

    pub(crate) fn grant(
        &self,
        permissions: &mut Permissions,
        requested: Names,
        parent: Option<&Permissions>,
        allows: impl Fn(&str, &Value) -> bool,
    ) -> Vec<UnavailableTool> {
        let write_right = permissions.gateway_write_right();
        grant_tools(
            permissions,
            requested,
            self.registration,
            &self.rules,
            &self.definitions,
            |name, digest, write| {
                allows(name, &self.ceiling)
                    && parent.is_none_or(|p| {
                        (!write || write_right.as_ref().is_some_and(|r| p.rights.contains(r)))
                            && p.rights.contains(&Right::UserGateway {
                                registration: self.registration,
                                write,
                                definition: digest.into(),
                            })
                    })
            },
        )
    }
}

pub(crate) async fn requires_digest(
    conn: &mut PgConnection,
    app: patina_contracts::ApplicationId,
) -> Result<bool, StoreError> {
    Ok(query_scalar("SELECT user_catalog_rules IS NOT NULL FROM mcp_server_policy WHERE application_id=$1 FOR SHARE")
        .bind(app.0).fetch_optional(conn).await?.unwrap_or(false))
}

pub(crate) enum Registration {
    Dynamic(Box<Pending>),
    Refused(Refusal),
}

pub(crate) async fn registration(
    conn: &mut PgConnection,
    scope: ActorScope<'_>,
    catalog_scope: CatalogScope,
    submission: &str,
    registration: i64,
    digest: &str,
) -> Result<Registration, StoreError> {
    let row = query_as::<_, (i64, bool, Value, Value, String)>(
        "SELECT s.registration_generation,s.enabled,s.tool_ceiling,s.user_catalog_rules,a.tool_gateway_url
         FROM mcp_server_policy s JOIN application a ON a.id=s.application_id
         WHERE s.application_id=$1 AND s.user_catalog_rules IS NOT NULL FOR SHARE OF s",
    )
    .bind(scope.application_id.0)
    .fetch_optional(&mut *conn)
    .await?;
    let Some((generation, enabled, ceiling, rules, url)) = row else {
        return Ok(Registration::Refused(Refusal::Disabled));
    };
    if !enabled || generation != registration {
        return Ok(Registration::Refused(Refusal::Disabled));
    }
    let Some(rules) = CatalogRules::parse(rules) else {
        return Ok(Registration::Refused(Refusal::Disabled));
    };
    if !crate::execution::catalog_fleet_ready(conn, catalog_scope).await? {
        return Ok(Registration::Refused(Refusal::Disabled));
    }
    Ok(Registration::Dynamic(Box::new(Pending {
        key: CatalogKey {
            application_id: scope.application_id,
            registration,
            tenant_id: scope.tenant_id.into(),
            actor_id: scope.actor_id.into(),
            scope: catalog_scope,
            digest: digest.into(),
        },
        submission: submission.into(),
        url,
        ceiling,
        rules,
    })))
}

pub struct BoundTool {
    pub tool: GatewayCatalogTool,
    pub reference: String,
    pub digest: String,
}

impl BoundTool {
    fn bind(
        scope: ActorScope<'_>,
        registration: i64,
        tool: GatewayCatalogTool,
    ) -> Result<Self, StoreError> {
        let digest = gateway_catalog_digest(std::slice::from_ref(&tool))?;
        let identity = (
            scope.application_id,
            registration,
            scope.tenant_id,
            scope.actor_id,
            &tool.source_id,
            &tool.connection_id,
            &tool.authorization_revision,
            &tool.name,
            tool.effect,
            &digest,
        );
        let reference = hex::encode(Sha256::digest(serde_json::to_vec(&identity)?));
        Ok(Self {
            tool,
            reference,
            digest,
        })
    }
}

/// Re-open after the network round trip. A rotated grant cannot use the
/// previous grant's confirmation, even when both cover identical definitions.
pub async fn eligible(
    pool: &PgPool,
    run: RunFence,
    confirmed: &LiveGateway,
) -> Result<Option<Vec<BoundTool>>, StoreError> {
    let mut tx = pool.begin().await?;
    super::lock_registration(&mut tx, run.application_id).await?;
    let Some(guard) = crate::ledger::Guard::for_fence(&mut tx, run).await? else {
        return Ok(None);
    };
    if !guard.permits(&mut tx, run).await? {
        return Ok(None);
    }
    let Some(row) = super::locked_registration_grant(&mut tx, run).await? else {
        return Ok(None);
    };
    allowed(&mut tx, run, &row, Some(confirmed)).await
}

pub(super) async fn allowed(
    tx: &mut PgConnection,
    run: RunFence,
    row: &GrantRow,
    confirmed: Option<&LiveGateway>,
) -> Result<Option<Vec<BoundTool>>, StoreError> {
    let current = if let Some(grant) = confirmed {
        let (Some(key), Some(view)) = (&grant.catalog, &grant.confirmed) else {
            return Ok(None);
        };
        if grant.authority.run_id != run.run_id.0
            || grant.authority.router_fence != run.fence
            || grant.authority.attempt_id != row.attempt_id
            || grant.authority.grant_generation != row.grant_generation
            || grant.authority.product_fence != row.product_fence
            || key.application_id != run.application_id
            || Some(key.scope) != row.catalog_scope()
            || key.registration != row.registration
            || key.tenant_id != row.tenant_id
            || key.actor_id != row.actor_id
            || row.user_catalog_digest.as_ref() != Some(&key.digest)
        {
            return Ok(None);
        }
        view.current.as_deref()
    } else {
        None
    };
    let Some((text,rules,ceiling,permissions)) = query_as::<_,(String,Value,Value,sqlx::types::Json<Permissions>)>(
        "SELECT c.catalog,p.user_catalog_rules,p.tool_ceiling,e.effective->'permissions'
         FROM run_gateway_catalog_pin c
         JOIN run r ON (r.application_id,r.id)=(c.application_id,c.run_id)
         JOIN mcp_server_policy p ON (p.application_id,p.registration_generation)=(c.application_id,c.registration_generation)
         JOIN execution_authority e ON (e.application_id,e.root_id,e.node_id)=(r.application_id,r.execution_root_id,r.execution_node_id)
         WHERE c.application_id=$1 AND c.run_id=$2 AND c.registration_generation=$3
           AND c.tenant_id=$4 AND c.actor_id=$5 AND r.fence=$6
           AND p.enabled AND p.user_catalog_rules IS NOT NULL FOR SHARE OF p")
        .bind(run.application_id.0).bind(run.run_id.0).bind(row.registration)
        .bind(&row.tenant_id).bind(&row.actor_id).bind(run.fence).fetch_optional(&mut *tx).await?
    else {return Ok(None)};
    let Some(rules) = CatalogRules::parse(rules) else {
        return Ok(None);
    };
    if current.is_some_and(|catalog| !rules.within_limits(catalog)) {
        return Ok(None);
    }
    let Some(digest) = &row.user_catalog_digest else {
        return Ok(None);
    };
    let Ok(pin) = CatalogTools::decode(&text, digest) else {
        return Ok(None);
    };
    let tools = pin.into_tools();
    if rules.max_tools.is_some_and(|n| tools.len() > n)
        || rules.max_bytes.is_some_and(|n| text.len() > n)
    {
        return Ok(None);
    }
    let inputs: catalog::PolicyInputs = query_as(catalog::INPUTS)
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .fetch_one(&mut *tx)
        .await?;
    let writes = match writes::write_mode(tx, run).await? {
        Some(writes::WriteMode::Forward) => permissions.rights.contains(&Right::ForwardApproval),
        Some(writes::WriteMode::Gateway) => permissions.rights.contains(&Right::GatewayWrites),
        None => false,
    };
    let mut result = Vec::new();
    for tool in tools {
        let write = tool.effect != GatewayEffect::Read;
        if (write && !writes)
            || !rules.allows(&tool.name, write)
            || !inputs.allows_tool(&tool.name, &ceiling)
        {
            continue;
        }
        let bound = BoundTool::bind(
            ActorScope {
                application_id: run.application_id,
                tenant_id: &row.tenant_id,
                actor_id: &row.actor_id,
            },
            row.registration,
            tool,
        )?;
        if current.is_some_and(|catalog| {
            !catalog
                .definitions()
                .iter()
                .any(|d| d.digest == bound.digest)
        }) {
            continue;
        }
        if permissions.rights.contains(&Right::UserGateway {
            registration: row.registration,
            write,
            definition: bound.digest.clone(),
        }) {
            result.push(bound);
        }
    }
    Ok(Some(result))
}

#[cfg(test)]
mod tests {
    use super::*;
    use patina_contracts::ApplicationId;
    use serde_json::json;

    #[test]
    fn user_catalog_reference_rejects_foreign_scope_and_changed_definitions() {
        let scope = ActorScope {
            application_id: ApplicationId(uuid::Uuid::nil()),
            tenant_id: "tenant",
            actor_id: "actor",
        };
        let original = json!({"name":"records.get","description":"read-sentinel","inputSchema":{"type":"object","additionalProperties":false},
            "sourceId":"records","connectionId":"one","authorizationRevision":"v1","effect":"read"});
        let bind = |scope, registration, value| {
            BoundTool::bind(scope, registration, serde_json::from_value(value).unwrap())
                .unwrap()
                .reference
        };
        let expected = "bc57590804447b50027b54bb20b52c7967353cd3837638d140aaab1d59c11315";
        assert_eq!(bind(scope, 7, original.clone()), expected);
        for other in [
            ActorScope {
                actor_id: "other",
                ..scope
            },
            ActorScope {
                tenant_id: "other",
                ..scope
            },
            ActorScope {
                application_id: ApplicationId(uuid::Uuid::now_v7()),
                ..scope
            },
        ] {
            assert_ne!(bind(other, 7, original.clone()), expected);
        }
        assert_ne!(bind(scope, 8, original.clone()), expected);
        for (field, value) in [
            ("sourceId", json!("other")),
            ("connectionId", json!("two")),
            ("authorizationRevision", json!("v2")),
            ("description", json!("other")),
            ("name", json!("records.new")),
            ("effect", json!("write")),
            ("inputSchema", json!({"type":"object"})),
            ("outputSchema", json!({"type":"object"})),
        ] {
            let mut changed = original.clone();
            changed[field] = value;
            assert_ne!(bind(scope, 7, changed), expected, "{field}");
        }
    }

    #[test]
    fn user_catalog_rules_deny_first_and_separate_writes_from_anchored_reads() {
        let rules: CatalogRules = serde_json::from_value(json!({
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
            assert!(!CatalogRules::default().allows("records.get", write));
        }
    }
}
