use patina_contracts::ApplicationId;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{FromRow, PgConnection, PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use crate::{StoreError, execution::RunFence};

#[derive(Serialize, FromRow)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ServerPolicy {
    pub enabled: bool,
    pub enable_new_tools: bool,
    pub tool_ceiling: Value,
    pub discovery_state: String,
    #[serde(skip)]
    pub discovery_revision: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(tag = "mode", rename_all = "lowercase", deny_unknown_fields)]
pub enum Ceiling {
    All,
    Allowlist { tools: Vec<String> },
}

impl Ceiling {
    #[must_use]
    pub fn is_valid(&self) -> bool {
        match self {
            Self::All => true,
            Self::Allowlist { tools } => {
                tools.len() <= 128
                    && tools
                        .iter()
                        .all(|name| !name.is_empty() && name.len() <= 512 && !name.contains('\0'))
            }
        }
    }
}

#[derive(Default, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PatchServer {
    pub enabled: Option<bool>,
    pub enable_new_tools: Option<bool>,
    pub tool_ceiling: Option<Ceiling>,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub enum Effect {
    Read,
    Write,
}

impl Effect {
    const fn wire(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
        }
    }
}

#[derive(Deserialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PatchTool {
    pub enabled: Option<bool>,
    #[serde(default, deserialize_with = "present_effect")]
    #[cfg_attr(feature = "utoipa", schema(value_type = Option<Effect>))]
    pub effect_override: EffectPatch,
}

#[derive(Default)]
pub enum EffectPatch {
    #[default]
    Unchanged,
    Set(Option<Effect>),
}

fn present_effect<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<EffectPatch, D::Error> {
    Option::<Effect>::deserialize(deserializer).map(EffectPatch::Set)
}

#[derive(FromRow, Serialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ToolPolicy {
    pub id: Uuid,
    pub original_name: String,
    pub definition: Value,
    pub present: bool,
    pub enabled: bool,
    pub effect_override: Option<String>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
pub struct ToolPolicies {
    pub tools: Vec<ToolPolicy>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PinnedTool {
    pub original_name: String,
    pub definition: Value,
    pub effect: Effect,
}

pub enum PinOutcome {
    Pinned(Vec<PinnedTool>),
    ContractChanged,
    Unavailable,
}

#[derive(FromRow)]
struct PinCandidate {
    #[sqlx(flatten)]
    tool: ToolPolicy,
    authorized: bool,
    granted: bool,
}

#[derive(FromRow)]
pub struct PendingDiscovery {
    pub registration: i64,
    pub revision: i64,
    pub name: String,
    pub url: String,
}

#[derive(FromRow)]
pub struct PolicyInputs {
    profile_gateway: Option<Value>,
    agent_gateway: Option<Value>,
    run_gateway: Option<Value>,
    pub timeout_seconds: i32,
    pub step_timeout_ms: Option<i32>,
}

impl PolicyInputs {
    pub(super) fn allows_tool(&self, name: &str, ceiling: &Value) -> bool {
        super::allows_tool(
            name,
            ceiling,
            self.profile_gateway.as_ref(),
            self.agent_gateway.as_ref(),
            self.run_gateway.as_ref(),
        )
    }

    #[must_use]
    pub fn permits_gateway(&self) -> bool {
        super::permits_gateway(
            self.profile_gateway.as_ref(),
            self.agent_gateway.as_ref(),
            self.run_gateway.as_ref(),
        )
    }
}

pub(super) const INPUTS: &str = "
    SELECT CASE WHEN s.gateway_target IS NOT NULL THEN jsonb_build_object('mode','allowlist','tools',jsonb_build_array(s.gateway_target#>>'{contract,name}'))
 ELSE p.settings #> '{toolPolicy,gateway}' END AS profile_gateway,s.agent_body#>'{tools,gateway}' AS agent_gateway,
           s.execution_policy #> '{tools,gateway}' AS run_gateway,
           CASE WHEN s.gateway_target IS NOT NULL THEN (r.input->>'timeoutMs')::integer END AS step_timeout_ms,
           LEAST(a.max_gateway_tool_timeout_seconds,
                 COALESCE((s.execution_policy ->> 'gatewayToolTimeoutSeconds')::integer,
                          (p.settings ->> 'gatewayToolTimeoutSeconds')::integer, 60)) AS timeout_seconds
    FROM run r JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
    LEFT JOIN profile_revision p ON (p.profile_id, p.revision) = (s.profile_id, s.profile_revision)
    JOIN application a ON a.id = r.application_id
    WHERE r.application_id = $1 AND r.id = $2 AND r.fence = $3";

pub async fn inputs(pool: &PgPool, run: RunFence) -> Result<PolicyInputs, StoreError> {
    Ok(query_as(INPUTS)
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .fetch_one(pool)
        .await?)
}

pub(super) async fn sync_server(
    tx: &mut PgConnection,
    app: ApplicationId,
) -> Result<bool, StoreError> {
    let generation: Option<i64> = query_scalar(
        "SELECT gateway_registration_generation FROM application
         WHERE id = $1 AND tool_gateway_url IS NOT NULL FOR SHARE",
    )
    .bind(app.0)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(generation) = generation else {
        return Ok(false);
    };
    query(
        "INSERT INTO mcp_server_policy (application_id, registration_generation)
           VALUES ($1, $2) ON CONFLICT (application_id) DO NOTHING",
    )
    .bind(app.0)
    .bind(generation)
    .execute(&mut *tx)
    .await?;
    let old: i64 = query_scalar(
        "SELECT registration_generation FROM mcp_server_policy WHERE application_id = $1 FOR UPDATE",
    ).bind(app.0).fetch_one(&mut *tx).await?;
    if old != generation {
        query("DELETE FROM mcp_tool_policy WHERE application_id = $1")
            .bind(app.0)
            .execute(&mut *tx)
            .await?;
        query(
            "UPDATE mcp_server_policy SET registration_generation = $2,
                   discovery_revision = discovery_revision + 1, discovery_state = 'pending'
               WHERE application_id = $1",
        )
        .bind(app.0)
        .bind(generation)
        .execute(&mut *tx)
        .await?;
    }
    Ok(true)
}

pub async fn server(
    pool: &PgPool,
    app: ApplicationId,
    patch: PatchServer,
    request_discovery: bool,
) -> Result<Option<ServerPolicy>, StoreError> {
    let mut tx = pool.begin().await?;
    if !sync_server(&mut tx, app).await? {
        return Ok(None);
    }
    let row = query_as(
        "UPDATE mcp_server_policy SET enabled = COALESCE($2, enabled), enable_new_tools = COALESCE($3, enable_new_tools),
             tool_ceiling = COALESCE($4, tool_ceiling), discovery_revision = discovery_revision + $5,
             discovery_state = CASE WHEN $5 = 1 THEN 'pending' ELSE discovery_state END
         WHERE application_id = $1
         RETURNING enabled, enable_new_tools, tool_ceiling, discovery_state, discovery_revision",
    ).bind(app.0).bind(patch.enabled).bind(patch.enable_new_tools)
        .bind(patch.tool_ceiling.map(serde_json::to_value).transpose()?)
        .bind(i64::from(request_discovery)).fetch_one(&mut *tx).await?;
    tx.commit().await?;
    Ok(Some(row))
}

pub async fn list_tools(
    pool: &PgPool,
    app: ApplicationId,
) -> Result<Option<Vec<ToolPolicy>>, StoreError> {
    let mut tx = pool.begin().await?;
    if !sync_server(&mut tx, app).await? {
        return Ok(None);
    }
    let rows = query_as(
        "SELECT id, original_name, definition, present, enabled, effect_override
         FROM mcp_tool_policy WHERE application_id = $1 ORDER BY original_name",
    )
    .bind(app.0)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(rows))
}

pub async fn patch_tool(
    pool: &PgPool,
    app: ApplicationId,
    id: Uuid,
    patch: PatchTool,
) -> Result<Option<ToolPolicy>, StoreError> {
    let mut tx = pool.begin().await?;
    if !sync_server(&mut tx, app).await? {
        return Ok(None);
    }
    let (change_effect, override_effect) = match patch.effect_override {
        EffectPatch::Unchanged => (false, None),
        EffectPatch::Set(effect) => (true, effect.map(Effect::wire)),
    };
    let row = query_as(
        "UPDATE mcp_tool_policy SET enabled = COALESCE($3, enabled),
             effect_override = CASE WHEN $4 THEN $5 ELSE effect_override END
         WHERE application_id = $1 AND id = $2 AND present
         RETURNING id, original_name, definition, present, enabled, effect_override",
    )
    .bind(app.0)
    .bind(id)
    .bind(patch.enabled)
    .bind(change_effect)
    .bind(override_effect)
    .fetch_optional(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(row)
}

pub(crate) async fn discovery_required(
    tx: &mut PgConnection,
    app: ApplicationId,
) -> Result<bool, StoreError> {
    Ok(query_scalar(
        "SELECT EXISTS (SELECT FROM application a LEFT JOIN mcp_server_policy s ON s.application_id = a.id
           WHERE a.id = $1 AND a.tool_gateway_url IS NOT NULL
             AND (s.application_id IS NULL OR (s.user_catalog_rules IS NULL AND s.enabled
               AND (s.registration_generation <> a.gateway_registration_generation OR s.discovery_state <> 'succeeded'))))",
    )
    .bind(app.0)
    .fetch_one(tx)
    .await?)
}

pub async fn pending_discovery(
    pool: &PgPool,
    app: ApplicationId,
) -> Result<Option<PendingDiscovery>, StoreError> {
    let mut tx = pool.begin().await?;
    if !sync_server(&mut tx, app).await? {
        return Ok(None);
    }
    let pending = query_as(
        "SELECT s.registration_generation AS registration, s.discovery_revision AS revision,
                a.tool_gateway_name AS name, a.tool_gateway_url AS url
         FROM mcp_server_policy s JOIN application a ON a.id = s.application_id
         WHERE s.application_id = $1 AND s.user_catalog_rules IS NULL AND s.enabled AND s.discovery_state <> 'succeeded'",
    )
    .bind(app.0)
    .fetch_optional(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(pending)
}

pub async fn record_discovery(
    pool: &PgPool,
    app: ApplicationId,
    registration: i64,
    revision: i64,
    tools: Option<&[(String, Value)]>,
) -> Result<bool, StoreError> {
    let mut tx = pool.begin().await?;
    if !sync_server(&mut tx, app).await? {
        return Ok(false);
    }
    let enabled: Option<bool> = query_scalar(
        "SELECT enable_new_tools FROM mcp_server_policy
         WHERE application_id = $1 AND registration_generation = $2 AND discovery_revision = $3
           AND user_catalog_rules IS NULL AND enabled AND discovery_state IN ('pending', 'failed')",
    )
    .bind(app.0)
    .bind(registration)
    .bind(revision)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(enable_new) = enabled else {
        return Ok(false);
    };
    if let Some(tools) = tools {
        query(
            "UPDATE mcp_tool_policy SET present = false
               WHERE application_id = $1 AND NOT (original_name = ANY($2))",
        )
        .bind(app.0)
        .bind(
            tools
                .iter()
                .map(|(name, _)| name.clone())
                .collect::<Vec<_>>(),
        )
        .execute(&mut *tx)
        .await?;
        for (name, definition) in tools {
            query(
                "INSERT INTO mcp_tool_policy (application_id, original_name, definition, enabled)
                 VALUES ($1, $2, $3, $4) ON CONFLICT (application_id, original_name)
                 DO UPDATE SET definition = EXCLUDED.definition, present = true,
                    enabled = mcp_tool_policy.enabled AND mcp_tool_policy.present AND NOT (
                      (mcp_tool_policy.definition -> 'inputSchema') IS DISTINCT FROM (EXCLUDED.definition -> 'inputSchema')
                      OR (mcp_tool_policy.definition -> 'outputSchema') IS DISTINCT FROM (EXCLUDED.definition -> 'outputSchema')
                      OR (mcp_tool_policy.definition -> 'readOnly') IS DISTINCT FROM (EXCLUDED.definition -> 'readOnly'))",
            ).bind(app.0).bind(name).bind(definition).bind(enable_new).execute(&mut *tx).await?;
        }
    }
    query("UPDATE mcp_server_policy SET discovery_state = $2 WHERE application_id = $1")
        .bind(app.0)
        .bind(if tools.is_some() {
            "succeeded"
        } else {
            "failed"
        })
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(true)
}

pub async fn pinned(
    pool: &PgPool,
    run: RunFence,
    registration: i64,
) -> Result<Option<Vec<PinnedTool>>, StoreError> {
    let value: Option<Value> = query_scalar(
        "SELECT c.catalog FROM run_mcp_catalog c JOIN run r ON (r.application_id, r.id) = (c.application_id, c.run_id)
         WHERE c.application_id = $1 AND c.run_id = $2 AND c.registration_generation = $3 AND r.fence = $4",
    ).bind(run.application_id.0).bind(run.run_id.0).bind(registration).bind(run.fence)
        .fetch_optional(pool).await?;
    Ok(value.map(serde_json::from_value).transpose()?)
}

pub async fn pin<S: std::hash::BuildHasher>(
    pool: &PgPool,
    run: RunFence,
    registration: i64,
    names: &std::collections::HashMap<String, String, S>,
) -> Result<PinOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    let Some(guard) = crate::ledger::Guard::for_fence(&mut tx, run).await? else {
        return Ok(PinOutcome::Unavailable);
    };
    if !guard.permits(&mut tx, run).await? {
        return Ok(PinOutcome::Unavailable);
    }
    let app = run.application_id;
    if !sync_server(&mut tx, app).await? {
        return Ok(PinOutcome::Unavailable);
    }
    let inputs: PolicyInputs = query_as(INPUTS)
        .bind(app.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .fetch_one(&mut *tx)
        .await?;
    let ceiling: Option<Value> = query_scalar(
        "SELECT CASE WHEN enabled THEN tool_ceiling ELSE $3 END
         FROM mcp_server_policy WHERE application_id = $1 AND registration_generation = $2 AND user_catalog_rules IS NULL",
    )
    .bind(app.0)
    .bind(registration)
    .bind(json!({"mode":"allowlist","tools":[]}))
    .fetch_optional(&mut *tx)
    .await?;
    let Some(ceiling) = ceiling else {
        return Ok(PinOutcome::Unavailable);
    };
    let tools: Vec<PinCandidate> = query_as(
        "SELECT t.id, t.original_name, t.definition, t.present, t.enabled, t.effect_override,
            execution_gateway_allowed(r,$3,t.original_name,
                coalesce(t.effect_override,CASE WHEN t.definition->'readOnly'='true' THEN 'read' ELSE 'write' END)='write',t.definition) AS authorized,
            EXISTS (SELECT FROM execution_authority a, jsonb_path_query(a.effective,'$.permissions.rights[*].gateway') AS granted(item)
                WHERE (a.application_id,a.root_id,a.node_id)=(r.application_id,r.execution_root_id,r.execution_node_id)
                  AND (item->>'registration')::bigint=$3 AND item->>'tool'=t.original_name) AS granted
         FROM mcp_tool_policy t JOIN run r ON r.application_id = t.application_id
         WHERE t.application_id = $1 AND r.id = $2 AND t.present AND t.enabled
         ORDER BY t.original_name",
    ).bind(app.0).bind(run.run_id.0).bind(registration).fetch_all(&mut *tx).await?;
    let writes = super::writes::write_mode(&mut tx, run).await?.is_some();
    let mut pinned = Vec::new();
    for candidate in tools {
        let mut tool = candidate.tool;
        if inputs.allows_tool(&tool.original_name, &ceiling) {
            if !candidate.authorized {
                if candidate.granted {
                    return Ok(PinOutcome::ContractChanged);
                }
                continue;
            }
            let effect = match tool.effect_override.as_deref() {
                Some("read") => Effect::Read,
                None if tool.definition["readOnly"] == true => Effect::Read,
                _ => Effect::Write,
            };
            if effect == Effect::Write && !writes {
                continue;
            }
            let Some(model_name) = names.get(&tool.original_name) else {
                return Ok(PinOutcome::Unavailable);
            };
            tool.definition["modelName"] = json!(model_name);
            pinned.push(PinnedTool {
                original_name: tool.original_name,
                definition: tool.definition,
                effect,
            });
        }
    }
    let value: Option<Value> = query_scalar(
        "INSERT INTO run_mcp_catalog (application_id, run_id, registration_generation, catalog)
         SELECT r.application_id, r.id, $3, $4 FROM run r
         WHERE r.application_id = $1 AND r.id = $2 AND r.gateway_registration_generation = $3
           AND r.fence = $5 AND r.status = 'running' AND r.cancel_requested_at IS NULL
           AND r.gateway_fenced_token IS NOT NULL AND r.lease_expires_at > clock_timestamp()
         ON CONFLICT (application_id, run_id) DO UPDATE SET catalog = run_mcp_catalog.catalog
         RETURNING catalog",
    )
    .bind(app.0)
    .bind(run.run_id.0)
    .bind(registration)
    .bind(serde_json::to_value(pinned)?)
    .bind(run.fence)
    .fetch_optional(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(match value {
        Some(value) => PinOutcome::Pinned(serde_json::from_value(value)?),
        None => PinOutcome::Unavailable,
    })
}

pub(super) async fn read_enabled(
    tx: &mut PgConnection,
    run: RunFence,
    registration: i64,
    name: &str,
) -> Result<bool, StoreError> {
    effect_enabled(tx, run, registration, name, Effect::Read).await
}

pub(super) async fn effect_enabled(
    tx: &mut PgConnection,
    run: RunFence,
    registration: i64,
    name: &str,
    effect: Effect,
) -> Result<bool, StoreError> {
    Ok(!enabled(tx, run, registration, Some(name), Some(effect))
        .await?
        .is_empty())
}

pub async fn eligible(
    pool: &PgPool,
    run: RunFence,
    registration: i64,
) -> Result<std::collections::HashSet<String>, StoreError> {
    let mut tx = pool.begin().await?;
    let Some(grant) = super::lock_live_grant(&mut tx, run).await? else {
        return Ok(std::collections::HashSet::new());
    };
    if grant.registration != registration {
        return Ok(std::collections::HashSet::new());
    }
    let effect = super::writes::write_mode(&mut tx, run)
        .await?
        .is_none()
        .then_some(Effect::Read);
    enabled(&mut tx, run, registration, None, effect).await
}

async fn enabled(
    tx: &mut PgConnection,
    run: RunFence,
    registration: i64,
    name: Option<&str>,
    effect: Option<Effect>,
) -> Result<std::collections::HashSet<String>, StoreError> {
    let policies: PolicyInputs = query_as(INPUTS)
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .fetch_one(&mut *tx)
        .await?;
    let rows: Vec<(String, Value)> = query_as(
        "SELECT t.original_name, s.tool_ceiling FROM mcp_server_policy s
         JOIN mcp_tool_policy t ON t.application_id = s.application_id
         JOIN run_mcp_catalog c ON c.application_id = s.application_id AND c.registration_generation = s.registration_generation
         JOIN run r ON (r.application_id,r.id)=(c.application_id,c.run_id)
         CROSS JOIN LATERAL jsonb_array_elements(c.catalog) p(tool)
         WHERE s.application_id = $1 AND c.run_id = $2 AND s.registration_generation = $3
           AND ($4::text IS NULL OR t.original_name = $4) AND s.user_catalog_rules IS NULL AND r.user_catalog_digest IS NULL AND s.enabled AND t.enabled AND t.present
           AND COALESCE(t.effect_override,
                        CASE WHEN t.definition -> 'readOnly' = 'true' THEN 'read' ELSE 'write' END) = p.tool ->> 'effect'
           AND p.tool ->> 'originalName' = t.original_name AND ($5::text IS NULL OR p.tool ->> 'effect' = $5)
           AND execution_gateway_allowed(r,$3,t.original_name,p.tool->>'effect'='write',t.definition)
           AND ((p.tool -> 'definition') - 'modelName') = t.definition
         FOR SHARE OF s, t",
    ).bind(run.application_id.0).bind(run.run_id.0).bind(registration).bind(name)
        .bind(effect.map(Effect::wire))
        .fetch_all(tx).await?;
    Ok(rows
        .into_iter()
        .filter_map(|(name, ceiling)| policies.allows_tool(&name, &ceiling).then_some(name))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gateway_discovery_and_pinning_distinguish_absent_and_empty_layers() {
        let empty = json!({"mode":"allowlist","tools":[]});
        let ceiling = json!({"mode":"allowlist","tools":["Lookup"]});
        for (profile_gateway, agent_gateway, run_gateway, expected) in [
            (None, None, None, true),
            (Some(empty.clone()), None, None, false),
            (None, Some(json!([])), None, false),
            (None, None, Some(empty), false),
            (
                None,
                None,
                Some(json!({"mode":"unknown","tools":["Lookup"]})),
                false,
            ),
            (None, Some(json!(["Lookup", "Other"])), None, true),
        ] {
            let inputs = PolicyInputs {
                profile_gateway,
                agent_gateway,
                run_gateway,
                timeout_seconds: 60,
                step_timeout_ms: None,
            };
            assert_eq!(inputs.permits_gateway(), expected);
            assert_eq!(inputs.allows_tool("Lookup", &ceiling), expected);
            assert!(!inputs.allows_tool("Other", &ceiling));
        }
    }
}
