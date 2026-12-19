//! A workflow submitted by an application has no model or profile of its own.
//! Pin the authority digest of each resolved agent separately. A called workflow
//! instead inherits a single caller's authority through `spawn_batch`.
use super::{StoreError, authority::Target};
use crate::{
    catalog::{Leaf, Resolved, leaves},
    gateway::{PreparedGrant, policy_allows},
};
use patina_contracts::v1::{AgentSelector, DefinitionIdentity, GatewayEffect, WorkflowDefinition};
use patina_runtime::authority::{Authority, Choice, Permissions, Right, Subject};
use serde_json::Value;
use sqlx::PgConnection;
use uuid::Uuid;

pub(crate) async fn resolve(
    conn: &mut PgConnection,
    app: Uuid,
    plan: &mut Resolved<WorkflowDefinition>,
    policy: Option<&Value>,
    grant: Option<&PreparedGrant>,
) -> Result<Option<Authority>, StoreError> {
    let (catalog, digest) = match &plan.identity {
        DefinitionIdentity::Inline { digest } => (None, digest),
        DefinitionIdentity::Catalog {
            id,
            version,
            digest,
        } => (Some((id.to_string(), *version)), digest),
    };
    let mut permissions = Permissions::default();
    for (_, leaf) in leaves(&mut plan.body.root, "") {
        match leaf {
            Leaf::Agent(node, selector, _, _, gateway) => {
                let AgentSelector::Inline { definition } = selector else {
                    return Err(StoreError::LedgerInvariant);
                };
                let Some(target) = Target::workflow_agent(
                    conn,
                    app,
                    definition,
                    &plan.targets[node]["agent"],
                    policy,
                )
                .await?
                else {
                    return Ok(None);
                };
                let mut a = target.resolve(definition.model.as_deref(), None)?;
                if !target.available().contains(&a.model) {
                    return Ok(None);
                }
                if gateway {
                    let Some(g) = grant else { return Ok(None) };
                    target.gateway(conn, app, g, &mut a.permissions).await?;
                }
                permissions.rights.insert(Right::WorkflowAgent {
                    node: node.into(),
                    digest: a.digest()?,
                });
            }
            Leaf::Tool(_, tool, _) => {
                let Some(grant) = grant else { return Ok(None) };
                let write = tool.effect == Some(GatewayEffect::Write);
                let Some((definition,ceiling,forward))=sqlx::query_as::<_,(String,Value,bool)>(
                  "SELECT encode(sha256(convert_to(t.definition::text,'UTF8')),'hex'),s.tool_ceiling,a.allow_approval_forwarding
                   FROM mcp_tool_policy t JOIN mcp_server_policy s USING(application_id) JOIN application a ON a.id=t.application_id
                   WHERE t.application_id=$1 AND t.original_name=$2 AND s.registration_generation=$3
                     AND s.enabled AND t.enabled AND t.present FOR SHARE OF t,s")
                    .bind(app).bind(&tool.name).bind(grant.registration).fetch_optional(&mut *conn).await? else {return Ok(None)};
                if !policy_allows(Some(&ceiling), &tool.name)
                    || !policy_allows(policy.and_then(|p| p.pointer("/tools/gateway")), &tool.name)
                {
                    return Ok(None);
                }
                if write {
                    if !forward
                        || !policy.is_some_and(|p| {
                            p["approvals"] == "forward"
                                && p["gatewayApprovalKind"] == "gateway_tool"
                        })
                    {
                        return Ok(None);
                    }
                    permissions.rights.insert(Right::ForwardApproval);
                }
                permissions.rights.insert(Right::Gateway {
                    registration: grant.registration,
                    tool: tool.name.clone(),
                    write,
                    definition,
                });
            }
        }
    }
    Ok(Some(Authority {
        subject: Subject::Workflow {
            catalog,
            digest: digest.clone(),
        },
        profile: String::new(),
        revision: 0,
        model: String::new(),
        credential: None,
        credential_id: None,
        tiers: std::collections::BTreeMap::default(),
        choice: Choice::Definition,
        permissions,
        destinations: [String::new()].into(),
    }))
}
