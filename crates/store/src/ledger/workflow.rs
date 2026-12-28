//! A workflow submitted by an application has no model or profile of its own.
//! Pin the authority digest of each resolved agent separately. A called workflow
//! instead inherits a single caller's authority through `spawn_batch`.
use super::{Outcome, StoreError, Transition, authority::Target};
use crate::{
    definitions::catalog::{Leaf, Resolved, leaves},
    gateway::{policy_allows, user_catalog::WorkflowOffer},
};
use patina_contracts::v1::{
    AgentSelector, DefinitionIdentity, GatewayEffect, GatewayTarget, UnavailableTool,
    WorkflowDefinition,
};
use patina_runtime::authority::{Authority, Choice, Permissions, Right, Subject};
use serde_json::Value;
use sqlx::{PgConnection, query, query_as, query_scalar};
use uuid::Uuid;

pub(crate) enum Subtree {
    Live,
    Uncertain,
    Quiet,
}

impl super::Guard {
    pub(crate) fn nested_workflow(&self) -> bool {
        self.node().requires_nested_workflow == Some(true)
    }

    // A previous attempt or a descendant can own the plan even if this run does not.
    pub(crate) fn check_success_subtree(&self) -> bool {
        self.nested_workflow() || self.node().requires_planning == Some(true)
    }

    // Follow one durable wait per delivery. A stopped step is harvested by
    // its own driver and a stopped member records its outcome for the lead.
    // Neither needs to lock the next owner while holding this receipt.
    pub(crate) async fn wake_call(
        &self,
        conn: &mut PgConnection,
        call: Uuid,
        generation: Uuid,
        workflow: Option<Uuid>,
    ) -> Result<bool, StoreError> {
        let root = self.root;
        let owner = self.node().id;
        if self.node().wait_generation != Some(generation) {
            return Ok(false);
        }
        if self.nested_workflow() && workflow.is_some() {
            crate::waits::mcp_tasks::lock_input_workflow(
                conn,
                patina_contracts::ApplicationId(root.app),
                patina_contracts::RunId(owner),
            )
            .await?;
        }
        let Some((children, ready)) = query_as::<_, (Vec<Uuid>, bool)>(
            "WITH waiting AS MATERIALIZED (
                 SELECT id FROM run WHERE (application_id,execution_root_id,id,wait_generation)=($1,$2,$3,$4)
                   AND status='waiting_mcp_task' AND cancel_requested_at IS NULL FOR NO KEY UPDATE
             )
             SELECT coalesce(c.member_tasks,ARRAY[c.child_workflow_id]),
                    c.member_tasks IS NULL OR c.wait_any OR NOT EXISTS (
                        SELECT FROM team_turn t WHERE (t.application_id,t.root_id)=($1,$2)
                          AND t.run_id=ANY(c.member_tasks) AND t.outcome IS NULL)
             FROM waiting r JOIN workflow_call c ON c.parent_run_id=r.id
             WHERE (c.application_id,c.execution_root_id,c.tool_call_id,c.wait_generation)=($1,$2,$5,$4)
               AND c.state='waiting' AND c.child_workflow_id IS NOT DISTINCT FROM $6
               AND (c.child_workflow_id IS NOT NULL OR c.member_tasks IS NOT NULL)
             FOR NO KEY UPDATE OF c",
        )
        .bind(root.app).bind(root.id).bind(owner).bind(generation).bind(call).bind(workflow)
        .fetch_optional(&mut *conn).await? else {
            return Ok(false);
        };
        if self.nested_workflow() && self.child_attention(conn, &children).await? {
            if self.deadline(conn).await?.is_some() {
                if !crate::waits::mcp_tasks::stop_child_owner(conn, root.app, root.id, owner)
                    .await?
                {
                    return Err(StoreError::LedgerInvariant);
                }
                self.cancel(conn).await?;
                self.retire_nodes(conn, &[owner]).await?;
            } else {
                self.cancel(conn).await?;
            }
            return Ok(false);
        }
        // An all-members join can be selected early for attention. If it
        // cleared before we locked the root, keep waiting for the other tasks.
        if !ready {
            return Ok(false);
        }
        if self.apply(conn, Transition::Wake { generation }).await? != Outcome::Applied(()) {
            self.cancel(conn).await?;
            return Ok(false);
        }
        Ok(true)
    }

    // A known write can forbid retry without requiring attention. Only
    // inspect the subtree frozen by this generation, never sibling calls.
    async fn child_attention(
        &self,
        conn: &mut PgConnection,
        children: &[Uuid],
    ) -> Result<bool, StoreError> {
        Ok(query_scalar(
            "WITH RECURSIVE tree(id,run_id) AS (
                 SELECT n.id,n.run_id FROM execution_node n
                 WHERE (n.application_id,n.root_id,n.parent_id)=($1,$2,$3) AND n.id=ANY($4)
                   AND (n.kind='workflow' OR EXISTS (
                       SELECT FROM workflow_call c WHERE (c.application_id,c.execution_root_id,c.parent_run_id)=($1,$2,n.id)
                         AND c.child_workflow_id IS NOT NULL))
                 UNION ALL
                 SELECT n.id,n.run_id FROM tree t JOIN execution_node n
                   ON (n.application_id,n.root_id,n.parent_id)=($1,$2,t.id)
             )
             SELECT EXISTS(SELECT FROM tree t JOIN run r
               ON (r.application_id,r.execution_root_id,r.id)=($1,$2,t.run_id)
               WHERE r.status='needs_attention' OR r.failure_code='attention_expired')",
            )
            .bind(self.root.app)
            .bind(self.root.id)
            .bind(self.node().id)
            .bind(children)
            .fetch_one(conn)
            .await?)
    }

    // A completed intermediate node can still have executable grandchildren.
    // The root lock serializes this walk with claims, spawns and finishes.
    pub(crate) async fn attempts(
        &self,
        conn: &mut PgConnection,
        logical: Uuid,
        stop: bool,
    ) -> Result<Subtree, StoreError> {
        let root = self.root;
        let (live, uncertain): (Vec<Uuid>, bool) = query_as(
            "WITH RECURSIVE tree(attempt,id,run_id,active) AS (
                SELECT n.id,n.id,n.run_id,r.status IN ('queued','running','waiting_mcp_task')
                  FROM execution_node n LEFT JOIN run r
                    ON (r.application_id,r.execution_root_id,r.id)=($1,$2,n.run_id)
                 WHERE (n.application_id,n.root_id,n.parent_id,n.logical_work_id)=($1,$2,$3,$4)
                UNION ALL
                SELECT t.attempt,n.id,n.run_id,n.completed_at IS NULL FROM tree t JOIN execution_node n
                  ON (n.application_id,n.root_id,n.parent_id)=($1,$2,t.id)
             )
             SELECT ARRAY(SELECT DISTINCT attempt FROM tree WHERE active),
                    EXISTS(SELECT FROM tree t JOIN run r ON (r.application_id,r.execution_root_id,r.id)=($1,$2,t.run_id)
                           WHERE r.status='needs_attention' OR r.failure_code='attention_expired')
                    OR EXISTS (SELECT FROM tree t JOIN gateway_operation o
                               ON (o.application_id,o.execution_root_id,o.run_id)=($1,$2,t.run_id)
                               WHERE o.effect='write' AND o.state IN ('sent','task_pending')
                                 AND plan_covers_run($1,$2,t.run_id))"
        ).bind(root.app).bind(root.id).bind(self.node().id).bind(logical).fetch_one(&mut *conn).await?;
        if live.is_empty() {
            return Ok(if uncertain {
                Subtree::Uncertain
            } else {
                Subtree::Quiet
            });
        }
        if stop {
            let clock = root.sample(conn).await?;
            query("UPDATE execution_node SET cancel_requested_at=$4
                   WHERE (application_id,root_id)=($1,$2) AND id=ANY($3) AND cancel_requested_at IS NULL AND released_at IS NULL")
                .bind(root.app).bind(root.id).bind(live).bind(clock.now).execute(&mut *conn).await?;
            root.tick(conn, &clock, false).await?;
        }
        Ok(Subtree::Live)
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct AgentGrant {
    pub rights: std::collections::BTreeSet<Right>,
    #[serde(rename = "unavailableTools")]
    pub missing: Vec<UnavailableTool>,
}

pub(super) fn bind_agent(
    offer: &WorkflowOffer,
    target: &Target,
    permissions: &mut Permissions,
    parent: Option<&Permissions>,
) -> AgentGrant {
    let missing = offer.grant(
        permissions,
        target.requested_gateway_tools(),
        parent,
        |name, ceiling| target.allows_gateway(name, ceiling),
    );
    let rights = permissions
        .rights
        .iter()
        .filter(|r| matches!(r, Right::UserGateway { .. }))
        .cloned()
        .collect();
    AgentGrant { rights, missing }
}

pub(super) fn direct_right(
    offer: &WorkflowOffer,
    tool: &GatewayTarget,
    parent: Option<&Permissions>,
) -> Result<Option<Right>, ()> {
    let Some(actual) = offer.tools.find(&tool.source_id, &tool.name) else {
        return Ok(None);
    };
    let write = actual.effect == GatewayEffect::Write;
    if !offer.rules.allows(&tool.name, write) || !policy_allows(Some(&offer.ceiling), &tool.name) {
        return Ok(None);
    }
    let Some(def) = offer.definitions.iter().find(|d| d.name == tool.name) else {
        return Ok(None);
    };
    let right = Right::UserGateway {
        registration: offer.registration,
        write,
        definition: def.digest.clone(),
    };
    if parent
        .is_some_and(|p| !p.rights.contains(&right) || (write && p.gateway_write_right().is_none()))
    {
        return Ok(None);
    }
    if actual.effect != tool.effect || actual.input_schema != tool.input_schema {
        return Err(());
    }
    Ok(Some(right))
}

pub(crate) enum Resolution {
    Bound(Box<Authority>, Value),
    Exceeded,
    Mismatch(String),
}

pub(crate) async fn resolve(
    conn: &mut PgConnection,
    app: Uuid,
    plan: &mut Resolved<WorkflowDefinition>,
    policy: Option<&Value>,
    offer: Option<&WorkflowOffer>,
) -> Result<Resolution, StoreError> {
    let (catalog, digest) = match &plan.identity {
        DefinitionIdentity::Inline { digest } => (None, digest),
        DefinitionIdentity::Catalog {
            id,
            version,
            digest,
        } => (Some((id.to_string(), *version)), digest),
    };
    let mut permissions = Permissions::default();
    let mut agents = serde_json::json!({});
    let mut write_right = None;
    for (path, leaf) in leaves(&mut plan.body.root, "") {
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
                    gateway,
                )
                .await?
                else {
                    return Ok(Resolution::Exceeded);
                };
                let mut a = target.resolve(definition.model.as_deref(), None)?;
                if !target.available().contains(&a.model) {
                    return Ok(Resolution::Exceeded);
                }
                if gateway && let Some(offer) = offer {
                    agents[node] =
                        serde_json::to_value(bind_agent(offer, &target, &mut a.permissions, None))?;
                }
                // The agent pin binds its exact tool set. Keep the write right
                // visible on the workflow even when it has no direct tool step.
                if a.permissions.rights.contains(&Right::GatewayWrites) {
                    permissions.rights.insert(Right::GatewayWrites);
                }
                target.grant_planning(conn, app, &mut a).await?;
                permissions.rights.insert(Right::WorkflowAgent {
                    node: node.into(),
                    digest: a.digest()?,
                });
            }
            Leaf::Tool(_, tool, _) => {
                let write = tool.effect == GatewayEffect::Write;
                if !policy_allows(policy.and_then(|p| p.pointer("/tools/gateway")), &tool.name) {
                    return Ok(Resolution::Exceeded);
                }
                if let Some(offer) = offer {
                    match direct_right(offer, tool, None) {
                        Ok(Some(right)) => {
                            permissions.rights.insert(right);
                        }
                        Ok(None) => return Ok(Resolution::Exceeded),
                        Err(()) => return Ok(Resolution::Mismatch(format!("{path}/target"))),
                    }
                }
                if write {
                    if write_right.is_none() {
                        let (forward,owned) = query_as("SELECT allow_approval_forwarding,gateway_owns_writes FROM application WHERE id=$1").bind(app).fetch_one(&mut *conn).await?;
                        write_right = super::authority::gateway_write_right(policy, forward, owned);
                    }
                    let Some(right) = write_right.clone() else {
                        return Ok(Resolution::Exceeded);
                    };
                    permissions.rights.insert(right);
                }
            }
        }
    }
    Ok(Resolution::Bound(
        Box::new(Authority {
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
        }),
        agents,
    ))
}
