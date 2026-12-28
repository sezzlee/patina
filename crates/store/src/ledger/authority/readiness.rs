use super::{
    Authority, Permissions, PgConnection, Right, StoreError, Target, Value, credential_lookup,
    query_as,
};
use crate::access::applications::ApplicationRecord;
use crate::definitions::catalog::{self, CatalogError, Leaf};
use crate::execution::fleet::ledger_fleet_ready;
use patina_contracts::admin::{ApplicationReadiness, ExecutionReadiness};
use patina_contracts::{
    ApplicationId,
    v1::{AgentSelector, GatewayEffect, WorkflowDefinition},
};
use patina_runtime::authority::Restrictions;
use std::collections::BTreeMap;

pub(crate) async fn inspect(conn: &mut PgConnection) -> Result<ExecutionReadiness, StoreError> {
    let fleet_ready = ledger_fleet_ready(conn).await?;
    let mut applications = Vec::new();
    for app in query_as::<_, ApplicationRecord>(
        "SELECT *, to_jsonb(monthly_budget_usd::text) AS budget FROM application ORDER BY name",
    )
    .persistent(false)
    .fetch_all(&mut *conn)
    .await?
    {
        let mut blockers = blockers(conn, &app).await?;
        if !fleet_ready {
            blockers.push(
                "Worker fleet unavailable or missing ledger execution or maintenance support"
                    .into(),
            );
        }
        applications.push(ApplicationReadiness {
            application_id: app.id,
            name: app.name,
            blockers,
        });
    }
    Ok(ExecutionReadiness {
        fleet_ready,
        applications,
    })
}

async fn blockers(
    conn: &mut PgConnection,
    app: &ApplicationRecord,
) -> Result<Vec<String>, StoreError> {
    let mut problems = Vec::new();
    if !app.valid_defaults() {
        problems.push("Missing or invalid rootDefaults".into());
    }
    targets(conn, app.id, &mut problems).await?;
    Ok(problems)
}

type Profiles = BTreeMap<(String, i32), Target>;

fn for_agent(profiles: &Profiles, agent: &Value, policy: Option<Value>) -> Option<Target> {
    let p = &agent["profile"];
    let target = profiles.get(&(
        p["id"].as_str()?.to_owned(),
        i32::try_from(p["revision"].as_i64()?).ok()?,
    ))?;
    Some(Target {
        agent: Some(agent.clone()),
        policy,
        ..target.clone()
    })
}

fn resolve(profiles: &Profiles, agent: &Value) -> Option<Authority> {
    let target = for_agent(profiles, agent, None)?;
    resolved_model(&target)
}

fn resolved_model(target: &Target) -> Option<Authority> {
    target
        .resolve(target.agent.as_ref()?["model"].as_str(), None)
        .ok()
        .filter(|a| target.available().contains(&a.model))
}

#[derive(sqlx::FromRow)]
struct Registration {
    ceiling: Value,
    approvals: bool,
    gateway_owns_writes: bool,
    generation: i64,
    rules: Value,
}

struct Graph<'a> {
    profiles: &'a Profiles,
    registration: Option<&'a Registration>,
    steps: &'a Value,
    policy: Option<&'a Value>,
    pinned: bool,
}

impl Graph<'_> {
    fn agent(&self, parent: Option<&Authority>, agent: &Value, gateway: bool) -> Option<Authority> {
        let target = for_agent(self.profiles, agent, self.policy.cloned())?;
        let mut candidate = resolved_model(&target)?;
        // A future submission can select either write policy. A session
        // already has its policy, and an assignment has no gateway grant.
        if gateway {
            if !target.supports_tools {
                return None;
            }
            if !self.pinned && target.approvals {
                candidate.permissions.rights.insert(Right::ForwardApproval);
            }
            if !self.pinned && target.gateway_owns_writes {
                candidate.permissions.rights.insert(Right::GatewayWrites);
            }
        }
        let Some(parent) = parent else {
            return Some(candidate);
        };
        let mut required = Permissions::default();
        if target.settings["sandboxMode"] == "always" {
            required.rights.insert(Right::Sandbox);
        }
        parent
            .child(
                candidate,
                &target.available(),
                &required,
                &Restrictions::default(),
            )
            .ok()
    }

    fn allows_tool(
        &self,
        caller: Option<&Authority>,
        agents: &[&Value],
        name: &str,
        write: bool,
        generation: &Value,
    ) -> bool {
        let Some(reg) = self.registration else {
            return false;
        };
        if generation != reg.generation
            || !crate::gateway::policy_allows(Some(&reg.ceiling), name)
            || !crate::gateway::user_catalog::CatalogRules::parse(reg.rules.clone())
                .is_some_and(|rules| rules.allows(name, write))
            || agents.iter().any(|a| {
                !for_agent(self.profiles, a, self.policy.cloned())
                    .is_some_and(|t| t.allows_gateway(name, &reg.ceiling))
            })
        {
            return false;
        }
        if let Some(a) = caller {
            return !write || a.permissions.gateway_write_right().is_some();
        }
        if !self.pinned {
            return !write || reg.approvals || reg.gateway_owns_writes;
        }
        crate::gateway::policy_allows(self.policy.and_then(|p| p.pointer("/tools/gateway")), name)
            && (!write
                || super::gateway_write_right(self.policy, reg.approvals, reg.gateway_owns_writes)
                    .is_some())
    }

    fn workflows(
        &self,
        caller: Option<&Authority>,
        plans: &Value,
        gateway_available: bool,
        agents: &[&Value],
    ) -> Result<(), String> {
        let plans = plans.as_array().ok_or("missing workflow pins")?;
        for plan in plans {
            let digest = plan["digest"].as_str().ok_or("missing workflow digest")?;
            if let Some(a) = caller
                && (!a.permissions.rights.contains(&Right::Call(digest.into()))
                    || !a.destinations.contains(&a.model))
            {
                return Err(format!(
                    "profile {} revision {} cannot call workflow {digest}",
                    a.profile, a.revision
                ));
            }
            let mut body: WorkflowDefinition = serde_json::from_value(plan["body"].clone())
                .map_err(|_| "invalid workflow body")?;
            if body.root.uses_gateway() && self.registration.is_none() {
                return Err(format!("workflow {digest} needs a per-user gateway"));
            }
            if !gateway_available && body.root.uses_gateway() {
                return Err(format!("workflow {digest} needs a grant from its caller"));
            }
            for (_, leaf) in catalog::leaves(&mut body.root, "") {
                match leaf {
                    Leaf::Tool(node, step, _) => {
                        let allowed = self.allows_tool(
                            caller,
                            agents,
                            &step.name,
                            step.effect == GatewayEffect::Write,
                            &plan["targets"][node]["generation"],
                        );
                        if !allowed {
                            return Err(format!("gateway step {node} is unavailable"));
                        }
                    }
                    Leaf::Agent(node, AgentSelector::Inline { definition }, _, _, gateway) => {
                        let agent =
                            serde_json::to_value(&definition).map_err(|_| "invalid agent")?;
                        let pin = plan["targets"][node]["agent"]["digest"]
                            .as_str()
                            .ok_or("missing agent pin")?;
                        if let Some(a) = caller
                            && !a.permissions.rights.contains(&Right::Call(pin.into()))
                        {
                            return Err(format!(
                                "profile {} revision {} cannot call agent step {node}",
                                a.profile, a.revision
                            ));
                        }
                        // Direct leaves of an API workflow have independent
                        // authority. A called workflow inherits its caller's limits.
                        let child = self.agent(caller, &agent, gateway).ok_or_else(|| {
                            format!(
                                "step {node} cannot use profile {} revision {}",
                                definition.profile.id.0,
                                definition.profile.revision.get()
                            )
                        })?;
                        if agent["tools"]["workflows"]
                            .as_array()
                            .is_some_and(|v| !v.is_empty())
                        {
                            let mut ancestors = agents.to_vec();
                            ancestors.push(&agent);
                            self.workflows(
                                Some(&child),
                                &self.steps[digest][node],
                                gateway,
                                &ancestors,
                            )
                            .map_err(|reason| format!("step {node} -> {reason}"))?;
                        }
                    }
                    Leaf::Agent(..) => return Err("unresolved agent".into()),
                }
            }
        }
        Ok(())
    }
}

async fn granted_profiles(
    conn: &mut PgConnection,
    app: ApplicationId,
    problems: &mut Vec<String>,
) -> Result<Profiles, StoreError> {
    let mut profiles = Profiles::new();
    // Activation runs this at schema 0150, before 0173 adds gateway_owns_writes.
    let rows=query_as::<_,Target>(concat!("SELECT p.settings,NULL::jsonb AS policy,NULL::jsonb AS agent,NULL::jsonb AS identity,
          p.profile_id,p.revision,p.credential_ref,coalesce(k.provider_key_id,k.subscription_account_id) AS credential_id,
          p.capabilities @> '{\"tools\":true}' AS supports_tools,
          p.allowed_models,a.max_native_tools,a.max_web_search,a.allow_approval_forwarding AS approvals,(a.tool_gateway_url IS NOT NULL AND coalesce((to_jsonb(a)->>'gateway_owns_writes')::boolean,false)) AS gateway_owns_writes,
          p.max_model_calls,p.max_output_tokens,p.deadline_ms
          FROM application a JOIN application_profile ap ON ap.application_id=a.id
          JOIN profile_revision p ON p.profile_id=ap.profile_id
          LEFT JOIN LATERAL (",credential_lookup!("p.credential_ref"),") k ON k.subscription_account_id IS NULL OR a.allow_subscription
          WHERE a.id=$1 AND p.adapter='patina' AND p.adapter_kind='agent' ORDER BY p.profile_id,p.revision DESC"))
        .bind(app.0).fetch_all(&mut *conn).await?;
    for target in rows {
        let label = format!("Profile {} revision {}", target.profile_id, target.revision);
        if target.credential_ref.is_some() && target.credential_id.is_none() {
            problems.push(format!("{label} has no available credential"));
            continue;
        }
        let settings = &target.settings;
        if target.resolve(None, None).is_err()
            || settings["model"].as_str().is_none()
            || !crate::access::profiles::resource_limits(settings).is_ok_and(|l| l.valid())
        {
            problems.push(format!("{label} has invalid model or resource settings"));
            continue;
        }
        if settings["delegate"] == true
            || settings["callTargets"]
                .as_array()
                .is_some_and(|v| !v.is_empty())
            || settings["callModels"].is_array()
        {
            for model in target
                .available()
                .difference(&super::names(&settings["callModels"]))
            {
                problems.push(format!(
                    "{label} lacks caller model {model} in settings.callModels"
                ));
            }
        }
        profiles.insert((target.profile_id.clone(), target.revision), target);
    }
    Ok(profiles)
}

async fn team_targets(
    conn: &mut PgConnection,
    app: ApplicationId,
    graph: &Graph<'_>,
    problems: &mut Vec<String>,
) -> Result<(), StoreError> {
    let teams:Vec<(String,Value,Option<Value>,Option<Value>)>=query_as(
        "SELECT concat(m.team_id,'/',m.name, CASE WHEN t.name IS NOT NULL THEN ' to '||t.name END),coalesce(s.agent_body,'null'::jsonb),
            CASE WHEN t.session_id IS NOT NULL THEN coalesce(d.agent_body,'null'::jsonb) END,x.manifest
         FROM team_member m JOIN session s ON (s.application_id,s.id)=(m.application_id,m.session_id)
         LEFT JOIN team_member t ON (t.application_id,t.team_id)=(m.application_id,m.team_id)
          AND t.session_id<>m.session_id AND NOT t.revoked AND (m.can_assign OR (m.can_send AND m.can_wake))
         LEFT JOIN session d ON (d.application_id,d.id)=(t.application_id,t.session_id)
         LEFT JOIN execution_snapshot x ON (x.application_id,x.id)=(d.application_id,d.snapshot_id) AND x.manifest#>'{targets,0}' IS NOT NULL
         WHERE m.application_id=$1 AND NOT m.revoked ORDER BY 1,t.name")
        .bind(app.0).fetch_all(&mut *conn).await?;
    for (name, agent, target, manifest) in teams {
        let Some(sender) = resolve(graph.profiles, &agent) else {
            problems.push(format!("Team {name} has an unavailable member"));
            continue;
        };
        if let Some(target) = target {
            let Some(member) = graph.agent(Some(&sender), &target, false) else {
                problems.push(format!("Team {name} has a disallowed target"));
                continue;
            };
            if let Some(x) = manifest
                && let Err(reason) = (Graph {
                    steps: &x["stepWorkflows"],
                    ..*graph
                })
                .workflows(Some(&member), &x["targets"], false, &[])
            {
                problems.push(format!(
                    "Team {name} has a disallowed workflow target ({reason})"
                ));
            }
        }
    }
    Ok(())
}

pub(crate) async fn targets(
    conn: &mut PgConnection,
    app: ApplicationId,
    problems: &mut Vec<String>,
) -> Result<(), StoreError> {
    let profiles = granted_profiles(conn, app, problems).await?;
    let registration: Option<Registration> = query_as(
        "SELECT s.tool_ceiling AS ceiling,a.allow_approval_forwarding AS approvals,
           coalesce((to_jsonb(a)->>'gateway_owns_writes')::boolean,false) AS gateway_owns_writes,
           s.registration_generation AS generation,to_jsonb(s)->'user_catalog_rules' AS rules
         FROM mcp_server_policy s JOIN application a ON a.id=s.application_id AND a.gateway_registration_generation=s.registration_generation
         WHERE s.application_id=$1 AND s.enabled AND a.tool_gateway_url IS NOT NULL AND to_jsonb(s)->>'user_catalog_rules' IS NOT NULL")
        .bind(app.0).fetch_optional(&mut *conn).await?;
    let graph = Graph {
        profiles: &profiles,
        registration: registration.as_ref(),
        steps: &Value::Null,
        policy: None,
        pinned: true,
    };
    team_targets(conn, app, &graph, problems).await?;
    let sessions: Vec<(uuid::Uuid, Value, Option<Value>, Value, bool)> = query_as(
        "SELECT s.id,coalesce(s.agent_body,'null'::jsonb),s.execution_policy,x.manifest,
                m.session_id IS NOT NULL
         FROM session s JOIN execution_snapshot x
         ON (x.application_id,x.id)=(s.application_id,s.snapshot_id)
         LEFT JOIN team_member m ON (m.application_id,m.session_id)=(s.application_id,s.id)
         WHERE s.application_id=$1 AND s.workflow_id IS NULL AND s.deletion_requested_at IS NULL
         AND m.revoked IS NOT TRUE AND x.manifest#>'{targets,0}' IS NOT NULL ORDER BY s.id",
    )
    .bind(app.0)
    .fetch_all(&mut *conn)
    .await?;
    let mut nested = false;
    for (id, agent, policy, x, member) in sessions {
        nested |= member || x.get("stepWorkflows").is_some();
        let graph = Graph {
            steps: &x["stepWorkflows"],
            policy: policy.as_ref(),
            ..graph
        };
        let result = graph
            .agent(None, &agent, true)
            .ok_or_else(|| "unavailable caller".to_owned())
            .and_then(|a| graph.workflows(Some(&a), &x["targets"], true, &[&agent]));
        if let Err(reason) = result {
            problems.push(format!(
                "Session {id} has a disallowed workflow target ({reason})"
            ));
        }
    }
    // A submitted workflow has no caller session. Check the entire plan
    // once from its root so a step never regains intersected permissions.
    let roots: Vec<(uuid::Uuid,Option<Value>,Value,Value)> = query_as(
        "SELECT w.id,w.request->'policy',coalesce(x.manifest->'stepWorkflows','null'::jsonb),
                jsonb_build_array(jsonb_build_object('body',w.request#>'{definition,definition}',
                   'targets',w.targets,'digest',w.definition_identity->>'digest'))
         FROM workflow w JOIN execution_snapshot x ON (x.application_id,x.id)=(w.application_id,w.snapshot_id)
         WHERE w.application_id=$1 AND w.execution_parent_run_id IS NULL AND w.status='running'
           AND (x.manifest ? 'stepWorkflows' OR w.request ? 'gatewayScopeId') ORDER BY w.id")
        .bind(app.0).fetch_all(&mut *conn).await?;
    for (id, policy, steps, plans) in roots {
        nested |= !steps.is_null();
        let graph = Graph {
            steps: &steps,
            policy: policy.as_ref(),
            ..graph
        };
        if let Err(reason) = graph.workflows(None, &plans, true, &[]) {
            problems.push(format!("Workflow {id} has a disallowed target ({reason})"));
        }
    }
    nested |= catalog_targets(conn, app, &graph, problems).await?;
    if nested && !crate::execution::fleet::nested_workflow_fleet_ready(conn).await? {
        problems.push(
            "The worker fleet is not ready for workflow calls from agent steps or team members"
                .into(),
        );
    }
    Ok(())
}

async fn catalog_targets(
    conn: &mut PgConnection,
    app: ApplicationId,
    graph: &Graph<'_>,
    problems: &mut Vec<String>,
) -> Result<bool, StoreError> {
    let mut nested = false;
    let entries:Vec<(String,String,Value)>=query_as(
        "SELECT e.name,e.kind,d.body FROM catalog_entry e JOIN catalog_version v
         ON (v.application_id,v.entry_id,v.version)=(e.application_id,e.id,e.latest_version)
         JOIN catalog_definition d ON (d.application_id,d.kind,d.digest)=(v.application_id,v.kind,v.definition_digest)
         WHERE e.application_id=$1 AND e.archived_at IS NULL ORDER BY e.name")
        .bind(app.0).fetch_all(&mut *conn).await?;
    for (name, kind, body) in entries {
        let result = match catalog::preview(conn, app, &kind, body).await {
            Ok(plan) => {
                nested |= plan.get("stepWorkflows").is_some();
                let graph = Graph {
                    steps: &plan["stepWorkflows"],
                    pinned: false,
                    ..*graph
                };
                if kind == "workflow" {
                    graph.workflows(None, &plan["targets"], true, &[])
                } else {
                    graph
                        .agent(None, &plan["caller"], plan["targets"].get(0).is_some())
                        .ok_or_else(|| "unavailable caller".to_owned())
                        .and_then(|a| {
                            graph.workflows(Some(&a), &plan["targets"], true, &[&plan["caller"]])
                        })
                }
            }
            Err(CatalogError::Refused(_) | CatalogError::Store(StoreError::Policy(_))) => {
                Err("invalid dependency".to_owned())
            }
            Err(CatalogError::Store(e)) => return Err(e),
        };
        if let Err(reason) = result {
            problems.push(format!(
                "Catalog {kind} {name} has an unavailable or disallowed target ({reason})"
            ));
        }
    }
    Ok(nested)
}
