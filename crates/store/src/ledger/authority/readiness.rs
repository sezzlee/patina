use super::{
    Authority, Permissions, PgConnection, Right, StoreError, Target, Value, credential_lookup,
    query_as,
};
use crate::catalog::{self, CatalogError, Leaf};
use patina_contracts::{
    ApplicationId,
    v1::{AgentSelector, GatewayEffect, WorkflowDefinition},
};
use patina_runtime::authority::Restrictions;
use std::collections::BTreeMap;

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

fn can_call(profiles: &Profiles, caller: &Authority, agent: &Value) -> bool {
    let Some(candidate) = resolve(profiles, agent) else {
        return false;
    };
    let profile = &profiles[&(candidate.profile.clone(), candidate.revision)];
    let mut required = Permissions::default();
    if profile.settings["sandboxMode"] == "always" {
        required.rights.insert(Right::Sandbox);
    }
    caller
        .child(
            candidate,
            &profile.available(),
            &required,
            &Restrictions::default(),
        )
        .is_ok()
}

#[derive(sqlx::FromRow)]
struct Tool {
    name: String,
    writes: bool,
    ceiling: Value,
    approvals: bool,
}

fn workflows(
    profiles: &Profiles,
    tools: &[Tool],
    target: Option<&Target>,
    pinned: bool,
    plans: &Value,
) -> bool {
    let resolved = target.and_then(resolved_model);
    let caller = resolved.as_ref();
    if target.is_some() && caller.is_none() {
        return false;
    }
    let Some(plans) = plans.as_array() else {
        return false;
    };
    for plan in plans {
        if let Some(a) = caller
            && (!a.permissions.rights.contains(&Right::Call(
                plan["digest"].as_str().unwrap_or_default().into(),
            )) || !a.destinations.contains(&a.model))
        {
            return false;
        }
        let Ok(mut body) = serde_json::from_value::<WorkflowDefinition>(plan["body"].clone())
        else {
            return false;
        };
        for (_, leaf) in catalog::leaves(&mut body.root, "") {
            if let Leaf::Tool(_, step, _) = leaf {
                let write = step.effect == Some(GatewayEffect::Write);
                let Some(tool) = tools
                    .iter()
                    .find(|t| t.name == step.name && t.writes == write)
                else {
                    return false;
                };
                // Future submissions may supply approval forwarding, but a
                // pinned session can only use its existing execution policy.
                if !crate::gateway::policy_allows(Some(&tool.ceiling), &tool.name)
                    || (write && !tool.approvals)
                    || target.is_some_and(|t| !t.allows_gateway(&tool.name, &tool.ceiling))
                    || (write
                        && pinned
                        && caller.is_some_and(|a| {
                            !a.permissions.rights.contains(&Right::ForwardApproval)
                        }))
                {
                    return false;
                }
            } else if let Leaf::Agent(node, selector, ..) = leaf {
                let AgentSelector::Inline { definition } = selector else {
                    return false;
                };
                let Ok(agent) = serde_json::to_value(definition) else {
                    return false;
                };
                let digest = plan["targets"][node]["agent"]["digest"]
                    .as_str()
                    .unwrap_or_default();
                if caller.map_or_else(
                    || resolve(profiles, &agent).is_none(),
                    |a| {
                        !a.permissions.rights.contains(&Right::Call(digest.into()))
                            || !can_call(profiles, a, &agent)
                    },
                ) {
                    return false;
                }
            }
        }
    }
    true
}

async fn granted_profiles(
    conn: &mut PgConnection,
    app: ApplicationId,
    problems: &mut Vec<String>,
) -> Result<Profiles, StoreError> {
    let mut profiles = Profiles::new();
    let rows=query_as::<_,Target>(concat!("SELECT p.settings,NULL::jsonb AS policy,NULL::jsonb AS agent,NULL::jsonb AS identity,
          p.profile_id,p.revision,p.credential_ref,coalesce(k.provider_key_id,k.subscription_account_id) AS credential_id,
          p.allowed_models,a.max_native_tools,a.max_web_search,a.allow_approval_forwarding AS approvals,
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
            || !serde_json::from_value::<Option<patina_contracts::v1::ResourceLimits>>(
                settings["resourceLimits"].clone(),
            )
            .is_ok_and(|v| v.is_none_or(|l| l.valid()))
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

pub(crate) async fn targets(
    conn: &mut PgConnection,
    app: ApplicationId,
    problems: &mut Vec<String>,
) -> Result<(), StoreError> {
    let profiles = granted_profiles(conn, app, problems).await?;
    let teams:Vec<(String,Value,Option<Value>)>=query_as(
        "SELECT concat(m.team_id,'/',m.name, CASE WHEN t.name IS NOT NULL THEN ' to '||t.name END),coalesce(s.agent_body,'null'::jsonb),
            CASE WHEN t.session_id IS NOT NULL THEN coalesce(d.agent_body,'null'::jsonb) END
         FROM team_member m JOIN session s ON (s.application_id,s.id)=(m.application_id,m.session_id)
         LEFT JOIN team_member t ON (t.application_id,t.team_id)=(m.application_id,m.team_id)
          AND t.session_id<>m.session_id AND NOT t.revoked AND (m.can_assign OR (m.can_send AND m.can_wake))
         LEFT JOIN session d ON (d.application_id,d.id)=(t.application_id,t.session_id)
         WHERE m.application_id=$1 AND NOT m.revoked ORDER BY 1,t.name")
        .bind(app.0).fetch_all(&mut *conn).await?;
    for (name, agent, target) in teams {
        if resolve(&profiles, &agent)
            .is_none_or(|a| target.is_some_and(|t| !can_call(&profiles, &a, &t)))
        {
            problems.push(format!(
                "Team {name} has an unavailable member or disallowed target"
            ));
        }
    }
    let tools: Vec<Tool> = query_as(
        "SELECT t.original_name AS name,coalesce(t.effect_override,CASE WHEN t.definition->'readOnly'='true' THEN 'read' ELSE 'write' END)='write' AS writes,
           s.tool_ceiling AS ceiling,a.allow_approval_forwarding AS approvals
         FROM mcp_tool_policy t JOIN mcp_server_policy s USING(application_id)
         JOIN application a ON a.id=t.application_id AND a.gateway_registration_generation=s.registration_generation
         WHERE t.application_id=$1 AND s.enabled AND t.enabled AND t.present")
        .bind(app.0).fetch_all(&mut *conn).await?;
    let sessions: Vec<(uuid::Uuid, Value, Option<Value>, Value)> = query_as(
        "SELECT s.id,coalesce(s.agent_body,'null'::jsonb),s.execution_policy,x.manifest->'targets' FROM session s JOIN execution_snapshot x
         ON (x.application_id,x.id)=(s.application_id,s.snapshot_id)
         WHERE s.application_id=$1 AND s.workflow_id IS NULL AND s.deletion_requested_at IS NULL
         AND x.manifest#>'{targets,0}' IS NOT NULL ORDER BY s.id",
    )
    .bind(app.0)
    .fetch_all(&mut *conn)
    .await?;
    for (id, agent, policy, plans) in sessions {
        let target = for_agent(&profiles, &agent, policy);
        if target
            .as_ref()
            .is_none_or(|t| !workflows(&profiles, &tools, Some(t), true, &plans))
        {
            problems.push(format!("Session {id} has a disallowed workflow target"));
        }
    }
    let entries:Vec<(String,String,Value)>=query_as(
        "SELECT e.name,e.kind,d.body FROM catalog_entry e JOIN catalog_version v
         ON (v.application_id,v.entry_id,v.version)=(e.application_id,e.id,e.latest_version)
         JOIN catalog_definition d ON (d.application_id,d.kind,d.digest)=(v.application_id,v.kind,v.definition_digest)
         WHERE e.application_id=$1 AND e.archived_at IS NULL ORDER BY e.name")
        .bind(app.0).fetch_all(&mut *conn).await?;
    for (name, kind, body) in entries {
        let valid = match catalog::preview(conn, app, &kind, body).await {
            Ok(plan) => {
                let caller = for_agent(&profiles, &plan["caller"], None);
                (kind == "workflow" || caller.is_some())
                    && workflows(&profiles, &tools, caller.as_ref(), false, &plan["targets"])
            }
            Err(CatalogError::Refused(_) | CatalogError::Store(StoreError::Policy(_))) => false,
            Err(CatalogError::Store(e)) => return Err(e),
        };
        if !valid {
            problems.push(format!(
                "Catalog {kind} {name} has an unavailable or disallowed target"
            ));
        }
    }
    Ok(())
}
