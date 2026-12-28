use crate::{
    StoreError,
    access::policy,
    access::policy::{BoxToolAccess, EffectiveSearchMode, EffectiveWebSearch},
    access::scope::ActorScope,
    gateway::{
        PreparedGrant,
        user_catalog::{self, Registration},
    },
    provider::provider_capacity::credential_lookup,
};
use patina_contracts::{
    SessionId,
    v1::{DefinitionIdentity, RunToolOverrides, UnavailableTool},
};
use patina_runtime::authority::{
    Authority, Choice, Names, Native, Permissions, Restrictions, Right, Search, Subject,
};
use serde_json::Value;
use sqlx::{FromRow, PgConnection, query, query_as};
use uuid::Uuid;

#[derive(Clone, FromRow)]
pub(super) struct Target {
    pub(super) settings: Value,
    policy: Option<Value>,
    pub(super) agent: Option<Value>,
    identity: Option<Value>,
    profile_id: String,
    revision: i32,
    credential_ref: Option<String>,
    credential_id: Option<Uuid>,
    allowed_models: Vec<String>,
    max_native_tools: String,
    max_web_search: String,
    pub(super) supports_tools: bool,
    approvals: bool,
    gateway_owns_writes: bool,
    pub(super) max_model_calls: Option<i32>,
    pub(super) max_output_tokens: i32,
    pub(super) deadline_ms: Option<i32>,
}

fn names(v: &Value) -> Names {
    v.as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect()
}

pub(super) fn gateway_write_right(
    policy: Option<&Value>,
    forwarding: bool,
    gateway_owns_writes: bool,
) -> Option<Right> {
    match policy.and_then(|p| p.get("approvals")) {
        Some(mode)
            if mode == "forward"
                && forwarding
                && policy.is_some_and(|p| p["gatewayApprovalKind"] == "gateway_tool") =>
        {
            Some(Right::ForwardApproval)
        }
        mode if gateway_owns_writes && mode.is_none_or(|m| m == "gateway") => {
            Some(Right::GatewayWrites)
        }
        _ => None,
    }
}

impl Target {
    pub(super) async fn load(
        conn: &mut PgConnection,
        scope: ActorScope<'_>,
        session: SessionId,
    ) -> Result<Option<Self>, StoreError> {
        Self::load_session(conn, scope, session, None, true).await
    }

    pub(super) async fn load_session(
        conn: &mut PgConnection,
        scope: ActorScope<'_>,
        session: SessionId,
        workflow: Option<Uuid>,
        allow_workflow_targets: bool,
    ) -> Result<Option<Self>, StoreError> {
        Ok(query_as(concat!("SELECT p.settings,s.execution_policy AS policy,s.agent_body AS agent,s.agent_identity AS identity,
          p.profile_id,p.revision,p.credential_ref,coalesce(k.provider_key_id,k.subscription_account_id) AS credential_id,
          p.capabilities @> '{\"tools\":true}' AS supports_tools,
          p.allowed_models,a.max_native_tools,a.max_web_search,a.allow_approval_forwarding AS approvals,(a.tool_gateway_url IS NOT NULL AND a.gateway_owns_writes) AS gateway_owns_writes,
          p.max_model_calls,p.max_output_tokens,p.deadline_ms
          FROM application a JOIN session s ON s.application_id=a.id
          JOIN application_profile ap ON (ap.application_id,ap.profile_id)=(a.id,s.profile_id)
          JOIN profile_revision p ON (p.profile_id,p.revision)=(s.profile_id,s.profile_revision)
          LEFT JOIN LATERAL (",credential_lookup!("p.credential_ref"),") k ON true
          WHERE (s.application_id,s.id,s.tenant_id,s.actor_id)=($1,$2,$3,$4)
          AND s.workflow_id IS NOT DISTINCT FROM $5 AND s.deletion_requested_at IS NULL AND p.adapter='patina' AND p.adapter_kind='agent'
          AND (p.credential_ref IS NULL OR k.provider_key_id IS NOT NULL OR (a.allow_subscription AND k.subscription_account_id IS NOT NULL))
          AND ($5 IS NOT NULL OR $6 OR NOT EXISTS(SELECT FROM execution_snapshot x WHERE (x.application_id,x.id)=(s.application_id,s.snapshot_id) AND x.manifest#>'{targets,0}' IS NOT NULL))
          FOR SHARE OF ap,p,s"))
          .bind(scope.application_id.0).bind(session.0).bind(scope.tenant_id).bind(scope.actor_id).bind(workflow).bind(allow_workflow_targets).fetch_optional(conn).await?)
    }

    pub(super) async fn workflow_agent(
        conn: &mut PgConnection,
        app: Uuid,
        agent: &patina_contracts::v1::AgentDefinition,
        identity: &Value,
        policy: Option<&Value>,
        gateway: bool,
    ) -> Result<Option<Self>, StoreError> {
        let target = query_as::<_, Self>(concat!("SELECT p.settings,$4::jsonb AS policy,$5::jsonb AS agent,$6::jsonb AS identity,
          p.profile_id,p.revision,p.credential_ref,coalesce(k.provider_key_id,k.subscription_account_id) AS credential_id,
          p.capabilities @> '{\"tools\":true}' AS supports_tools,
          p.allowed_models,a.max_native_tools,a.max_web_search,a.allow_approval_forwarding AS approvals,(a.tool_gateway_url IS NOT NULL AND a.gateway_owns_writes) AS gateway_owns_writes,
          p.max_model_calls,p.max_output_tokens,p.deadline_ms
          FROM application a JOIN application_profile ap ON ap.application_id=a.id
          JOIN profile_revision p ON p.profile_id=ap.profile_id
          LEFT JOIN LATERAL (",credential_lookup!("p.credential_ref"),") k ON true
          WHERE (a.id,p.profile_id,p.revision)=($1,$2,$3) AND p.adapter='patina' AND p.adapter_kind='agent'
          AND (p.credential_ref IS NULL OR k.provider_key_id IS NOT NULL OR (a.allow_subscription AND k.subscription_account_id IS NOT NULL))
          FOR SHARE OF ap,p"))
          .bind(app).bind(&agent.profile.id.0).bind(i32::try_from(agent.profile.revision.get()).map_err(|_|StoreError::InvalidPolicy)?)
          .bind(policy).bind(sqlx::types::Json(agent)).bind(identity).fetch_optional(conn).await?;
        Ok(target.filter(|t| !gateway || t.supports_tools))
    }

    fn subject(&self) -> Result<Subject, StoreError> {
        let (catalog, digest) = match self
            .identity
            .as_ref()
            .map(|v| serde_json::from_value(v.clone()))
            .transpose()?
        {
            Some(DefinitionIdentity::Catalog {
                id,
                version,
                digest,
            }) => (Some((id.to_string(), version)), digest),
            Some(DefinitionIdentity::Inline { digest }) => (None, digest),
            None => (
                None,
                patina_runtime::workflow::canonical_digest(
                    "patina/profile/v1",
                    &(&self.profile_id, self.revision),
                )?,
            ),
        };
        Ok(Subject::Agent { catalog, digest })
    }

    pub(super) fn available(&self) -> Names {
        self.allowed_models
            .iter()
            .cloned()
            .chain(self.settings["model"].as_str().map(str::to_owned))
            .collect()
    }

    fn permissions(&self, tools: Option<&RunToolOverrides>) -> Permissions {
        let s = &self.settings;
        let p = self.policy.as_ref();
        let agent = self.agent.as_ref().unwrap_or(&Value::Null);
        let enabled = patina_contracts::admin::SandboxMode::from_settings(s)
            != patina_contracts::admin::SandboxMode::Off
            && tools.is_none_or(|t| t.native.is_none())
            && agent["sandboxMode"] != "off"
            && agent["tools"]["native"] != "none";
        let mut rights = names(&s["callTargets"])
            .into_iter()
            .map(Right::Call)
            .collect::<std::collections::BTreeSet<_>>();
        let native = match policy::box_tool_access(enabled, p, &self.max_native_tools) {
            BoxToolAccess::None => Native::None,
            BoxToolAccess::Full => Native::Full,
        };
        if enabled {
            rights.insert(Right::Sandbox);
        }
        if native == Native::Full {
            rights.insert(Right::Workspace);
            if let Some(policy) = p {
                rights.extend(
                    names(&policy["network"]["allow"])
                        .into_iter()
                        .map(Right::Network),
                );
                if policy["network"]["packageSources"] == true {
                    rights.insert(Right::Packages);
                }
            }
        }
        if s["askUser"] == true
            && agent["tools"]["questions"] != false
            && s["resourceLimits"]["humanWaitMs"] != 0
        {
            rights.insert(Right::Ask);
        }
        if s["delegate"] == true && agent["tools"]["delegation"] != false {
            rights.insert(Right::Delegate);
        }
        if s["split"] == true
            && agent["tools"]["children"]
                .as_array()
                .is_some_and(|list| !list.is_empty())
        {
            rights.insert(Right::Split);
        }
        rights.insert(Right::Diagnose);
        rights.extend(gateway_write_right(
            p,
            self.approvals,
            self.gateway_owns_writes,
        ));
        let search_policy =
            |policy| match policy::effective_web_search(s, policy, &self.max_web_search) {
                _ if tools.is_some_and(|t| t.web_search.is_some())
                    || agent["tools"]["webSearch"]["mode"] == "off" =>
                {
                    (Search::Off, None)
                }
                EffectiveWebSearch::Off => (Search::Off, None),
                EffectiveWebSearch::Enabled { mode, domains } => (
                    match mode {
                        EffectiveSearchMode::Cached => Search::Cached,
                        EffectiveSearchMode::Live => Search::Live,
                    },
                    (!domains.is_empty()).then(|| domains.into_iter().collect()),
                ),
            };
        let (search, domains) = search_policy(p);
        let permissions = Permissions {
            native,
            search,
            domains,
            rights,
        };
        if p.is_none() {
            return permissions;
        }
        let (search, domains) = search_policy(None);
        permissions.intersect(&Permissions {
            native,
            search,
            domains,
            rights: permissions.rights.clone(),
        })
    }

    pub(super) fn resolve(
        &self,
        model: Option<&str>,
        tools: Option<&RunToolOverrides>,
    ) -> Result<Authority, StoreError> {
        let definition = self.agent.as_ref().and_then(|a| a["model"].as_str());
        // Session compilation fills omitted models with the profile default.
        // Only an effective override selects a different source for a root.
        let (model, choice) = match model {
            Some(name) if Some(name) == definition => (name, Choice::Definition),
            Some(name) => (name, Choice::Request),
            None => (
                self.settings["model"].as_str().unwrap_or_default(),
                Choice::Profile,
            ),
        };
        Ok(Authority {
            profile: self.profile_id.clone(),
            revision: self.revision,
            subject: self.subject()?,
            model: model.into(),
            choice,
            permissions: self.permissions(tools),
            credential: self.credential_ref.clone(),
            credential_id: self.credential_id.map(|id| id.to_string()),
            tiers: serde_json::from_value::<Option<_>>(self.settings["modelTiers"].clone())?
                .unwrap_or_default(),
            destinations: names(&self.settings["callModels"]),
        })
    }

    // Split is the inherited ceiling. Only the target's own opt-ins can
    // grant planning, after narrowing its destinations and call targets.
    pub(super) async fn grant_planning(
        &self,
        conn: &mut PgConnection,
        app: Uuid,
        authority: &mut Authority,
    ) -> Result<(), StoreError> {
        let Some(agent) = &self.agent else {
            return Ok(());
        };
        if self.settings["planning"] != true
            || agent["tools"]["planning"] != true
            || !authority.permissions.rights.contains(&Right::Split)
            || authority.destinations.is_empty()
        {
            return Ok(());
        }
        if !Self::planning_children(conn, app, authority, &agent["tools"]["children"], None)
            .await?
            .is_empty()
        {
            authority.permissions.rights.insert(Right::AmendOwnPlan);
        }
        Ok(())
    }

    // Granting the right only requires one eligible child. A write checks
    // every referenced alias under the same authority, after receipt replay.
    pub(super) async fn planning_children(
        conn: &mut PgConnection,
        app: Uuid,
        authority: &Authority,
        children: &Value,
        selected: Option<&std::collections::BTreeSet<&str>>,
    ) -> Result<std::collections::BTreeMap<String, Subject>, StoreError> {
        let targets = query_as::<_, (String,sqlx::types::Json<patina_contracts::v1::AgentDefinition>,Value)>(
            "SELECT c.name,d.body,jsonb_build_object('type','catalog','id',v.entry_id,'version',v.version,'digest',v.definition_digest)
             FROM jsonb_to_recordset($2) AS c(name text,id uuid,version int)
             JOIN catalog_version v ON (v.application_id,v.entry_id,v.version)=($1,c.id,c.version)
             JOIN catalog_entry e ON (e.application_id,e.id)=(v.application_id,v.entry_id)
             JOIN catalog_definition d ON (d.application_id,d.kind,d.digest)=(v.application_id,v.kind,v.definition_digest)
             WHERE v.kind='agent' AND e.archived_at IS NULL"
        ).bind(app).bind(children).fetch_all(&mut *conn).await?;
        let mut allowed = std::collections::BTreeMap::new();
        for (name, definition, identity) in targets {
            if selected.is_some_and(|names| !names.contains(name.as_str())) {
                continue;
            }
            let digest = identity["digest"]
                .as_str()
                .ok_or(StoreError::LedgerInvariant)?;
            if !authority
                .permissions
                .rights
                .contains(&Right::Call(digest.into()))
            {
                continue;
            }
            let Some(target) =
                Self::workflow_agent(conn, app, &definition, &identity, None, false).await?
            else {
                continue;
            };
            let candidate = target.resolve(definition.model.as_deref(), None)?;
            let mut required = Permissions::default();
            if target.settings["sandboxMode"] == "always" {
                required.rights.insert(Right::Sandbox);
            }
            if let Ok(child) = authority.child(
                candidate,
                &target.available(),
                &required,
                &Restrictions::default(),
            ) {
                if selected.is_none() && authority.subject.repeats(&child.subject) {
                    continue;
                }
                allowed.insert(name, child.subject);
                if selected.is_none() {
                    break;
                }
            }
        }
        Ok(allowed)
    }

    fn gateway_policies(&self) -> [Option<&Value>; 3] {
        [
            self.settings.pointer("/toolPolicy/gateway"),
            self.agent
                .as_ref()
                .and_then(|a| a.pointer("/tools/gateway")),
            self.policy
                .as_ref()
                .and_then(|p| p.pointer("/tools/gateway")),
        ]
    }

    pub(super) fn requested_gateway_tools(&self) -> Names {
        let [_, agent, session] = self.gateway_policies();
        let session = session
            .filter(|p| p["mode"] == "allowlist")
            .map(|p| &p["tools"]);
        match (agent, session) {
            (Some(agent), Some(session)) => &names(agent) & &names(session),
            (Some(list), None) | (None, Some(list)) => names(list),
            (None, None) => Names::new(),
        }
    }

    fn permits_gateway(&self) -> bool {
        let [profile, agent, session] = self.gateway_policies();
        crate::gateway::permits_gateway(profile, agent, session)
    }

    pub(super) fn allows_gateway(&self, tool: &str, ceiling: &Value) -> bool {
        let [profile, agent, session] = self.gateway_policies();
        crate::gateway::allows_tool(tool, ceiling, profile, agent, session)
    }

    pub(super) async fn gateway(
        &self,
        conn: &mut PgConnection,
        app: Uuid,
        grant: &PreparedGrant,
        p: &mut Permissions,
    ) -> Result<(), StoreError> {
        let tools:Vec<(String,bool,String,Value)>=query_as(
            "SELECT t.original_name,coalesce(t.effect_override,CASE WHEN t.definition->'readOnly'='true' THEN 'read' ELSE 'write' END)='write',
              encode(sha256(convert_to(t.definition::text,'UTF8')),'hex'),s.tool_ceiling
              FROM mcp_server_policy s JOIN mcp_tool_policy t USING(application_id)
              WHERE s.application_id=$1 AND s.registration_generation=$2 AND s.enabled AND t.enabled AND t.present FOR SHARE OF s,t")
              .bind(app).bind(grant.registration).fetch_all(conn).await?;
        for (tool, write, definition, ceiling) in tools {
            if self.allows_gateway(&tool, &ceiling) && (!write || p.gateway_write_right().is_some())
            {
                p.rights.insert(Right::Gateway {
                    registration: grant.registration,
                    tool,
                    write,
                    definition,
                });
            }
        }
        Ok(())
    }
}

pub(crate) enum RootAuthority {
    Resolved(Box<Authority>, Vec<UnavailableTool>),
    Exceeded,
    GatewayDiscoveryRequired,
    CatalogRequired(Box<user_catalog::Pending>),
    CatalogRefused(patina_tools::mcp::user_catalog::Refusal),
}

pub(crate) async fn resolve_root(
    conn: &mut PgConnection,
    scope: ActorScope<'_>,
    run: &crate::run::runs::RunAdmission<'_>,
    gateway: Option<&PreparedGrant>,
    requested: crate::run::runs::RequestedTools<'_>,
) -> Result<RootAuthority, StoreError> {
    let Some(target) = Target::load(conn, scope, run.session_id).await? else {
        return Ok(RootAuthority::Exceeded);
    };
    let mut a = target.resolve(run.model, run.options.tools)?;
    if !target.available().contains(&a.model) {
        return Ok(RootAuthority::Exceeded);
    }
    let app = scope.application_id.0;
    target.grant_planning(conn, app, &mut a).await?;
    let mut unavailable = Vec::new();
    if let Some(grant) = gateway {
        let submitted = requested.gateway.ok_or(StoreError::LedgerInvariant)?;
        if let Some(digest) = submitted.catalog_digest() {
            let pending = match user_catalog::registration(
                conn,
                scope,
                patina_tools::mcp::user_catalog::CatalogScope::Session(run.session_id),
                run.idempotency_key,
                grant.registration,
                digest,
            )
            .await?
            {
                Registration::Refused(reason) => return Ok(RootAuthority::CatalogRefused(reason)),
                Registration::Dynamic(pending) => pending,
            };
            if !target.permits_gateway() {
                return Ok(RootAuthority::Exceeded);
            }
            let Some(listed) = requested.listed else {
                return Ok(RootAuthority::CatalogRequired(pending));
            };
            if let Err(reason) = listed.matches(&pending, submitted) {
                return Ok(RootAuthority::CatalogRefused(reason));
            }
            unavailable = listed.grant(
                &mut a.permissions,
                target.requested_gateway_tools(),
                |name, ceiling| target.allows_gateway(name, ceiling),
            );
        } else {
            if user_catalog::requires_digest(conn, scope.application_id).await? {
                return Ok(RootAuthority::CatalogRefused(
                    patina_tools::mcp::user_catalog::Refusal::MissingDigest,
                ));
            }
            if requested.listed.is_some() {
                return Ok(RootAuthority::Exceeded);
            }
            if target.permits_gateway()
                && crate::gateway::catalog::discovery_required(conn, scope.application_id).await?
            {
                return Ok(RootAuthority::GatewayDiscoveryRequired);
            }
            target.gateway(conn, app, grant, &mut a.permissions).await?;
        }
    } else if requested.listed.is_some() {
        return Ok(RootAuthority::Exceeded);
    }
    for selection in requested.mcp_servers {
        let (policy,writes):(String,bool)=query_as("SELECT execution_server_digest(s,$3,$4),s.allow_writes FROM mcp_server s WHERE application_id=$1 AND id=$2 AND enabled")
            .bind(app).bind(selection.server_id).bind(selection.connection_id).bind(serde_json::to_value(&selection.tools)?).fetch_one(&mut *conn).await?;
        let write = writes
            && selection.connection_id.is_some()
            && a.permissions.rights.contains(&Right::ForwardApproval);
        a.permissions.rights.insert(Right::External {
            server: selection.server_id.to_string(),
            connection: selection.connection_id.map(|v| v.to_string()),
            policy,
            write,
        });
    }
    Ok(RootAuthority::Resolved(Box::new(a), unavailable))
}

pub(crate) async fn bind(
    conn: &mut PgConnection,
    app: Uuid,
    root: Uuid,
    node: Uuid,
    a: &Authority,
) -> Result<(), StoreError> {
    query("INSERT INTO execution_authority(application_id,root_id,node_id,format_version,effective,authority_digest) SELECT $1,$2,$3,ledger_format,$4,$5 FROM execution_root WHERE (application_id,id)=($1,$2)")
    .bind(app).bind(root).bind(node).bind(sqlx::types::Json(a)).bind(a.digest()?.as_slice()).execute(conn).await?;
    Ok(())
}

pub(super) async fn live(
    conn: &mut PgConnection,
    root: super::Root,
    path: &[super::Node],
) -> Result<bool, StoreError> {
    // Revoking a caller's grant must also stop the work it started, so every
    // bound ancestor is rechecked against its own backing row.
    for node in path {
        if !subject_live(conn, root, node, &node.binding).await? {
            return Ok(false);
        }
    }
    Ok(true)
}

async fn subject_live(
    conn: &mut PgConnection,
    root: super::Root,
    node: &super::Node,
    a: &Authority,
) -> Result<bool, StoreError> {
    if let Subject::Member { .. } = a.subject
        && !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT FROM team_turn x
         JOIN team_member m ON (m.application_id,m.session_id)=(x.application_id,x.session_id)
         JOIN team_job j ON (j.application_id,j.id,j.team_id)=(x.application_id,x.root_id,m.team_id)
         WHERE (x.application_id,x.root_id,x.run_id)=($1,$2,$3)
           AND NOT m.revoked AND NOT x.stopped AND NOT j.closed)",
        )
        .bind(root.app)
        .bind(root.id)
        .bind(node.id)
        .fetch_one(&mut *conn)
        .await?
    {
        return Ok(false);
    }
    if let Subject::Workflow { .. } = a.subject {
        return Ok(sqlx::query_scalar("SELECT EXISTS(
            SELECT FROM workflow w
            WHERE (w.application_id,w.execution_root_id,w.execution_node_id)=($1,$2,$3)
              AND w.status='running' AND w.cancel_requested_at IS NULL
              AND (w.execution_parent_run_id IS NULL OR EXISTS(SELECT FROM application_profile g WHERE (g.application_id,g.profile_id)=(w.application_id,$4)))
              AND NOT EXISTS(SELECT FROM execution_snapshot_profile p
                  WHERE (p.application_id,p.snapshot_id)=(w.application_id,w.snapshot_id)
                    AND NOT EXISTS(SELECT FROM application_profile ap
                        WHERE (ap.application_id,ap.profile_id)=(p.application_id,p.profile_id))))")
            .bind(root.app).bind(root.id).bind(node.id).bind(&a.profile).fetch_one(conn).await?);
    }
    if let Subject::Gateway = a.subject {
        return Ok(sqlx::query_scalar("SELECT EXISTS(
            SELECT FROM run r JOIN application app ON app.id=r.application_id
            JOIN session s ON (s.application_id,s.id)=(r.application_id,r.session_id)
            JOIN run_gateway_catalog_pin c ON (c.application_id,c.run_id)=(r.application_id,r.id)
            WHERE (r.application_id,r.execution_root_id,r.id)=($1,$2,$3)
              AND ($4='' OR EXISTS (SELECT FROM application_profile g WHERE (g.application_id,g.profile_id)=(r.application_id,$4)))
              AND s.gateway_target IS NOT NULL AND r.gateway_registration_generation=app.gateway_registration_generation)").bind(root.app).bind(root.id).bind(node.id).bind(&a.profile).fetch_one(conn).await?);
    }
    Ok(sqlx::query_scalar(concat!("SELECT EXISTS(SELECT FROM run r JOIN session s ON (s.application_id,s.id)=(r.application_id,r.session_id)
        JOIN application_profile granted ON (granted.application_id,granted.profile_id)=(s.application_id,s.profile_id)
        JOIN profile_revision p ON (p.profile_id,p.revision)=(s.profile_id,s.profile_revision)
        JOIN application app ON app.id=r.application_id
        LEFT JOIN LATERAL (",credential_lookup!("p.credential_ref"),") k ON true
        WHERE (r.application_id,r.execution_root_id,r.execution_node_id,r.id)=($1,$2,$3,$3)
        AND (s.profile_id,s.profile_revision)=($4,$5)
        AND coalesce(r.model,p.settings->>'model')=$6 AND p.credential_ref IS NOT DISTINCT FROM $7
        AND coalesce(k.provider_key_id,k.subscription_account_id)::text IS NOT DISTINCT FROM $8
        AND (k.subscription_account_id IS NULL OR app.allow_subscription)
        AND ($9='none' OR app.max_native_tools=$9 OR app.max_native_tools='full')
        AND ($10='off' OR app.max_web_search=$10 OR app.max_web_search='live')
        AND (NOT $11 OR app.allow_approval_forwarding)
        AND (NOT $12 OR app.gateway_owns_writes))"))
        .bind(root.app).bind(root.id).bind(node.run_id).bind(&a.profile).bind(a.revision).bind(&a.model).bind(&a.credential).bind(&a.credential_id)
        .bind(match a.permissions.native { Native::None=>"none", Native::Full=>"full" })
        .bind(match a.permissions.search { Search::Off=>"off", Search::Cached=>"cached", Search::Live=>"live" })
        .bind(a.permissions.rights.contains(&Right::ForwardApproval))
        .bind(a.permissions.rights.contains(&Right::GatewayWrites))
        .fetch_one(conn).await?)
}

pub(crate) mod readiness;
