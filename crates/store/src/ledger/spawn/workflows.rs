use super::{Attempt, Dimension, Item, NodeLimits, Outcome, ResultOf, StoreError, Tx};
use crate::{
    coordination::workflows,
    definitions::catalog::{Leaf, leaves},
    gateway,
    ledger::capacity::Demand,
    run::fence::RunFence,
    run::runs::{RunAdmission, RunOptions},
};
use patina_contracts::{
    SessionId, WorkflowId,
    v1::{
        AgentSelector, DefinitionIdentity, WorkflowDefinition, WorkflowEventBody, WorkflowLimits,
        storable_value, validate_workflow_input,
    },
};
use patina_runtime::authority::{Choice, Permissions, Right, Subject};
use patina_runtime::workflow::{invocation_bound, output_validator};
use serde_json::{Value, json};
use sqlx::{query, query_as, query_scalar, types::Json};
use uuid::Uuid;

impl Item<'_> {
    fn workflow_authority(
        &self,
        identity: &DefinitionIdentity,
        digest: &str,
    ) -> Outcome<patina_runtime::authority::Authority> {
        let catalog = match identity {
            DefinitionIdentity::Catalog { id, version, .. } => Some((id.to_string(), *version)),
            DefinitionIdentity::Inline { .. } => None,
        };
        let owner = self.batch.guard.authority();
        let mut candidate = owner.clone();
        candidate.subject = Subject::Workflow {
            catalog,
            digest: digest.to_owned(),
        };
        candidate.choice = Choice::Parent;
        if self.repeats(&candidate.subject) {
            return Outcome::CallCycle;
        }
        if !owner
            .permissions
            .rights
            .contains(&Right::Call(digest.into()))
        {
            return Outcome::AuthorityExceeded;
        }
        let Ok(child) = owner.child(
            candidate,
            &owner.destinations,
            &Permissions::default(),
            self.request.restrictions,
        ) else {
            return Outcome::AuthorityExceeded;
        };
        Outcome::Applied(child)
    }

    // Reject cycles and missing grants before checkpointing the parent.
    // Each attempt checks the live grants again when it actually starts.
    async fn check_steps(
        &self,
        tx: &mut Tx<'_>,
        child: &patina_runtime::authority::Authority,
        body: &mut WorkflowDefinition,
        targets: &Value,
        policy: Option<&Value>,
        offer: Option<&gateway::user_catalog::WorkflowOffer>,
    ) -> ResultOf<Value> {
        let mut agents = json!({});
        for (_, leaf) in leaves(&mut body.root, "") {
            match leaf {
                Leaf::Agent(node, AgentSelector::Inline { definition }, _, _, gateway) => {
                    let Some(target) = super::authority::Target::workflow_agent(
                        tx,
                        self.batch.scope.application_id.0,
                        definition,
                        &targets[node]["agent"],
                        policy,
                        gateway,
                    )
                    .await?
                    else {
                        return Ok(Outcome::AuthorityExceeded);
                    };
                    let mut candidate = target.resolve(definition.model.as_deref(), None)?;
                    if gateway {
                        let Some(offer) = offer else {
                            return Ok(Outcome::AuthorityExceeded);
                        };
                        agents[node] = serde_json::to_value(crate::ledger::workflow::bind_agent(
                            offer,
                            &target,
                            &mut candidate.permissions,
                            Some(&child.permissions),
                        ))?;
                    }
                    if self.repeats(&candidate.subject) {
                        return Ok(Outcome::CallCycle);
                    }
                    let Subject::Agent { digest, .. } = &candidate.subject else {
                        return Err(StoreError::LedgerInvariant);
                    };
                    let mut required = Permissions::default();
                    if target.settings["sandboxMode"] == "always" {
                        required.rights.insert(Right::Sandbox);
                    }
                    if !child
                        .permissions
                        .rights
                        .contains(&Right::Call(digest.clone()))
                        || child
                            .child(
                                candidate,
                                &target.available(),
                                &required,
                                &super::Restrictions::default(),
                            )
                            .is_err()
                    {
                        return Ok(Outcome::AuthorityExceeded);
                    }
                }
                Leaf::Tool(node, tool, _) => {
                    let Some(offer) = offer else {
                        return Ok(Outcome::AuthorityExceeded);
                    };
                    if targets[node]["generation"] != offer.registration
                        || !matches!(
                            crate::ledger::workflow::direct_right(
                                offer,
                                tool,
                                Some(&child.permissions)
                            ),
                            Ok(Some(_))
                        )
                    {
                        return Ok(Outcome::AuthorityExceeded);
                    }
                }
                Leaf::Agent(..) => return Ok(Outcome::AuthorityExceeded),
            }
        }
        Ok(Outcome::Applied(agents))
    }

    async fn plan_limits(
        &self,
        tx: &mut Tx<'_>,
        body: &WorkflowDefinition,
    ) -> ResultOf<WorkflowLimits> {
        let input = self.request.input;
        if validate_workflow_input(input).is_err()
            || !storable_value(input)
            || !output_validator(&body.input_schema).is_ok_and(|v| v.is_valid(input))
        {
            return Ok(Outcome::InvalidLimits);
        }
        let mut limits = workflows::calls::call_limits(body, self.request.limits.invocations);
        let Ok(bound) = invocation_bound(body, &limits) else {
            return Ok(Outcome::AllocationExceeded(Dimension::Invocations));
        };
        if bound == 0 {
            // The evaluator column is positive even for a value-only plan.
            limits.max_invocations = limits.max_invocations.max(1);
            return Ok(Outcome::Applied(limits));
        }
        let guard = &self.batch.guard;
        let node = guard.node();
        let caps = &self.request.limits;
        let Some(depth) = node.depth.checked_add(2) else {
            return Ok(Outcome::Overflow);
        };
        if depth
            > caps
                .depth
                .unwrap_or(node.depth_ceiling)
                .min(node.depth_ceiling)
        {
            return Ok(Outcome::DepthExceeded);
        }
        for (dimension, cap) in [
            (Dimension::Children, caps.children),
            (Dimension::Descendants, caps.descendants),
            (Dimension::InvocationAttempts, caps.invocation_attempts),
        ] {
            if cap.is_some_and(|n| (n as usize) < bound) {
                return Ok(Outcome::AllocationExceeded(dimension));
            }
        }
        let Ok(bound) = i64::try_from(bound) else {
            return Ok(Outcome::Overflow);
        };
        let totals = super::Amounts::from([
            (Dimension::Children, bound),
            (Dimension::Descendants, bound),
            (Dimension::Invocations, bound),
            (Dimension::InvocationAttempts, bound),
        ]);
        let exhausted = guard
            .check_counters(tx, &totals, Demand::WorkflowExpansion)
            .await?;
        Ok(match exhausted {
            Some(dimension) => Outcome::AllocationExceeded(dimension),
            None => Outcome::Applied(limits),
        })
    }

    async fn check_gateway(
        &self,
        tx: &mut Tx<'_>,
        run: RunFence,
        child: &patina_runtime::authority::Authority,
        body: &mut WorkflowDefinition,
        targets: &Value,
        policy: Option<&Value>,
    ) -> ResultOf<(Option<gateway::PreparedGrant>, Value)> {
        let (grant, offer) = if body.root.uses_gateway() {
            let Some(grant) = gateway::parent_grant(tx, run).await? else {
                return Ok(Outcome::AuthorityExceeded);
            };
            let Some(offer) = gateway::user_catalog::WorkflowOffer::inherited(tx, run).await?
            else {
                return Ok(Outcome::AuthorityExceeded);
            };
            (Some(grant), Some(offer))
        } else {
            (None, None)
        };
        let check = self
            .check_steps(tx, child, body, targets, policy, offer.as_ref())
            .await?;
        let Outcome::Applied(agents) = check else {
            return check.refusal();
        };
        if grant.is_some() {
            let marked = crate::ledger::mark_workflow_user_catalog_root(
                tx,
                self.batch.scope,
                self.batch.guard.root.id,
            )
            .await?;
            if !matches!(marked, Outcome::Applied(())) {
                return marked.refusal();
            }
        }
        Ok(Outcome::Applied((grant, agents)))
    }

    pub(super) async fn workflow(
        &self,
        tx: &mut Tx<'_>,
        run: RunFence,
        snapshot: Uuid,
        index: i32,
        digest: &str,
    ) -> ResultOf<Uuid> {
        let scope = self.batch.scope;
        let app = scope.application_id;
        let Some(workflows::pins::Pin {
            target: pin,
            snapshot_digest,
            policy,
            ..
        }) = workflows::pins::resolve(tx, run, snapshot, index, digest).await?
        else {
            return Ok(Outcome::NotFound);
        };
        let identity: DefinitionIdentity = serde_json::from_value(pin["identity"].clone())?;
        let auth = self.workflow_authority(&identity, digest);
        let Outcome::Applied(child) = auth else {
            return auth.refusal();
        };
        let mut body: WorkflowDefinition = serde_json::from_value(pin["body"].clone())?;
        let check = self.plan_limits(tx, &body).await?;
        let Outcome::Applied(limits) = check else {
            return check.refusal();
        };
        let parallel =
            i32::try_from(limits.max_parallel).map_err(|_| StoreError::LedgerInvariant)?;
        let checked = self
            .check_gateway(tx, run, &child, &mut body, &pin["targets"], policy.as_ref())
            .await?;
        let Outcome::Applied((grant, agents)) = checked else {
            return checked.refusal();
        };
        let outcome = self
            .insert(
                tx,
                &child,
                &NodeLimits {
                    parallel: Some(parallel),
                    invocations: Some(
                        u32::try_from(limits.max_invocations)
                            .map_err(|_| StoreError::LedgerInvariant)?,
                    ),
                    ..NodeLimits::default()
                },
                None,
            )
            .await?;
        let Outcome::Applied(id) = outcome else {
            return Ok(outcome);
        };
        let key = format!("workflow-call:{}:{}", run.run_id.0, self.request.key);
        let mut request = json!({"definition":{"type":"inline","definition":pin["body"]},"limits":limits,"input":self.request.input});
        if let Some(p) = policy {
            request["policy"] = p;
        }
        let inserted=query("INSERT INTO workflow(application_id,id,tenant_id,actor_id,accepted_key,digest,request,max_invocations,
            max_parallel,max_attempts,deadline_at,due_at,rust_owned,snapshot_id,definition_identity,targets,execution_digest,
            execution_parent_run_id,execution_node_id,user_catalog_digest,user_catalog_agent_rights)
            SELECT $1,$2,$3,$4,$5,$6,$7||jsonb_build_object('deadlineAt',to_char(wall_deadline_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"'),'limits',($7::jsonb->'limits')||jsonb_build_object('maxParallel',parallel_ceiling)),$8,parallel_ceiling,1,
                date_trunc('milliseconds',wall_deadline_at),clock_timestamp(),true,$9,$10,$11,sha256('patina/workflow-execution/v1'::bytea || uuid_send($9) || $6),parent_id,id,$13,$14
            FROM execution_node WHERE (application_id,root_id,id)=($1,$12,$2)
            ON CONFLICT (application_id,tenant_id,actor_id,accepted_key) DO NOTHING")
            .bind(app.0).bind(id).bind(scope.tenant_id).bind(scope.actor_id).bind(key).bind(self.digest)
            .bind(request).bind(i32::try_from(limits.max_invocations).map_err(|_|StoreError::LedgerInvariant)?)
            .bind(snapshot).bind(Json(&identity)).bind(&pin["targets"]).bind(self.batch.guard.root.id)
            .bind(grant.as_ref().and_then(|g|g.catalog_digest.as_deref())).bind(grant.as_ref().map(|_|agents)).execute(&mut **tx).await?;
        if inserted.rows_affected() == 0 {
            return Ok(Outcome::Conflict);
        }
        if let Some(grant) = grant {
            let (token, hash) = grant.seal_workflow(app, WorkflowId(id))?;
            query("UPDATE workflow SET gateway_fenced_token=$3,gateway_token_digest=$4,gateway_product_fence=$5,
                   gateway_grant_generation=$6,gateway_registration_generation=$7 WHERE (application_id,id)=($1,$2)")
                .bind(app.0).bind(id).bind(token).bind(&hash[..]).bind(grant.product_fence).bind(grant.generation)
                .bind(grant.registration).execute(&mut **tx).await?;
        }
        workflows::append_events(
            tx,
            app,
            WorkflowId(id),
            &[WorkflowEventBody::Started {
                definition: Some(identity),
                snapshot_digest: Some(snapshot_digest),
            }],
            chrono::Utc::now(),
        )
        .await?;
        Ok(Outcome::Applied(id))
    }

    pub(super) async fn attempt(
        &self,
        tx: &mut Tx<'_>,
        workflow: WorkflowId,
        path: &str,
        number: i32,
    ) -> ResultOf<Uuid> {
        let scope = self.batch.scope;
        let app = scope.application_id;
        if number < 1 {
            return Ok(Outcome::InvalidLimits);
        }
        let Some((ordinal,max,logical,valid,gateway,credential,settings,allowed))=query_as::<_,(i32,i32,Option<Uuid>,bool,bool,Option<String>,Value,Vec<String>)>(
            "SELECT i.ordinal,least(w.max_attempts,(i.request#>>'{retry,maxAttempts}')::int),i.logical_work_id,
                i.status='pending' AND i.attempts=$4::int-1 AND i.request=$5 AND (i.retry_at IS NULL OR i.retry_at<=clock_timestamp())
                AND (i.attempts=0 OR NOT workflow_step_has_write(i.application_id,w.execution_root_id,i.workflow_id,i.ordinal,i.attempts)),
                i.target_identity->>'kind'='tool', pr.credential_ref, coalesce(pr.settings,'{}'), coalesce(pr.allowed_models,'{}')
             FROM workflow_invocation i JOIN workflow w ON (w.application_id,w.id,w.snapshot_id)=(i.application_id,i.workflow_id,i.snapshot_id)
             LEFT JOIN profile_revision pr ON (pr.profile_id,pr.revision)=(i.profile_id,i.profile_revision)
             WHERE (i.application_id,i.workflow_id,i.path)=($1,$2,$3) AND i.target_identity=w.targets->i.node_id
               AND i.target_identity->>'kind'=i.request#>>'{target,kind}'
               AND i.request->>'path'=i.path AND i.request->>'nodeId'=i.node_id
               AND (i.target_identity->>'kind'='tool' OR
                    (i.target_identity->'profile'=i.request#>'{target,definition,profile}'
                     AND i.profile_id=i.target_identity#>>'{profile,id}'
                     AND i.profile_revision=(i.target_identity#>>'{profile,revision}')::int))
             FOR UPDATE OF i")
            .bind(app.0).bind(workflow.0).bind(path).bind(number).bind(self.request.input)
            .fetch_optional(&mut **tx).await? else {return Ok(Outcome::NotFound)};
        if number > 1
            && let Some(logical) = logical
        {
            use crate::ledger::workflow::Subtree;
            match self.batch.guard.attempts(tx, logical, false).await? {
                Subtree::Live => return Ok(Outcome::Busy),
                Subtree::Uncertain => return Ok(Outcome::Conflict),
                Subtree::Quiet => {}
            }
        }
        if !valid || (number == 1) != logical.is_none() {
            return Ok(Outcome::Conflict);
        }
        if number > max {
            return Ok(Outcome::AllocationExceeded(
                super::Dimension::InvocationAttempts,
            ));
        }
        if capacity_full(tx, app, scope.tenant_id, workflow).await? {
            return Ok(Outcome::Busy);
        }
        let attempt = Attempt {
            logical: logical.unwrap_or_else(Uuid::now_v7),
            number,
            max,
            ordinal,
        };
        let models =
            crate::access::models::snapshot(tx, credential.as_deref(), &settings, &allowed).await?;
        let session=SessionId(query_scalar(
            "INSERT INTO session(application_id,tenant_id,actor_id,workflow_id,profile_id,profile_revision,execution_policy,
                snapshot_id,agent_identity,agent_body,gateway_target,model_capabilities)
             SELECT w.application_id,w.tenant_id,w.actor_id,w.id,i.profile_id,i.profile_revision,w.request->'policy',
                i.snapshot_id,i.target_identity->'agent',i.request#>'{target,definition}',
                CASE WHEN i.target_identity->>'kind'='tool' THEN i.request->'target' END, $4
             FROM workflow_invocation i JOIN workflow w ON (w.application_id,w.id)=(i.application_id,i.workflow_id)
             WHERE (i.application_id,i.workflow_id,i.ordinal)=($1,$2,$3) RETURNING id")
            .bind(app.0).bind(workflow.0).bind(ordinal).bind(models).fetch_one(&mut **tx).await?);
        let outcome = if gateway {
            self.gateway(tx, workflow, session, &attempt).await?
        } else {
            self.agent_run(tx, session, None, Some(&attempt)).await?
        };
        if let Outcome::Applied(id) = outcome {
            query("WITH step AS (
                    UPDATE run SET workflow_step_ordinal=$3, workflow_step_attempt=$4 WHERE (application_id,workflow_id,id)=($1,$2,$5)
                ) UPDATE workflow_invocation SET status='running',attempts=$4,run_id=$5,retry_at=NULL,logical_work_id=$6
                  WHERE (application_id,workflow_id,ordinal)=($1,$2,$3)")
                .bind(app.0).bind(workflow.0).bind(ordinal).bind(number).bind(id).bind(attempt.logical)
                .execute(&mut **tx).await?;
        }
        Ok(outcome)
    }

    async fn gateway(
        &self,
        tx: &mut Tx<'_>,
        workflow: WorkflowId,
        session: SessionId,
        attempt: &Attempt,
    ) -> ResultOf<Uuid> {
        let app = self.batch.scope.application_id;
        let Some(grant) = gateway::workflow_grant(tx, app, workflow).await? else {
            return Ok(Outcome::GatewayUnavailable);
        };
        let Some((text, digest)) = query_as::<_,(String,String)>(
            "SELECT c.catalog,c.digest FROM workflow_gateway_catalog_pin c JOIN workflow_invocation i
             ON (i.application_id,i.workflow_id)=(c.application_id,c.workflow_id)
             WHERE (c.application_id,c.workflow_id,i.ordinal)=($1,$2,$3)
               AND c.registration_generation=(i.target_identity->>'generation')::bigint
               AND i.request#>>'{target,contract,name}'=i.target_identity->>'name'
               AND i.request#>>'{target,contract,sourceId}'=i.target_identity->>'sourceId'
               AND i.request#>>'{target,contract,effect}'=i.target_identity->>'effect'
               AND i.request#>>'{target,contract,schemaDigest}'=i.target_identity->>'schemaDigest'")
            .bind(app.0).bind(workflow.0).bind(attempt.ordinal).fetch_optional(&mut **tx).await? else {return Ok(Outcome::GatewayUnavailable)};
        let Ok(tools) = patina_tools::mcp::user_catalog::CatalogTools::decode(&text, &digest)
        else {
            return Ok(Outcome::GatewayUnavailable);
        };
        let contract: patina_contracts::v1::GatewayTarget =
            serde_json::from_value(self.request.input["target"]["contract"].clone())?;
        let Some(tool) = tools.find(&contract.source_id, &contract.name) else {
            return Ok(Outcome::GatewayUnavailable);
        };
        if contract.effect != tool.effect || contract.input_schema != tool.input_schema {
            return Ok(Outcome::GatewayUnavailable);
        }
        let definition = patina_contracts::v1::gateway_catalog_digest(std::slice::from_ref(tool))?;
        let write = tool.effect == patina_contracts::v1::GatewayEffect::Write;
        let owner = self.batch.guard.authority();
        let mut candidate = owner.clone();
        candidate.subject = Subject::Gateway;
        candidate.choice = Choice::Parent;
        let mut required = Permissions::default();
        required.rights.insert(Right::UserGateway {
            registration: grant.registration,
            write,
            definition,
        });
        if write {
            let Some(right) = owner.permissions.gateway_write_right() else {
                return Ok(Outcome::AuthorityExceeded);
            };
            required.rights.insert(right);
        }
        candidate.permissions = required.clone();
        candidate.destinations.clear();
        let Ok(child) = owner.child(
            candidate,
            &owner.destinations,
            &required,
            self.request.restrictions,
        ) else {
            return Ok(Outcome::AuthorityExceeded);
        };
        let request = self.request.input;
        let arguments: Value = serde_json::from_str(
            request["input"]
                .as_str()
                .ok_or(StoreError::LedgerInvariant)?,
        )?;
        let admission = RunAdmission {
            application_id: app,
            session_id: session,
            idempotency_key: self.request.key,
            request_digest: self.digest,
            include_receipt: false,
            input: &json!({"kind":"gateway","target":request["target"],"arguments":arguments,
                "timeoutMs":request["limits"]["deadlineMs"]}),
            instructions: None,
            output_schema: request.get("outputSchema"),
            deadline_ms: None,
            max_output_tokens: 1,
            model: None,
            weight: 1,
            unsupported_limit: None,
            options: RunOptions::default(),
        };
        self.queue(
            tx,
            &admission,
            &child,
            &NodeLimits::default(),
            Some(attempt),
            Some((&grant, &[])),
        )
        .await
    }
}

async fn capacity_full(
    connection: &mut sqlx::PgConnection,
    app: patina_contracts::ApplicationId,
    tenant: &str,
    workflow: WorkflowId,
) -> Result<bool, sqlx::Error> {
    query_scalar(
        "SELECT active.total >= a.max_active_workflow_runs
             OR (SELECT count(*) FROM run WHERE application_id=$1 AND workflow_id=$3
                 AND status IN ('queued','running','waiting_mcp_task'))
                >= (SELECT max_parallel FROM workflow WHERE application_id=$1 AND id=$3)
             OR (a.max_active_runs_per_tenant IS NOT NULL AND active.tenant >= a.max_active_runs_per_tenant)
         FROM application a CROSS JOIN LATERAL (
             SELECT count(*) AS total, count(*) FILTER (WHERE w.tenant_id = $2) AS tenant
             FROM run r JOIN workflow w ON (w.application_id, w.id) = (r.application_id, r.workflow_id)
             WHERE r.application_id = a.id AND w.rust_owned
               AND r.status IN ('queued', 'running')
         ) active WHERE a.id = $1",
    )
    .bind(app.0)
    .bind(tenant)
    .bind(workflow.0)
    .fetch_one(connection)
    .await
}
