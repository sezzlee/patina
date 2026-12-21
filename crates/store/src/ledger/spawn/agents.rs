use super::{
    Attempt, Batch, Item, NodeLimits, Outcome, ResultOf, Spawn, StoreError, Tx, Work,
    authority::Target,
};
use crate::{
    catalog::{CatalogError, Refusal},
    gateway::PreparedGrant,
    ledger::{Dimension, Limits},
    runs::{RunAdmission, RunOptions},
    sessions::CreateSessionOutcome,
};
use patina_contracts::{
    SessionId, WorkflowId,
    v1::{AgentDefinition, AgentSelector, RunNativeTools, RunToolOverrides},
};
use patina_runtime::authority::{Authority, Choice, Permissions, Right, Subject};
use serde_json::{Value, json};
use sqlx::{query, query_as, query_scalar};
use uuid::Uuid;

// A pre-upgrade pin is valid only for an exact digest. Never add a new
// grant to a step that was admitted without it.
fn match_pin(
    binding: &Authority,
    name: &str,
    candidate: &mut Authority,
) -> Result<bool, StoreError> {
    if candidate.permissions.rights.contains(&Right::GatewayWrites)
        && !binding.permissions.rights.contains(&Right::GatewayWrites)
    {
        return Ok(false);
    }
    let Some(expected) = binding.permissions.rights.iter().find_map(|r| match r {
        Right::WorkflowAgent { node, digest, .. } if node == name => Some(digest),
        _ => None,
    }) else {
        return Ok(false);
    };
    // Each historical pin may have granted reporting independently of
    // delegation and planning. Keep exactly the grants whose digest matches.
    for removed in [None, Some(Right::AmendOwnPlan), Some(Right::Delegate)] {
        if let Some(right) = removed
            && !candidate.permissions.rights.remove(&right)
        {
            continue;
        }
        if &candidate.digest()? == expected {
            return Ok(true);
        }
        if candidate.permissions.rights.remove(&Right::Diagnose) {
            if &candidate.digest()? == expected {
                return Ok(true);
            }
            candidate.permissions.rights.insert(Right::Diagnose);
        }
    }
    Ok(false)
}

impl Batch<'_> {
    // Per-item locking would take the job before the second recipient.
    pub(super) async fn lock_team(
        &self,
        tx: &mut Tx<'_>,
        requests: &[Spawn<'_>],
    ) -> Result<(), StoreError> {
        let targets: Vec<_> = requests
            .iter()
            .filter_map(|r| match r.work {
                Work::TeamAssignment(s) | Work::TeamWake(s) => Some(s.0),
                _ => None,
            })
            .collect();
        if targets.is_empty() {
            return Ok(());
        }
        let root = self.guard.root;
        let sender = self.guard.node().id;
        query(
            "SELECT FROM team_turn WHERE (application_id,root_id)=($1,$2) AND run_id IN ($2,$3)
             ORDER BY (run_id<>$2),run_id FOR SHARE",
        )
        .bind(root.app)
        .bind(root.id)
        .bind(sender)
        .execute(&mut **tx)
        .await?;
        query(
            "SELECT FROM team_member m JOIN team_job j USING (application_id,team_id)
             JOIN team_turn x ON (x.application_id,x.root_id)=(j.application_id,j.id)
             WHERE (j.application_id,j.execution_root_id,x.run_id)=($1,$2,$3)
               AND (m.session_id=x.session_id OR m.session_id=ANY($4))
             ORDER BY m.session_id FOR SHARE OF m",
        )
        .bind(root.app)
        .bind(root.id)
        .bind(sender)
        .bind(&targets)
        .execute(&mut **tx)
        .await?;
        query(
            "SELECT FROM team_job WHERE (application_id,execution_root_id,id)=($1,$2,$2) FOR SHARE",
        )
        .bind(root.app)
        .bind(root.id)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }
}

impl Item<'_> {
    pub(super) async fn agent(&self, tx: &mut Tx<'_>, selector: &AgentSelector) -> ResultOf<Uuid> {
        let scope = self.batch.scope;
        let session = match crate::sessions::pin_session(
            tx,
            scope,
            selector,
            None,
            crate::catalog::AgentRole::QueuedChild,
        )
        .await
        {
            Ok(CreateSessionOutcome::Created(s)) => s,
            Err(CatalogError::Store(e)) => return Err(e),
            Err(CatalogError::Refused(Refusal::NotFound | Refusal::Archived))
            | Ok(
                CreateSessionOutcome::ProfileNotAllowed
                | CreateSessionOutcome::ProfileRevisionNotFound,
            ) => return Ok(Outcome::NotFound),
            _ => return Ok(Outcome::AuthorityExceeded),
        };
        self.agent_run(tx, session.id, None, None).await
    }

    pub(super) async fn member(&self, tx: &mut Tx<'_>, session: SessionId) -> ResultOf<Uuid> {
        let guard = &self.batch.guard;
        let root = guard.root;
        let assignment = matches!(self.request.work, Work::TeamAssignment(_));
        let Some((team,permitted,live,assign,send,wake))=query_as::<_,(Uuid,bool,bool,bool,bool,bool)>(
            "SELECT j.team_id,CASE WHEN $5 THEN sender.can_assign AND x.run_id=j.id
                ELSE sender.can_send AND sender.can_wake END,
                NOT j.closed AND j.turns_left>0 AND NOT x.stopped AND NOT lead.stopped
                  AND workflow_deadline(j.deadline_at,j.paused_budget)>clock_timestamp(),
                m.can_assign,m.can_send,m.can_wake
             FROM team_job j JOIN team_turn x ON (x.application_id,x.root_id)=(j.application_id,j.id)
             JOIN team_turn lead ON (lead.application_id,lead.run_id)=(j.application_id,j.id)
             JOIN team_member sender ON (sender.application_id,sender.team_id,sender.session_id)=(j.application_id,j.team_id,x.session_id)
             JOIN team_member m ON (m.application_id,m.team_id)=(j.application_id,j.team_id)
             WHERE (j.application_id,j.execution_root_id,x.run_id,m.session_id)=($1,$2,$3,$4)
               AND NOT m.revoked AND NOT sender.revoked")
            .bind(root.app).bind(root.id).bind(guard.node().id).bind(session.0).bind(assignment)
            .fetch_optional(&mut **tx).await? else {return Ok(Outcome::NotFound)};
        if !live {
            return Ok(Outcome::Stopped);
        }
        // Team limits can be tighter than the application defaults. The
        // current batch has already charged the root counters in this savepoint.
        let dimension = if assignment {
            Dimension::Tasks
        } else {
            Dimension::Messages
        };
        if query_scalar::<_, bool>(
            "SELECT c.consumed > (t.limits->>($4::text))::bigint
             FROM team t JOIN execution_counter c ON c.application_id=t.application_id
             WHERE (t.application_id,t.id,c.root_id,c.node_id,c.dimension)=($1,$2,$3,$3,$5::text)",
        )
        .bind(root.app)
        .bind(team)
        .bind(root.id)
        .bind(if assignment {
            "maxTasks"
        } else {
            "maxMessages"
        })
        .bind(dimension)
        .fetch_one(&mut **tx)
        .await?
        {
            return Ok(Outcome::AllocationExceeded(dimension));
        }
        // Pending assignments also count while their lead has released its
        // slot to join them. Earlier items in this savepoint are visible here.
        if assignment && query_scalar::<_,bool>(
            "SELECT count(*) >= (SELECT max_parallel FROM execution_root WHERE (application_id,id)=($1,$2))
             FROM team_turn WHERE (application_id,root_id)=($1,$2) AND task_key IS NOT NULL AND outcome IS NULL")
            .bind(root.app).bind(root.id).fetch_one(&mut **tx).await? {
            return Ok(Outcome::Busy);
        }
        let action = if assignment { "assign" } else { "wake" };
        if !permitted
            || (!assignment
                && !self
                    .binding()?
                    .permissions
                    .rights
                    .contains(&Right::Coordinate("send".into())))
            || !self
                .binding()?
                .permissions
                .rights
                .contains(&Right::Coordinate(action.into()))
        {
            return Ok(Outcome::AuthorityExceeded);
        }
        let rights = [("assign", assign), ("send", send), ("wake", wake)]
            .into_iter()
            .filter(|(_, allowed)| *allowed)
            .map(|(name, _)| Right::Coordinate(name.into()))
            .collect();
        let result = self
            .agent_run(tx, session, Some((team, rights)), None)
            .await?;
        if let Outcome::Applied(id) = result {
            query("INSERT INTO team_turn(application_id,root_id,run_id,session_id,sender_run_id,task_key,digest)
                  VALUES($1,$2,$3,$4,$5,$6,$7)")
                .bind(root.app).bind(root.id).bind(id).bind(session.0).bind(guard.node().id)
                .bind(assignment.then_some(self.request.key)).bind(self.digest).execute(&mut **tx).await?;
            crate::teams::transfer(tx, root.app, session.0, id).await?;
        }
        Ok(result)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "Resolve the pinned profile and carry its narrowed limits into both the ledger node and the queued run"
    )]
    pub(super) async fn agent_run(
        &self,
        tx: &mut Tx<'_>,
        session: SessionId,
        member: Option<(Uuid, Vec<Right>)>,
        attempt: Option<&Attempt>,
    ) -> ResultOf<Uuid> {
        let scope = self.batch.scope;
        let guard = &self.batch.guard;
        let node = guard.node();
        let r = self.request;
        let workflow = attempt.map(|_| node.id);
        let member_targets = member.is_some() && self.batch.reservation.nested_workflow;
        let Some(target) =
            Target::load_session(tx, scope, session, workflow, member_targets).await?
        else {
            return Ok(Outcome::AuthorityExceeded);
        };
        let agent: AgentDefinition =
            serde_json::from_value(target.agent.clone().ok_or(StoreError::LedgerInvariant)?)?;
        let mut candidate = target.resolve(agent.model.as_deref(), None)?;
        let old = self.batch.reservation.ledger_format == 1;
        if old
            && candidate
                .permissions
                .rights
                .iter()
                .any(|right| matches!(right, Right::Delegate | Right::Split))
        {
            return Ok(Outcome::AuthorityExceeded);
        }
        if let Some((team, rights)) = member {
            candidate.subject = candidate
                .subject
                .into_member(team.to_string(), session.0.to_string())
                .ok_or(StoreError::LedgerInvariant)?;
            candidate.permissions.rights.extend(rights);
        }
        if self.repeats(&candidate.subject) {
            return Ok(Outcome::CallCycle);
        }
        let binding = self.binding()?;
        let api_workflow = workflow.is_some() && guard.is_root() && binding.profile.is_empty();
        if !api_workflow
            && let Subject::Agent { digest, .. } = &candidate.subject
            && !binding
                .permissions
                .rights
                .contains(&Right::Call(digest.clone()))
        {
            return Ok(Outcome::AuthorityExceeded);
        }
        if let Work::Agent {
            target: selector,
            shares,
        } = r.work
        {
            if old
                && ![
                    Dimension::Credit,
                    Dimension::ModelAttempts,
                    Dimension::ModelTurns,
                ]
                .iter()
                .all(|d| shares.contains_key(d))
            {
                return Ok(Outcome::InvalidLimits);
            }
            // The compiler fills omitted models with the profile default.
            let explicit=match selector {
                AgentSelector::Inline{definition}=>definition.model.is_some(),
                AgentSelector::Catalog{id,version}=>query_scalar("SELECT d.body ? 'model' FROM catalog_version v JOIN catalog_definition d ON (d.application_id,d.kind,d.digest)=(v.application_id,v.kind,v.definition_digest)
                    WHERE (v.application_id,v.entry_id,v.version)=($1,$2,$3)").bind(scope.application_id.0).bind(id).bind(i32::try_from(version.get()).map_err(|_|StoreError::LedgerInvariant)?).fetch_one(&mut **tx).await?
            };
            if !explicit {
                candidate.choice = Choice::Profile;
            }
        }
        let grant = if let Some(id) = workflow.filter(|_| r.input["gateway"] == true) {
            let Some(grant) =
                crate::gateway::workflow_grant(tx, scope.application_id, WorkflowId(id)).await?
            else {
                return Ok(Outcome::AuthorityExceeded);
            };
            target
                .gateway(
                    tx,
                    scope.application_id.0,
                    &grant,
                    &mut candidate.permissions,
                )
                .await?;
            Some(grant)
        } else {
            None
        };
        let mut required = Permissions::default();
        if target.settings["sandboxMode"] == "always" {
            required.rights.insert(Right::Sandbox);
        }
        let mut envelope;
        let owner = if api_workflow {
            let Some(name) = r.input["nodeId"].as_str() else {
                return Ok(Outcome::InvalidLimits);
            };
            target
                .grant_planning(tx, scope.application_id.0, &mut candidate)
                .await?;
            if !match_pin(binding, name, &mut candidate)? {
                return Ok(Outcome::AuthorityExceeded);
            }
            envelope = candidate.clone();
            envelope.destinations.insert(candidate.model.clone());
            &envelope
        } else {
            binding
        };
        let Ok(mut child) = owner.child(candidate, &target.available(), &required, r.restrictions)
        else {
            return Ok(Outcome::AuthorityExceeded);
        };
        if api_workflow {
            if r.restrictions.permissions.is_none()
                && owner.permissions.rights.contains(&Right::AmendOwnPlan)
                && child.permissions.rights.contains(&Right::Split)
            {
                child.permissions.rights.insert(Right::AmendOwnPlan);
            }
        } else if !old && r.restrictions.permissions.is_none() {
            target
                .grant_planning(tx, scope.application_id.0, &mut child)
                .await?;
        }
        if !crate::profiles::allows_reasoning_effort(
            &target.settings,
            Some(&child.model),
            agent
                .reasoning_effort
                .map(patina_contracts::v1::ReasoningEffort::as_str),
        ) {
            return Ok(Outcome::AuthorityExceeded);
        }
        let Ok(mut profile) = crate::profiles::resource_limits(&target.settings) else {
            return Ok(Outcome::InvalidLimits);
        };
        profile.max_model_attempts = profile
            .max_model_attempts
            .into_iter()
            .chain(target.max_model_calls)
            .min();
        if !profile.valid() {
            return Ok(Outcome::InvalidLimits);
        }
        let caps = Limits::from(profile);
        if old && let Work::Agent { shares, .. } = r.work {
            for (dimension, cap) in &caps.amounts {
                if shares.get(dimension).is_some_and(|n| n > cap) {
                    return Ok(Outcome::AllocationExceeded(*dimension));
                }
            }
        }
        let wall = if let Some(us) = caps.wall_us {
            let Some(at) = guard
                .root
                .sample(tx)
                .await?
                .now
                .checked_add_signed(chrono::TimeDelta::microseconds(us))
            else {
                return Ok(Outcome::Overflow);
            };
            Some(at)
        } else {
            None
        };
        let limits = if attempt.is_some() {
            serde_json::from_value::<Option<patina_contracts::v1::RunLimits>>(
                r.input["limits"].clone(),
            )?
        } else {
            agent.limits
        }
        .unwrap_or_default();
        if workflow.is_some() {
            let revision =
                crate::sessions::session_revision(tx, scope.application_id, session).await?;
            if (r.input.get("outputSchema").is_some() && !revision.supports_structured_output())
                || !revision.supports_output_limit(limits.max_output_tokens)
            {
                return Ok(Outcome::AuthorityExceeded);
            }
        }
        let deadline_ms = target
            .deadline_ms
            .into_iter()
            .chain(limits.deadline_ms.and_then(|v| i32::try_from(v.get()).ok()))
            .min();
        let max_total_input_wait_ms = match profile.human_wait_ms {
            Some(ms) if ms > 0 => {
                let cap = serde_json::from_value::<patina_contracts::v1::PositiveInt>(ms.into())?;
                Some(
                    limits
                        .max_total_input_wait_ms
                        .filter(|n| n.get() < cap.get())
                        .unwrap_or(cap),
                )
            }
            _ => limits.max_total_input_wait_ms,
        };
        let local = NodeLimits {
            depth: caps.max_depth.map(|levels| node.depth + 1 + levels.min(3)),
            parallel: caps.max_parallel,
            wall,
            invocations: None,
            execution_us: deadline_ms
                .map(|v| i64::from(v) * 1000)
                .into_iter()
                .chain(caps.execution_us)
                .min(),
        };
        let tools = agent.narrow_tools(Some(RunToolOverrides {
            native: (!child.permissions.rights.contains(&Right::Sandbox))
                .then_some(RunNativeTools::None),
            web_search: None,
        }));
        let instructions = agent.effective_instructions()?;
        let schema = agent.output_schema.map(Value::Object);
        let text = json!({"kind":"text","text":r.input["input"]});
        let key = format!("{}:{}", node.id, r.key);
        let admission = RunAdmission {
            application_id: scope.application_id,
            session_id: session,
            idempotency_key: if old { r.key } else { &key },
            request_digest: self.digest,
            include_receipt: false,
            input: if workflow.is_some() { &text } else { r.input },
            instructions: instructions.as_ref(),
            output_schema: r
                .input
                .get("outputSchema")
                .filter(|_| workflow.is_some())
                .or(schema.as_ref()),
            deadline_ms,
            max_output_tokens: limits
                .max_output_tokens
                .and_then(|v| i32::try_from(v.get()).ok())
                .map_or(target.max_output_tokens, |n| {
                    n.min(target.max_output_tokens)
                }),
            model: Some(&child.model),
            weight: 1,
            unsupported_limit: None,
            options: RunOptions {
                tools: tools.as_ref(),
                reasoning_effort: agent.reasoning_effort,
                input_wait_ms: limits
                    .input_wait_ms
                    .and_then(|v| i32::try_from(v.get()).ok()),
                max_total_input_wait_ms,
                ..RunOptions::default()
            },
        };
        self.queue(tx, &admission, &child, &local, attempt, grant.as_ref())
            .await
    }

    pub(super) async fn queue(
        &self,
        tx: &mut Tx<'_>,
        admission: &RunAdmission<'_>,
        child: &patina_runtime::authority::Authority,
        limits: &NodeLimits,
        attempt: Option<&Attempt>,
        grant: Option<&PreparedGrant>,
    ) -> ResultOf<Uuid> {
        let workflow_path: Vec<_> = if attempt.is_some() {
            self.batch.guard.path.iter().map(|n| n.id).collect()
        } else {
            Vec::new()
        };
        let checked = crate::runs::check_child(
            tx,
            self.batch.scope,
            admission,
            grant.is_some(),
            &workflow_path,
        )
        .await?;
        if !matches!(checked, Outcome::Applied(())) {
            return checked.refusal();
        }
        let outcome = self.insert(tx, child, limits, attempt).await?;
        if let Outcome::Applied(id) = outcome {
            let parent = self.batch.guard.node().id;
            crate::runs::insert_run(
                tx,
                admission,
                grant,
                attempt.map(|_| WorkflowId(parent)),
                id,
                attempt.is_none().then_some(parent),
                true,
            )
            .await?;
        }
        Ok(outcome)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn old_workflow_pin_keeps_delegation_and_planning_without_adding_diagnose() {
        let mut step = Authority {
            subject: Subject::Agent {
                catalog: None,
                digest: "agent".into(),
            },
            profile: "profile".into(),
            revision: 1,
            permissions: Permissions::default(),
            credential: None,
            credential_id: None,
            model: "fixture".into(),
            choice: Choice::Profile,
            tiers: std::collections::BTreeMap::new(),
            destinations: std::collections::BTreeSet::new(),
        };
        step.permissions
            .rights
            .extend([Right::Delegate, Right::Split, Right::AmendOwnPlan]);
        let mut workflow = step.clone();
        workflow.permissions.rights = [Right::WorkflowAgent {
            node: "review".into(),
            digest: step.digest().unwrap(),
        }]
        .into();
        let mut candidate = step.clone();
        candidate.permissions.rights.insert(Right::Diagnose);
        assert!(match_pin(&workflow, "review", &mut candidate).unwrap());
        assert_eq!(candidate, step);
        candidate.permissions.rights.insert(Right::Workspace);
        assert!(!match_pin(&workflow, "review", &mut candidate).unwrap());
    }
}
