use std::collections::{BTreeMap, BTreeSet};

use super::authority::{self, Target};
use crate::{
    catalog::{CatalogError, Refusal},
    execution::RunFence,
    runs::{RunAdmission, RunOptions},
    sessions::CreateSessionOutcome,
};
use patina_contracts::{
    RunId,
    v1::{AgentDefinition, AgentSelector, RunNativeTools, RunToolOverrides},
};
use patina_runtime::authority::{Choice, Permissions, Restrictions, Right, Subject};
use sha2::{Digest, Sha256};
use sqlx::{Acquire, PgConnection, query, query_as, query_scalar};
use uuid::Uuid;

use crate::{
    StoreError,
    sessions::{ActorScope, AdmissionLock, lock_application_for_admission},
};

use super::{Amounts, Dimension, Node, Outcome, ResultOf, Root, Tx, finish};

#[derive(Clone, Copy)]
pub enum ChildKind {
    Task,
    Workflow,
    Delegate,
}

impl ChildKind {
    fn name(self) -> &'static str {
        match self {
            Self::Task => "task",
            Self::Workflow => "workflow",
            Self::Delegate => "delegate",
        }
    }

    fn counters(self) -> &'static [Dimension] {
        match self {
            Self::Task => &[Dimension::Descendants, Dimension::Tasks],
            Self::Workflow => &[Dimension::Descendants, Dimension::WorkflowCalls],
            Self::Delegate => &[Dimension::Descendants],
        }
    }
}

pub struct Child<'a> {
    pub key: &'a str,
    pub request_digest: &'a [u8],
    pub authority_digest: &'a [u8],
    pub kind: ChildKind,
    pub shares: Amounts,
    pub execution_us: Option<i64>,
    pub wall_deadline_at: Option<chrono::DateTime<chrono::Utc>>,
    pub max_parallel: Option<i32>,
}

pub async fn allocate_children(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    root_id: Uuid,
    parent_id: Uuid,
    parent_authority: &[u8],
    children: &[Child<'_>],
) -> ResultOf<Vec<Uuid>> {
    let mut save = tx.begin().await?;
    let root = Root::new(scope, root_id);
    let result = root
        .allocate(&mut save, scope, parent_id, parent_authority, children)
        .await;
    finish(save, result).await
}

impl Root {
    async fn allocate(
        self,
        tx: &mut Tx<'_>,
        scope: ActorScope<'_>,
        parent_id: Uuid,
        parent_authority: &[u8],
        children: &[Child<'_>],
    ) -> ResultOf<Vec<Uuid>> {
        lock_application_for_admission(tx, scope.application_id, AdmissionLock::Shared).await?;
        let Some(reservation) = self.lock(tx, scope).await? else {
            return Ok(Outcome::NotFound);
        };
        if reservation.policy_version == crate::execution::AUTHORITY {
            return Ok(Outcome::AuthorityExceeded);
        }
        let path = self.lineage(tx, parent_id).await?;
        let Some(parent) = path.first() else {
            return Ok(Outcome::NotFound);
        };
        if parent.authority_digest != parent_authority {
            return Ok(Outcome::NotFound);
        }
        if children.is_empty() {
            return Ok(Outcome::InvalidLimits);
        }
        if let Some(outcome) = self.replay(tx, parent_id, children).await? {
            return Ok(outcome);
        }
        self.allocate_locked(tx, scope, &reservation, &path, children, None)
            .await
    }

    async fn allocate_locked(
        self,
        tx: &mut Tx<'_>,
        scope: ActorScope<'_>,
        reservation: &super::Reservation,
        path: &[Node],
        children: &[Child<'_>],
        depth_ceiling: Option<i32>,
    ) -> ResultOf<Vec<Uuid>> {
        let parent = &path[0];
        if reservation.stopped || super::blocked(path) {
            return Ok(Outcome::Stopped);
        }
        if parent.depth >= parent.depth_ceiling {
            return Ok(Outcome::DepthExceeded);
        }
        if reservation.period_start.is_some()
            && query_scalar::<_, bool>(
                "SELECT revoked FROM credit_allocation WHERE (application_id,tenant_id)=($1,$2)
             ORDER BY revision DESC LIMIT 1",
            )
            .bind(self.app)
            .bind(scope.tenant_id)
            .fetch_one(&mut **tx)
            .await?
        {
            return Ok(Outcome::AllowanceExhausted);
        }
        let dimensions = query_scalar::<_, Dimension>(
            "SELECT dimension::text FROM execution_allocation
             WHERE (application_id,root_id,node_id)=($1,$2,$2)",
        )
        .bind(self.app)
        .bind(self.id)
        .fetch_all(&mut **tx)
        .await?;
        if let Some(refusal) = self.transfer(tx, path, children, &dimensions).await? {
            return Ok(refusal);
        }
        let mut ids = Vec::with_capacity(children.len());
        for child in children {
            let id = self.insert_child(tx, parent, child, depth_ceiling).await?;
            self.grant(tx, id, &child.shares).await?;
            self.record_charge(tx, parent.id, child, &dimensions)
                .await?;
            ids.push(id);
        }
        let clock = self.sample(tx).await?;
        if clock.deadline(path).is_none()
            || children
                .iter()
                .any(|c| c.wall_deadline_at.is_some_and(|t| t <= clock.now))
        {
            return Ok(Outcome::Stopped);
        }
        self.tick(tx, &clock, false).await?;
        Ok(Outcome::Applied(ids))
    }

    async fn replay(
        self,
        conn: &mut PgConnection,
        parent: Uuid,
        children: &[Child<'_>],
    ) -> Result<Option<Outcome<Vec<Uuid>>>, StoreError> {
        let keys: BTreeSet<_> = children.iter().map(|c| c.key).collect();
        if keys.len() != children.len() {
            return Ok(Some(Outcome::Conflict));
        }
        let found = query_as::<_, (String, Uuid, Vec<u8>)>(
            "SELECT admission_key,id,request_digest FROM execution_node
            WHERE (application_id,root_id,parent_id)=($1,$2,$3) AND admission_key=ANY($4)",
        )
        .bind(self.app)
        .bind(self.id)
        .bind(parent)
        .bind(keys.into_iter().collect::<Vec<_>>())
        .fetch_all(conn)
        .await?;
        if found.is_empty() {
            return Ok(None);
        }
        let receipts: BTreeMap<_, _> = found
            .into_iter()
            .map(|(key, id, digest)| (key, (id, digest)))
            .collect();
        let mut ids = Vec::with_capacity(children.len());
        for child in children {
            let Some((id, digest)) = receipts.get(child.key) else {
                return Ok(Some(Outcome::Conflict));
            };
            if digest != child.request_digest {
                return Ok(Some(Outcome::Conflict));
            }
            ids.push(*id);
        }
        Ok(Some(Outcome::Replayed(ids)))
    }

    async fn transfer(
        self,
        conn: &mut PgConnection,
        path: &[Node],
        children: &[Child<'_>],
        dimensions: &[Dimension],
    ) -> Result<Option<Outcome<Vec<Uuid>>>, StoreError> {
        let mut totals = BTreeMap::<Dimension, (i64, i64)>::new();
        for child in children {
            if (matches!(child.kind, ChildKind::Delegate) && path[0].run_id.is_none())
                || child.execution_us.is_some_and(|us| us <= 0)
                || child.max_parallel.is_some_and(|slots| slots <= 0)
                || !child.shares.contains_key(&Dimension::Credit)
                || child.shares.values().any(|&a| a <= 0)
            {
                return Ok(Some(Outcome::InvalidLimits));
            }
            for (&dimension, &amount) in &child.shares {
                let (total, _) = totals.entry(dimension).or_default();
                let Some(sum) = total.checked_add(amount) else {
                    return Ok(Some(Outcome::Overflow));
                };
                *total = sum;
            }
            for &dimension in child.kind.counters() {
                if dimensions.contains(&dimension) {
                    let (_, count) = totals.entry(dimension).or_default();
                    let Some(sum) = count.checked_add(1) else {
                        return Ok(Some(Outcome::Overflow));
                    };
                    *count = sum;
                }
            }
        }
        for (dimension, (share, count)) in totals {
            let Some(total) = share.checked_add(count) else {
                return Ok(Some(Outcome::Overflow));
            };
            if !self.debit(conn, path, dimension, total, count).await? {
                return Ok(Some(Outcome::AllocationExceeded(dimension)));
            }
        }
        Ok(None)
    }

    async fn debit(
        self,
        conn: &mut PgConnection,
        path: &[Node],
        dimension: Dimension,
        total: i64,
        count: i64,
    ) -> Result<bool, StoreError> {
        // Only consumption crosses the parent's boundary. Transferred units
        // were already counted as allocated below every higher ancestor.
        let ancestors: Vec<_> = path.iter().skip(1).map(|n| n.id).collect();
        let changed = query(
            "UPDATE execution_allocation SET
                free=free-CASE WHEN node_id=$3 THEN $5::bigint ELSE 0 END,
                allocated_below=allocated_below+(CASE WHEN node_id=$3 THEN $5::bigint ELSE 0 END-$6::bigint),
                consumed=consumed+$6,revision=revision+1
             WHERE (application_id,root_id,dimension)=($1,$2,$4::text) AND mode='finite'
               AND ((node_id=$3 AND free >= $5)
                 OR ($6>0 AND node_id=ANY($7) AND allocated_below >= $6))")
            .bind(self.app).bind(self.id).bind(path[0].id).bind(dimension).bind(total)
            .bind(count).bind(&ancestors).execute(conn).await?.rows_affected();
        Ok(changed == if count == 0 { 1 } else { path.len() as u64 })
    }

    async fn insert_child(
        self,
        conn: &mut PgConnection,
        parent: &Node,
        child: &Child<'_>,
        depth_ceiling: Option<i32>,
    ) -> Result<Uuid, StoreError> {
        let id = Uuid::now_v7();
        query("INSERT INTO execution_node(application_id,root_id,id,parent_id,kind,depth,admission_key,
                  request_digest,state,depth_ceiling,parallel_ceiling,authority_digest,execution_limit_us,wall_deadline_at,
                  run_id,workflow_id,delegation_id)
               SELECT application_id,root_id,$4,id,$5,depth+1,$6,$7,'open',least(depth_ceiling,$12),least(parallel_ceiling,$9),
                      $8,least(execution_limit_us,$10),least(wall_deadline_at,$11),
                      CASE $5 WHEN 'task' THEN $4 WHEN 'delegate' THEN run_id END,
                      CASE WHEN $5='workflow' THEN $4 END,CASE WHEN $5='delegate' THEN $4 END
               FROM execution_node WHERE (application_id,root_id,id)=($1,$2,$3)")
            .bind(self.app).bind(self.id).bind(parent.id).bind(id).bind(child.kind.name())
            .bind(child.key).bind(child.request_digest).bind(child.authority_digest)
            .bind(child.max_parallel).bind(child.execution_us).bind(child.wall_deadline_at).bind(depth_ceiling)
            .execute(conn).await?;
        Ok(id)
    }

    async fn record_charge(
        self,
        conn: &mut PgConnection,
        parent: Uuid,
        child: &Child<'_>,
        dimensions: &[Dimension],
    ) -> Result<(), StoreError> {
        let charge = Uuid::now_v7();
        let mut recorded = false;
        for &dimension in child.kind.counters() {
            if !dimensions.contains(&dimension) {
                continue;
            }
            if !recorded {
                query("INSERT INTO execution_charge(application_id,root_id,id,node_id,kind,operation_key,
                        request_digest,state,created_at,settled_at)
                       VALUES ($1,$2,$3,$4,'child',$5,$6,'measured',statement_timestamp(),statement_timestamp())")
                    .bind(self.app).bind(self.id).bind(charge).bind(parent).bind(child.key)
                    .bind(child.request_digest).execute(&mut *conn).await?;
                recorded = true;
            }
            query("INSERT INTO execution_charge_amount(application_id,root_id,charge_id,dimension,reserved,settled)
                   VALUES ($1,$2,$3,$4::text,1,1)")
                .bind(self.app).bind(self.id).bind(charge).bind(dimension).execute(&mut *conn).await?;
        }
        Ok(())
    }
}

/// A worker-initiated agent call. The caller cannot supply a resolved identity,
/// credential, grant, authority digest or session history.
pub struct Call<'a> {
    pub key: &'a str,
    pub target: &'a AgentSelector,
    pub input: &'a serde_json::Value,
    pub restrictions: Restrictions,
    pub shares: Amounts,
}

pub async fn spawn(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    root: Uuid,
    parent: RunFence,
    call: &Call<'_>,
) -> ResultOf<RunId> {
    let mut save = tx.begin().await?;
    let outcome = Root::new(scope, root)
        .spawn(&mut save, scope, parent, call)
        .await;
    finish(save, outcome).await
}

impl Root {
    #[expect(
        clippy::too_many_lines,
        reason = "The receipt, authorization, transfer and operational run share the same root lock"
    )]
    async fn spawn(
        self,
        tx: &mut Tx<'_>,
        scope: ActorScope<'_>,
        parent: RunFence,
        call: &Call<'_>,
    ) -> ResultOf<RunId> {
        lock_application_for_admission(tx, scope.application_id, AdmissionLock::Exclusive).await?;
        let Some(reservation) = self.lock(tx, scope).await? else {
            return Ok(Outcome::NotFound);
        };
        if parent.application_id != scope.application_id
            || reservation.policy_version != crate::execution::AUTHORITY
        {
            return Ok(Outcome::NotFound);
        }
        let Some(guard) = super::Guard::new(tx, self, parent.run_id.0).await? else {
            return Ok(Outcome::NotFound);
        };
        let node = guard.node();
        let Some(binding) = node.binding.as_deref() else {
            return Err(StoreError::LedgerInvariant);
        };
        let digest = patina_runtime::workflow::canonical_digest(
            "patina/task/v1",
            &(
                self.app,
                self.id,
                node.id,
                call.key,
                call.target,
                call.input,
                &call.restrictions,
                &call.shares,
            ),
        )?;
        let digest: [u8; 32] = Sha256::digest(digest.as_bytes()).into();
        if let Some((id,old))=query_as::<_,(Uuid,Vec<u8>)>("SELECT id,request_digest FROM execution_node WHERE (application_id,root_id,parent_id,admission_key)=($1,$2,$3,$4)")
            .bind(self.app).bind(self.id).bind(node.id).bind(call.key).fetch_optional(&mut **tx).await?{
            return Ok(if old==digest{Outcome::Replayed(RunId(id))}else{Outcome::Conflict})
        }
        if reservation.stopped || guard.deadline(tx).await?.is_none() {
            return Ok(Outcome::Stopped);
        }
        if !guard.permits(tx, parent).await? {
            return Ok(Outcome::FenceLost);
        }
        if node.depth >= node.depth_ceiling {
            return Ok(Outcome::DepthExceeded);
        }
        if ![
            Dimension::Credit,
            Dimension::ModelAttempts,
            Dimension::ModelTurns,
        ]
        .iter()
        .all(|k| call.shares.contains_key(k))
        {
            return Ok(Outcome::InvalidLimits);
        }
        let session = match crate::sessions::pin_session(tx, scope, call.target, None).await {
            Ok(CreateSessionOutcome::Created(s)) => s,
            Err(CatalogError::Store(e)) => return Err(e),
            Err(CatalogError::Refused(Refusal::NotFound | Refusal::Archived))
            | Ok(
                CreateSessionOutcome::ProfileNotAllowed
                | CreateSessionOutcome::ProfileRevisionNotFound,
            ) => return Ok(Outcome::NotFound),
            _ => return Ok(Outcome::AuthorityExceeded),
        };
        let Some(target) = Target::load(tx, scope, session.id).await? else {
            return Ok(Outcome::AuthorityExceeded);
        };
        let agent: AgentDefinition =
            serde_json::from_value(session.agent_body.ok_or(StoreError::LedgerInvariant)?)?;
        if target.settings["delegate"] == true
            && agent
                .tools
                .as_ref()
                .is_none_or(|t| t.delegation != Some(false))
        {
            return Ok(Outcome::AuthorityExceeded);
        }
        let mut candidate = target.resolve(agent.model.as_deref(), None)?;
        if guard
            .path
            .iter()
            .filter_map(|n| n.binding.as_ref())
            .any(|a| a.subject.repeats(&candidate.subject))
        {
            return Ok(Outcome::CallCycle);
        }
        let Subject::Agent {
            digest: identity, ..
        } = &candidate.subject
        else {
            return Ok(Outcome::NotFound);
        };
        if !binding
            .permissions
            .rights
            .contains(&Right::Call(identity.clone()))
        {
            return Ok(Outcome::AuthorityExceeded);
        }
        // Compilation fills in a missing model for ordinary sessions. A call
        // with no definition default inherits its caller instead.
        let has_default=match call.target {
            AgentSelector::Inline{definition}=>definition.model.is_some(),
            AgentSelector::Catalog{id,version}=>query_scalar("SELECT d.body ? 'model' FROM catalog_version v JOIN catalog_definition d ON (d.application_id,d.kind,d.digest)=(v.application_id,v.kind,v.definition_digest)
                WHERE (v.application_id,v.entry_id,v.version)=($1,$2,$3)").bind(self.app).bind(id).bind(i32::try_from(version.get()).map_err(|_|StoreError::LedgerInvariant)?).fetch_one(&mut **tx).await?
        };
        if !has_default {
            candidate.choice = Choice::Profile;
        }
        let mut required = Permissions::default();
        if target.settings["sandboxMode"] == "always" {
            required.rights.insert(Right::Sandbox);
        }
        let Ok(child) = binding.child(
            candidate,
            &target.available(),
            &required,
            &call.restrictions,
        ) else {
            return Ok(Outcome::AuthorityExceeded);
        };
        if !crate::profiles::allows_reasoning_effort(
            &target.settings,
            Some(&child.model),
            agent
                .reasoning_effort
                .map(patina_contracts::v1::ReasoningEffort::as_str),
        ) {
            return Ok(Outcome::AuthorityExceeded);
        }
        let Ok(mut profile) =
            serde_json::from_value::<Option<patina_contracts::v1::ResourceLimits>>(
                target.settings["resourceLimits"].clone(),
            )
            .map(Option::unwrap_or_default)
        else {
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
        let caps = super::Limits::from(profile);
        for (dimension, cap) in &caps.amounts {
            if call.shares.get(dimension).is_some_and(|n| n > cap) {
                return Ok(Outcome::AllocationExceeded(*dimension));
            }
        }
        let depth_ceiling = caps
            .max_depth
            .map(|levels| (node.depth + 1).saturating_add(levels));
        let wall_deadline_at = if let Some(us) = caps.wall_us {
            self.sample(tx)
                .await?
                .now
                .checked_add_signed(chrono::TimeDelta::microseconds(us))
        } else {
            None
        };
        let limits = agent.limits.unwrap_or_default();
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
        let share = Child {
            key: call.key,
            kind: ChildKind::Task,
            shares: call.shares.clone(),
            request_digest: &digest,
            authority_digest: &child.digest()?,
            execution_us: deadline_ms
                .map(|v| i64::from(v) * 1000)
                .into_iter()
                .chain(caps.execution_us)
                .min(),
            wall_deadline_at,
            max_parallel: caps.max_parallel,
        };
        let id = match self
            .allocate_locked(
                tx,
                scope,
                &reservation,
                &guard.path,
                &[share],
                depth_ceiling,
            )
            .await?
        {
            Outcome::Applied(ids) => ids[0],
            Outcome::AllocationExceeded(d) => return Ok(Outcome::AllocationExceeded(d)),
            Outcome::AllowanceExhausted => return Ok(Outcome::AllowanceExhausted),
            Outcome::Stopped => return Ok(Outcome::Stopped),
            Outcome::InvalidLimits => return Ok(Outcome::InvalidLimits),
            Outcome::Overflow => return Ok(Outcome::Overflow),
            _ => return Err(StoreError::LedgerInvariant),
        };
        authority::bind(tx, self.app, self.id, id, &child).await?;
        let tools = agent.narrow_tools(Some(RunToolOverrides {
            native: (!child.permissions.rights.contains(&Right::Sandbox))
                .then_some(RunNativeTools::None),
            web_search: None,
        }));
        let instructions = agent.effective_instructions()?;
        let schema = agent.output_schema.map(serde_json::Value::Object);
        let admission = RunAdmission {
            application_id: scope.application_id,
            session_id: session.id,
            idempotency_key: call.key,
            request_digest: &digest,
            include_receipt: false,
            input: call.input,
            instructions: instructions.as_ref(),
            output_schema: schema.as_ref(),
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
        let run =
            crate::runs::insert_run(tx, &admission, None, None, id, Some(node.id), true).await?;
        if !guard.permits(tx,parent).await? || !query_scalar::<_,bool>("SELECT EXISTS(SELECT FROM run WHERE (application_id,id,fence)=($1,$2,$3) AND status='running' AND lease_expires_at>clock_timestamp() AND cancel_requested_at IS NULL)")
            .bind(self.app).bind(node.id).bind(parent.fence).fetch_one(&mut **tx).await? {return Ok(Outcome::FenceLost)}
        Ok(Outcome::Applied(run))
    }
}
