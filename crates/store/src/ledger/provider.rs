//! One durable request may lead to several independently fenced sends.
mod settlement;
pub use settlement::{Observation, Settlement, recover_abandoned, settle, settle_for_worker};

use sha2::{Digest, Sha256};
use sqlx::{PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use super::{Dimension, Node, Outcome, ResultOf, Root, Tx, finish};
use crate::{
    StoreError,
    costs::{self, CallCreditEstimate, Generation, ModelCallId},
    execution::{self, RunFence},
    sessions::{ActorScope, AdmissionLock, lock_application_for_admission},
};

#[derive(Clone, Copy)]
pub struct Request<'a, E = CallCreditEstimate> {
    pub generation: Generation,
    pub delegation: Option<Uuid>,
    pub model: &'a str,
    pub subscription: bool,
    pub estimate: E,
    pub context_remaining: Option<i64>,
    pub checkpoint: &'a [u8],
}

pub enum Checkpoint {
    Pending(Box<Decision>),
    Completed(Vec<u8>),
}

pub struct Decision {
    run: RunFence,
    root: Root,
    node: Uuid,
    id: Uuid,
    number: i64,
    digest: [u8; 32],
    generation: Generation,
    delegation: Option<Uuid>,
    model: String,
    subscription: bool,
    recovery_input: Option<i64>,
    estimate: Option<CallCreditEstimate>,
}

#[derive(Clone, Copy)]
pub struct Receipt {
    root: Root,
    node: Uuid,
    id: Uuid,
    call: ModelCallId,
}

impl Receipt {
    // Inspect the prices pinned by insert_call. A budget can also be enabled
    // between authorization and dispatch of an already issued receipt.
    async fn unpriced(self, tx: &mut Tx<'_>) -> Result<bool, StoreError> {
        Ok(query_scalar("SELECT EXISTS(
            SELECT FROM operator_model_call c
            JOIN execution_root e ON (e.application_id,e.id)=(c.application_id,c.execution_root_id)
            JOIN application a ON a.id=e.application_id
            WHERE (c.application_id,c.id,e.id)=($1,$2,$3)
              AND (e.max_usd IS NOT NULL OR a.monthly_budget_usd IS NOT NULL)
              AND c.credential_kind='api_key' AND c.price_revision_id IS NULL AND c.catalog_prices IS NULL
        )").bind(self.root.app).bind(self.call.id).bind(self.root.id).fetch_one(&mut **tx).await?)
    }

    async fn project(
        self,
        tx: &mut Tx<'_>,
        run: RunFence,
        attempt: Uuid,
        credit: i64,
    ) -> Result<(), StoreError> {
        let root = self.root;
        query(
            "WITH projected AS (
                UPDATE credit_reservation SET revision=revision+1,status='settled',attempt_id=coalesce(attempt_id,$4),
                       visible_until=clock_timestamp()+credit_review_window()
                WHERE (application_id,run_id)=($1,$2) AND ledger_projection
                RETURNING application_id,run_id,tenant_id,period_start,allocation_revision
             )
             INSERT INTO model_call_credit(application_id,run_id,call_id,tenant_id,period_start,allocation_revision,
                                           held,search_credits_per_usd,ledger_projection)
             SELECT p.application_id,p.run_id,c.operator_call_id,p.tenant_id,p.period_start,p.allocation_revision,
                    $5,coalesce(c.search_credits_per_usd,0),true
             FROM projected p JOIN execution_charge c
               ON (c.application_id,c.run_id,c.id)=(p.application_id,p.run_id,$3) AND c.root_id=$6",
        )
        .bind(root.app)
        .bind(run.run_id.0)
        .bind(self.id)
        .bind(attempt)
        .bind(credit)
        .bind(root.id)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    fn new(root: Root, node: Uuid, id: Uuid, call: Uuid, prefix: Option<i64>) -> Receipt {
        Receipt {
            root,
            node,
            id,
            call: ModelCallId {
                application_id: patina_contracts::ApplicationId(root.app),
                id: call,
                previous_prefix_bytes: prefix,
                credit_metered: true,
            },
        }
    }

    #[must_use]
    pub fn id(self) -> Uuid {
        self.id
    }
    #[must_use]
    pub fn operator_call(self) -> ModelCallId {
        self.call
    }
}

/// Reload the original receipt for a late observation, even after run retention.
pub async fn find_receipt(
    pool: &PgPool,
    scope: ActorScope<'_>,
    root_id: Uuid,
    id: Uuid,
) -> ResultOf<Receipt> {
    let root = Root::new(scope, root_id);
    let Some((node, call)) = query_as::<_, (Uuid, Uuid)>(
        "SELECT c.node_id,c.operator_call_id FROM execution_charge c JOIN execution_root r
           ON (r.application_id,r.id)=(c.application_id,c.root_id)
         WHERE (c.application_id,c.root_id,c.id,r.tenant_id,r.actor_id)=($1,$2,$3,$4,$5)
           AND c.kind='model' AND c.operator_call_id IS NOT NULL",
    )
    .bind(root.app)
    .bind(root.id)
    .bind(id)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .fetch_optional(pool)
    .await?
    else {
        return Ok(Outcome::NotFound);
    };
    Ok(Outcome::Replayed(Receipt::new(root, node, id, call, None)))
}

struct Locked {
    path: Vec<Node>,
    attempt: Uuid,
    stopped: bool,
    budget: Option<(String, chrono::NaiveDate)>,
}

impl Locked {
    fn permits_model(&self, model: &str, subscription: bool) -> bool {
        self.path[0].binding.as_ref().is_none_or(|a| {
            a.model == model
                && subscription
                    == a.credential
                        .as_ref()
                        .is_some_and(|c| !c.starts_with("apikey:"))
        })
    }

    async fn lock_funds(&self, tx: &mut Tx<'_>, root: Root) -> Result<(), StoreError> {
        if let Some((tenant, period)) = &self.budget {
            lock_budget(tx, root, tenant, *period).await?;
        }
        Ok(())
    }
}

impl Root {
    async fn lock_send(
        self,
        tx: &mut Tx<'_>,
        run: RunFence,
        node: Uuid,
    ) -> Result<Option<Locked>, StoreError> {
        if run.application_id.0 != self.app {
            return Ok(None);
        }
        lock_application_for_admission(tx, run.application_id, AdmissionLock::Shared).await?;
        let Some((tenant, actor)) = query_as::<_, (String, String)>(
            "SELECT tenant_id,actor_id FROM execution_root WHERE (application_id,id)=($1,$2)",
        )
        .bind(self.app)
        .bind(self.id)
        .fetch_optional(&mut **tx)
        .await?
        else {
            return Ok(None);
        };
        let scope = ActorScope {
            application_id: run.application_id,
            tenant_id: &tenant,
            actor_id: &actor,
        };
        let Some(root) = self.lock(tx, scope).await? else {
            return Ok(None);
        };
        let path = self.lineage(tx, node).await?;
        if path.first().and_then(|n| n.run_id) != Some(run.run_id.0) {
            return Ok(None);
        }
        let workflow = execution::workflow_dispatch_allowed(tx, run).await?;
        let Some(attempt) = query_scalar(
            "SELECT a.id FROM run r JOIN attempt a ON (a.run_id,a.fence)=(r.id,r.fence)
             WHERE (r.application_id,r.execution_root_id,r.id,r.fence)=($1,$2,$3,$4)
               AND r.execution_policy_version IN ('root-ledger-v1','root-ledger-v2') AND a.ended_at IS NULL
             FOR NO KEY UPDATE OF r",
        )
        .bind(self.app)
        .bind(self.id)
        .bind(run.run_id.0)
        .bind(run.fence)
        .fetch_optional(&mut **tx)
        .await?
        else {
            return Ok(None);
        };
        let granted = execution::profile_granted(tx, run).await? == Some(true);
        let mut stopped = !super::authority::live(tx, self, &path).await?
            || root.stopped
            || !workflow
            || !granted
            || super::blocked(&path);
        if root.period_start.is_some() {
            stopped |= query_scalar::<_, bool>(
                "SELECT revoked FROM credit_allocation WHERE (application_id,tenant_id)=($1,$2)
                 ORDER BY revision DESC LIMIT 1",
            )
            .bind(self.app)
            .bind(&tenant)
            .fetch_one(&mut **tx)
            .await?;
        }
        Ok(Some(Locked {
            path,
            attempt,
            stopped,
            budget: root.period_start.map(|period| (tenant, period)),
        }))
    }

    async fn send_live(
        self,
        tx: &mut Tx<'_>,
        run: RunFence,
        path: &[Node],
    ) -> Result<bool, StoreError> {
        if costs::check_delivery(tx, run).await?.is_some() {
            return Ok(false);
        }
        let clock = self.sample(tx).await?;
        if !path
            .iter()
            .find(|n| !n.delegated)
            .is_some_and(|n| n.owns(i64::from(run.fence), clock.now))
            || clock.deadline(path).is_none()
        {
            return Ok(false);
        }
        Ok(query_scalar(
            "SELECT EXISTS(SELECT FROM run r JOIN attempt a ON (a.run_id,a.fence)=(r.id,r.fence)
             WHERE (r.application_id,r.id,r.fence)=($1,$2,$3) AND r.status='running'
               AND r.cancel_requested_at IS NULL AND a.ended_at IS NULL
               AND r.lease_expires_at>clock_timestamp() AND r.paused_budget IS NULL
               AND (r.execution_deadline_at IS NULL OR r.execution_deadline_at>clock_timestamp()))",
        )
        .bind(self.app)
        .bind(run.run_id.0)
        .bind(run.fence)
        .fetch_one(&mut **tx)
        .await?)
    }
}

async fn lock_budget(
    tx: &mut Tx<'_>,
    root: Root,
    tenant: &str,
    period: chrono::NaiveDate,
) -> Result<(), StoreError> {
    query("SELECT 1 FROM credit_budget WHERE (application_id,tenant_id,period_start)=($1,$2,$3) FOR NO KEY UPDATE")
        .bind(root.app).bind(tenant).bind(period).fetch_one(&mut **tx).await?;
    Ok(())
}

async fn locate(
    tx: &mut Tx<'_>,
    run: RunFence,
    delegation: Option<Uuid>,
) -> Result<Option<(Root, Uuid)>, StoreError> {
    let pair = query_as::<_, (Uuid, Uuid)>(
        "SELECT root_id,id FROM execution_node WHERE (application_id,run_id)=($1,$2)
          AND delegation_id IS NOT DISTINCT FROM $3",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(delegation)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(pair.map(|(id, node)| {
        (
            Root {
                app: run.application_id.0,
                id,
            },
            node,
        )
    }))
}

pub async fn checkpoint(
    pool: &PgPool,
    run: RunFence,
    request: Request<'_, impl TryInto<CallCreditEstimate>>,
) -> ResultOf<Checkpoint> {
    let Some(generation) = request.generation.id else {
        return Ok(Outcome::InvalidLimits);
    };
    let mut tx = pool.begin().await?;
    let Some((root, node)) = locate(&mut tx, run, request.delegation).await? else {
        return Ok(Outcome::NotFound);
    };
    let Some(locked) = root.lock_send(&mut tx, run, node).await? else {
        return Ok(Outcome::FenceLost);
    };
    if locked.stopped {
        return Ok(Outcome::Stopped);
    }
    if let Some(limit) = locked.path[0].funding.spend_limit {
        return Ok(Outcome::AllocationExceeded(limit));
    }
    if !locked.permits_model(request.model, request.subscription) {
        return Ok(Outcome::AuthorityExceeded);
    }
    let purpose = request.generation.purpose.label();
    // Format 2 uses prompt size only for recovery. It does not reserve the
    // output cap or bind any price estimate into the replay digest.
    let sizing = request.estimate.try_into().ok();
    let recovery_input = sizing.as_ref().map(|e| e.input_tokens);
    let estimate = if locked.path[0].funding.shared {
        None
    } else {
        let Some(estimate) = sizing else {
            return Ok(Outcome::InvalidLimits);
        };
        Some(estimate)
    };
    let mut digest = Sha256::new()
        .chain_update(generation)
        .chain_update(purpose)
        .chain_update([u8::from(request.subscription)]);
    if let Some(e) = estimate {
        digest.update(e.input_tokens.to_be_bytes());
        digest.update(e.output_tokens.to_be_bytes());
        digest.update(e.search_microusd.to_be_bytes());
    }
    let digest: [u8; 32] = digest
        .chain_update(Sha256::digest(request.model))
        .chain_update(request.checkpoint)
        .finalize()
        .into();
    let decision: Option<(Uuid, Option<Vec<u8>>)> = query_as(
        "INSERT INTO execution_decision AS d(application_id,root_id,node_id,generation_id,purpose,request,request_digest)
            VALUES ($1,$2,$3,$4,$5,$6,$7)
         ON CONFLICT (application_id,root_id,node_id,generation_id,purpose)
         DO UPDATE SET generation_id=d.generation_id WHERE d.request_digest=excluded.request_digest
         RETURNING id,response")
        .bind(root.app).bind(root.id).bind(node).bind(generation.as_slice()).bind(purpose)
        .bind(request.checkpoint).bind(digest.as_slice()).fetch_optional(&mut *tx).await?;
    let Some((id, response)) = decision else {
        return Ok(Outcome::Conflict);
    };
    if !root.send_live(&mut tx, run, &locked.path).await? {
        return Ok(Outcome::FenceLost);
    }
    if let Some(bytes) = response {
        return Ok(Outcome::Replayed(Checkpoint::Completed(bytes)));
    }
    if let Some(remaining) = request.context_remaining {
        query("UPDATE execution_node SET estimated_context_remaining=$4 WHERE (application_id,root_id,id)=($1,$2,$3) AND estimated_context_remaining IS DISTINCT FROM $4").bind(root.app).bind(root.id).bind(node).bind(remaining).execute(&mut *tx).await?;
    }
    let last = last_attempt(&mut tx, root, node, id).await?;
    let number = match last {
        Some((_, ref state)) if state == "dispatched" => return Ok(Outcome::Busy),
        Some((n, ref state)) if state == "authorized" => n,
        Some((n, _)) => match n.checked_add(1) {
            Some(n) => n,
            None => return Ok(Outcome::Overflow),
        },
        None => 1,
    };
    tx.commit().await?;
    Ok(Outcome::Applied(Checkpoint::Pending(Box::new(Decision {
        run,
        root,
        node,
        id,
        number,
        digest,
        generation: request.generation,
        delegation: request.delegation,
        model: request.model.to_owned(),
        subscription: request.subscription,
        recovery_input,
        estimate,
    }))))
}

async fn last_attempt(
    tx: &mut Tx<'_>,
    root: Root,
    node: Uuid,
    id: Uuid,
) -> Result<Option<(i64, String)>, StoreError> {
    Ok(query_as(
        "SELECT provider_attempt_number,state FROM execution_charge
          WHERE (application_id,root_id,node_id,decision_id)=($1,$2,$3,$4)
          ORDER BY provider_attempt_number DESC LIMIT 1",
    )
    .bind(root.app)
    .bind(root.id)
    .bind(node)
    .bind(id)
    .fetch_optional(&mut **tx)
    .await?)
}

pub async fn authorize(pool: &PgPool, d: &Decision) -> ResultOf<Receipt> {
    let mut tx = pool.begin().await?;
    let result = d.authorize(&mut tx).await;
    finish(tx, result).await
}

impl Decision {
    async fn authorize(&self, tx: &mut Tx<'_>) -> ResultOf<Receipt> {
        let root = self.root;
        let run = self.run;
        let Some(locked) = root.lock_send(tx, run, self.node).await? else {
            return Ok(Outcome::FenceLost);
        };
        if !locked.permits_model(&self.model, self.subscription) {
            return Ok(Outcome::AuthorityExceeded);
        }
        let key = format!("{}:{}", self.id, self.number);
        if let Some((id, call, digest)) = query_as::<_, (Uuid, Uuid, Vec<u8>)>(
            "SELECT id,operator_call_id,request_digest FROM execution_charge
              WHERE (application_id,root_id,node_id,kind,operation_key)=($1,$2,$3,'model',$4)",
        )
        .bind(root.app)
        .bind(root.id)
        .bind(self.node)
        .bind(&key)
        .fetch_optional(&mut **tx)
        .await?
        {
            return Ok(if digest == self.digest {
                Outcome::Replayed(Receipt::new(root, self.node, id, call, None))
            } else {
                Outcome::Conflict
            });
        }
        if locked.stopped {
            return Ok(Outcome::Stopped);
        }
        // A late result can complete the decision between checkpoint and authorization.
        let (completed, has_plan) = query_as::<_, (bool, bool)>(
            "SELECT response IS NOT NULL,
                    EXISTS(SELECT FROM execution_plan WHERE (application_id,root_id)=($1,$2))
             FROM execution_decision
             WHERE (application_id,root_id,node_id,id)=($1,$2,$3,$4)",
        )
        .bind(root.app)
        .bind(root.id)
        .bind(self.node)
        .bind(self.id)
        .fetch_one(&mut **tx)
        .await?;
        if completed {
            return Ok(Outcome::Conflict);
        }
        if let Some(limit) = locked.path[0].funding.spend_limit {
            return Ok(Outcome::AllocationExceeded(limit));
        }
        if self
            .estimate
            .is_some_and(|e| e.input_tokens < 0 || e.output_tokens < 0 || e.search_microusd < 0)
        {
            return Ok(Outcome::InvalidLimits);
        }
        if crate::teams::charge_turn(tx, run).await?.is_some() {
            return Ok(Outcome::Stopped);
        }
        locked.lock_funds(tx, root).await?;
        if has_plan && let Some(limit) = root.authorize_plan_call(tx, self.node).await? {
            return Ok(Outcome::AllocationExceeded(limit));
        }
        let (id, call) = (Uuid::now_v7(), Uuid::now_v7());
        query("INSERT INTO execution_charge(application_id,root_id,id,node_id,kind,operation_key,request_digest,
              decision_id,provider_attempt_number,run_id,attempt_id,fence,operator_call_id,purpose,state)
              VALUES ($1,$2,$3,$4,'model',$5,$6,$7,$8,$9,$10,$11,$12,$13,'authorized')")
            .bind(root.app).bind(root.id).bind(id).bind(self.node).bind(key).bind(self.digest.as_slice())
            .bind(self.id).bind(self.number).bind(run.run_id.0).bind(locked.attempt).bind(run.fence)
            .bind(call).bind(self.generation.purpose.label()).execute(&mut **tx).await?;
        let Some((false, false, Some(_), prefix)) = costs::insert_call(
            tx,
            run,
            &self.model,
            self.subscription,
            false,
            self.delegation,
            self.generation,
            Some((call, self.node, id)),
        )
        .await?
        else {
            return Ok(Outcome::FenceLost);
        };
        let receipt = Receipt::new(root, self.node, id, call, prefix);
        if locked.path[0].funding.shared && receipt.unpriced(tx).await? {
            return Ok(Outcome::UnpricedModel);
        }
        self.fund(tx, &locked, receipt).await
    }

    async fn fund(&self, tx: &mut Tx<'_>, locked: &Locked, receipt: Receipt) -> ResultOf<Receipt> {
        let root = self.root;
        let run = self.run;
        let credit = if let Some(e) = self.estimate {
            let Some(credit) = self.price(tx, receipt, e).await? else {
                return Ok(Outcome::Unavailable);
            };
            credit
        } else {
            0
        };
        if costs::count_exceeds_limit(tx, run, false).await? {
            return Ok(Outcome::AllocationExceeded(Dimension::ModelAttempts));
        }
        if self.estimate.is_some()
            && !receipt
                .reserve(tx, &locked.path, Dimension::Credit, credit)
                .await?
        {
            return Ok(Outcome::AllocationExceeded(Dimension::Credit));
        }
        for dimension in [Dimension::ModelAttempts, Dimension::ModelTurns] {
            if !receipt.reserve(tx, &locked.path, dimension, 1).await? {
                return Ok(Outcome::AllocationExceeded(dimension));
            }
        }
        if locked.budget.is_some() {
            receipt.project(tx, run, locked.attempt, credit).await?;
        }
        if let Some(input) = self.recovery_input {
            costs::reserve_recovery_cost(&mut **tx, receipt.call, input).await?;
        }
        root.advance(tx).await?;
        if !root.send_live(tx, run, &locked.path).await? {
            return Ok(Outcome::FenceLost);
        }
        Ok(Outcome::Applied(receipt))
    }

    async fn price(
        &self,
        tx: &mut Tx<'_>,
        receipt: Receipt,
        e: CallCreditEstimate,
    ) -> Result<Option<i64>, StoreError> {
        let price = if e.search_microusd > 0 {
            costs::credits::search_output_price(tx, self.run, receipt.call.id).await?
        } else {
            None
        };
        Ok(query_scalar(
            "WITH rates AS (
                SELECT coalesce(a.input_token_rate,r.service_input_token_rate) AS i,
                       coalesce(a.output_token_rate,r.service_output_token_rate) AS o
                FROM execution_root r LEFT JOIN credit_allocation a
                  ON (a.application_id,a.tenant_id,a.revision)=(r.application_id,r.tenant_id,r.allocation_revision)
                WHERE (r.application_id,r.id)=($1,$2))
             UPDATE execution_charge c SET search_credits_per_usd=
                 CASE WHEN $6::bigint>0 THEN o*1000000::numeric/$7::text::numeric ELSE 0 END
             FROM rates WHERE (c.application_id,c.root_id,c.id)=($1,$2,$3)
                AND i IS NOT NULL AND o IS NOT NULL AND ($6=0 OR $7 IS NOT NULL)
             RETURNING ($4::bigint::numeric*i+$5::bigint::numeric*o+
               CASE WHEN $6>0 THEN ceiling($6::numeric*o/$7::text::numeric) ELSE 0 END)::bigint")
            .bind(self.root.app).bind(self.root.id).bind(receipt.id).bind(e.input_tokens).bind(e.output_tokens)
            .bind(e.search_microusd).bind(price).fetch_optional(&mut **tx).await?)
    }
}

impl Receipt {
    async fn reserve(
        self,
        tx: &mut Tx<'_>,
        path: &[Node],
        dimension: Dimension,
        amount: i64,
    ) -> Result<bool, StoreError> {
        let root = self.root;
        let path = super::funding_path(path);
        let ids: Vec<_> = path.iter().map(|n| n.id).collect();
        let count = query_scalar::<_, i64>(
            "SELECT count(*) FROM execution_allocation WHERE (application_id,root_id,dimension)=($1,$2,$3::text)
             AND node_id=ANY($4)").bind(root.app).bind(root.id).bind(dimension).bind(&ids).fetch_one(&mut **tx).await?;
        if count == 0 && dimension != Dimension::Credit {
            return Ok(true);
        }
        if count != i64::try_from(ids.len()).map_err(|_| StoreError::LedgerInvariant)? {
            return Ok(false);
        }
        let irreversible = dimension == Dimension::ModelAttempts;
        let changed = query(
            "UPDATE execution_allocation SET
              free=free-CASE WHEN mode='finite' AND node_id=$5 THEN $6::bigint ELSE 0 END,
              allocated_below=allocated_below-CASE WHEN mode='finite' AND node_id<>$5 THEN $6 ELSE 0 END,
              pending=pending+CASE WHEN $7 THEN 0 ELSE $6 END,
              consumed=consumed+CASE WHEN $7 THEN $6 ELSE 0 END,revision=revision+1
             WHERE (application_id,root_id,dimension)=($1,$2,$3::text) AND node_id=ANY($4)
               AND (mode='unmetered' OR CASE WHEN node_id=$5 THEN free ELSE allocated_below END >= $6)")
            .bind(root.app).bind(root.id).bind(dimension).bind(&ids).bind(path[0].id).bind(amount).bind(irreversible)
            .execute(&mut **tx).await?.rows_affected();
        if changed != ids.len() as u64 {
            return Ok(false);
        }
        query("INSERT INTO execution_charge_amount(application_id,root_id,charge_id,dimension,reserved,settled)
               VALUES ($1,$2,$3,$4::text,$5,CASE WHEN $6 THEN $5::bigint END)")
            .bind(root.app).bind(root.id).bind(self.id).bind(dimension).bind(amount).bind(irreversible)
            .execute(&mut **tx).await?;
        Ok(true)
    }
}

/// Only Applied grants a send. Replayed means another caller already crossed the boundary.
pub async fn dispatch(pool: &PgPool, run: RunFence, receipt: Receipt) -> ResultOf<()> {
    let root = receipt.root;
    if root.app != run.application_id.0 {
        return Ok(Outcome::NotFound);
    }
    let mut tx = pool.begin().await?;
    let Some(locked) = root.lock_send(&mut tx, run, receipt.node).await? else {
        return Ok(Outcome::FenceLost);
    };
    if locked.stopped {
        return Ok(Outcome::Stopped);
    }
    if let Some(limit) = locked.path[0].funding.spend_limit {
        return Ok(Outcome::AllocationExceeded(limit));
    }
    if locked.path[0].funding.shared && receipt.unpriced(&mut tx).await? {
        return Ok(Outcome::UnpricedModel);
    }
    locked.lock_funds(&mut tx, root).await?;
    let changed = query("UPDATE execution_charge c SET state='dispatched',dispatch_fence=$4,
          dispatched_at=clock_timestamp(),revision=revision+1
        FROM operator_model_call o JOIN attempt a ON a.id=$5
        WHERE (c.application_id,c.root_id,c.id)=($1,$2,$3) AND c.state='authorized'
          AND (o.application_id,o.id)=(c.application_id,c.operator_call_id)
          AND (o.execution_policy_version<>'root-ledger-v2' OR EXISTS (
             SELECT FROM execution_authority b WHERE (b.application_id,b.root_id,b.node_id,b.model)=(c.application_id,c.root_id,c.node_id,o.model)
               AND b.effective->>'credential_id' IS NOT DISTINCT FROM o.credential_id::text))
          AND o.credential_id IS NOT DISTINCT FROM
             CASE WHEN o.credential_kind='subscription' THEN a.subscription_account_id ELSE a.provider_key_id END")
        .bind(root.app).bind(root.id).bind(receipt.id).bind(run.fence).bind(locked.attempt)
        .execute(&mut *tx).await?;
    if changed.rows_affected() == 0 {
        return Ok(Outcome::Replayed(()));
    }
    if !root.send_live(&mut tx, run, &locked.path).await? {
        return Ok(Outcome::FenceLost);
    }
    tx.commit().await?;
    Ok(Outcome::Applied(()))
}
