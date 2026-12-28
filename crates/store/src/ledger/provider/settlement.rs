use patina_contracts::{ApplicationId, RunId, admin::ModelCallUsage};
use sqlx::FromRow;

use super::{
    ActorScope, Dimension, Node, Outcome, PgPool, Receipt, ResultOf, Root, StoreError, Tx, Uuid,
    costs, query, query_as, query_scalar,
};
use crate::accounting::costs::{Completion, WebSearchUsage};

pub enum Observation<'a> {
    Rejected,
    Usage {
        usage: &'a ModelCallUsage,
        search: WebSearchUsage,
        estimated_output: Option<i64>,
        completion: Completion,
        response: Option<&'a [u8]>,
    },
}

impl Observation<'_> {
    fn exact(&self) -> bool {
        match self {
            Self::Rejected => true,
            Self::Usage { usage, .. } => {
                usage.input_tokens.is_some_and(|n| n >= 0)
                    && usage.output_tokens.is_some_and(|n| n >= 0)
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Settlement {
    pub estimated: bool,
}

#[derive(FromRow)]
struct Charge {
    state: String,
    decision_id: Uuid,
    run_id: Uuid,
    dispatch_fence: Option<i32>,
}

pub async fn settle(
    pool: &PgPool,
    receipt: Receipt,
    observation: Observation<'_>,
) -> ResultOf<Settlement> {
    reconcile(pool, receipt, Some(observation), false).await
}

/// Signal a limit at the worker's safe parking boundary, after committing
/// both the response checkpoint and its charge.
pub async fn settle_for_worker(
    pool: &PgPool,
    receipt: Receipt,
    observation: Observation<'_>,
) -> ResultOf<Settlement> {
    reconcile(pool, receipt, Some(observation), true).await
}

/// A lost lease cannot prove a dispatched call was free. Leave unused
/// authorizations in place for the next fence unless the run is terminal.
pub async fn recover_abandoned(
    pool: &PgPool,
    app: ApplicationId,
    run: RunId,
) -> Result<u64, StoreError> {
    let rows: Vec<(Uuid, Uuid, Uuid, Uuid)> = query_as(
        "SELECT root_id,node_id,id,operator_call_id FROM execution_charge
         WHERE (application_id,run_id)=($1,$2) AND kind='model' AND state IN ('authorized','dispatched')
         ORDER BY created_at,id")
        .bind(app.0).bind(run.0).fetch_all(pool).await?;
    let mut count = 0;
    for (root, node, id, call) in rows {
        let receipt = Receipt::new(
            Root {
                app: app.0,
                id: root,
            },
            node,
            id,
            call,
            None,
        );
        if matches!(
            reconcile(pool, receipt, None, false).await?,
            Outcome::Applied(_)
        ) {
            count += 1;
        }
    }
    Ok(count)
}

struct Accounts {
    reservation: super::super::Reservation,
    path: Vec<Node>,
    status: Option<(bool, Option<i32>)>,
    job: Option<Uuid>,
    charge: Charge,
}

async fn lock_accounts(tx: &mut Tx<'_>, receipt: Receipt) -> Result<Option<Accounts>, StoreError> {
    let root = receipt.root;
    let Some((tenant, actor)) = query_as::<_, (String, String)>(
        "SELECT tenant_id,actor_id FROM execution_root WHERE (application_id,id)=($1,$2)",
    )
    .bind(root.app)
    .bind(root.id)
    .fetch_optional(&mut **tx)
    .await?
    else {
        return Ok(None);
    };
    let scope = ActorScope {
        application_id: receipt.call.application_id,
        tenant_id: &tenant,
        actor_id: &actor,
    };
    let Some(reservation) = root.lock(tx, scope).await? else {
        return Ok(None);
    };
    let path = root.lineage(tx, receipt.node).await?;
    let Some(run) = path.first().and_then(|n| n.run_id) else {
        return Ok(None);
    };
    let status: Option<(bool, Option<i32>)> = query_as(
        "SELECT status IN ('succeeded','failed','cancelled','needs_attention'),
           CASE WHEN status='running' AND lease_expires_at>clock_timestamp() THEN fence END
         FROM run WHERE (application_id,id)=($1,$2) FOR NO KEY UPDATE",
    )
    .bind(root.app)
    .bind(run)
    .fetch_optional(&mut **tx)
    .await?;
    let job: Option<Uuid> =
        query_scalar("SELECT id FROM team_job WHERE (application_id,id)=($1,$2) FOR NO KEY UPDATE")
            .bind(root.app)
            .bind(root.id)
            .fetch_optional(&mut **tx)
            .await?;
    let Some(charge) = query_as::<_, Charge>(
        "SELECT c.state,
                c.decision_id,c.run_id,c.dispatch_fence
         FROM execution_charge c
         WHERE (c.application_id,c.root_id,c.id)=($1,$2,$3) AND c.kind='model' FOR UPDATE OF c",
    )
    .bind(root.app)
    .bind(root.id)
    .bind(receipt.id)
    .fetch_optional(&mut **tx)
    .await?
    else {
        return Ok(None);
    };
    Ok(Some(Accounts {
        reservation,
        path,
        status,
        job,
        charge,
    }))
}

async fn reconcile(
    pool: &PgPool,
    receipt: Receipt,
    observation: Option<Observation<'_>>,
    worker: bool,
) -> ResultOf<Settlement> {
    let root = receipt.root;
    let mut tx = pool.begin().await?;
    let Some(Accounts {
        reservation,
        path,
        status,
        job,
        charge,
    }) = lock_accounts(&mut tx, receipt).await?
    else {
        return Ok(Outcome::NotFound);
    };
    let abandoned = observation.is_none();
    let exact = observation.as_ref().is_some_and(Observation::exact);
    let correction = charge.state == "estimated";
    if (matches!(charge.state.as_str(), "measured" | "void") || correction)
        && !(correction && exact)
    {
        if worker && let Some(limit) = path[0].funding.spend_limit {
            return Ok(Outcome::AllocationExceeded(limit));
        }
        return Ok(Outcome::Replayed(Settlement {
            estimated: correction,
        }));
    }
    let unsent = charge.state == "authorized";
    if unsent
        && (!abandoned
            || status.is_some_and(|(terminal, _)| !terminal)
                && !path[0].released
                && !path[0].stopped)
        || abandoned
            && !unsent
            && status.is_some_and(|(_, live)| live.is_some() && live == charge.dispatch_fence)
    {
        return Ok(Outcome::Busy);
    }
    let void = unsent || matches!(observation, Some(Observation::Rejected));
    let estimated = !exact && !void;
    let evidence = if unsent {
        Some(Observation::Rejected)
    } else {
        observation
    };
    receipt.record(&mut tx, &charge, evidence).await?;
    let closed = reservation.state == "closed";
    let stopped = reservation.stopped || super::super::blocked(&path);
    let path = super::super::funding_path(&path);
    receipt
        .finish_counts(&mut tx, path, closed, &charge, void, job)
        .await?;
    receipt.finalize(&mut tx, void, estimated).await?;
    if !unsent {
        receipt.publish_spend(&mut tx, charge.run_id).await?;
    }
    let limit = if worker && !stopped {
        query_scalar::<_, Option<Dimension>>("SELECT execution_spend_limit($1,$2)")
            .bind(root.app)
            .bind(root.id)
            .fetch_one(&mut *tx)
            .await?
    } else {
        None
    };
    tx.commit().await?;
    if let Some(limit) = limit {
        return Ok(Outcome::AllocationExceeded(limit));
    }
    Ok(Outcome::Applied(Settlement { estimated }))
}

impl Receipt {
    async fn finalize(
        self,
        tx: &mut Tx<'_>,
        void: bool,
        estimated: bool,
    ) -> Result<(), StoreError> {
        let root = self.root;
        let state = if void {
            "void"
        } else if estimated {
            "estimated"
        } else {
            "measured"
        };
        query("UPDATE execution_charge SET state=$4,estimated=$5,settled_at=clock_timestamp(),revision=revision+1
           WHERE (application_id,root_id,id)=($1,$2,$3)")
        .bind(root.app).bind(root.id).bind(self.id).bind(state).bind(estimated).execute(&mut **tx).await?;
        let clock = root.sample(tx).await?;
        root.tick(tx, &clock, false).await?;
        Ok(())
    }

    async fn finish_counts(
        self,
        tx: &mut Tx<'_>,
        path: &[Node],
        closed: bool,
        charge: &Charge,
        void: bool,
        job: Option<Uuid>,
    ) -> Result<(), StoreError> {
        let root = self.root;
        self.apply(tx, path, closed, Dimension::ModelTurns, i64::from(!void))
            .await?;
        if charge.state == "authorized" {
            self.apply(tx, path, closed, Dimension::ModelAttempts, 0)
                .await?;
            query("UPDATE run SET model_calls=model_calls-1 WHERE (application_id,id)=($1,$2) AND model_calls>0")
            .bind(root.app).bind(charge.run_id).execute(&mut **tx).await?;
        }
        if void && let Some(id) = job {
            query("UPDATE team_job SET turns_left=coalesce((
                    SELECT free FROM execution_allocation WHERE (application_id,root_id,node_id,dimension)=($1,$2,$2,'model_turns')
                    ),turns_left+1) WHERE (application_id,id)=($1,$2)")
                .bind(root.app)
                .bind(id)
                .execute(&mut **tx)
                .await?;
        }
        Ok(())
    }
    async fn publish_spend(self, tx: &mut Tx<'_>, run: Uuid) -> Result<(), StoreError> {
        // A late correction can outlive the run or its event stream.
        query("WITH advanced AS (
            UPDATE run SET last_event_seq=last_event_seq+1
            WHERE (application_id,id)=($1,$2) AND status NOT IN ('succeeded','failed','cancelled')
            RETURNING last_event_seq)
            INSERT INTO run_event(application_id,run_id,seq,type,payload)
            SELECT $1,$2,last_event_seq,'spend.updated',jsonb_build_object(
                'executionRootId',$3::uuid,'executionNodeId',$4::uuid,'spend',execution_spend($1,$3,$4))
            FROM advanced")
            .bind(self.root.app).bind(run).bind(self.root.id).bind(self.node).execute(&mut **tx).await?;
        Ok(())
    }

    async fn record(
        self,
        tx: &mut Tx<'_>,
        charge: &Charge,
        observation: Option<Observation<'_>>,
    ) -> Result<(), StoreError> {
        let root = self.root;
        match observation {
            None => {
                query("UPDATE operator_model_call SET abandoned=true,finished_at=greatest(started_at,clock_timestamp())
                    WHERE (application_id,id)=($1,$2)").bind(root.app).bind(self.call.id).execute(&mut **tx).await?;
            }
            Some(Observation::Rejected) => {
                let zero = ModelCallUsage {
                    input_tokens: Some(0),
                    output_tokens: Some(0),
                    ..Default::default()
                };
                costs::finish_observed_call(
                    &mut **tx,
                    self.call,
                    &zero,
                    WebSearchUsage::default(),
                    None,
                    Completion::default(),
                )
                .await?;
            }
            Some(Observation::Usage {
                usage,
                search,
                estimated_output,
                completion,
                response,
            }) => {
                costs::finish_observed_call(
                    &mut **tx,
                    self.call,
                    usage,
                    search,
                    estimated_output,
                    completion,
                )
                .await?;
                if let Some(bytes) = response {
                    query("UPDATE execution_decision SET response=$5
                         WHERE (application_id,root_id,node_id,id)=($1,$2,$3,$4) AND response IS NULL
                           AND $6=(SELECT id FROM execution_charge
                               WHERE (application_id,root_id,node_id,decision_id)=($1,$2,$3,$4)
                               ORDER BY provider_attempt_number DESC LIMIT 1)")
                        .bind(root.app).bind(root.id).bind(self.node).bind(charge.decision_id).bind(bytes).bind(self.id)
                        .execute(&mut **tx).await?;
                }
            }
        }
        Ok(())
    }

    async fn apply(
        self,
        tx: &mut Tx<'_>,
        path: &[Node],
        closed: bool,
        dimension: Dimension,
        amount: i64,
    ) -> Result<(), StoreError> {
        let root = self.root;
        let Some((reserved, prior)) = query_as::<_, (i64, Option<i64>)>(
            "UPDATE execution_charge_amount SET settled=$5
             WHERE (application_id,root_id,charge_id,dimension)=($1,$2,$3,$4::text)
             RETURNING reserved,old.settled",
        )
        .bind(root.app)
        .bind(root.id)
        .bind(self.id)
        .bind(dimension)
        .bind(amount)
        .fetch_optional(&mut **tx)
        .await?
        else {
            return Ok(());
        };
        let pending = if prior.is_none() { reserved } else { 0 };
        let delta = amount - prior.unwrap_or(0);
        let refund = pending - delta;
        // Released nodes pass the refund through. Only the nearest eligible
        // owner can spend it, while higher ancestors track its unused share.
        let owner = path
            .iter()
            .position(|n| !closed && (!n.stopped || n.id == root.id))
            .unwrap_or(path.len());
        let ids: Vec<_> = path.iter().map(|n| n.id).collect();
        let updated = query(
            "UPDATE execution_allocation SET pending=pending-$5,consumed=consumed+$6,
              returned=returned+CASE WHEN mode='finite' AND array_position($4,node_id)<$7 THEN $8::bigint ELSE 0 END,
              free=free+CASE WHEN mode='finite' AND array_position($4,node_id)=$7 THEN $8 ELSE 0 END,
              allocated_below=allocated_below+CASE WHEN mode='finite' AND array_position($4,node_id)>$7 THEN $8 ELSE 0 END,
              revision=revision+1
             WHERE (application_id,root_id,dimension)=($1,$2,$3::text) AND node_id=ANY($4)")
            .bind(root.app).bind(root.id).bind(dimension).bind(&ids).bind(pending).bind(delta)
            .bind(i32::try_from(owner+1).map_err(|_|StoreError::LedgerInvariant)?).bind(refund)
            .execute(&mut **tx).await?;
        if updated.rows_affected() != ids.len() as u64 {
            return Err(StoreError::LedgerInvariant);
        }
        Ok(())
    }
}
