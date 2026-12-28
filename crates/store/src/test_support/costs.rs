use patina_contracts::admin::ModelCallUsage;
use sqlx::{PgPool, query_scalar};
use uuid::Uuid;

use crate::{
    StoreError,
    accounting::costs::{
        Completion, ModelCallId, Purpose, WebSearchUsage, finish_observed_call, insert_call,
    },
    run::fence::RunFence,
};

/// Insert a charge and its priced call for reports with arbitrary model and credential fixtures.
pub async fn seed_model_call(
    pool: &PgPool,
    run: RunFence,
    model: &str,
    subscription: bool,
) -> Result<ModelCallId, StoreError> {
    let mut tx = pool.begin().await?;
    let call_id = Uuid::now_v7();
    let charge_id = Uuid::now_v7();
    let node = query_scalar(
        "INSERT INTO execution_charge(application_id,root_id,id,node_id,kind,operation_key,request_digest,
             decision_id,provider_attempt_number,run_id,attempt_id,fence,operator_call_id,purpose,state,created_at,settled_at)
         SELECT r.application_id,r.execution_root_id,$4,r.execution_node_id,'model',$4::uuid::text,sha256(uuid_send($4)),
             uuidv7(),1,r.id,a.id,r.fence,$5,'main','measured',statement_timestamp(),statement_timestamp()
         FROM run r JOIN attempt a ON (a.run_id,a.fence)=(r.id,r.fence)
         WHERE (r.application_id,r.id,r.fence)=($1,$2,$3)
         RETURNING node_id")
        .bind(run.application_id.0).bind(run.run_id.0).bind(run.fence).bind(charge_id).bind(call_id)
        .fetch_one(&mut *tx).await?;
    let outcome = insert_call(
        &mut tx,
        run,
        model,
        subscription,
        true,
        None,
        Purpose::Main.into(),
        (call_id, node, charge_id),
    )
    .await?;
    let Some((_, _, Some(id), previous_prefix_bytes)) = outcome else {
        return Err(StoreError::LedgerInvariant);
    };
    tx.commit().await?;
    Ok(ModelCallId {
        application_id: run.application_id,
        id,
        previous_prefix_bytes,
    })
}

/// Record token usage for a seeded report call.
pub async fn finish_model_call(
    pool: &PgPool,
    call: ModelCallId,
    usage: &ModelCallUsage,
) -> Result<(), StoreError> {
    finish_observed_call(
        pool,
        call,
        usage,
        WebSearchUsage::default(),
        None,
        Completion::default(),
    )
    .await
}

/// Record token and web search usage for a seeded report call.
pub async fn finish_model_call_with_web_search(
    pool: &PgPool,
    call: ModelCallId,
    usage: &ModelCallUsage,
    web_search: WebSearchUsage,
) -> Result<(), StoreError> {
    finish_observed_call(pool, call, usage, web_search, None, Completion::default()).await
}
