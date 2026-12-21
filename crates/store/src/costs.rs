pub(crate) mod catalog;
pub(crate) mod credits;
pub mod delegation;
mod reports;

use patina_contracts::{
    ApplicationId,
    admin::{
        CreateModelPriceRevision, CreateSubscriptionFeeRevision, ModelCallUsage,
        ModelPriceRevision, SubscriptionFeeRevision, UsdAmount,
    },
};
use sqlx::{PgPool, query_scalar, types::Json};
use uuid::Uuid;

use crate::{
    StoreError,
    execution::{RunFence, lock_run_fence},
};

pub use credits::CallCreditEstimate;
pub use reports::{
    CACHE_RULE_VERSION, CACHE_THRESHOLD_PERCENT, CacheWarningBatch, cost_budgets, cost_report,
    evaluate_cache_warnings, run_cost_report, top_cost_runs,
};

macro_rules! model_price_json {
    () => {
        "jsonb_build_object('id', p.id, 'provider', p.provider, 'model', p.model,
           'effectiveFrom', p.effective_from, 'createdAt', p.created_at,
           'usdPerMillion', jsonb_build_object(
             'uncachedInput', trim_scale(p.uncached_input)::text, 'cacheRead', trim_scale(p.cache_read)::text,
             'cacheWrite', trim_scale(p.cache_write)::text, 'output', trim_scale(p.output)::text,
             'reasoning', trim_scale(p.reasoning)::text))"
    };
}

macro_rules! effective_model_price {
    ($provider:literal, $model:literal, $at:literal) => {
        concat!(
            " FROM operator_model_price p WHERE p.provider = ",
            $provider,
            " AND p.model = ",
            $model,
            " AND p.effective_from <= ",
            $at,
            " ORDER BY p.effective_from DESC LIMIT 1"
        )
    };
}
pub(crate) use effective_model_price;

pub(crate) fn has_catalog_price(provider: &str, model: &str) -> bool {
    catalog::fallback_prices(model).contains_key(provider)
}

macro_rules! subscription_fee_json {
    () => {
        "jsonb_build_object('id', f.id, 'accountId', f.account_id, 'accountName', f.account_name,
           'effectiveMonth', f.effective_month, 'monthlyFeeUsd', trim_scale(f.monthly_fee_usd)::text,
           'createdAt', f.created_at)"
    };
}
use subscription_fee_json;

pub async fn list_model_price_revisions(
    pool: &PgPool,
    provider: Option<&str>,
    model: Option<&str>,
) -> Result<Vec<ModelPriceRevision>, StoreError> {
    let rows: Vec<Json<ModelPriceRevision>> = query_scalar(concat!(
        "SELECT ",
        model_price_json!(),
        " FROM operator_model_price p
          WHERE ($1::text IS NULL OR p.provider = $1) AND ($2::text IS NULL OR p.model = $2)
          ORDER BY p.provider, p.model, p.effective_from DESC"
    ))
    .bind(provider)
    .bind(model)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|row| row.0).collect())
}

pub async fn create_model_price_revision(
    pool: &PgPool,
    input: &CreateModelPriceRevision,
) -> Result<Option<ModelPriceRevision>, StoreError> {
    let price = &input.usd_per_million;
    let row: Option<Json<ModelPriceRevision>> = query_scalar(concat!(
        "INSERT INTO operator_model_price AS p
           (provider, model, effective_from, uncached_input, cache_read, cache_write, output, reasoning)
         VALUES ($1, $2, $3, $4::text::numeric, $5::text::numeric, $6::text::numeric,
                 $7::text::numeric, $8::text::numeric)
         ON CONFLICT (provider, model, effective_from) DO NOTHING RETURNING ",
        model_price_json!()
    ))
    .bind(input.provider.as_str())
    .bind(&input.model)
    .bind(input.effective_from)
    .bind(price.uncached_input.as_str())
    .bind(price.cache_read.as_str())
    .bind(price.cache_write.as_str())
    .bind(price.output.as_str())
    .bind(price.reasoning.as_ref().map(UsdAmount::as_str))
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|row| row.0))
}

pub async fn list_subscription_fee_revisions(
    pool: &PgPool,
    account_id: Option<Uuid>,
) -> Result<Vec<SubscriptionFeeRevision>, StoreError> {
    let rows: Vec<Json<SubscriptionFeeRevision>> = query_scalar(concat!(
        "SELECT ",
        subscription_fee_json!(),
        " FROM operator_subscription_fee f WHERE ($1::uuid IS NULL OR f.account_id = $1)
          ORDER BY f.account_name, f.account_id, f.effective_month DESC"
    ))
    .bind(account_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|row| row.0).collect())
}

pub enum SubscriptionFeeWrite {
    Created(SubscriptionFeeRevision),
    Conflict,
    AccountNotFound,
}

pub async fn create_subscription_fee_revision(
    pool: &PgPool,
    input: &CreateSubscriptionFeeRevision,
) -> Result<SubscriptionFeeWrite, StoreError> {
    let (exists, row): (bool, Option<Json<SubscriptionFeeRevision>>) = sqlx::query_as(concat!(
        "WITH account AS (SELECT id, name FROM subscription_account WHERE id = $1),
         inserted AS (
           INSERT INTO operator_subscription_fee (account_id, account_name, effective_month, monthly_fee_usd)
           SELECT id, name, $2, $3::text::numeric FROM account
           ON CONFLICT (account_id, effective_month) DO NOTHING RETURNING *
         )
         SELECT EXISTS (SELECT 1 FROM account), (SELECT ", subscription_fee_json!(),
        " FROM inserted f)"
    ))
    .bind(input.account_id)
    .bind(input.effective_month)
    .bind(input.monthly_fee_usd.as_str())
    .fetch_one(pool)
    .await?;
    Ok(match row {
        Some(row) => SubscriptionFeeWrite::Created(row.0),
        None if exists => SubscriptionFeeWrite::Conflict,
        None => SubscriptionFeeWrite::AccountNotFound,
    })
}

pub enum ModelCall {
    Started(ModelCallId),
    CancelRequested,
    FenceLost,
    DeadlineExceeded,
    LimitExceeded,
    ProfileRevoked,
    CreditDeferred,
    CreditExhausted(chrono::DateTime<chrono::Utc>),
    SearchUnpriced,
}

#[derive(Clone, Copy)]
pub struct ModelCallId {
    pub(crate) application_id: ApplicationId,
    pub(crate) id: Uuid,
    pub(crate) credit_metered: bool,
    pub previous_prefix_bytes: Option<i64>,
}

impl ModelCallId {
    #[must_use]
    pub fn credit_metered(self) -> bool {
        self.credit_metered
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WebSearchUsage {
    pub requests: Option<i64>,
    pub grounded_prompts: Option<i64>,
}

pub(crate) async fn check_delivery(
    conn: &mut sqlx::PgConnection,
    run: RunFence,
) -> Result<Option<ModelCall>, StoreError> {
    let state = sqlx::query_as::<_, (bool, bool)>(
        "SELECT r.lease_expires_at>clock_timestamp(),
            ((r.execution_deadline_at>clock_timestamp() OR (r.execution_deadline_at IS NULL AND r.paused_budget IS NULL)) AND
             (x.run_id IS NULL OR workflow_deadline(j.deadline_at,j.paused_budget)>clock_timestamp())) IS TRUE
         FROM run r LEFT JOIN team_turn x ON (x.application_id,x.run_id)=(r.application_id,r.id)
         LEFT JOIN team_job j ON (j.application_id,j.id)=(x.application_id,x.root_id)
         WHERE (r.application_id,r.id,r.fence)=($1,$2,$3) AND r.status='running'",
    )
    .bind(run.application_id.0).bind(run.run_id.0).bind(run.fence).fetch_optional(conn).await?;
    Ok(match state {
        None | Some((false, _)) => Some(ModelCall::FenceLost),
        Some((true, false)) => Some(ModelCall::DeadlineExceeded),
        Some((true, true)) => None,
    })
}

#[derive(Clone, Copy)]
pub enum Purpose {
    Main,
    Compaction,
    LoopSummary,
    LimitSummary,
    TruncationRecovery,
    Delegate,
    WorkflowStep,
    TeamTurn,
}

impl Purpose {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Main => "main",
            Self::Compaction => "compaction",
            Self::LoopSummary => "loop_summary",
            Self::LimitSummary => "limit_summary",
            Self::TruncationRecovery => "truncation_recovery",
            Self::Delegate => "delegate",
            Self::WorkflowStep => "workflow_step",
            Self::TeamTurn => "team_turn",
        }
    }
}

#[derive(Clone, Copy)]
pub struct Generation {
    pub(crate) purpose: Purpose,
    pub(crate) id: Option<[u8; 32]>,
    pub compacted: bool,
}

impl Purpose {
    #[must_use]
    pub fn generation(self, run: RunFence, step: i64, scope: &str) -> Generation {
        use sha2::{Digest, Sha256};
        // Recovery advances the ledger step but still owes the original answer.
        let family = match self {
            Self::Main | Self::WorkflowStep | Self::TeamTurn | Self::TruncationRecovery => "answer",
            _ => self.label(),
        };
        let mut hash = Sha256::new();
        hash.update(run.run_id.0.as_bytes());
        hash.update(step.to_be_bytes());
        hash.update(family);
        hash.update(scope);
        Generation {
            purpose: self,
            id: Some(hash.finalize().into()),
            compacted: false,
        }
    }
}

impl From<Purpose> for Generation {
    fn from(purpose: Purpose) -> Self {
        Self {
            purpose,
            id: None,
            compacted: false,
        }
    }
}

pub async fn start_model_call(
    pool: &PgPool,
    run: RunFence,
    model: &str,
    subscription: bool,
) -> Result<ModelCall, StoreError> {
    start_call(
        pool,
        run,
        model,
        subscription,
        None,
        None,
        Purpose::Main.into(),
    )
    .await
}

/// Authorizes the next outbound call under its run fence, from a delegated
/// slice when `delegation` names one.
///
/// # Errors
/// Returns an error if PostgreSQL fails.
pub async fn authorize_call(
    pool: &PgPool,
    run: RunFence,
    model: &str,
    estimate: CallCreditEstimate,
    subscription: bool,
    delegation: Option<Uuid>,
    generation: Generation,
) -> Result<ModelCall, StoreError> {
    start_call(
        pool,
        run,
        model,
        subscription,
        Some(estimate),
        delegation,
        generation,
    )
    .await
}

/// Authorizes the next outbound API-key call under its run fence.
///
/// # Errors
/// Returns an error if PostgreSQL fails.
pub async fn authorize_model_call(
    pool: &PgPool,
    run: RunFence,
    model: &str,
    estimate: CallCreditEstimate,
) -> Result<ModelCall, StoreError> {
    authorize_call(
        pool,
        run,
        model,
        estimate,
        false,
        None,
        Purpose::Main.into(),
    )
    .await
}

pub(crate) async fn count_exceeds_limit(
    conn: &mut sqlx::PgConnection,
    run: RunFence,
    final_summary: bool,
) -> Result<bool, StoreError> {
    // Count under the same fence as the cost row. On the first call after
    // migration, include earlier attempts and this transaction's insert.
    Ok(sqlx::query_scalar(
        "UPDATE run r SET retry_provider=false, model_calls = coalesce(r.model_calls + 1, (
                 SELECT count(*) FROM operator_model_call c
                 WHERE (c.application_id,c.run_id)=(r.application_id,r.id)))
             FROM session s LEFT JOIN profile_revision p
               ON (p.profile_id,p.revision)=(s.profile_id,s.profile_revision)
             WHERE (r.application_id,r.id,r.fence)=($1,$2,$3)
               AND (s.application_id,s.id)=(r.application_id,r.session_id)
             RETURNING (r.model_calls > p.max_model_calls::bigint + r.extra_model_calls + $4::bool::int) IS TRUE",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(final_summary)
    .fetch_one(conn)
    .await?)
}

async fn discard_deferred_call(
    conn: &mut sqlx::PgConnection,
    run: RunFence,
    id: Uuid,
) -> Result<(), StoreError> {
    // Keep the hold exchange, but no provider call has started.
    sqlx::query("WITH deferred AS (
                        DELETE FROM operator_model_call WHERE application_id=$1 AND id=$2 AND run_id=$3
                        RETURNING application_id,run_id)
                    UPDATE run r SET model_calls=model_calls-1 FROM deferred d
                    WHERE (r.application_id,r.id,r.fence)=(d.application_id,d.run_id,$4)")
                    .bind(run.application_id.0).bind(id).bind(run.run_id.0).bind(run.fence)
                    .execute(conn).await?;
    Ok(())
}

const START_MODEL_CALL_SQL: &str = concat!(
        "WITH active AS MATERIALIZED (
           SELECT r.application_id, s.tenant_id, r.id AS run_id, a.id AS attempt_id,
                  r.cancel_requested_at IS NOT NULL AS cancelled, r.feature, r.tags, r.execution_policy_version,r.experiment_variant_id,
                  coalesce(r.execution_root_id, prior_run_root(r.application_id,r.id)) AS execution_root_id,
                  NOT ($7::boolean OR (r.execution_deadline_at > clock_timestamp() OR (r.execution_deadline_at IS NULL AND r.paused_budget IS NULL))) AS past_deadline,
                  CASE WHEN $5 THEN a.subscription_account_id ELSE a.provider_key_id END AS credential_id,
                  CASE WHEN $5 THEN sub.name ELSE k.name END AS credential_name,
                  CASE WHEN $5 THEN 'subscription' ELSE 'api_key' END AS credential_kind,
                  COALESCE(k.provider, subscription_cost_provider(sub.provider), 'openai') AS provider, statement_timestamp() AS started_at
           FROM run r
           JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
           JOIN attempt a ON (a.run_id, a.fence) = (r.id, r.fence)
           LEFT JOIN provider_key k ON k.id = a.provider_key_id AND NOT $5
           LEFT JOIN subscription_account sub ON sub.id = a.subscription_account_id AND $5
           WHERE (r.application_id, r.id, r.fence) = ($1, $2, $3)
             AND r.status = 'running' AND r.lease_expires_at > clock_timestamp()
             AND a.ended_at IS NULL
         ), priced AS (
           SELECT a.*, CASE WHEN NOT $5 THEN (SELECT p.id",
           effective_model_price!("a.provider", "$4", "a.started_at"),
           ") END AS price_revision_id
           FROM active a WHERE NOT a.cancelled AND NOT a.past_deadline
         ), inserted AS (
           INSERT INTO operator_model_call
             (application_id, tenant_id, run_id, attempt_id, started_at, provider, model,
              credential_kind, credential_id, credential_name, price_revision_id, catalog_prices, feature, tags, delegation_id,execution_policy_version,experiment_variant_id,execution_root_id,purpose,generation_id,context_compacted,id,execution_node_id,execution_charge_id)
           SELECT a.application_id, a.tenant_id, a.run_id, a.attempt_id, a.started_at, a.provider, $4,
                  a.credential_kind, a.credential_id, a.credential_name, a.price_revision_id,
                  CASE WHEN a.price_revision_id IS NULL THEN $6::jsonb -> a.provider END,
                  a.feature, a.tags, $8, a.execution_policy_version,a.experiment_variant_id,a.execution_root_id,$9,$10,$11,coalesce($12,uuidv7()),$13,$14
           FROM priced a RETURNING id
         )
         SELECT a.cancelled, a.past_deadline, (SELECT id FROM inserted),
           (SELECT prefix_bytes FROM operator_model_call
            WHERE (application_id,run_id)=($1,$2) ORDER BY started_at DESC,id DESC LIMIT 1)
         FROM active a",
    );

async fn start_call(
    pool: &PgPool,
    run: RunFence,
    model: &str,
    subscription: bool,
    estimate: Option<CallCreditEstimate>,
    delegation: Option<Uuid>,
    generation: Generation,
) -> Result<ModelCall, StoreError> {
    let mut tx = pool.begin().await?;
    if !crate::execution::workflow_dispatch_allowed(&mut tx, run).await? {
        return Ok(ModelCall::CancelRequested);
    }
    lock_run_fence(&mut tx, run).await?;
    match crate::execution::profile_granted(&mut tx, run).await? {
        None => return Ok(ModelCall::FenceLost),
        Some(false) => return Ok(ModelCall::ProfileRevoked),
        Some(true) => {}
    }
    let purpose = generation.purpose;
    let outcome = insert_call(
        &mut tx,
        run,
        model,
        subscription,
        estimate.is_none(),
        delegation,
        generation,
        None,
    )
    .await?;
    let mut credit_metered = false;
    if let Some((false, false, Some(id), _)) = outcome {
        if count_exceeds_limit(&mut tx, run, matches!(purpose, Purpose::LimitSummary)).await? {
            return Ok(ModelCall::LimitExceeded);
        }
        if let Some(refusal) = crate::teams::charge_turn(&mut tx, run).await? {
            return Ok(refusal);
        }
        let authorization = if let Some(estimate) = estimate {
            credits::authorize(&mut tx, run, id, estimate, delegation).await?
        } else {
            credits::Authorization::Allowed { metered: false }
        };
        // Renewal cannot acquire our run lock while we wait on team and
        // credit rows. Recheck both clocks before committing any exchange.
        if let Some(refusal) = check_delivery(&mut tx, run).await? {
            return Ok(refusal);
        }
        match authorization {
            credits::Authorization::Allowed { metered } => credit_metered = metered,
            credits::Authorization::Deferred => {
                discard_deferred_call(&mut tx, run, id).await?;
                tx.commit().await?;
                return Ok(ModelCall::CreditDeferred);
            }
            credits::Authorization::Exhausted(at) => return Ok(ModelCall::CreditExhausted(at)),
            credits::Authorization::SearchUnpriced => return Ok(ModelCall::SearchUnpriced),
        }
    }
    tx.commit().await?;
    match outcome {
        Some((false, false, Some(id), previous_prefix_bytes)) => {
            Ok(ModelCall::Started(ModelCallId {
                previous_prefix_bytes,
                application_id: run.application_id,
                id,
                credit_metered,
            }))
        }
        Some((true, _, _, _)) => Ok(ModelCall::CancelRequested),
        Some((false, true, _, _)) => Ok(ModelCall::DeadlineExceeded),
        None => Ok(ModelCall::FenceLost),
        Some((false, false, None, _)) => Err(StoreError::Query(sqlx::Error::Protocol(
            "model call id missing after insert".into(),
        ))),
    }
}

const FINISH_MODEL_CALL_SQL: &str = "WITH target AS (
       SELECT c.id, c.provider, c.model, c.credential_kind, c.price_revision_id,
              c.catalog_prices,
              $10::jsonb -> CASE c.provider
                WHEN 'openai' THEN 'openai'
                WHEN 'anthropic' THEN 'anthropic'
                WHEN 'gemini' THEN
                  CASE
                    WHEN (regexp_match(
                            lower(regexp_replace(c.model, '^.*/', '')),
                            '^gemini-([0-9]{1,9})'
                          ))[1]::int >= 3
                      THEN 'gemini_3_plus'
                    WHEN lower(regexp_replace(c.model, '^.*/', '')) LIKE 'gemini-2.5%'
                      THEN 'gemini_2_5'
                  END
              END AS search_rate
       FROM operator_model_call c
       WHERE c.application_id = $1 AND c.id = $2
         AND (c.finished_at IS NULL OR (
             $3::bigint IS NOT NULL AND $6::bigint IS NOT NULL
             AND (c.execution_charge_id IS NOT NULL OR EXISTS (SELECT 1 FROM model_call_credit h
                         WHERE (h.application_id, h.call_id) = (c.application_id, c.id)
                            AND (h.committed IS NULL OR h.estimated)))
         ))
     ), priced AS (
       SELECT t.id,
              CASE
                WHEN $8::bigint IS NULL AND $9::bigint IS NULL THEN NULL::numeric
                WHEN t.credential_kind = 'subscription' THEN 0::numeric
                WHEN t.search_rate IS NULL THEN NULL::numeric
                WHEN (t.search_rate ->> 'per_prompt')::boolean THEN
                  COALESCE(
                    $9::bigint,
                    CASE WHEN COALESCE($8::bigint, 0) > 0 THEN 1::bigint ELSE 0::bigint END
                  )::numeric
                    * (t.search_rate ->> 'usd_per_thousand')::numeric * 0.001::numeric
                ELSE
                  COALESCE($8::bigint, 0)::numeric
                    * (t.search_rate ->> 'usd_per_thousand')::numeric * 0.001::numeric
              END AS search_cost_usd,
              (
                SELECT CASE WHEN $3::bigint IS NOT NULL AND $6::bigint IS NOT NULL
                       AND ($4::bigint IS NOT NULL OR $3 = 0 OR p.cache_read = p.uncached_input)
                       AND ($5::bigint IS NOT NULL OR $3 = 0 OR p.cache_write = p.uncached_input
                            OR (t.provider = 'openai' AND p.cache_write = 0))
                       AND $3::numeric >= COALESCE($4, 0)::numeric + COALESCE($5, 0)::numeric
                       AND (p.reasoning IS NULL OR p.reasoning = p.output OR $6 = 0 OR $7 BETWEEN 0 AND $6)
                       AND ($7::bigint IS NULL OR $7 <= $6)
                  THEN (
                    ($3::numeric - COALESCE($4, 0) - COALESCE($5, 0)) * p.uncached_input
                    + COALESCE($4, 0) * p.cache_read + COALESCE($5, 0) * p.cache_write
                    + $6 * p.output + COALESCE($7, 0) * (COALESCE(p.reasoning, p.output) - p.output)
                  ) * 0.000001::numeric
                  END
                FROM (
                  SELECT uncached_input, cache_read, cache_write, output, reasoning
                  FROM operator_model_price WHERE id = t.price_revision_id
                  UNION ALL
                  (SELECT tier.uncached_input, tier.cache_read, tier.cache_write, tier.output, NULL::numeric
                   FROM jsonb_to_recordset(t.catalog_prices) AS tier(
                       above_input_tokens numeric, uncached_input numeric, cache_read numeric,
                       cache_write numeric, output numeric)
                   WHERE tier.above_input_tokens IS NULL OR $3::numeric > tier.above_input_tokens
                   ORDER BY tier.above_input_tokens DESC NULLS LAST LIMIT 1)
                ) p
              ) AS token_cost_usd
       FROM target t
     )
     UPDATE operator_model_call c SET
       finished_at = GREATEST(clock_timestamp(), c.started_at), abandoned = false,
       input_tokens = $3::bigint, cache_read_tokens = $4::bigint, cache_write_tokens = $5::bigint,
       output_tokens = $6::bigint, reasoning_tokens = $7::bigint,
        recovery_estimated_output_tokens = $11::bigint,
       finish_reasons = coalesce(c.finish_reasons, $12),
       stop_reason = coalesce(c.stop_reason, $13),
       truncated = coalesce(c.truncated, $14),
       grounded_prompts = coalesce($9::bigint, c.grounded_prompts),
       web_search_requests = CASE WHEN c.finished_at IS NOT NULL AND $8::bigint IS NULL
                                  THEN c.web_search_requests ELSE $8::bigint END,
       web_search_cost_usd = CASE WHEN c.finished_at IS NOT NULL AND $8::bigint IS NULL
                                  THEN c.web_search_cost_usd ELSE priced.search_cost_usd END,
       cost_usd = CASE
         WHEN priced.token_cost_usd IS NOT NULL THEN
           priced.token_cost_usd + COALESCE(CASE WHEN c.finished_at IS NOT NULL AND $8::bigint IS NULL
                                                 THEN c.web_search_cost_usd
                                                 ELSE priced.search_cost_usd END, 0)
       END
     FROM priced
     WHERE c.application_id = $1 AND c.id = priced.id
       AND (c.finished_at IS NULL OR (
           (c.input_tokens IS NULL OR c.output_tokens IS NULL)
           AND $3::bigint IS NOT NULL AND $6::bigint IS NOT NULL
       ))";

/// Cancellation while awaiting stream headers leaves usage unknown.
pub async fn interrupt_model_call(pool: &PgPool, call: ModelCallId) -> Result<(), StoreError> {
    finish_observed_call(
        pool,
        call,
        &ModelCallUsage::default(),
        WebSearchUsage::default(),
        None,
        Completion {
            stop: Some("interrupted"),
            ..Completion::default()
        },
    )
    .await
}

pub async fn finish_model_call(
    pool: &PgPool,
    call: ModelCallId,
    usage: &ModelCallUsage,
) -> Result<(), StoreError> {
    finish_model_call_with_web_search(pool, call, usage, WebSearchUsage::default()).await
}

/// Records a prompt-cost estimate before a request can leave the worker. Exact provider
/// usage replaces it when available. USD limits use the estimate after settlement when usage is missing.
///
/// # Errors
/// Returns an error if PostgreSQL fails.
pub async fn reserve_recovery_cost(
    pool: impl sqlx::PgExecutor<'_>,
    call: ModelCallId,
    input_tokens: i64,
) -> Result<(), StoreError> {
    sqlx::query(
        "UPDATE operator_model_call c SET recovery_estimated_input_tokens = $3::bigint,
           recovery_estimated_cost_usd = $3::numeric * 0.000001::numeric * (
             SELECT uncached_input FROM operator_model_price WHERE id = c.price_revision_id
             UNION ALL (
                 SELECT tier.uncached_input FROM jsonb_to_recordset(c.catalog_prices) AS tier(
                     above_input_tokens numeric, uncached_input numeric)
                 WHERE tier.above_input_tokens IS NULL OR $3::numeric > tier.above_input_tokens
                 ORDER BY tier.above_input_tokens DESC NULLS LAST LIMIT 1
             )
         ) WHERE (c.application_id, c.id) = ($1, $2) AND c.finished_at IS NULL
              AND $3::bigint >= 0",
    )
    .bind(call.application_id.0)
    .bind(call.id)
    .bind(input_tokens)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn finish_model_call_with_web_search(
    pool: &PgPool,
    call: ModelCallId,
    usage: &ModelCallUsage,
    web_search: WebSearchUsage,
) -> Result<(), StoreError> {
    finish_model_call_with_estimate(pool, call, usage, web_search, None).await
}

pub async fn finish_model_call_with_estimate(
    pool: &PgPool,
    call: ModelCallId,
    usage: &ModelCallUsage,
    web_search: WebSearchUsage,
    estimated_output_tokens: Option<i64>,
) -> Result<(), StoreError> {
    finish_observed_call(
        pool,
        call,
        usage,
        web_search,
        estimated_output_tokens,
        Completion::default(),
    )
    .await
}

#[derive(Default)]
pub struct Completion {
    pub reasons: Option<Vec<String>>,
    pub stop: Option<&'static str>,
    pub truncated: Option<bool>,
}

pub struct PrefixEvidence {
    pub sha256: [u8; 32],
    pub bytes: i64,
    pub prior_length_sha256: Option<[u8; 32]>,
    pub tools_sha256: [u8; 32],
    pub settings_sha256: [u8; 32],
    pub transport_retries: Vec<&'static str>,
}

pub async fn record_prefix(
    pool: &PgPool,
    call: ModelCallId,
    prefix: PrefixEvidence,
) -> Result<(), StoreError> {
    sqlx::query(
        "UPDATE operator_model_call SET prefix_sha256=$3,prefix_bytes=$4,
                 prior_length_sha256=$5,tools_sha256=$6,settings_sha256=$7,transport_retries=$8
                 WHERE application_id=$1 AND id=$2",
    )
    .bind(call.application_id.0)
    .bind(call.id)
    .bind(hex::encode(prefix.sha256))
    .bind(prefix.bytes)
    .bind(prefix.prior_length_sha256.map(hex::encode))
    .bind(hex::encode(prefix.tools_sha256))
    .bind(hex::encode(prefix.settings_sha256))
    .bind(prefix.transport_retries)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn finish_observed_call(
    pool: impl sqlx::PgExecutor<'_>,
    call: ModelCallId,
    usage: &ModelCallUsage,
    web_search: WebSearchUsage,
    estimated_output_tokens: Option<i64>,
    completion: Completion,
) -> Result<(), StoreError> {
    // The call id comes from a fenced start. Usage can arrive after the lease ends.
    sqlx::query(FINISH_MODEL_CALL_SQL)
        .bind(call.application_id.0)
        .bind(call.id)
        .bind(usage.input_tokens.filter(|value| *value >= 0))
        .bind(usage.cache_read_tokens.filter(|value| *value >= 0))
        .bind(usage.cache_write_tokens.filter(|value| *value >= 0))
        .bind(usage.output_tokens.filter(|value| *value >= 0))
        .bind(usage.reasoning_tokens.filter(|value| *value >= 0))
        .bind(web_search.requests.filter(|value| *value >= 0))
        .bind(web_search.grounded_prompts.filter(|value| *value >= 0))
        .bind(Json(catalog::web_search_rates()))
        .bind(estimated_output_tokens.filter(|value| *value >= 0))
        .bind(completion.reasons)
        .bind(completion.stop)
        .bind(completion.truncated)
        .execute(pool)
        .await?;
    Ok(())
}

pub(crate) type CallStart = (bool, bool, Option<Uuid>, Option<i64>);

#[expect(
    clippy::too_many_arguments,
    reason = "shared operator insert for legacy and ledger calls"
)]
pub(crate) async fn insert_call(
    conn: &mut sqlx::PgConnection,
    run: RunFence,
    model: &str,
    subscription: bool,
    skip_deadline: bool,
    delegation: Option<Uuid>,
    generation: Generation,
    receipt: Option<(Uuid, Uuid, Uuid)>,
) -> Result<Option<CallStart>, StoreError> {
    let catalog_prices = (!subscription).then(|| Json(catalog::fallback_prices(model)));
    let purpose = generation.purpose;
    let outcome: Option<(bool, bool, Option<Uuid>, Option<i64>)> =
        sqlx::query_as(START_MODEL_CALL_SQL)
            .bind(run.application_id.0)
            .bind(run.run_id.0)
            .bind(run.fence)
            .bind(model)
            .bind(subscription)
            .bind(catalog_prices)
            .bind(skip_deadline)
            .bind(delegation)
            .bind(purpose.label())
            .bind(generation.id.map(hex::encode))
            .bind(generation.compacted)
            .bind(receipt.map(|r| r.0))
            .bind(receipt.map(|r| r.1))
            .bind(receipt.map(|r| r.2))
            .fetch_optional(conn)
            .await?;
    Ok(outcome)
}
