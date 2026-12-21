use chrono::{DateTime, TimeDelta, Utc};
use patina_contracts::{RunId, SessionId};
use sqlx::{Acquire, FromRow, query, query_as, query_scalar};
use uuid::Uuid;

use crate::{
    credits::lock_current_credit_budget,
    execution::ROOT_LEDGER,
    sessions::{ActorScope, AdmissionLock, lock_application_for_admission},
};

use super::{Amounts, Dimension, Outcome, ResultOf, Root, Tx, finish};

#[derive(Default, Clone)]
pub struct Limits {
    pub amounts: Amounts,
    pub max_usd: Option<f64>,
    pub execution_us: Option<i64>,
    pub wall_us: Option<i64>,
    pub human_wait_us: Option<i64>,
    pub max_depth: Option<i32>,
    pub max_parallel: Option<i32>,
}

impl From<patina_contracts::v1::ResourceLimits> for Limits {
    fn from(l: patina_contracts::v1::ResourceLimits) -> Self {
        Self {
            max_usd: l.max_usd,
            amounts: [
                (
                    Dimension::ModelAttempts,
                    l.max_model_attempts.map(i64::from),
                ),
                (Dimension::ModelTurns, l.max_model_turns.map(i64::from)),
            ]
            .into_iter()
            .filter_map(|(d, n)| Some((d, n?)))
            .collect(),
            execution_us: l.execution_ms.map(|v| v.saturating_mul(1000)),
            wall_us: l.wall_ms.map(|v| v.saturating_mul(1000)),
            human_wait_us: l.human_wait_ms.map(|v| v.saturating_mul(1000)),
            max_depth: l.max_depth,
            max_parallel: l.max_parallel,
        }
    }
}

pub struct RootAdmission<'a> {
    pub session: SessionId,
    pub key: &'a str,
    pub request_digest: &'a [u8],
    pub policy_digest: &'a [u8],
    pub authority_digest: &'a [u8],
    pub experiment_variant: Option<&'a str>,
    pub profile: Limits,
    pub request: Limits,
}

#[derive(FromRow)]
struct Defaults {
    attempts: Option<i32>,
    turns: Option<i32>,
    max_usd: Option<f64>,
    execution_us: Option<i64>,
    wall_us: Option<i64>,
    human_wait_us: Option<i64>,
    max_depth: Option<i32>,
    max_parallel: Option<i32>,
}

impl Defaults {
    fn amounts(&self) -> Amounts {
        let mut amounts = Amounts::new();
        for (dimension, limit) in [
            (Dimension::ModelAttempts, self.attempts),
            (Dimension::ModelTurns, self.turns),
        ] {
            if let Some(n) = limit {
                amounts.insert(dimension, i64::from(n));
            }
        }
        amounts
    }
}

fn narrow<T: Ord>(default: T, profile: Option<T>, request: Option<T>) -> T {
    profile.into_iter().chain(request).fold(default, T::min)
}

pub async fn admit_root(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    input: &RootAdmission<'_>,
) -> ResultOf<RunId> {
    admit_version(tx, scope, input, ROOT_LEDGER, false, false, None).await
}

/// Mark a newly funded root in its admission transaction, before any caller
/// can be claimed. A refusal requires rolling back the root admission.
pub async fn mark_nested_workflow_root(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    root_id: Uuid,
) -> ResultOf<()> {
    let mut save = tx.begin().await?;
    let result = query(
        "UPDATE execution_root SET requires_nested_workflow=true
         WHERE (application_id,id,tenant_id,actor_id)=($1,$2,$3,$4) AND state='open'",
    )
    .bind(scope.application_id.0)
    .bind(root_id)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .execute(&mut *save)
    .await;
    let outcome = match result {
        Ok(row) if row.rows_affected() == 1 => Ok(Outcome::Applied(())),
        Ok(_) => Ok(Outcome::NotFound),
        Err(sqlx::Error::Database(error))
            if error.constraint() == Some("nested_workflow_fleet_ready") =>
        {
            Ok(Outcome::Unavailable)
        }
        Err(error) => Err(error.into()),
    };
    finish(save, outcome).await
}

pub(crate) async fn admit_version(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    input: &RootAdmission<'_>,
    policy: &str,
    requires_nested_workflow: bool,
    requires_planning: bool,
    team: Option<&patina_contracts::v1::TeamLimits>,
) -> ResultOf<RunId> {
    let mut save = tx.begin().await?;
    let result = admit(&mut save, scope, input, policy, requires_planning, team).await;
    // Run admissions can commit a refusal. Keep root creation and the fleet
    // trigger in the same savepoint so a racing downgrade leaves no root.
    if requires_nested_workflow
        && let Ok(Outcome::Applied(id)) = &result
        && !matches!(
            mark_nested_workflow_root(&mut save, scope, id.0).await?,
            Outcome::Applied(())
        )
    {
        return finish(save, Ok(Outcome::Unavailable)).await;
    }
    finish(save, result).await
}

async fn admit(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    input: &RootAdmission<'_>,
    policy: &str,
    requires_planning: bool,
    team: Option<&patina_contracts::v1::TeamLimits>,
) -> ResultOf<RunId> {
    lock_application_for_admission(tx, scope.application_id, AdmissionLock::Exclusive).await?;
    let Some(defaults) = defaults(tx, scope, Some(input.session)).await? else {
        return Ok(Outcome::NotFound);
    };
    let key = format!("{}:{}", input.session.0, input.key);
    if let Some((id, digest)) = receipt(tx, scope, &key).await? {
        return Ok(if digest == input.request_digest {
            Outcome::Replayed(RunId(id))
        } else {
            Outcome::Conflict
        });
    }

    fund(
        tx,
        scope,
        defaults,
        Funding {
            policy,
            shared: policy == crate::execution::AUTHORITY,
            requires_planning,
            key: &key,
            digest: input.request_digest,
            policy_digest: input.policy_digest,
            authority_digest: input.authority_digest,
            variant: input.experiment_variant,
            profile: &input.profile,
            request: &input.request,
            workflow: None,
            team,
        },
    )
    .await
}

struct Funding<'a> {
    policy: &'a str,
    shared: bool,
    requires_planning: bool,
    key: &'a str,
    digest: &'a [u8],
    policy_digest: &'a [u8],
    authority_digest: &'a [u8],
    variant: Option<&'a str>,
    profile: &'a Limits,
    request: &'a Limits,
    workflow: Option<(DateTime<Utc>, i32, bool)>,
    team: Option<&'a patina_contracts::v1::TeamLimits>,
}

impl Funding<'_> {
    fn kind_and_counters(&self) -> (&'static str, Option<serde_json::Value>) {
        if let Some(team) = self.team {
            (
                "team_job",
                Some(serde_json::json!({"tasks":team.max_tasks,"messages":team.max_messages})),
            )
        } else if let Some((_, n, _)) = self.workflow {
            ("workflow", Some(serde_json::json!({"invocations":n})))
        } else {
            ("run", None)
        }
    }
}

pub(crate) async fn admit_workflow(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    key: &str,
    digest: &[u8],
    request: &patina_contracts::v1::SubmitWorkflowRequest,
    (limits, bound): (&patina_contracts::v1::WorkflowLimits, usize),
    (binding, requires_planning): (&patina_runtime::authority::Authority, bool),
) -> ResultOf<Uuid> {
    let Some(defaults) = defaults(tx, scope, None).await? else {
        return Ok(Outcome::Unavailable);
    };
    let mut caps = Limits::from(request.resource_limits.unwrap_or_default());
    let Ok(parallel) = i32::try_from(limits.max_parallel) else {
        return Ok(Outcome::InvalidLimits);
    };
    caps.max_parallel = Some(caps.max_parallel.map_or(parallel, |n| n.min(parallel)));
    let Ok(deadline) = request.deadline_at.parse() else {
        return Ok(Outcome::InvalidLimits);
    };
    let Ok(invocations) = i32::try_from(limits.max_invocations) else {
        return Ok(Outcome::InvalidLimits);
    };
    let hash = binding.digest()?;
    let policy_digest:Vec<u8>=query_scalar("SELECT sha256(convert_to(jsonb_build_array(execution_policy_version,root_max_usd,root_execution_limit_us,root_wall_limit_us,root_human_wait_limit_us,root_max_depth,root_max_parallel,root_max_model_attempts,root_max_model_turns,root_max_invocations,root_max_invocation_attempts,root_max_children,root_max_descendants,root_max_workflow_calls,root_max_tasks,root_max_messages,$2::bytea,$3::bytea)::text,'UTF8')) FROM application WHERE id=$1")
        .bind(scope.application_id.0).bind(digest).bind(&hash[..]).fetch_one(&mut **tx).await?;
    let mut save = tx.begin().await?;
    let result = fund(
        &mut save,
        scope,
        defaults,
        Funding {
            policy: crate::execution::AUTHORITY,
            shared: true,
            requires_planning,
            key,
            digest,
            policy_digest: &policy_digest,
            authority_digest: &hash,
            variant: request.experiment_variant_id.as_deref(),
            profile: &Limits::default(),
            request: &caps,
            workflow: Some((deadline, invocations, bound > 0)),
            team: None,
        },
    )
    .await;
    let result = finish(save, result).await?;
    let Outcome::Applied(RunId(id)) = result else {
        return result.refusal();
    };
    super::authority::bind(tx, scope.application_id.0, id, id, binding).await?;
    Ok(Outcome::Applied(id))
}

async fn coordination_ready(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
) -> Result<bool, crate::StoreError> {
    let Some(app) = crate::admin::applications::find_application(tx, scope.application_id).await?
    else {
        return Ok(false);
    };
    Ok(
        app.execution_policy_version.as_deref() == Some(crate::execution::AUTHORITY)
            && app.valid_defaults()
            && crate::execution::ledger_fleet_ready(tx).await?,
    )
}

#[expect(
    clippy::too_many_lines,
    reason = "Resolve both ledger formats and insert the root and its first node in one savepoint"
)]
async fn fund(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    defaults: Defaults,
    input: Funding<'_>,
) -> ResultOf<RunId> {
    let policy = input.policy;
    if input.shared && !coordination_ready(tx, scope).await? {
        return Ok(Outcome::Unavailable);
    }
    let budget = if input.shared {
        if query_scalar::<_, bool>("SELECT application_budget_reached($1)")
            .bind(scope.application_id.0)
            .fetch_one(&mut **tx)
            .await?
        {
            return Ok(Outcome::AllocationExceeded(Dimension::ApplicationBudget));
        }
        None
    } else {
        lock_current_credit_budget(tx, scope.application_id, scope.tenant_id, None).await?
    };
    let (Some(execution), Some(wall), Some(depth), Some(parallel)) = (
        defaults.execution_us,
        defaults.wall_us,
        defaults.max_depth,
        defaults.max_parallel,
    ) else {
        return Ok(Outcome::Unconfigured);
    };
    let p = input.profile;
    let r = input.request;
    let execution = narrow(execution, p.execution_us, r.execution_us);
    let wall = narrow(wall, p.wall_us, r.wall_us);
    let depth = narrow(depth, p.max_depth, r.max_depth);
    let parallel = narrow(parallel, p.max_parallel, r.max_parallel);
    if depth == 0 && matches!(input.workflow, Some((_, _, true))) {
        return Ok(Outcome::DepthExceeded);
    }
    let human = [defaults.human_wait_us, p.human_wait_us, r.human_wait_us]
        .into_iter()
        .flatten()
        .min();
    let max_usd = [defaults.max_usd, p.max_usd, r.max_usd]
        .into_iter()
        .flatten()
        .reduce(f64::min);
    let mut amounts = defaults.amounts();
    if !input.shared {
        let Some(credit) = query_scalar::<_,Option<i64>>("SELECT CASE WHEN $2 THEN root_credit_limit ELSE root_service_limit END FROM application WHERE id=$1")
            .bind(scope.application_id.0).bind(budget.is_some()).fetch_one(&mut **tx).await? else {return Ok(Outcome::Unconfigured)};
        amounts.insert(Dimension::Credit, credit);
    }
    for (&dimension, &amount) in p.amounts.iter().chain(&r.amounts) {
        if amount < 0
            || dimension == Dimension::Children
            || (dimension.is_budget() && (input.shared || dimension != Dimension::Credit))
        {
            return Ok(Outcome::InvalidLimits);
        }
        amounts
            .entry(dimension)
            .and_modify(|v| *v = (*v).min(amount))
            .or_insert(amount);
    }
    let credit = amounts.get(&Dimension::Credit).copied();
    if credit.is_some_and(|v| v <= 0)
        || max_usd.is_some_and(|n| !n.is_finite() || n <= 0.0)
        || execution <= 0
        || wall <= 0
        || depth < 0
        || parallel <= 0
        || human.is_some_and(|n| n < 0)
    {
        return Ok(Outcome::InvalidLimits);
    }
    let now: DateTime<Utc> = query_scalar("SELECT clock_timestamp()")
        .fetch_one(&mut **tx)
        .await?;
    let Some(deadline) = now.checked_add_signed(TimeDelta::microseconds(wall)) else {
        return Ok(Outcome::Overflow);
    };
    let deadline = input.workflow.map_or(deadline, |(at, ..)| at.min(deadline));
    if deadline <= now {
        return Ok(Outcome::InvalidLimits);
    }
    let (funding, period, revision) = if let Some(b) = budget {
        if b.allocation.revoked
            || !hold(
                tx,
                scope,
                b.period_start,
                credit.ok_or(crate::StoreError::LedgerInvariant)?,
            )
            .await?
        {
            return Ok(Outcome::AllowanceExhausted);
        }
        (
            Some("tenant"),
            Some(b.period_start),
            Some(b.allocation.revision),
        )
    } else {
        ((!input.shared).then_some("service"), None, None)
    };

    let (kind, counters) = input.kind_and_counters();
    let id = Uuid::now_v7();
    query("WITH admitted AS (
        INSERT INTO execution_root(application_id,id,tenant_id,actor_id,kind,policy_version,
            experiment_variant_id,policy_digest,funding_kind,period_start,allocation_revision,
            service_input_token_rate,service_output_token_rate,reserved_credit,admitted_at,wall_deadline_at,execution_limit_us,human_wait_limit_us,max_depth,max_parallel,ledger_format,requires_planning,max_usd)
        SELECT $1,$2,$3,$4,$21,$5,$6,$7,$8,$9,$10,
            CASE WHEN $8='service' THEN service_input_token_rate END,
            CASE WHEN $8='service' THEN service_output_token_rate END,
            $11,$12,$13,$14,$15,$16,$17,$22,$24,$25::text::numeric FROM application WHERE id=$1
        RETURNING *
    ) INSERT INTO execution_node(application_id,root_id,id,kind,depth,admission_key,request_digest,
          run_id,state,execution_limit_us,wall_deadline_at,depth_ceiling,parallel_ceiling,authority_digest,workflow_id,counter_limits)
      SELECT application_id,id,id,kind,0,$18,$19,CASE WHEN kind<>'workflow' THEN id END,'open',execution_limit_us,wall_deadline_at,
             max_depth,max_parallel,$20,CASE WHEN kind='workflow' THEN id END,$23 FROM admitted")
        .bind(scope.application_id.0).bind(id).bind(scope.tenant_id).bind(scope.actor_id).bind(policy)
        .bind(input.variant).bind(input.policy_digest).bind(funding).bind(period).bind(revision)
        .bind(credit).bind(now).bind(deadline).bind(execution).bind(human).bind(depth).bind(parallel)
        .bind(input.key).bind(input.digest).bind(input.authority_digest)
        .bind(kind).bind(if input.shared {2i16} else {1i16})
        .bind(counters).bind(input.requires_planning).bind(input.shared.then_some(max_usd).flatten().map(|v|v.to_string())).execute(&mut **tx).await?;
    Root::new(scope, id).grant(tx, id, &amounts).await?;
    Ok(Outcome::Applied(RunId(id)))
}

async fn defaults(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    session: Option<SessionId>,
) -> Result<Option<Defaults>, crate::StoreError> {
    Ok(query_as(
        "SELECT a.root_max_model_attempts AS attempts,a.root_max_model_turns AS turns,a.root_max_usd AS max_usd,
                a.root_execution_limit_us AS execution_us,a.root_wall_limit_us AS wall_us,
                a.root_human_wait_limit_us AS human_wait_us,a.root_max_depth AS max_depth,
                a.root_max_parallel AS max_parallel
         FROM application a WHERE a.id=$1 AND ($2::uuid IS NULL OR EXISTS (
           SELECT FROM session s WHERE (s.application_id,s.id,s.tenant_id,s.actor_id)=($1,$2,$3,$4)
           AND s.workflow_id IS NULL AND s.split_owner_node_id IS NULL AND s.deletion_requested_at IS NULL))",
    )
    .bind(scope.application_id.0)
    .bind(session.map(|s|s.0))
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .fetch_optional(&mut **tx)
    .await?)
}

async fn receipt(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    key: &str,
) -> Result<Option<(Uuid, Vec<u8>)>, crate::StoreError> {
    Ok(query_as(
        "SELECT n.id,n.request_digest FROM execution_node n JOIN execution_root r
           ON (r.application_id,r.id)=(n.application_id,n.root_id)
         WHERE (n.application_id,n.admission_key,r.tenant_id,r.actor_id)=($1,$2,$3,$4)
           AND n.parent_id IS NULL AND r.kind IN ('run','team_job')",
    )
    .bind(scope.application_id.0)
    .bind(key)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .fetch_optional(&mut **tx)
    .await?)
}

async fn hold(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    period: chrono::NaiveDate,
    credit: i64,
) -> Result<bool, crate::StoreError> {
    Ok(query(
        "UPDATE credit_budget SET held=held+$4
              WHERE (application_id,tenant_id,period_start)=($1,$2,$3)
                AND $4::bigint>0 AND $4<=ceiling-held-committed",
    )
    .bind(scope.application_id.0)
    .bind(scope.tenant_id)
    .bind(period)
    .bind(credit)
    .execute(&mut **tx)
    .await?
    .rows_affected()
        == 1)
}
