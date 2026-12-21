#[path = "core_store/admin_profiles.rs"]
mod admin_profiles;
#[path = "core_store/cache.rs"]
mod cache;
mod common;
#[path = "core_store/external_mcp.rs"]
mod external_mcp;
#[path = "core_store/external_oauth.rs"]
mod external_oauth;
#[path = "core_store/gateway.rs"]
mod gateway;
#[path = "core_store/ledger.rs"]
mod ledger;
#[path = "core_store/mcp_tasks.rs"]
mod mcp_tasks;
#[path = "core_store/partial_history.rs"]
mod partial_history;
#[path = "core_store/pool.rs"]
mod pool;
#[path = "core_store/provider_key_check.rs"]
mod provider_key_check;
#[path = "core_store/run_messages.rs"]
mod run_messages;
#[path = "core_store/session_files.rs"]
mod session_files;
#[path = "core_store/skills.rs"]
mod skills;
#[path = "core_store/subscriptions.rs"]
mod subscriptions;
#[path = "core_store/workflows.rs"]
mod workflows;

use std::time::Duration;

use patina_contracts::RunStatus;
use patina_store::{
    EnvelopeViolation, PolicyRefusal,
    applications::find_application_id_by_api_key,
    credits::find_run_accounting,
    events::{RunProgressOutcome, find_run_progress, list_run_events},
    profiles::list_allowed_profiles,
    runs::{
        AcceptRunOutcome, CapacityLimit, RunAdmission, accept_run, accept_run_in_transaction,
        find_run, find_run_by_idempotency_key, request_run_cancel,
    },
    sessions::{
        AdmissionLock, CreateSessionOutcome, blocking_run, create_session, find_session,
        lock_application_for_admission,
    },
    submissions::{ReconcileSubmissionOutcome, SubmissionDigest, reconcile_submission},
};
use serde_json::json;
use sqlx::{PgPool, query, query_as, query_scalar};

use common::{Fixture, TestResult};

const DB_TIMEOUT: Duration = Duration::from_secs(30);

async fn metered_calls(
    app: &Fixture,
    run: patina_store::execution::RunFence,
    tokens: i64,
) -> TestResult {
    use patina_contracts::admin::ModelCallUsage;
    use patina_store::costs::{
        CallCreditEstimate, ModelCall, authorize_model_call, finish_model_call,
    };
    for _ in 0..3 {
        let estimate = CallCreditEstimate {
            input_tokens: 100,
            output_tokens: 100,
            search_microusd: 0,
        };
        let ModelCall::Started(call) =
            authorize_model_call(&app.pool, run, "gpt-4.1", estimate).await?
        else {
            return Err("expected model call".into());
        };

        finish_model_call(
            &app.pool,
            call,
            &ModelCallUsage {
                input_tokens: Some(tokens),
                output_tokens: Some(tokens),
                cache_read_tokens: Some(0),
                cache_write_tokens: Some(0),
                reasoning_tokens: Some(0),
            },
        )
        .await?;
    }
    Ok(())
}

async fn configure_anomaly_actions(fixture: &Fixture) -> TestResult {
    query("UPDATE profile_revision SET settings=$2 WHERE profile_id=$1")
        .bind(&fixture.profile.0)
        .bind(
            json!({"model":"gpt-4.1","harness":{"version":"v1","anomalies":{
                "cost_outlier":"warn","duration_outlier":"stop","budget_burn_rate":"report"
            }}}),
        )
        .execute(&fixture.pool)
        .await?;
    Ok(())
}

#[tokio::test]
async fn invalid_harness_settings_fail_the_run_instead_of_blocking_the_queue() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    query("UPDATE profile_revision SET settings=$2 WHERE profile_id=$1")
        .bind(&fixture.profile.0)
        .bind(json!({"model":"gpt-4.1","harness":"adapter-specific"}))
        .execute(&fixture.pool)
        .await?;
    query("UPDATE application SET execution_policy_version='harness-v2' WHERE id=$1")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;
    run_messages::queue(&fixture).await?;
    assert!(run_messages::try_claim(&fixture).await?.is_none());
    let failed: (String, String) =
        sqlx::query_as("SELECT status::text, failure_message FROM run WHERE application_id=$1")
            .bind(fixture.id.0)
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(
        failed,
        (
            "failed".to_owned(),
            "The profile's harness settings are not valid for harness-v2.".to_owned()
        )
    );
    assert!(run_messages::try_claim(&fixture).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn anomaly_baseline_needs_five_local_successes_and_survives_reclaim() -> TestResult {
    use patina_contracts::v1::RunResult;
    use patina_store::execution::{
        Finished, finish_run, recover_expired_runs, release_for_recovery,
    };
    let fixture = Fixture::new(4, None).await?;
    let mut other = Fixture::new(4, None).await?;
    tokio::try_join!(fixture.pin_legacy(), other.pin_legacy())?;
    other.profile = fixture.profile.clone();
    query("INSERT INTO application_profile(application_id,profile_id) VALUES($1,$2)")
        .bind(other.id.0)
        .bind(&other.profile.0)
        .execute(&fixture.pool)
        .await?;
    configure_anomaly_actions(&fixture).await?;
    for app in [&fixture, &other] {
        query("INSERT INTO credit_allocation (application_id, tenant_id, revision, ceiling, max_attempt_charge,
            input_token_rate, output_token_rate, declared_provider_overshoot, revoked)
            VALUES ($1,'tenant',1,100000,1000,1,1,0,false)")
            .bind(app.id.0).execute(&fixture.pool).await?;
    }
    for (index, app) in [
        &other, &fixture, &fixture, &fixture, &fixture, &fixture, &fixture,
    ]
    .into_iter()
    .enumerate()
    {
        if index == 6 {
            query("UPDATE application SET execution_policy_version='harness-v2' WHERE id=$1")
                .bind(app.id.0)
                .execute(&app.pool)
                .await?;
        }
        let mut run = run_messages::claimed(app).await?;
        if index == 6 {
            release_for_recovery(&app.pool, run).await?;
            assert_eq!(recover_expired_runs(&app.pool, Some(app.id)).await?, 1);
            query("UPDATE run_metrics SET succeeded_at=succeeded_at-interval '31 days', active_since=active_since-interval '31 days'
                   WHERE application_id=$1 AND succeeded_at IS NOT NULL")
                .bind(app.id.0).execute(&app.pool).await?;
            let resumed = run_messages::claim(app).await?;
            assert_eq!(run.run_id, resumed.run_id);
            run = resumed;
        }
        let large = index >= 5;
        query(
            "UPDATE run_metrics SET active_since=statement_timestamp()-$3::int*interval '1 second'
               WHERE (application_id,run_id)=($1,$2)",
        )
        .bind(app.id.0)
        .bind(run.run_id.0)
        .bind(if large { 600 } else { 60 })
        .execute(&app.pool)
        .await?;
        metered_calls(app, run, if large { 100 } else { 1 }).await?;
        finish_run(
            &app.pool,
            run,
            Finished::Succeeded(RunResult::Text {
                text: "done".into(),
                citations: vec![],
            }),
        )
        .await?;
        let saved = find_run(&app.pool, app.scope("tenant"), run.run_id)
            .await?
            .ok_or("missing run")?;
        assert_eq!(
            saved.run.status,
            if index == 6 {
                RunStatus::Failed
            } else {
                RunStatus::Succeeded
            }
        );
        let kinds: Vec<_> = saved.anomalies.iter().map(|a| json!(a.kind)).collect();
        if index == 6 {
            assert_eq!(
                saved
                    .anomalies
                    .iter()
                    .map(|a| json!(a.action))
                    .collect::<Vec<_>>(),
                [json!("warn"), json!("stop"), json!("report")]
            );
            assert_eq!(
                kinds,
                [
                    json!("cost_outlier"),
                    json!("duration_outlier"),
                    json!("budget_burn_rate")
                ]
            );
        } else {
            assert!(
                kinds.is_empty(),
                "premature detection at {index}: {kinds:?}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn model_call_credit_holds_share_the_tenant_ceiling_and_settle_once() -> TestResult {
    use patina_contracts::admin::ModelCallUsage;
    use patina_store::{
        costs::{CallCreditEstimate, ModelCall, authorize_model_call, finish_model_call},
        execution::{
            LeaseState, WorkerRegistration, claim_run, recover_expired_runs, release_for_recovery,
        },
    };

    let fixture = Fixture::new(4, None).await?;
    fixture.pin_legacy().await?;
    let scope = fixture.scope("tenant");
    query(
        "INSERT INTO credit_allocation (application_id, tenant_id, revision, ceiling, max_attempt_charge,
            input_token_rate, output_token_rate, declared_provider_overshoot, revoked)
         VALUES ($1, $2, 1, 100, 10, 1, 1, 5, false)",
    )
    .bind(fixture.id.0)
    .bind(scope.tenant_id)
    .execute(&fixture.pool)
    .await?;
    let mut claims = Vec::new();
    for (key, digest) in [("first", [1; 32]), ("second", [2; 32])] {
        let session = fixture.session(scope.tenant_id).await?;
        let input = json!({"kind": "text", "text": "process"});
        let mut admission = fixture.admission(session, key, &digest, &input);
        admission.deadline_ms = Some(120_000);
        let AcceptRunOutcome::Accepted(accepted) = accept_run(&fixture.pool, &admission).await?
        else {
            return Err("expected accepted run".into());
        };
        assert_eq!(previous_worker_claim(&fixture, accepted.run.id).await?, 0);
        let worker = WorkerRegistration {
            instance_id: uuid::Uuid::now_v7(),
            slots: 1,
            provider_key_id: Some("long-profile-credit-test".into()),
            subscriptions_resolved: false,
        };
        worker.heartbeat(&fixture.pool, 60_000).await?;
        claims.push(
            claim_run(&fixture.pool, &worker, Some(fixture.id), 60_000, 120_000)
                .await?
                .ok_or("expected claimed run")?,
        );
    }
    let authorize = |run| {
        authorize_model_call(
            &fixture.pool,
            run,
            "gpt-4.1",
            CallCreditEstimate {
                input_tokens: 20,
                output_tokens: 40,
                search_microusd: 0,
            },
        )
    };
    let (left, right) = tokio::try_join!(authorize(claims[0].fence), authorize(claims[1].fence))?;
    let (call, winner, loser) = match (left, right) {
        (ModelCall::Started(call), ModelCall::CreditExhausted(reset)) => {
            assert!(reset > chrono::Utc::now());
            (call, &claims[0], &claims[1])
        }
        (ModelCall::CreditExhausted(reset), ModelCall::Started(call)) => {
            assert!(reset > chrono::Utc::now());
            (call, &claims[1], &claims[0])
        }
        _ => return Err("only one concurrent request can reserve 60 credits".into()),
    };
    let usage = ModelCallUsage {
        input_tokens: Some(10),
        output_tokens: Some(10),
        ..ModelCallUsage::default()
    };
    assert_eq!(
        release_for_recovery(&fixture.pool, winner.fence).await?,
        LeaseState::Active,
    );
    assert_eq!(
        recover_expired_runs(&fixture.pool, Some(fixture.id)).await?,
        1
    );
    assert_eq!(
        previous_worker_claim(&fixture, winner.fence.run_id).await?,
        0
    );
    finish_model_call(&fixture.pool, call, &usage).await?;
    finish_model_call(&fixture.pool, call, &usage).await?;
    let accounting = find_run_accounting(&fixture.pool, scope, winner.fence.run_id)
        .await?
        .ok_or("missing call accounting")?;
    assert_eq!(accounting.committed, 20);
    assert!(matches!(
        authorize(loser.fence).await?,
        ModelCall::Started(_)
    ));
    Ok(())
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "One shared budget is checked across ordered call and run transitions"
)]
async fn unreported_calls_charge_at_run_end_and_late_usage_corrects_the_charge() -> TestResult {
    use patina_contracts::admin::ModelCallUsage;
    use patina_store::{
        costs::{
            CallCreditEstimate, ModelCall, WebSearchUsage, authorize_model_call, finish_model_call,
            finish_model_call_with_estimate, reserve_recovery_cost,
        },
        execution::{Finished, WorkerRegistration, claim_run, finish_run},
    };

    let fixture = Fixture::new(4, None).await?;
    fixture.pin_legacy().await?;
    let scope = fixture.scope("tenant");
    query(
        "INSERT INTO credit_allocation (application_id, tenant_id, revision, ceiling, max_attempt_charge,
            input_token_rate, output_token_rate, declared_provider_overshoot, revoked)
         VALUES ($1, $2, 1, 1000, 10, 1, 1, 5, false)",
    )
    .bind(fixture.id.0)
    .bind(scope.tenant_id)
    .execute(&fixture.pool)
    .await?;
    let worker = WorkerRegistration {
        instance_id: uuid::Uuid::now_v7(),
        slots: 4,
        provider_key_id: Some("long-profile-credit-test".into()),
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 60_000).await?;
    let estimate = || CallCreditEstimate {
        input_tokens: 20,
        output_tokens: 40,
        search_microusd: 0,
    };
    let budget = || {
        sqlx::query_as::<_, (i64, i64)>(
            "SELECT held, committed FROM credit_budget WHERE application_id = $1 AND tenant_id = $2",
        )
        .bind(fixture.id.0)
        .bind(scope.tenant_id)
        .fetch_one(&fixture.pool)
    };
    let mut calls = Vec::new();
    for (key, digest) in [
        ("failed", [3; 32]),
        ("in-flight", [4; 32]),
        ("unreported", [5; 32]),
        ("rejected", [6; 32]),
    ] {
        let session = fixture.session(scope.tenant_id).await?;
        let input = json!({"kind": "text", "text": "process"});
        let mut admission = fixture.admission(session, key, &digest, &input);
        admission.deadline_ms = Some(120_000);
        let AcceptRunOutcome::Accepted(_) = accept_run(&fixture.pool, &admission).await? else {
            return Err("expected accepted run".into());
        };
        let claim = claim_run(&fixture.pool, &worker, Some(fixture.id), 60_000, 120_000)
            .await?
            .ok_or("expected claimed run")?;
        let ModelCall::Started(call) =
            authorize_model_call(&fixture.pool, claim.fence, "gpt-4.1", estimate()).await?
        else {
            return Err("expected an authorized call".into());
        };
        calls.push((claim.fence, call));
    }
    let [
        (failed_run, failed),
        (live_run, live),
        (late_run, late),
        (rejected_run, rejected),
    ] = calls[..]
    else {
        return Err("expected four calls".into());
    };

    reserve_recovery_cost(&fixture.pool, failed, 20).await?;
    finish_model_call_with_estimate(
        &fixture.pool,
        failed,
        &ModelCallUsage::default(),
        WebSearchUsage::default(),
        Some(8),
    )
    .await?;
    finish_model_call(
        &fixture.pool,
        rejected,
        &ModelCallUsage {
            input_tokens: Some(0),
            output_tokens: Some(0),
            ..ModelCallUsage::default()
        },
    )
    .await?;
    finish_run(&fixture.pool, rejected_run, Finished::Cancelled).await?;
    finish_run(&fixture.pool, failed_run, Finished::Cancelled).await?;
    finish_run(&fixture.pool, live_run, Finished::Cancelled).await?;
    finish_run(&fixture.pool, late_run, Finished::Cancelled).await?;
    assert_eq!(
        budget().await?,
        (120, 28),
        "only the finished call is charged using estimated input and streamed output"
    );

    let usage = ModelCallUsage {
        input_tokens: Some(10),
        output_tokens: Some(10),
        ..ModelCallUsage::default()
    };
    finish_model_call(&fixture.pool, live, &usage).await?;
    assert_eq!(budget().await?, (60, 48), "late usage is still charged");
    finish_model_call(&fixture.pool, late, &ModelCallUsage::default()).await?;
    assert_eq!(
        budget().await?,
        (0, 108),
        "missing estimates commit the full hold"
    );
    finish_model_call(&fixture.pool, failed, &usage).await?;
    finish_model_call(&fixture.pool, failed, &usage).await?;
    assert_eq!(budget().await?, (0, 100));
    Ok(())
}

#[tokio::test]
async fn first_model_call_exchanges_admission_credit_across_months() -> TestResult {
    use patina_store::{
        costs::{CallCreditEstimate, ModelCall, authorize_model_call},
        execution::{WorkerRegistration, claim_run},
    };

    let fixture = Fixture::new(4, None).await?;
    fixture.pin_legacy().await?;
    let scope = fixture.scope("tenant");
    query(
        "INSERT INTO credit_allocation (application_id, tenant_id, revision, ceiling, max_attempt_charge,
            input_token_rate, output_token_rate, declared_provider_overshoot, revoked)
         VALUES ($1, $2, 1, 100, 10, 1, 1, 5, false)",
    )
    .bind(fixture.id.0)
    .bind(scope.tenant_id)
    .execute(&fixture.pool)
    .await?;
    let session = fixture.session(scope.tenant_id).await?;
    let input = json!({"kind": "text", "text": "process"});
    let mut admission = fixture.admission(session, "month-boundary", &[1; 32], &input);
    admission.deadline_ms = Some(120_000);
    let AcceptRunOutcome::Accepted(accepted) = accept_run(&fixture.pool, &admission).await? else {
        return Err("expected accepted run".into());
    };
    // Move the admission and its backing budget to the previous UTC month.
    let mut tx = fixture.pool.begin().await?;
    query(
        "INSERT INTO credit_budget (application_id, tenant_id, period_start, allocation_revision,
                                   ceiling, held, committed)
         SELECT application_id, tenant_id, (period_start - interval '1 month')::date,
                allocation_revision, ceiling, held, committed FROM credit_budget
         WHERE (application_id, tenant_id, period_start) = ($1, $2, credit_period_start())",
    )
    .bind(fixture.id.0)
    .bind(scope.tenant_id)
    .execute(&mut *tx)
    .await?;
    query(
        "UPDATE credit_reservation SET period_start = (period_start - interval '1 month')::date
         WHERE (application_id, run_id) = ($1, $2)",
    )
    .bind(fixture.id.0)
    .bind(accepted.run.id.0)
    .execute(&mut *tx)
    .await?;
    query(
        "UPDATE credit_budget SET held = 0
         WHERE (application_id, tenant_id, period_start) = ($1, $2, credit_period_start())",
    )
    .bind(fixture.id.0)
    .bind(scope.tenant_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    let worker = WorkerRegistration {
        instance_id: uuid::Uuid::now_v7(),
        slots: 1,
        provider_key_id: Some("long-profile-credit-test".into()),
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 60_000).await?;
    let claim = claim_run(&fixture.pool, &worker, Some(fixture.id), 60_000, 120_000)
        .await?
        .ok_or("expected claimed run")?;
    let authorize = |output_tokens| {
        authorize_model_call(
            &fixture.pool,
            claim.fence,
            "gpt-4.1",
            CallCreditEstimate {
                input_tokens: 20,
                output_tokens,
                search_microusd: 0,
            },
        )
    };
    assert!(matches!(
        authorize(81).await?,
        ModelCall::CreditExhausted(_)
    ));
    assert!(matches!(authorize(40).await?, ModelCall::Started(call) if call.credit_metered()));
    let liabilities: Vec<(bool, i64, i64)> = query_as(
        "SELECT period_start = credit_period_start(), held, committed
         FROM credit_budget WHERE (application_id, tenant_id) = ($1, $2) ORDER BY period_start",
    )
    .bind(fixture.id.0)
    .bind(scope.tenant_id)
    .fetch_all(&fixture.pool)
    .await?;
    assert_eq!(liabilities, [(false, 0, 0), (true, 60, 0)]);
    Ok(())
}

async fn previous_worker_claim(fixture: &Fixture, run: patina_contracts::RunId) -> TestResult<u64> {
    // The previous dispatch statement attempts the transition without the
    // long-control transaction flag.
    Ok(query(
        "UPDATE run SET status = 'running', fence = fence + 1, durable_fence = fence + 1
         WHERE (application_id, id) = ($1, $2) AND status = 'queued'",
    )
    .bind(fixture.id.0)
    .bind(run.0)
    .execute(&fixture.pool)
    .await?
    .rows_affected())
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "The fixture exercises dispatch, execution and persisted attribution together."
)]
async fn single_step_persists_content_history_and_model_call_attribution() -> TestResult {
    use patina_contracts::v1::RunResult;
    use patina_store::{
        costs::{ModelCall, start_model_call},
        execution::{
            FinishState, Finished, WorkerRegistration, append_run_event, claim_run, finish_run,
        },
        session_history::HistoryTurn,
    };

    let fixture = Fixture::new(4, None).await?;
    fixture.pin_legacy().await?;
    let session = fixture.session("tenant").await?;
    let input = json!({"kind":"text", "text":"secret", "images":[
        {"mediaType":"image/png","data":"iVBORw0KGgo="},
        {"url":"https://cdn.example.com/secret"}
    ]});
    let tags = json!({"Workflow": "example"});
    let mut admission = fixture.admission(session, "attribution", &[8; 32], &input);
    admission.deadline_ms = Some(120_000);
    admission.options.feature = Some("product.search");
    admission.options.tags = Some(&tags);
    let AcceptRunOutcome::Accepted(_) = accept_run(&fixture.pool, &admission).await? else {
        return Err("expected accepted run".into());
    };
    let worker = WorkerRegistration {
        instance_id: uuid::Uuid::now_v7(),
        slots: 1,
        provider_key_id: Some("single-step-test".into()),
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 60_000).await?;
    let run = claim_run(&fixture.pool, &worker, Some(fixture.id), 30_000, 120_000)
        .await?
        .ok_or("expected claimed run")?;
    assert_eq!(run.input, input);
    append_run_event(
        &fixture.pool,
        run.fence,
        "tool.requested",
        &json!({"toolCallId":"tool","name":"Read","input":{"path":"private"}}),
    )
    .await?;
    append_run_event(
        &fixture.pool,
        run.fence,
        "tool.completed",
        &json!({"toolCallId":"tool","outcome":"succeeded","output":{"text":"private"}}),
    )
    .await?;
    let tool_events: Vec<serde_json::Value> = query_scalar(
        "SELECT payload FROM run_event WHERE (application_id, run_id) = ($1, $2)
         AND type IN ('tool.requested', 'tool.completed') ORDER BY seq",
    )
    .bind(fixture.id.0)
    .bind(run.fence.run_id.0)
    .fetch_all(&fixture.pool)
    .await?;
    assert_eq!(
        tool_events,
        [
            json!({"toolCallId":"tool","name":"Read","input":{"path":"private"}}),
            json!({"toolCallId":"tool","outcome":"succeeded","output":{"text":"private"}}),
        ]
    );
    append_run_event(
        &fixture.pool,
        run.fence,
        "mcp.progress",
        &json!({"toolCallId": uuid::Uuid::now_v7(), "progress": 1, "message": "secret"}),
    )
    .await?;
    assert!(matches!(
        start_model_call(&fixture.pool, run.fence, "gpt-4.1", false).await?,
        ModelCall::Started(_)
    ));
    let finished = finish_run(
        &fixture.pool,
        run.fence,
        Finished::SucceededWithHistory(
            RunResult::Text {
                text: "answer".into(),
                citations: Vec::new(),
            },
            HistoryTurn {
                session_id: session,
                base_seq: 0,
                provider: "openai".into(),
                model: "gpt-4.1".into(),
                items: vec![json!({"version": 1, "message": {
                    "role": "user", "content": [{"type": "text", "text": input["text"]}], "metadata": {}
                }})],
                compaction: None,
            },
        ),
    )
    .await?;
    assert_eq!(finished, FinishState::Finished);
    let (stored_input, result, has_history): (serde_json::Value, serde_json::Value, bool) =
        query_as(
            "SELECT input, result, EXISTS (SELECT FROM session_history_turn h
         WHERE h.application_id = r.application_id AND h.run_id = r.id)
         FROM run r WHERE (r.application_id, r.id) = ($1, $2)",
        )
        .bind(fixture.id.0)
        .bind(run.fence.run_id.0)
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(stored_input, input);
    assert_eq!(result["text"], "answer");
    assert!(has_history);
    let progress: serde_json::Value = query_scalar(
        "SELECT payload FROM run_event WHERE (application_id, run_id) = ($1, $2)
         AND type = 'mcp.progress'",
    )
    .bind(fixture.id.0)
    .bind(run.fence.run_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(progress["progress"], 1);
    assert_eq!(progress["message"], "secret");
    let attribution: (String, serde_json::Value) = query_as(
        "SELECT feature, tags FROM operator_model_call WHERE (application_id, run_id) = ($1,$2)",
    )
    .bind(fixture.id.0)
    .bind(run.fence.run_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(attribution, ("product.search".into(), tags));
    assert_cost_feature_group(&fixture).await
}

async fn assert_cost_feature_group(fixture: &Fixture) -> TestResult {
    use patina_contracts::admin::{CostPeriod, CostReportQuery};
    use patina_store::costs::cost_report;

    let today = chrono::Utc::now().date_naive();
    let mut filter = CostReportQuery {
        profile_id: None,
        service: None,
        from: today,
        to: today.succ_opt().ok_or("invalid date")?,
        period: CostPeriod::Day,
        application_id: Some(fixture.id),
        tenant_id: None,
        provider: None,
        model: None,
        credential_id: None,
        feature: Some("product".into()),
    };
    assert!(cost_report(&fixture.pool, &filter).await?.groups.is_empty());
    filter.feature = Some("product.search".into());
    let groups = cost_report(&fixture.pool, &filter).await?.groups;
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].feature.as_deref(), Some("product.search"));
    Ok(())
}

#[tokio::test]
async fn api_keys_use_the_utf8_digest_and_ignore_revoked_keys() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let key = fixture.key().await?;
    assert_eq!(
        find_application_id_by_api_key(&fixture.pool, &key).await?,
        Some(fixture.id)
    );
    assert_eq!(
        find_application_id_by_api_key(&fixture.pool, "wrong").await?,
        None
    );
    query("UPDATE api_key SET revoked_at = now() WHERE application_id = $1::uuid")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        find_application_id_by_api_key(&fixture.pool, &key).await?,
        None
    );
    Ok(())
}

#[tokio::test]
async fn profiles_sessions_runs_and_events_are_isolated_by_application() -> TestResult {
    let owner = Fixture::new(4, None).await?;
    let other = Fixture::new(4, None).await?;
    let tenant = "tenant";
    let scope = other.scope(tenant);
    let profiles = list_allowed_profiles(&owner.pool, owner.id).await?;
    assert_eq!(profiles.len(), 1);
    assert_eq!(profiles[0].revision.profile_id, owner.profile);
    assert!(matches!(
        create_session(&owner.pool, scope, &owner.profile, 1, None).await?,
        CreateSessionOutcome::ProfileNotAllowed
    ));
    let session = owner.session(tenant).await?;
    assert!(find_session(&owner.pool, scope, session).await?.is_none());
    assert!(
        find_session(&owner.pool, owner.scope(tenant), session)
            .await?
            .is_some()
    );
    let input = json!({});
    let request = owner.admission(session, "key", &[1; 32], &input);
    let wrong = RunAdmission {
        application_id: other.id,
        ..request
    };
    assert!(matches!(
        accept_run(&owner.pool, &wrong).await?,
        AcceptRunOutcome::NotFound
    ));
    let AcceptRunOutcome::Accepted(accepted) = accept_run(&owner.pool, &request).await? else {
        return Err("expected acceptance".into());
    };
    let run = accepted.run.id;
    assert!(find_run(&owner.pool, scope, run).await?.is_none());
    assert!(
        find_run_by_idempotency_key(&owner.pool, scope, session, "key")
            .await?
            .is_none()
    );
    assert!(request_run_cancel(&owner.pool, scope, run).await?.is_none());
    assert!(
        list_run_events(&owner.pool, other.id, run, 0, 10)
            .await?
            .is_empty()
    );
    assert!(matches!(
        find_run_progress(&owner.pool, other.id, run).await?,
        RunProgressOutcome::Missing
    ));
    Ok(())
}

#[tokio::test]
async fn acceptance_replays_the_digest_and_records_a_receipt() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let session = fixture.session("tenant").await?;
    let input = json!({});
    let request = fixture.admission(session, "key", &[1; 32], &input);
    let scope = fixture.scope("tenant");
    let digest = || SubmissionDigest {
        version: "limit-aware-v1",
        value: &[1; 32],
    };
    assert!(matches!(
        reconcile_submission(&fixture.pool, scope, session, "key", digest()).await?,
        ReconcileSubmissionOutcome::Absent
    ));
    let AcceptRunOutcome::Accepted(accepted) = accept_run(&fixture.pool, &request).await? else {
        return Err("expected acceptance".into());
    };
    let receipt = accepted.receipt.ok_or("missing acceptance receipt")?;
    assert_eq!(receipt.run_id, accepted.run.id);
    assert_eq!(receipt.digest, [1; 32]);
    let AcceptRunOutcome::Replayed(replayed) = accept_run(&fixture.pool, &request).await? else {
        return Err("expected replay".into());
    };
    assert_eq!(accepted.run.id, replayed.run.id);
    let conflicting = RunAdmission {
        request_digest: &[2; 32],
        ..request
    };
    assert!(matches!(
        accept_run(&fixture.pool, &conflicting).await?,
        AcceptRunOutcome::IdempotencyConflict
    ));
    let other_key = RunAdmission {
        idempotency_key: "another",
        ..request
    };
    assert!(matches!(
        accept_run(&fixture.pool, &other_key).await?,
        AcceptRunOutcome::SessionBusy(id) if id == accepted.run.id
    ));
    let ReconcileSubmissionOutcome::Accepted(reconciled) =
        reconcile_submission(&fixture.pool, scope, session, "key", digest()).await?
    else {
        return Err("expected a reconciled acceptance".into());
    };
    assert_eq!(reconciled.run.map(|run| run.run.id), Some(accepted.run.id));
    assert!(matches!(
        reconcile_submission(
            &fixture.pool,
            scope,
            session,
            "key",
            SubmissionDigest {
                version: "limit-aware-v1",
                value: &[2; 32]
            }
        )
        .await?,
        ReconcileSubmissionOutcome::Conflict
    ));
    assert_eq!(
        find_run_by_idempotency_key(&fixture.pool, scope, session, "key")
            .await?
            .map(|r| r.run.id),
        Some(accepted.run.id)
    );
    Ok(())
}

async fn wait_for_row_waiters(blocker: &mut sqlx::PgConnection, expected: i64) -> TestResult {
    tokio::time::timeout(DB_TIMEOUT, async {
        loop {
            let waiting: i64 = query_scalar(
                "WITH RECURSIVE chain(pid) AS (
                     SELECT pg_backend_pid() UNION
                     SELECT locks.pid FROM pg_locks locks JOIN chain
                       ON chain.pid = ANY(pg_blocking_pids(locks.pid))
                     WHERE NOT locks.granted AND locks.locktype IN ('transactionid', 'tuple')
                 ) SELECT count(*) - 1 FROM chain",
            )
            .fetch_one(&mut *blocker)
            .await?;
            if waiting >= expected {
                return Ok::<_, sqlx::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    Ok(())
}

async fn race(
    pool: &PgPool,
    left: &RunAdmission<'_>,
    right: &RunAdmission<'_>,
) -> TestResult<(AcceptRunOutcome, AcceptRunOutcome)> {
    let mut barrier = pool.begin().await?;
    lock_application_for_admission(&mut barrier, left.application_id, AdmissionLock::Exclusive)
        .await?;
    let (left, right, ()) = tokio::try_join!(
        async { Ok::<_, Box<dyn std::error::Error>>(accept_run(pool, left).await?) },
        async { Ok(accept_run(pool, right).await?) },
        async {
            wait_for_row_waiters(&mut barrier, 2).await?;
            barrier.commit().await?;
            Ok(())
        }
    )?;
    Ok((left, right))
}

async fn assert_last_slot(
    application_limit: i32,
    tenant_limit: Option<i32>,
    limit: CapacityLimit,
) -> TestResult {
    let fixture = Fixture::new(application_limit, tenant_limit).await?;
    let left = fixture.session("tenant").await?;
    let right_tenant = if tenant_limit.is_some() {
        "tenant"
    } else {
        "other-tenant"
    };
    let right = fixture.session(right_tenant).await?;
    let input = json!({});
    let left = fixture.admission(left, "left", &[1; 32], &input);
    let right = fixture.admission(right, "right", &[2; 32], &input);
    let outcomes = race(&fixture.pool, &left, &right).await?;
    match outcomes {
        (AcceptRunOutcome::Accepted(_), AcceptRunOutcome::CapacityExceeded(actual))
        | (AcceptRunOutcome::CapacityExceeded(actual), AcceptRunOutcome::Accepted(_)) => {
            assert_eq!(actual, limit);
        }
        outcomes => {
            return Err(format!(
                "expected one acceptance and one capacity refusal, got {outcomes:?}"
            )
            .into());
        }
    }
    Ok(())
}

#[tokio::test]
async fn concurrent_accepts_cannot_exceed_the_application_limit() -> TestResult {
    assert_last_slot(1, None, CapacityLimit::Application).await
}

#[tokio::test]
async fn concurrent_accepts_cannot_exceed_the_tenant_limit() -> TestResult {
    assert_last_slot(4, Some(1), CapacityLimit::Tenant).await
}

#[tokio::test]
async fn run_event_outbox_and_receipt_commit_together() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let session = fixture.session("tenant").await?;
    let input = json!({});
    let request = fixture.admission(session, "key", &[1; 32], &input);
    let mut tx = fixture.pool.begin().await?;
    lock_application_for_admission(&mut tx, fixture.id, AdmissionLock::Exclusive).await?;
    let AcceptRunOutcome::Accepted(rolled_back) =
        accept_run_in_transaction(&mut tx, &request).await?
    else {
        return Err("expected acceptance in the transaction".into());
    };
    tx.rollback().await?;
    let scope = fixture.scope("tenant");
    assert!(
        find_run(&fixture.pool, scope, rolled_back.run.id)
            .await?
            .is_none()
    );
    let digest = SubmissionDigest {
        version: "limit-aware-v1",
        value: &[1; 32],
    };
    assert!(matches!(
        reconcile_submission(&fixture.pool, scope, session, "key", digest).await?,
        ReconcileSubmissionOutcome::Absent
    ));
    let AcceptRunOutcome::Accepted(accepted) = accept_run(&fixture.pool, &request).await? else {
        return Err("expected acceptance after rollback".into());
    };
    let (status, seq, event_type, payload, topic) =
        query_as::<_, (String, i32, String, serde_json::Value, String)>(
            "SELECT r.status::text, e.seq, e.type, e.payload, o.topic
         FROM run r JOIN run_event e ON (r.application_id, r.id) = (e.application_id, e.run_id)
         JOIN outbox o ON r.id = o.run_id WHERE r.application_id = $1::uuid AND r.id = $2::uuid",
        )
        .bind(fixture.id.0)
        .bind(accepted.run.id.0)
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(
        (status.as_str(), seq, event_type.as_str(), topic.as_str()),
        ("queued", 1, "status.changed", "run.dispatch")
    );
    assert_eq!(payload, json!({"status":"queued"}));
    Ok(())
}

#[tokio::test]
async fn postgres_notifications_deliver_committed_dispatch_event_and_cancel_hints() -> TestResult {
    use patina_store::{
        execution::{RunFence, WorkerRegistration, claim_run, run_has_cancel_request},
        notifications::{DISPATCH, RUN_CANCEL, RUN_EVENT},
    };
    use sqlx::postgres::PgListener;

    let fixture = Fixture::new(4, None).await?;
    let scope = fixture.scope("tenant");
    let session = fixture.session(scope.tenant_id).await?;
    let input = json!({});
    let request = fixture.admission(session, "notify", &[1; 32], &input);
    let mut listener = PgListener::connect_with(&fixture.pool).await?;
    listener
        .listen_all([DISPATCH, RUN_EVENT, RUN_CANCEL])
        .await?;

    let AcceptRunOutcome::Accepted(accepted) = accept_run(&fixture.pool, &request).await? else {
        return Err("expected acceptance".into());
    };
    let run_id = accepted.run.id;
    let payload = run_id.0.to_string();
    tokio::time::timeout(DB_TIMEOUT, async {
        let mut seen = std::collections::HashSet::new();
        while seen.len() < 2 {
            let hint = listener.recv().await?;
            if hint.payload() == payload {
                seen.insert(hint.channel().to_owned());
            }
        }
        assert_eq!(seen, [DISPATCH.to_owned(), RUN_EVENT.to_owned()].into());
        Ok::<_, sqlx::Error>(())
    })
    .await??;

    let worker = WorkerRegistration {
        instance_id: uuid::Uuid::now_v7(),
        slots: 1,
        provider_key_id: Some("test".into()),
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 30_000).await?;
    let claimed = claim_run(&fixture.pool, &worker, Some(fixture.id), 60_000, 30_000)
        .await?
        .ok_or("expected claim")?;
    worker.expire(&fixture.pool).await?;
    assert_eq!(claimed.fence.run_id, run_id);
    assert!(!run_has_cancel_request(&fixture.pool, claimed.fence).await?);
    assert!(
        request_run_cancel(&fixture.pool, scope, run_id)
            .await?
            .is_some()
    );
    tokio::time::timeout(DB_TIMEOUT, async {
        loop {
            let hint = listener.recv().await?;
            if hint.channel() == RUN_CANCEL && hint.payload() == payload {
                return Ok::<_, sqlx::Error>(());
            }
        }
    })
    .await??;
    assert!(run_has_cancel_request(&fixture.pool, claimed.fence).await?);
    let stale = RunFence {
        fence: claimed.fence.fence - 1,
        ..claimed.fence
    };
    assert!(!run_has_cancel_request(&fixture.pool, stale).await?);
    Ok(())
}

#[tokio::test]
async fn queued_cancel_closes_the_run_and_the_event_is_visible_after_a_cursor() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let scope = fixture.scope("tenant");
    let session = fixture.session(scope.tenant_id).await?;
    let input = json!({});
    let request = fixture.admission(session, "key", &[1; 32], &input);
    let AcceptRunOutcome::Accepted(accepted) = accept_run(&fixture.pool, &request).await? else {
        return Err("expected acceptance".into());
    };
    let run = accepted.run.id;
    let mut conn = fixture.pool.acquire().await?;
    assert_eq!(
        blocking_run(&mut conn, fixture.id, session).await?,
        Some(run)
    );
    let cancelled = request_run_cancel(&fixture.pool, scope, run)
        .await?
        .ok_or("run not found")?;
    assert_eq!(cancelled.run.status, RunStatus::Cancelled);
    assert!(cancelled.finished_at.is_some());
    assert_eq!(blocking_run(&mut conn, fixture.id, session).await?, None);
    request_run_cancel(&fixture.pool, scope, run).await?;
    let events = list_run_events(&fixture.pool, fixture.id, run, 1, 10).await?;
    assert_eq!(events.len(), 1);
    assert_eq!(
        (events[0].seq, events[0].r#type.as_str()),
        (2, "run.cancelled")
    );
    let RunProgressOutcome::Found(progress) =
        find_run_progress(&fixture.pool, fixture.id, run).await?
    else {
        return Err("missing run progress".into());
    };
    assert_eq!(
        (progress.status, progress.last_event_seq),
        (RunStatus::Cancelled, 2)
    );
    Ok(())
}

#[tokio::test]
async fn credit_allocation_holds_admission_and_releases_on_queued_cancel() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    fixture.pin_legacy().await?;
    let scope = fixture.scope("tenant");
    query(
        "INSERT INTO credit_allocation (application_id, tenant_id, revision, ceiling, max_attempt_charge,
                                        input_token_rate, output_token_rate, declared_provider_overshoot, revoked)
         VALUES ($1::uuid, $2::text, 1, 10, 10, 0, 0, 0, false)",
    )
    .bind(fixture.id.0)
    .bind(scope.tenant_id)
    .execute(&fixture.pool)
    .await?;
    let input = json!({});
    let first = fixture.admission(
        fixture.session(scope.tenant_id).await?,
        "first",
        &[1; 32],
        &input,
    );
    let second = fixture.admission(
        fixture.session(scope.tenant_id).await?,
        "second",
        &[2; 32],
        &input,
    );
    let AcceptRunOutcome::Accepted(accepted) = accept_run(&fixture.pool, &first).await? else {
        return Err("expected acceptance and a credit hold".into());
    };
    let accounting = find_run_accounting(&fixture.pool, scope, accepted.run.id)
        .await?
        .ok_or("missing hold")?;
    assert_eq!(
        (accounting.status.as_str(), accounting.held),
        ("reserved", 10)
    );
    assert!(matches!(
        accept_run(&fixture.pool, &second).await?,
        AcceptRunOutcome::AllowanceExhausted { .. }
    ));
    request_run_cancel(&fixture.pool, scope, accepted.run.id).await?;
    assert!(matches!(
        accept_run(&fixture.pool, &second).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    Ok(())
}

#[tokio::test]
async fn session_policy_checks_the_envelope_before_admitting_a_run() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let scope = fixture.scope("tenant");
    query("UPDATE application SET max_native_tools='none',gateway_owns_writes=false WHERE id=$1")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;
    let policy = json!({"version":1,"tools":{"native":"full","gateway":{"mode":"all"}}});
    let refusal = create_session(&fixture.pool, scope, &fixture.profile, 1, Some(&policy)).await?;
    assert!(matches!(refusal, CreateSessionOutcome::PolicyRefused(
        PolicyRefusal::PolicyOutsideEnvelope { violations }) if violations == [EnvelopeViolation::NativeTools]));
    let policy = json!({"version":1,"tools":{"native":"none","gateway":{"mode":"all"}},"approvals":"gateway"});
    let refusal = create_session(&fixture.pool, scope, &fixture.profile, 1, Some(&policy)).await?;
    assert!(matches!(refusal, CreateSessionOutcome::PolicyRefused(
        PolicyRefusal::PolicyOutsideEnvelope { violations }) if violations == [EnvelopeViolation::GatewayOwnedWrites]));
    let sessions: i64 =
        query_scalar("SELECT count(*) FROM session WHERE application_id = $1::uuid")
            .bind(fixture.id.0)
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(sessions, 0);
    Ok(())
}

#[tokio::test]
async fn monthly_fees_follow_subscription_provider_after_account_deletion() -> TestResult {
    use patina_store::costs::{
        SubscriptionFeeWrite, cost_report, create_subscription_fee_revision,
    };
    let f = Fixture::new(1, None).await?;
    for (provider, fee) in [("chatgpt", "20"), ("claude", "30"), ("antigravity", "40")] {
        let id: uuid::Uuid = query_scalar(
            "INSERT INTO subscription_account(name,provider) VALUES ($1,$2) RETURNING id",
        )
        .bind(format!("fee-{}", uuid::Uuid::now_v7()))
        .bind(provider)
        .fetch_one(&f.pool)
        .await?;
        let input = serde_json::from_value(
            json!({"accountId":id,"effectiveMonth":"1901-01-01","monthlyFeeUsd":fee}),
        )?;
        assert!(matches!(
            create_subscription_fee_revision(&f.pool, &input).await?,
            SubscriptionFeeWrite::Created(_)
        ));
        query("DELETE FROM subscription_account WHERE id=$1")
            .bind(id)
            .execute(&f.pool)
            .await?;
    }
    for (provider, expected) in [
        (None, "90"),
        (Some("openai"), "20"),
        (Some("anthropic"), "30"),
        (Some("gemini"), "40"),
    ] {
        let filter = serde_json::from_value(
            json!({"from":"1901-01-01","to":"1901-02-01","period":"month","provider":provider}),
        )?;
        assert_eq!(
            cost_report(&f.pool, &filter)
                .await?
                .subscription_fee_total_usd,
            expected
        );
    }
    Ok(())
}
