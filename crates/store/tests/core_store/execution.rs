use super::*;
use patina_contracts::RunStatus;
use sqlx::query_as;

async fn metered_calls(
    app: &Fixture,
    run: patina_store::execution::RunFence,
    tokens: i64,
) -> TestResult {
    use patina_contracts::admin::ModelCallUsage;
    use patina_store::{
        ledger::{Outcome, provider::Settlement},
        test_support::provider::{measure, request, send},
    };
    for step in 1..=3 {
        let mut input = request(run, step);
        input.model = "gpt-4.1";
        let receipt = send(&app.pool, run, input).await?;
        assert_eq!(
            measure(
                &app.pool,
                receipt,
                &ModelCallUsage {
                    input_tokens: Some(tokens),
                    output_tokens: Some(tokens),
                    cache_read_tokens: Some(0),
                    cache_write_tokens: Some(0),
                    reasoning_tokens: Some(0),
                },
            )
            .await?,
            Outcome::Applied(Settlement { estimated: false })
        );
    }
    Ok(())
}

async fn configure_anomaly_actions(fixture: &Fixture) -> TestResult {
    query("UPDATE profile_revision SET settings=$2 WHERE profile_id=$1")
        .bind(&fixture.profile.0)
        .bind(
            json!({"model":"gpt-4.1","harness":{"version":"v1","anomalies":{
                "cost_outlier":"warn","duration_outlier":"stop"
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
            "The profile's harness settings are not valid for root-ledger-v2.".to_owned()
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
    other.profile = fixture.profile.clone();
    query("INSERT INTO application_profile(application_id,profile_id) VALUES($1,$2)")
        .bind(other.id.0)
        .bind(&other.profile.0)
        .execute(&fixture.pool)
        .await?;
    configure_anomaly_actions(&fixture).await?;
    for (index, app) in [
        &other, &fixture, &fixture, &fixture, &fixture, &fixture, &fixture,
    ]
    .into_iter()
    .enumerate()
    {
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
                [json!("warn"), json!("stop")]
            );
            assert_eq!(kinds, [json!("cost_outlier"), json!("duration_outlier"),]);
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
#[expect(
    clippy::too_many_lines,
    reason = "The fixture exercises dispatch, execution and persisted attribution together."
)]
async fn single_step_persists_content_history_and_model_call_attribution() -> TestResult {
    use patina_contracts::v1::RunResult;
    use patina_store::{
        execution::{FinishState, Finished, WorkerRegistration, append_run_event, finish_run},
        ledger::{Outcome, provider::Settlement},
        session_history::HistoryTurn,
        test_support::{
            claim_run,
            provider::{measure, request, send},
        },
    };

    let fixture = Fixture::new(4, None).await?;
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
    let receipt = send(&fixture.pool, run.fence, request(run.fence, 1)).await?;
    let usage = patina_contracts::admin::ModelCallUsage {
        input_tokens: Some(5),
        output_tokens: Some(1),
        ..Default::default()
    };
    assert_eq!(
        measure(&fixture.pool, receipt, &usage).await?,
        Outcome::Applied(Settlement { estimated: false })
    );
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
