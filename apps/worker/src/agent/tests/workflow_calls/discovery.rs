use super::*;

#[tokio::test]
async fn discovery_publication_park_and_resume_preserve_wire_bytes_and_deliver_once() -> TestResult
{
    Box::pin(discovery_turn(false)).await
}

#[tokio::test]
async fn revoked_profile_stops_workflow_delivery_before_fresh_provider_work() -> TestResult {
    Box::pin(discovery_turn(true)).await
}

#[tokio::test]
async fn gemini_schema_refuses_a_pinned_workflow_before_generation() -> TestResult {
    let (f, session, _) = quote_session().await?;
    f.submit(session, 60000).await?;
    let mut run = f.claim().await?;
    run.model = Some("gemini-2.5-flash".into());
    run.output_schema = Some(json!({"type":"object"}));
    let provider = RecordingProvider::new(
        "google",
        [(
            vec![Message::assistant().with_text("{}")],
            Some(usage_with_finish(Some("STOP"))),
        )],
    );
    run_with_platform(&f.worker(), &run, None, &provider, false).await;
    assert_eq!(
        f.snapshot(run.fence.run_id).await?.failure_code.as_deref(),
        Some("unsupported_capability")
    );
    assert!(provider.recorded().is_empty());
    Ok(())
}

#[expect(
    clippy::too_many_lines,
    reason = "Verify one uninterrupted provider transcript across park and subsequent turns."
)]
async fn discovery_turn(revoke: bool) -> TestResult {
    let (f, session, version) = quote_session().await?;
    let worker = f.worker();
    f.submit(session, 60000).await?;
    let search = RecordingProvider::new(
        "openai",
        [
            (vec![turn(&[("search", "search_tools", json!({}))])], None),
            (vec![Message::assistant().with_text("Found")], None),
        ],
    );
    workflow_turn_with_small_context(&worker, &f.claim().await?, &search).await;
    let prior = search.recorded();
    assert_eq!(
        prior.len(),
        2,
        "chat should start and discover an unconstrained workflow"
    );
    let page: Value = serde_json::from_str(
        &prior[1].last_content().unwrap().content[0]
            .as_tool_response_text()
            .unwrap(),
    )?;
    assert_eq!(page["tools"][0]["version"], 1);
    publish(
        &f.pool,
        f.app,
        "second",
        Publisher::Application,
        Publication::Version(
            version.entry_id,
            serde_json::from_value(json!({"body":quote(99)}))?,
        ),
    )
    .await?;
    f.submit_input(session, 60000, "call", "use it").await?;
    let call = RecordingProvider::new(
        "openai",
        [(
            vec![turn(&[(
                "quote",
                "call_tool",
                json!({"ref":page["tools"][0]["ref"],"arguments_json":"{}"}),
            )])],
            None,
        )],
    );
    let parent = f.claim().await?;
    workflow_turn_with_small_context(&worker, &parent, &call).await;
    assert_eq!(
        f.snapshot(parent.fence.run_id).await?.status,
        "waiting_mcp_task"
    );
    let released: bool = sqlx::query_scalar(
        "SELECT execution_deadline_at IS NULL AND lease_owner IS NULL
        AND NOT EXISTS(SELECT FROM provider_run_permit WHERE application_id=$1 AND run_id=$2)
        FROM run WHERE application_id=$1 AND id=$2",
    )
    .bind(f.app.0)
    .bind(parent.fence.run_id.0)
    .fetch_one(&f.pool)
    .await?;
    assert!(released);
    let receipt = patina_store::run_messages::enqueue(
        &f.pool,
        f.scope(),
        parent.fence.run_id,
        "parked",
        &patina_contracts::v1::SendRunMessageRequest {
            text: "after workflow".into(),
        },
    )
    .await?;
    assert!(matches!(
        receipt,
        patina_store::run_messages::EnqueueOutcome::Accepted(_)
    ));
    let tick = || {
        advance_due_workflows(
            &f.pool,
            Some(f.app),
            chrono::Utc::now(),
            10,
            Duration::from_millis(1),
        )
    };
    if revoke {
        sqlx::query("DELETE FROM application_profile WHERE application_id=$1 AND profile_id=$2")
            .bind(f.app.0)
            .bind(&f.profile.0)
            .execute(&f.pool)
            .await?;
    }
    tokio::try_join!(tick(), tick())?;
    tick().await?;
    if revoke {
        patina_store::ledger::drain(&f.pool, f.scope(), parent.fence.run_id.0).await?;
        assert_eq!(f.snapshot(parent.fence.run_id).await?.status, "cancelled");
        assert!(
            !f.events(parent.fence.run_id)
                .await?
                .iter()
                .any(|(_, kind, p)| kind == "tool.completed" && p["outcome"] == "succeeded")
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM operator_model_call WHERE application_id=$1 AND run_id=$2"
            )
            .bind(f.app.0)
            .bind(parent.fence.run_id.0)
            .fetch_one(&f.pool)
            .await?,
            1
        );
        return Ok(());
    }
    let resumed = f.claim().await?;
    assert_eq!(resumed.fence.run_id, parent.fence.run_id);
    let answer = RecordingProvider::new(
        "openai",
        [(vec![Message::assistant().with_text("Done")], None)],
    );
    workflow_turn_with_small_context(&worker, &resumed, &answer).await;
    let done = answer.recorded();
    assert!(format!("{:?}", done[0].last_content()).contains("after workflow"));
    let result: Value = serde_json::from_str(
        &done[0]
            .messages
            .iter()
            .filter(|m| !crate::agent::resources::is_observation(m))
            .nth_back(1)
            .unwrap()
            .content[0]
            .as_tool_response_text()
            .unwrap(),
    )?;
    assert_eq!(result, json!({"status":"succeeded","result":42}));
    let sdk_id = crate::tests::workflows::submit(
        &f,
        json!({"definition":{"type":"catalog","id":version.entry_id,"version":1},"input":{}}),
    )
    .await?;
    tick().await?;
    let sdk = patina_store::workflows::get_workflow(&f.pool, f.scope(), sdk_id)
        .await?
        .ok_or("missing SDK workflow")?;
    assert_eq!(result, serde_json::to_value(sdk.status)?);
    assert_eq!(f.snapshot(parent.fence.run_id).await?.status, "succeeded");
    let events:i64=sqlx::query_scalar("SELECT count(*) FROM run_event WHERE application_id=$1 AND run_id=$2 AND type='workflow.call.completed'").bind(f.app.0).bind(parent.fence.run_id.0).fetch_one(&f.pool).await?;
    assert_eq!(events, 1);
    f.submit_input(session, 60000, "next", "again").await?;
    let next = RecordingProvider::new(
        "openai",
        [(vec![Message::assistant().with_text("OK")], None)],
    );
    run_with_platform(&worker, &f.claim().await?, None, &next, false).await;
    let calls = call.recorded();
    let next = next.recorded();
    let requests = [&prior[0], &prior[1], &calls[0], &done[0], &next[0]];
    for pair in requests.windows(2) {
        assert!(pair[1].wire.starts_with(&pair[0].wire));
    }
    Ok(())
}
