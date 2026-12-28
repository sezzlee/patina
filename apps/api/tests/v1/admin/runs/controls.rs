use super::*;

async fn cancelled_events(fixture: &Fixture, id: Uuid) -> TestResult<Vec<i32>> {
    Ok(query_scalar(
        "SELECT seq FROM run_event WHERE application_id = $1 AND run_id = $2 AND type = 'run.cancelled'",
    )
    .bind(fixture.app)
    .bind(id)
    .fetch_all(&fixture.pool)
    .await?)
}

#[tokio::test]
async fn concurrent_queued_cancels_return_the_same_terminal_run_and_write_one_event() -> TestResult
{
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let session = fixture.new_session().await?;
    let id = submit(&fixture, session.id("id"), "queued").await?;
    let path = cancel_path(id);
    let (first, repeated) = tokio::try_join!(
        call(&router, request("POST", &path), None),
        call(&router, request("POST", &path), None),
    )?;
    assert_eq!(first.status, StatusCode::ACCEPTED);
    assert_eq!(repeated.status, StatusCode::ACCEPTED);
    assert_eq!(first.json, repeated.json);
    assert_eq!(first.json["status"], "cancelled");
    assert!(first.json["cancelRequestedAt"].is_string());
    assert!(first.json["finishedAt"].is_string());
    assert_eq!(
        first.json["usage"],
        json!({ "inputTokens": null, "outputTokens": null })
    );
    let events = cancelled_events(&fixture, id).await?;
    let last_event_seq: i32 =
        query_scalar("SELECT last_event_seq FROM run WHERE application_id = $1 AND id = $2")
            .bind(fixture.app)
            .bind(id)
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(events, [last_event_seq]);
    Ok(())
}

#[tokio::test]
async fn running_cancel_records_one_request_and_leaves_completion_to_the_worker() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let session = fixture.new_session().await?;
    let id = submit(&fixture, session.id("id"), "running").await?;
    claim(&fixture, id).await?;
    let path = cancel_path(id);
    let first = call(&router, request("POST", &path), None).await?;
    let repeated = call(&router, request("POST", &path), None).await?;
    for reply in [&first, &repeated] {
        assert_eq!(reply.status, StatusCode::ACCEPTED);
        assert_eq!(reply.json["status"], "running");
        assert!(reply.json["finishedAt"].is_null());
    }
    assert!(first.json["cancelRequestedAt"].is_string());
    assert_eq!(
        first.json["cancelRequestedAt"],
        repeated.json["cancelRequestedAt"]
    );
    assert!(cancelled_events(&fixture, id).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn cancelling_an_already_succeeded_run_returns_it_without_mutating_it() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = admin(&fixture);
    let session = fixture.new_session().await?;
    let id = submit(&fixture, session.id("id"), "terminal").await?;
    let fence = claim(&fixture, id).await?;
    assert_eq!(
        finish_run(
            &fixture.pool,
            fence,
            Finished::Succeeded(RunResult::Text {
                text: "private result".into(),
                citations: Vec::new(),
            }),
        )
        .await?,
        FinishState::Finished
    );
    let page = list(&router, fixture.app, "").await?;
    let reply = call(&router, request("POST", &cancel_path(id)), None).await?;
    assert_eq!(reply.status, StatusCode::ACCEPTED);
    assert_eq!(reply.json, page["runs"][0]);
    assert_eq!(reply.json["status"], "succeeded");
    assert!(reply.json["cancelRequestedAt"].is_null());
    assert!(cancelled_events(&fixture, id).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn admin_limit_resume_retries_provider_waits_without_a_grant() -> TestResult {
    use patina_contracts::v1::LimitReason;
    use patina_store::{limit_waits, mcp_tasks::Parked};
    for reason in [
        LimitReason::ProviderCredit,
        LimitReason::SubscriptionWindow,
        LimitReason::RateLimit,
    ] {
        let f = Fixture::new().await?;
        let id = submit_in_new_session(&f).await?;
        let run = claim(&f, id).await?;
        let until = chrono::Utc::now() + chrono::Duration::hours(2);
        assert_eq!(
            limit_waits::park(&f.pool, run, reason, Some(until)).await?,
            Parked::Parked
        );
        let router = admin(&f);
        let path = format!("{RUNS}/{id}/resume");
        for status in [StatusCode::ACCEPTED, StatusCode::OK] {
            let reply = call(
                &router,
                request("POST", &path).header("idempotency-key", "retry"),
                Some(json!({})),
            )
            .await?;
            assert_eq!(reply.status, status, "{}", reply.json);
            assert_eq!(reply.json, json!({"runId":id}));
        }
        assert!(sqlx::query_scalar::<_,bool>("SELECT retry_provider FROM run WHERE application_id=$1 AND id=$2 AND status='queued'")
        .bind(f.app).bind(id).fetch_one(&f.pool).await?);
    }
    Ok(())
}
