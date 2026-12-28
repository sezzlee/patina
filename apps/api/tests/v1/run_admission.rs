use super::*;

#[tokio::test]
async fn unsupported_adapters_are_refused_before_run_admission_writes() -> TestResult {
    for (adapter, kind) in [("other-adapter", "agent"), ("patina", "model")] {
        let fixture = Fixture::with_profile(adapter, kind, Some(1000)).await?;
        let session: Uuid = query_scalar(
            "INSERT INTO session (application_id, tenant_id, actor_id, profile_id, profile_revision)
             VALUES ($1, $2, $3, $4, 1) RETURNING id",
        )
        .bind(fixture.app)
        .bind(TENANT)
        .bind(ACTOR)
        .bind(&fixture.profile)
        .fetch_one(&fixture.pool)
        .await?;
        fixture
            .submit(
                &session.to_string(),
                "unsupported",
                "?includeReceipt=true",
                prompt("hi"),
            )
            .await?
            .assert_error(
                StatusCode::FORBIDDEN,
                "forbidden",
                "The profile is not available to this application.",
            );
        let (runs, receipts): (i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM run WHERE application_id = $1),
                    (SELECT count(*) FROM submission_receipt WHERE application_id = $1)",
        )
        .bind(fixture.app)
        .fetch_one(&fixture.pool)
        .await?;
        assert_eq!((runs, receipts), (0, 0));
    }
    Ok(())
}

#[tokio::test]
async fn usd_ceiling_and_application_budget_at_admission() -> TestResult {
    let fixture = Fixture::new().await?;
    let session = fixture.new_session().await?;
    let submit = |max| {
        fixture.submit(
            session.id("id"),
            "first",
            "",
            json!({"input":{"kind":"text","text":"hello"},"resourceLimits":{"maxUsd":max}}),
        )
    };
    for invalid in [json!(0), json!(-1), json!("NaN")] {
        let result = submit(invalid).await?;
        assert!(result.status.is_client_error(), "{}", result.json);
    }
    let accepted = submit(json!(0.25)).await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    assert_eq!(accepted.json["resources"]["spend"]["maxUsd"], 0.25);

    query("WITH updated AS (UPDATE application SET monthly_budget_usd=1 WHERE id=$1 RETURNING id)
                    INSERT INTO operator_reported_usage(application_id,idempotency_key,request_digest,service,quantity,unit,cost_usd,occurred_at)
                    SELECT id,'usage',sha256('usage'::bytea),'search',1,'call',1,now() FROM updated")
                    .bind(fixture.app)
                    .execute(&fixture.pool)
                    .await?;
    let new_session = fixture.new_session().await?;
    let mut refused = fixture
        .submit(new_session.id("id"), "second", "", prompt("hello"))
        .await?;
    let reset = refused
        .json
        .as_object_mut()
        .unwrap()
        .remove("resetsAt")
        .unwrap();
    chrono::DateTime::parse_from_rfc3339(reset.as_str().unwrap())?;
    refused.assert_error(
        StatusCode::TOO_MANY_REQUESTS,
        "application_budget_exhausted",
        "The application has reached its monthly USD budget.",
    );
    assert!(refused.headers["retry-after"].to_str()?.parse::<u64>()? > 0);
    assert_eq!(submit(json!(0.25)).await?.id("runId"), accepted.id("runId"));
    Ok(())
}

#[tokio::test]
async fn run_deadline_uses_the_shorter_present_limit_and_rejects_unbounded_overflow() -> TestResult
{
    let f = Fixture::new().await?;
    for (profile, requested, expected) in [
        (Some(1000), None, Some(1000)),
        (Some(1000), Some(2000), Some(1000)),
        (Some(1000), Some(500), Some(500)),
        (None, Some(500), Some(500)),
        (None, None, None),
        (None, Some(2_147_483_648_i64), None),
    ] {
        query("UPDATE profile_revision SET deadline_ms=$2 WHERE profile_id=$1")
            .bind(&f.profile)
            .bind(profile)
            .execute(&f.pool)
            .await?;
        let session = if requested == Some(2_147_483_648) {
            f.agent(json!({"limits":{"deadlineMs":500}})).await?
        } else {
            f.new_session().await?
        };
        let mut limits = json!({"maxTotalInputWaitMs":1234});
        if let Some(ms) = requested {
            limits["deadlineMs"] = json!(ms);
        }
        let accepted = f
            .submit(
                session.id("id"),
                "deadline",
                "",
                json!({
                    "input":{"kind":"text","text":"hello"}, "limits":limits
                }),
            )
            .await?;
        if requested == Some(2_147_483_648) {
            accepted.assert_error(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "The request is not valid: limits.deadlineMs.",
            );
        } else {
            assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
            let stored: (Option<i32>, i64) = sqlx::query_as(
                "SELECT deadline_ms, max_total_input_wait_ms FROM run
                 WHERE application_id=$1 AND id=$2",
            )
            .bind(f.app)
            .bind(Uuid::parse_str(accepted.id("runId"))?)
            .fetch_one(&f.pool)
            .await?;
            assert_eq!(stored, (expected, 1234));
        }
    }
    Ok(())
}
