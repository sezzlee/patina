use super::*;

#[tokio::test]
async fn revoked_profile_blocks_queued_invocation() -> TestResult {
    revoked_profile(false).await
}

#[tokio::test]
async fn revoked_profile_blocks_claimed_model_spend() -> TestResult {
    revoked_profile(true).await
}

async fn revoked_profile(claim_first: bool) -> TestResult {
    let (f, id) = queued_workflow(false).await?;
    let claimed = if claim_first {
        Some(f.claim().await?)
    } else {
        None
    };
    sqlx::query("DELETE FROM application_profile WHERE application_id=$1 AND profile_id=$2")
        .bind(f.app.0)
        .bind(&f.profile.0)
        .execute(&f.pool)
        .await?;
    let provider = RecordingProvider::new(
        "openai",
        [(
            vec![Message::assistant().with_text("unexpected")],
            Some(usage_with_finish(Some("stop"))),
        )],
    );
    if let Some(claim) = claimed {
        run_with_platform(&f.worker(), &claim, None, &provider, false).await;
    } else {
        assert!(f.claim().await.is_err(), "revoked invocation claimed");
    }
    assert!(provider.recorded().is_empty());
    let state:(String,Option<String>,i64)=sqlx::query_as("SELECT status::text,failure_code,
        (SELECT count(*) FROM operator_model_call WHERE application_id=$1) FROM run WHERE application_id=$1 AND workflow_id=$2")
        .bind(f.app.0).bind(id.0).fetch_one(&f.pool).await?;
    assert_eq!(
        state,
        if claim_first {
            ("failed".into(), Some("execution_stopped".into()), 0)
        } else {
            ("queued".into(), None, 0)
        }
    );
    crate::tests::workflows::tick(&f, 3).await?;
    Ok(())
}
