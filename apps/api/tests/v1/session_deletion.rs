use super::*;

#[tokio::test]
async fn session_deletion_is_scoped_and_has_durable_receipts() -> TestResult {
    let fixture = Fixture::new().await?;
    let session = fixture.new_session().await?;
    let id = session.id("id");
    let path = format!("/v1/sessions/{id}");
    let receipt_path = format!("{path}/deletion-receipt");
    let router = &fixture.router;
    let (_, other_key) = application(&fixture.pool).await?;
    let assert_hidden = |reply: Reply| {
        reply.assert_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "The deletion receipt was not found.",
        );
    };

    assert_hidden(call(router, fixture.request("GET", &receipt_path), None).await?);
    let unknown = format!("/v1/sessions/{}", Uuid::now_v7());
    let reply = call(router, fixture.request("DELETE", &unknown), None).await?;
    assert_eq!(reply.status, StatusCode::NO_CONTENT);
    let submitted = fixture.submit(id, "first", "", prompt("hello")).await?;
    assert_eq!(submitted.status, StatusCode::ACCEPTED);
    let busy = call(router, fixture.request("DELETE", &path), None).await?;
    busy.assert_session_busy(submitted.id("runId"));
    assert_hidden(call(router, fixture.request("GET", &receipt_path), None).await?);

    let run_id = submitted.id("runId");
    let cancelled = call(
        router,
        fixture.request("POST", &format!("/v1/runs/{run_id}/cancel")),
        None,
    )
    .await?;
    assert_eq!(cancelled.status, StatusCode::ACCEPTED);

    let delete = || call(router, fixture.request("DELETE", &path), None);
    assert_eq!(delete().await?.status, StatusCode::NO_CONTENT);
    let session_id = id.parse::<Uuid>()?;
    let deletion_requested_at = || {
        query_scalar::<_, Option<String>>(
            "SELECT deletion_requested_at::text FROM session WHERE application_id = $1 AND id = $2",
        )
        .bind(fixture.app)
        .bind(session_id)
        .fetch_one(&fixture.pool)
    };
    let marked = deletion_requested_at().await?;
    assert!(marked.is_some());
    assert_eq!(delete().await?.status, StatusCode::NO_CONTENT);
    assert_eq!(deletion_requested_at().await?, marked);
    for key in ["first", "new"] {
        let reply = fixture.submit(id, key, "", prompt("hello")).await?;
        reply.assert_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "The session was not found.",
        );
    }

    for (state, removed) in [("blocked", false), ("removed", true)] {
        if removed {
            while patina_store::retention::delete_pending_session_batch(
                &fixture.pool,
                Some(ApplicationId(fixture.app)),
                100,
                1_000,
            )
            .await?
            {}
        }

        let receipt = call(router, fixture.request("GET", &receipt_path), None).await?;
        assert_eq!(receipt.status, StatusCode::OK);
        assert_eq!(receipt.headers["cache-control"], "no-store");
        assert_eq!(
            receipt.json,
            json!({"type": "session", "sessionId": id, "state": state})
        );
        assert_eq!(delete().await?.status, StatusCode::NO_CONTENT);

        for (key, tenant, actor) in [
            (&other_key, TENANT, ACTOR),
            (&fixture.key, TENANT, "another-actor"),
            (&fixture.key, "another-tenant", ACTOR),
        ] {
            let scoped = |method: &str, path: &str| {
                Request::builder()
                    .method(method)
                    .uri(path)
                    .header("authorization", format!("Bearer {key}"))
                    .header("patina-tenant", tenant)
                    .header("patina-actor", actor)
            };
            let reply = call(router, scoped("DELETE", &path), None).await?;
            assert_eq!(reply.status, StatusCode::NO_CONTENT);
            assert_hidden(call(router, scoped("GET", &receipt_path), None).await?);
        }
    }
    Ok(())
}

#[tokio::test]
async fn session_deletion_serializes_with_run_admission() -> TestResult {
    let fixture = Fixture::new().await?;
    let session = fixture.new_session().await?;
    let id = session.id("id");
    let (deleted, submitted) = tokio::join!(
        call(
            &fixture.router,
            fixture.request("DELETE", &format!("/v1/sessions/{id}")),
            None,
        ),
        fixture.submit(id, "race", "", prompt("hello")),
    );
    assert!(matches!(
        (deleted?.status, submitted?.status),
        (StatusCode::NO_CONTENT, StatusCode::NOT_FOUND)
            | (StatusCode::CONFLICT, StatusCode::ACCEPTED)
    ));
    Ok(())
}
