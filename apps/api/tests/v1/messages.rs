use super::*;

#[tokio::test]
async fn message_submission_requires_the_original_tenant_and_actor() -> TestResult {
    let fixture = Fixture::new().await?;
    let run = super::events::queued_run(&fixture).await?;
    let path = format!("/v1/runs/{}/messages", run.0);
    let body = json!({"text":"follow up"});
    for (tenant, actor) in [("other", ACTOR), (TENANT, "other")] {
        let request = Request::post(&path)
            .header("authorization", format!("Bearer {}", fixture.key))
            .header("patina-tenant", tenant)
            .header("patina-actor", actor)
            .header("idempotency-key", "note");
        let reply = call(&fixture.router, request, Some(body.clone())).await?;
        assert_eq!(reply.status, StatusCode::NOT_FOUND);
    }
    let reply = call(&fixture.router, Request::post(path), Some(body)).await?;
    assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
    assert_eq!(reply.json["code"], "unauthenticated");
    Ok(())
}

#[tokio::test]
async fn run_messages_return_scoped_immutable_receipts_and_never_echo_text() -> TestResult {
    let fixture = Fixture::new().await?;
    let session = fixture.new_session().await?;
    let run = fixture
        .submit(
            session.id("id"),
            "original",
            "",
            json!({"input":{"kind":"text","text":"start"}}),
        )
        .await?;
    let id = run.id("runId");
    let path = format!("/v1/runs/{id}/messages");
    let request = || {
        fixture
            .request("POST", &path)
            .header("idempotency-key", "note")
    };
    let text = json!({"text":"  private instruction\n"});
    for (body, status) in [
        (json!({"text":" \n"}), 422),
        (json!({"text":"nul\0"}), 422),
        (json!({"text":"é".repeat(4097)}), 422),
        (json!({"text":"x".repeat(1024 * 1024)}), 413),
        (json!({"text":"hi","role":"system"}), 400),
        (json!({"text":42}), 400),
    ] {
        let rejected = call(&fixture.router, request(), Some(body)).await?;
        assert_eq!(rejected.status.as_u16(), status);
        assert_eq!(rejected.json["code"], "invalid_request");
        assert!(rejected.json["requestId"].is_string());
    }
    for invalid in [
        fixture.request("POST", &path),
        request().header("idempotency-key", "other"),
    ] {
        assert_eq!(
            call(&fixture.router, invalid, Some(text.clone()))
                .await?
                .status,
            StatusCode::BAD_REQUEST
        );
    }
    let accepted = call(&fixture.router, request(), Some(text.clone())).await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED);
    assert_eq!(accepted.id("runId"), id);
    assert_eq!(accepted.json["sequence"], 1);
    assert!(accepted.json["acceptedAt"].is_string());
    assert_eq!(accepted.json.as_object().unwrap().len(), 4);
    let retry = call(&fixture.router, request(), Some(text.clone())).await?;
    assert_eq!(retry.status, StatusCode::OK);
    assert_eq!(retry.json, accepted.json);
    let conflict = call(
        &fixture.router,
        request(),
        Some(json!({"text":"private instruction"})),
    )
    .await?;
    assert_eq!(conflict.status, StatusCode::CONFLICT);
    assert_eq!(conflict.json["code"], "idempotency_conflict");
    let other = Fixture::new().await?;
    let hidden = call(
        &other.router,
        other
            .request("POST", &path)
            .header("idempotency-key", "note"),
        Some(text.clone()),
    )
    .await?;
    assert_eq!(hidden.status, StatusCode::NOT_FOUND);
    let payload: Value = query_scalar("SELECT payload FROM run_event WHERE application_id=$1 AND run_id=$2 AND type='message.queued'")
        .bind(fixture.app).bind(id.parse::<Uuid>()?).fetch_one(&fixture.pool).await?;
    assert_eq!(
        payload,
        json!({"messageId":accepted.id("messageId"),"sequence":1})
    );
    call(
        &fixture.router,
        fixture.request("POST", &format!("/v1/runs/{id}/cancel")),
        None,
    )
    .await?;
    let closed = call(&fixture.router, request(), Some(text)).await?;
    assert_eq!(closed.status, StatusCode::CONFLICT);
    assert_eq!(closed.json["code"], "conflict");
    Ok(())
}
