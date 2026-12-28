use super::*;

#[tokio::test]
async fn health_goldens_and_real_readiness_probe() -> TestResult {
    let fixture = Fixture::new().await?;
    for path in ["/health/live", "/health/ready"] {
        let response = call(&fixture.router, Request::get(path), None).await?;
        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(response.json, json!({ "status": "ok" }));
    }
    fixture.pool.close().await;
    let response = call(&fixture.router, Request::get("/health/ready"), None).await?;
    response.assert_error(
        StatusCode::SERVICE_UNAVAILABLE,
        "unavailable",
        "The database is not reachable.",
    );
    Ok(())
}

#[tokio::test]
async fn an_unauthenticated_body_is_refused_before_it_is_read() -> TestResult {
    let fixture = Fixture::new().await?;
    let large = prompt(&"x".repeat(2 * 1024 * 1024));
    for path in ["/v1/sessions", "/v1/unknown"] {
        let response = call(&fixture.router, Request::post(path), Some(large.clone())).await?;
        let expected = if path == "/v1/sessions" {
            StatusCode::UNAUTHORIZED
        } else {
            StatusCode::NOT_FOUND
        };
        assert_eq!(response.status, expected, "{path}: {}", response.json);
    }
    Ok(())
}

#[tokio::test]
async fn body_parser_distinguishes_submission_and_standard_limits() -> TestResult {
    let fixture = Fixture::new().await?;
    let large = json!({ "input": { "kind": "text", "text": "x".repeat(1024 * 1024) } });
    let session = fixture.new_session().await?;
    let response = fixture
        .submit(session.id("id"), "large", "", large.clone())
        .await?;
    response.assert_error(
        StatusCode::BAD_REQUEST,
        "invalid_request",
        "The request is not valid: input.text.",
    );
    let response = call(
        &fixture.router,
        fixture.request("POST", "/v1/sessions"),
        Some(large),
    )
    .await?;
    response.assert_error(
        StatusCode::PAYLOAD_TOO_LARGE,
        "invalid_request",
        "The request is not valid.",
    );
    Ok(())
}
