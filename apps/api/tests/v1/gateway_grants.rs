use super::*;

#[tokio::test]
async fn gateway_writes_require_the_operator_envelope() -> TestResult {
    let f = Fixture::new().await?;
    let body = json!({
        "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1}}},
        "policy":{"version":1,"tools":{"native":"none","gateway":{"mode":"all"}},"approvals":"gateway"}
    });
    let create = || {
        call(
            &f.router,
            f.request("POST", "/v1/sessions"),
            Some(body.clone()),
        )
    };
    let session = create().await?;
    assert_eq!(session.status, StatusCode::CREATED, "{}", session.json);
    query("UPDATE application SET gateway_owns_writes=false WHERE id=$1")
        .bind(f.app)
        .execute(&f.pool)
        .await?;
    create().await?.assert_error(StatusCode::FORBIDDEN,"forbidden",
        "The execution policy asks for more than the application is allowed (gateway-owned writes).");
    f.submit(session.id("id"),"revoked","",json!({"input":{"kind":"text","text":"hello"}})).await?
        .assert_error(StatusCode::FORBIDDEN,"forbidden",
        "The execution policy asks for more than the application is allowed (gateway-owned writes).");
    Ok(())
}

async fn claim_gateway_attempt(fixture: &Fixture, run_id: Uuid) -> TestResult<(i32, Uuid)> {
    let run = accounting::claim(fixture).await?;
    assert_eq!(run.fence.run_id.0, run_id);
    let fence = run.fence.fence;
    let attempt = query_scalar("SELECT id FROM attempt WHERE run_id=$1 AND fence=$2")
        .bind(run_id)
        .bind(fence)
        .fetch_one(&fixture.pool)
        .await?;
    Ok((fence, attempt))
}

#[tokio::test]
async fn gateway_grant_http_authority_and_rotation_statuses_are_scoped() -> TestResult {
    let fixture = Fixture::new().await?;
    query("UPDATE application SET tool_gateway_name = 'fixture', tool_gateway_url = 'http://10.42.0.9/mcp' WHERE id = $1")
        .bind(fixture.app).execute(&fixture.pool).await?;
    discovered_tools(&fixture, &[]).await?;
    let session = fixture.new_session().await?;
    let accepted = fixture.submit(session.id("id"), "fenced", "", json!({
        "input":{"kind":"text","text":"hello"},
        "toolGateway":{"mode":"fenced-v1","token":"0123456789abcdef","productFence":2,"grantGeneration":4}
    })).await?;
    assert_eq!(
        accepted.status,
        StatusCode::ACCEPTED,
        "set GATEWAY_GRANT_KEY_HEX for this test"
    );
    let run_id = accepted.id("runId");
    let path = format!("/v1/runs/{run_id}/gateway-grant");
    let response = call(&fixture.router, fixture.request("GET", &path), None).await?;
    assert_eq!(response.status, StatusCode::NOT_FOUND);
    assert_eq!(response.headers["cache-control"], "no-store");
    let (fence, attempt) = claim_gateway_attempt(&fixture, Uuid::parse_str(run_id)?).await?;
    let response = call(&fixture.router, fixture.request("GET", &path), None).await?;
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(response.headers["cache-control"], "no-store");
    assert_eq!(
        response.json,
        json!({"runId":run_id,"attemptId":attempt,
        "routerFence":fence,"productFence":2,"grantGeneration":4})
    );
    let rotation = json!({
        "expected":{"attemptId":attempt,"routerFence":fence,"productFence":2,"grantGeneration":4},
        "productFence":3,"token":"0123456789abcdef-new"
    });
    for status in [StatusCode::OK, StatusCode::CONFLICT] {
        let response = call(
            &fixture.router,
            fixture.request("POST", &path),
            Some(rotation.clone()),
        )
        .await?;
        assert_eq!(response.status, status);
        assert_eq!(response.headers["cache-control"], "no-store");
        if status == StatusCode::OK {
            assert_eq!(
                response.json,
                json!({"runId":run_id,"attemptId":attempt,
                "routerFence":fence,"productFence":3,"grantGeneration":5})
            );
        }
    }
    let other = Fixture::new().await?;
    let response = call(&other.router, other.request("POST", &path), Some(rotation)).await?;
    assert_eq!(response.status, StatusCode::NOT_FOUND);
    assert_eq!(response.headers["cache-control"], "no-store");
    Ok(())
}
