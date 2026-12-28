use super::*;

async fn parked_catalog_write(
    f: &Fixture,
    gateway: &Gateway,
    expire: bool,
) -> TestResult<(Uuid, Uuid)> {
    let run = write_caller(f, gateway, &[]).await?;
    park_write(f, run, expire).await
}

#[tokio::test]
async fn user_catalog_approval_is_disclosed_only_on_the_application_input_route() -> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    let (id, input) = parked_catalog_write(&f, &gateway, false).await?;
    let arguments = json!({"note":"argument-sentinel-731"});
    let path = format!("/v1/runs/{id}/inputs/{input}");
    for status in [StatusCode::TOO_MANY_REQUESTS, StatusCode::BAD_GATEWAY] {
        gateway.script.lock().unwrap().refusal = Some(status);
        for (method, body) in [("GET", None), ("POST", Some(json!({"action":"approve"})))] {
            let retry = call(&f.router, f.request(method, &path), body).await?;
            retry.assert_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "Gateway access could not be confirmed. Retry the input request.",
            );
        }
    }
    gateway.script.lock().unwrap().refusal = None;
    let detail = call(&f.router, f.request("GET", &path), None).await?;
    assert_eq!(detail.headers["cache-control"], "no-store");
    assert_eq!(
        detail.json["catalogApproval"]["tool"],
        "records.set-private-731"
    );
    assert_eq!(detail.json["catalogApproval"]["arguments"], arguments);
    let key = Uuid::now_v7().to_string();
    let router =
        patina_api::router_with_admin(f.pool.clone(), Duration::from_millis(500), Some(&key));
    let panel = |method: &str, url: &str| {
        axum::http::Request::builder()
            .uri(url)
            .method(method)
            .header("authorization", format!("Bearer {key}"))
    };
    let settings = format!("/admin/v1/applications/{}/gateway/catalog", f.app);
    let revision = call(&router, panel("GET", &settings), None).await?.json["revision"].clone();
    let blocked = call(
        &router,
        panel("PUT", &settings),
        Some(json!({
            "expectedRevision":revision, "policy":{"mode":"static"}
        })),
    )
    .await?;
    blocked.assert_error(
        StatusCode::CONFLICT,
        "gateway_catalog_drain_required",
        "Drain open gateway executions before switching catalog modes.",
    );
    for url in [
        format!("/admin{path}"),
        format!("/admin/v1/runs/{id}/events/page"),
        format!("/admin/v1/applications/{}/gateway/catalog", f.app),
    ] {
        let reply = call(&router, panel("GET", &url), None).await?;
        assert_eq!(reply.status, StatusCode::OK);
        let text = reply.json.to_string();
        assert!(!text.contains("set-private-731") && !text.contains("-sentinel"));
    }
    let denied = call(
        &router,
        panel("POST", &format!("/admin{path}")),
        Some(json!({"action":"approve"})),
    )
    .await?;
    assert_eq!(denied.status, StatusCode::FORBIDDEN);
    let receipt = call(
        &f.router,
        f.request("POST", &path),
        Some(json!({"action":"approve"})),
    )
    .await?;
    assert_eq!(receipt.status, StatusCode::OK);
    assert!(!receipt.json.to_string().contains("-sentinel"));
    Ok(())
}

#[tokio::test]
async fn user_catalog_late_approval_expires_before_revocation() -> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    let (id, input) = parked_catalog_write(&f, &gateway, true).await?;
    query(
        "SELECT pg_sleep(greatest(0, extract(epoch FROM expires_at-clock_timestamp())))
         FROM run_input WHERE application_id=$1 AND run_id=$2 AND id=$3",
    )
    .bind(f.app)
    .bind(id)
    .bind(input)
    .execute(&f.pool)
    .await?;
    let path = format!("/v1/runs/{id}/inputs/{input}");
    let reply = call(
        &f.router,
        f.request("POST", &path),
        Some(json!({"action":"approve"})),
    )
    .await?;
    assert_eq!(reply.status, StatusCode::CONFLICT);
    let detail = call(&f.router, f.request("GET", &path), None).await?;
    assert_eq!(detail.json["state"], "expired");
    Ok(())
}
