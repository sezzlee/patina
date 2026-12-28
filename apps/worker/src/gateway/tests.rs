use patina_store::gateway::catalog::Effect;
use patina_tools::DispatchContext;
use serde_json::json;

use super::*;

#[tokio::test]
async fn gateway_write_is_rejected_before_acquiring_a_permit_or_contacting_the_store() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://test:test@127.0.0.1:1/test")
        .unwrap();
    let app = ApplicationId(Uuid::new_v4());
    let limit = Gateways::default().limit(app);
    let _held = limit.permits.acquire_many(4).await.unwrap();
    let name = "mcp_fixture_write";
    let gateway = GatewayTools {
        catalogs: Arc::default(),
        scope: None,
        server: "fixture".into(),
        tenant: "tenant".into(),
        actor: "actor".into(),
        registration: 1,
        pool: &pool,
        run: RunFence {
            application_id: app,
            run_id: patina_contracts::RunId(Uuid::new_v4()),
            fence: 1,
        },
        deadline: Some(Instant::now()),
        limit: Arc::clone(&limit),
        timeout: Duration::ZERO,
        tools: HashMap::from([(
            name.to_owned(),
            RemoteTool {
                user: None,
                original_name: "Write".into(),
                effect: Effect::Write,
                definition: serde_json::from_value(json!({
                    "description":"Write a record","inputSchema":{"type":"object"},"readOnly":false,
                }))
                .unwrap(),
            },
        )]),
    };
    let cancellation = tokio_util::sync::CancellationToken::new();
    let context = DispatchContext::new(&cancellation);
    assert!(
        matches!(gateway.dispatch(name, &json!({}), &context, None).await,
        DispatchOutcome::RejectedWithMessage(message) if message.contains("Gateway write"))
    );
    assert!(!context.was_sent());
}

#[tokio::test]
async fn gateway_server_limit_releases_dropped_requests_and_observes_retry_after() {
    let gateways = Gateways::default();
    let limit = gateways.limit(ApplicationId(Uuid::new_v4()));
    let deadline = Instant::now() + Duration::from_secs(1);
    let hold = || limit.run(deadline, std::future::pending::<Result<(), GatewayError>>());
    let mut active = [
        Box::pin(hold()),
        Box::pin(hold()),
        Box::pin(hold()),
        Box::pin(hold()),
        Box::pin(hold()),
    ];
    for request in &mut active {
        let state =
            std::future::poll_fn(|cx| std::task::Poll::Ready(request.as_mut().poll(cx))).await;
        assert!(state.is_pending());
    }
    assert_eq!(limit.permits.available_permits(), 0);
    drop(active);
    assert_eq!(limit.permits.available_permits(), 4);
    assert!(matches!(
        limit
            .run(deadline, async {
                Err::<(), _>(GatewayError::RateLimited(Some(Duration::from_secs(2))))
            })
            .await,
        Err(GatewayError::RateLimited(Some(_)))
    ));
    assert!(matches!(
        limit.run(deadline, async { Ok(()) }).await,
        Err(GatewayError::RateLimited(None))
    ));
}
