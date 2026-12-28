use super::*;
use crate::{
    agent::BoxMutation,
    run_error::{SANDBOX_LEASE_EXPIRED, SANDBOX_LOST},
    worker::watch_box,
};

struct FakeBoxTool<'a>(patina_worker::box_tools::BoxTools<'a>);

impl Dispatcher for FakeBoxTool<'_> {
    fn permits(&self, _: &str, _: &Value) -> bool {
        true
    }

    async fn dispatch(&self, _: &str, _: &Value, context: &DispatchContext<'_>) -> DispatchOutcome {
        self.0
            .dispatch("read", &json!({"path": "example.txt"}), context)
            .await
    }
}

#[tokio::test]
async fn box_loss_after_send_uses_the_tool_definition_for_run_disposition() -> TestResult {
    for (mutates, supervise_transport) in
        [(false, false), (true, false), (false, true), (true, true)]
    {
        let (fixture, claim) = claim_box_tool_run("full").await?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let (client, runner) = fake_box_tool_client(claim.fence, deadline, true, true).await?;
        let loss = client.disconnect_signal();
        let client = tokio::sync::Mutex::new(client);
        let tools = FakeBoxTool(patina_worker::box_tools::BoxTools::new(&client, deadline));
        let name = if mutates { "write" } else { "read" };
        let catalog = named_catalog(name, mutates, 64, 25);
        let provider = ProviderScript::new(
            &catalog,
            [Ok(turn(&[
                ("initial", name, json!({"argument": "first"})),
                ("must-not-run", name, json!({"argument": "second"})),
            ]))],
        );
        Box::pin(
            fixture
                .worker()
                .supervise(&claim, &CancellationToken::new(), |agent| {
                    let (catalog, provider, tools) = (&catalog, &provider, &tools);
                    async move {
                        let execute =
                            agent.execute_with_tools(ModelSource::ApiKey(provider), catalog, tools);
                        if supervise_transport {
                            Box::pin(watch_box(loss, deadline, &agent.box_mutation, execute)).await
                        } else {
                            execute.await
                        }
                    }
                }),
        )
        .await;
        runner.await?;
        let run_id = claim.fence.run_id;
        assert_events(&fixture, run_id, &["uncertain"]).await?;
        let row = fixture.snapshot(run_id).await?;
        if mutates {
            assert_eq!(row.status, "needs_attention");
            assert_eq!(row.attention.as_deref(), Some("recovery_unsupported"));
        } else {
            assert_eq!(row.status, "failed");
            let events = fixture.events(run_id).await?;
            let (_, kind, result) = events.last().ok_or("missing final run event")?;
            assert_eq!(kind, "run.failed");
            assert_eq!(result["failure"]["message"], SANDBOX_LOST);
        }
    }
    Ok(())
}

#[tokio::test]
async fn box_watchdog_routes_transport_loss_using_the_sent_definition() -> TestResult {
    for (name, input, mutates) in [
        ("read", json!({"path": "file"}), false),
        ("write", json!({"path": "file", "text": "new"}), true),
        ("bash", json!({"command": "printf secret"}), true),
    ] {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let fence = RunFence {
            application_id: ApplicationId(Uuid::now_v7()),
            run_id: RunId(Uuid::now_v7()),
            fence: 1,
        };
        let (client, runner) = fake_box_tool_client_for(fence, deadline, vec![name], true).await?;
        let loss = client.disconnect_signal();
        let client = tokio::sync::Mutex::new(client);
        let tools = patina_worker::box_tools::BoxTools::new(&client, deadline);
        let catalog = patina_tools::box_tools::catalog()?;
        let mutation = BoxMutation::default();
        let cancel = CancellationToken::new();
        let context = mutation.track(catalog.get(name).unwrap(), DispatchContext::new(&cancel));
        let execution = async {
            let outcome = tools.dispatch(name, &input, &context).await;
            assert!(matches!(outcome, DispatchOutcome::Uncertain));
            pending().await
        };
        let result = watch_box(loss, deadline, &mutation, execution).await;
        assert!(context.was_sent());
        if mutates {
            assert!(matches!(result, Err(RunError::BoxMutationUncertain)));
        } else {
            assert!(
                matches!(result, Err(RunError::Failed(failure)) if failure.message == SANDBOX_LOST)
            );
        }
        runner.await?;
    }
    Ok(())
}

#[tokio::test]
async fn box_watchdog_enforces_lease_for_pending_provider_and_tool_calls() {
    for sent in [false, true] {
        let catalog = catalog(true);
        let mutation = BoxMutation::default();
        let cancel = CancellationToken::new();
        let context = mutation.track(
            catalog.get("test_tool").unwrap(),
            DispatchContext::new(&cancel),
        );
        if sent {
            assert!(context.mark_sent());
        }
        let result = watch_box(
            pending::<()>(),
            tokio::time::Instant::now(),
            &mutation,
            pending(),
        )
        .await;
        if sent {
            assert!(matches!(result, Err(RunError::BoxMutationUncertain)));
        } else {
            assert!(
                matches!(result, Err(RunError::Failed(failure)) if failure.message == SANDBOX_LEASE_EXPIRED)
            );
        }
    }
}

async fn fake_box_tool_client(
    fence: patina_store::execution::RunFence,
    deadline: tokio::time::Instant,
    enabled: bool,
    lose_after_send: bool,
) -> TestResult<(patina_execution::Client, tokio::task::JoinHandle<()>)> {
    let expected = if enabled {
        vec!["read", "grep", "glob"]
    } else {
        vec![]
    };
    fake_box_tool_client_for(fence, deadline, expected, lose_after_send).await
}
