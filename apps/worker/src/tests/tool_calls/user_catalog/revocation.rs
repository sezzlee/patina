use super::*;

#[tokio::test]
async fn policy_revocation_before_search_hides_denied_tools_and_never_grants_new_rights()
-> TestResult {
    let case = Case::new(false).await?;
    let gateway = case.prepare(&case.claim).await?;
    query("UPDATE mcp_server_policy SET user_catalog_rules=$2 WHERE application_id=$1")
        .bind(case.f.app.0)
        .bind(json!({"read":[{"prefix":"records."}]}))
        .execute(&case.f.pool)
        .await?;
    let provider = ProviderScript::new(
        &Catalog::default().with_discovery(true)?,
        [
            Ok(turn(&[("find", "search_tools", json!({"limit":1}))])),
            Ok(turn(&[
                (
                    "stale",
                    "call_tool",
                    json!({"ref":case.reference(true),"arguments_json":"{}"}),
                ),
                (
                    "bad",
                    "call_tool",
                    json!({"ref":case.reference(false),"arguments_json":"{\"bad\":true}"}),
                ),
            ])),
            Ok(Message::assistant().with_text("done")),
        ],
    );
    case.run(&case.claim, &gateway, &provider).await?;
    let responses = provider.responses.lock().unwrap();
    let page: Value = serde_json::from_str(&responses[0][0].2)?;
    assert_eq!(page["tools"][0]["name"], "records.get");
    assert_eq!(page["next_cursor"], Value::Null);
    assert!(responses[1][0].2.contains("Tool unavailable"));
    assert!(responses[1][1].2.contains("Invalid tool input"));
    for (_, _, message) in &responses[1] {
        assert!(!message.contains("records.") && !message.contains("-sentinel"));
    }
    assert!(case.script.lock().unwrap().calls.is_empty());
    Ok(())
}

#[tokio::test]
async fn expired_grant_refuses_resume_but_removal_after_approval_settles_without_sending()
-> TestResult {
    let case = Case::new(true).await?;
    let provider = case.call(true).await?;
    let run = case.claim.fence.run_id;
    answer_write(&case.f, run, AnswerRunInputRequest::Approve).await?;
    let resumed = case.f.claim().await?;
    case.script.lock().unwrap().expired = true;
    assert!(case.prepare(&resumed).await.is_err());
    assert_eq!(case.script.lock().unwrap().listed, 1);
    case.script.lock().unwrap().expired = false;
    case.script.lock().unwrap().offer = Some(READ);
    let gateway = case.prepare(&resumed).await?;
    case.run(&resumed, &gateway, &provider).await?;
    assert_eq!(case.f.snapshot(run).await?.status, "succeeded");
    assert_eq!(
        provider.responses.lock().unwrap().last().unwrap()[0].2,
        crate::gateway::UNAVAILABLE
    );
    let script = case.script.lock().unwrap();
    assert!(script.calls.is_empty());
    assert_eq!(script.listed, 3);
    Ok(())
}

#[tokio::test]
async fn recovery_rejects_a_missing_pin_instead_of_discovering_static_tools() -> TestResult {
    let case = Case::new(false).await?;
    let f = &case.f;
    let run = case.claim.fence;
    let _gateway = case.prepare(&case.claim).await?;
    patina_store::execution::release_for_recovery(&f.pool, run).await?;
    assert_eq!(recover_expired_runs(&f.pool, Some(f.app)).await?, 1);
    let retry = f.claim().await?;
    assert!(retry.fence.fence > run.fence);
    let gateway = case.prepare(&retry).await?;
    let catalog = gateway.catalog().map_err(|_| "catalog")?;
    assert!(
        catalog
            .deferred()
            .any(|(_, target)| target.reference == case.reference(false))
    );
    query("DELETE FROM run_user_gateway_catalog WHERE application_id=$1 AND run_id=$2 AND tenant_id='tenant' AND actor_id='actor'")
        .bind(f.app.0).bind(run.run_id.0).execute(&f.pool).await?;
    assert!(case.prepare(&retry).await.is_err());
    assert_eq!(case.script.lock().unwrap().listed, 1);
    Ok(())
}

#[tokio::test]
async fn revised_write_while_waiting_closes_the_approval_without_dispatch() -> TestResult {
    let logs = Arc::new(Mutex::new(Vec::new()));
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_writer(TestLog(logs.clone()))
        .with_max_level(tracing::Level::DEBUG)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let case = Case::new(true).await?;
    let provider = case.call(true).await?;
    let run = case.claim.fence.run_id;
    let f = &case.f;
    let input = query_scalar(
        "SELECT id FROM run_input WHERE application_id=$1 AND run_id=$2 AND state='open'",
    )
    .bind(f.app.0)
    .bind(run.0)
    .fetch_one(&f.pool)
    .await?;
    case.script.lock().unwrap().offer = Some(REVISED_WRITE);
    let detail = patina_store::run_inputs::application_detail(&f.pool, f.scope(), run, input)
        .await?
        .ok_or("input")?;
    assert!(detail.catalog_approval.is_none());
    let text = String::from_utf8(logs.lock().unwrap().clone())?;
    assert!(text.contains("gateway approval refused"));
    assert!(!text.contains("records.") && !text.contains("-sentinel"));
    assert!(matches!(
        patina_store::run_inputs::answer(
            &f.pool,
            f.scope(),
            run,
            input,
            &AnswerRunInputRequest::Approve
        )
        .await?,
        patina_store::run_inputs::Decided::Closed
    ));
    assert_eq!(case.script.lock().unwrap().listed, 3);
    let resumed = f.claim().await?;
    let gateway = case.prepare(&resumed).await?;
    case.run(&resumed, &gateway, &provider).await?;
    assert_eq!(f.snapshot(run).await?.status, "succeeded");
    assert_eq!(
        provider.responses.lock().unwrap().last().unwrap()[0].2,
        crate::gateway::UNAVAILABLE
    );
    assert!(case.script.lock().unwrap().calls.is_empty());
    Ok(())
}

#[tokio::test]
async fn revoked_after_resolution_stops_both_effects_before_tools_call() -> TestResult {
    let case = Case::new(false).await?;
    let gateway = case.prepare(&case.claim).await?;
    let catalog = gateway.catalog().map_err(|_| "catalog")?;
    case.script.lock().unwrap().offer = Some(EMPTY);
    let tools = RunTools {
        gateway: Some(&gateway),
        reporting: None,
        workspace: None,
        external: None,
        platform: None,
        skills: None,
        delivery: None,
    };
    let cancel = CancellationToken::new();
    for (definition, _) in catalog.deferred() {
        let context = DispatchContext::new(&cancel).with_tool_call_id(Uuid::now_v7());
        let result = tools
            .dispatch(definition.name(), &json!({}), &context)
            .await;
        assert!(
            matches!(result,DispatchOutcome::RejectedWithMessage(message) if message==crate::gateway::UNAVAILABLE)
        );
        assert!(!context.was_sent());
    }
    assert_eq!(catalog.deferred().count(), 2);
    let script = case.script.lock().unwrap();
    assert_eq!((script.confirmations, script.listed), (3, 2));
    assert!(script.calls.is_empty());
    Ok(())
}

struct TestLog(Arc<Mutex<Vec<u8>>>);
impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for TestLog {
    type Writer = Self;
    fn make_writer(&'a self) -> Self {
        Self(self.0.clone())
    }
}
impl std::io::Write for TestLog {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
