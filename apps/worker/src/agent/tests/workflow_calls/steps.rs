use super::*;
use patina_contracts::{WorkflowId, v1::WorkflowStatus};
use patina_store::{execution, ledger, workflows};
use sqlx::{query, query_scalar};

pub(crate) mod nested_fleet {
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../crates/store/tests/common/nested_fleet.rs"
    ));
}

fn step(f: &Fixture, id: &str, entry: uuid::Uuid) -> Value {
    json!({"kind":"agent","id":id,"prompt":["Quote"],"agent":quote_agent(f, entry)})
}

pub(super) async fn tick(f: &Fixture) -> TestResult {
    advance_due_workflows(
        &f.pool,
        Some(f.app),
        workflows::database_now(&f.pool).await?,
        10,
        Duration::ZERO,
    )
    .await?;
    Ok(())
}

async fn scenario(
    root: impl FnOnce(&Fixture, uuid::Uuid) -> Value,
    check: impl AsyncFnOnce(Fixture, WorkflowId, ClaimedRun) -> TestResult + 'static,
) -> TestResult {
    let (f, _, version) = quote_session().await?;
    query("UPDATE application SET root_max_parallel=1,root_max_workflow_calls=20 WHERE id=$1")
        .bind(f.app.0)
        .execute(&f.pool)
        .await?;
    let definition = root(&f, version.entry_id);
    nested_fleet::run(f.pool.clone(), f.app.0, None, async move {
        let id = crate::tests::workflows::submit(&f, json!({"input":{},"definition":definition}))
            .await?;
        tick(&f).await?;
        let run = f.claim().await?;
        assert_eq!(run.workflow_id, Some(id));
        let pool = f.pool.clone();
        let scope = f.scope();
        check(f, id, run).await?;
        ledger::drain(&pool, scope, id.0).await?;
        Ok(())
    })
    .await
}

pub(super) fn outer(f: &Fixture, entry: uuid::Uuid) -> Value {
    inline(&step(f, "caller", entry))
}

pub(super) fn inline(root: &Value) -> Value {
    json!({"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},"root":root}})
}

fn search(id: &str) -> Message {
    turn(&[(id, "search_tools", json!({"server":"workflows"}))])
}

fn invoke(reference: &str) -> Message {
    turn(&[(
        "invoke",
        "call_tool",
        json!({"ref":reference,"arguments_json":"{}"}),
    )])
}

pub(super) fn result(messages: &[Message]) -> String {
    messages
        .iter()
        .rev()
        .flat_map(|m| m.content.iter().rev())
        .find_map(MessageContentBlock::as_tool_response_text)
        .expect("missing tool result")
}

// Echo the opaque reference actually returned to this caller.
struct Caller(RecordingProvider);

#[async_trait]
impl Provider for Caller {
    fn get_name(&self) -> &'static str {
        "openai"
    }

    async fn stream(
        &self,
        model: &ModelConfig,
        system: &str,
        messages: &[Message],
        tools: &[Tool],
    ) -> Result<MessageStream, ProviderError> {
        if self.0.responses.lock().unwrap().is_empty() {
            let page: Value = serde_json::from_str(&result(messages)).unwrap();
            assert_eq!(page["tools"].as_array().unwrap().len(), 1);
            let reference = page["tools"][0]["ref"].as_str().unwrap();
            self.0
                .responses
                .lock()
                .unwrap()
                .push_back((vec![invoke(reference)], None));
        }
        self.0.stream(model, system, messages, tools).await
    }
}

pub(super) async fn call(f: &Fixture, run: &ClaimedRun) -> Vec<RecordedRequest> {
    let provider = Caller(RecordingProvider::new(
        "openai",
        [(vec![search("find")], None)],
    ));
    workflow_turn_with_small_context(&f.worker(), run, &provider).await;
    let requests = provider.0.recorded();
    assert_eq!(requests.len(), 2);
    requests
}

pub(super) async fn answer(
    f: &Fixture,
    run: &ClaimedRun,
    turns: Vec<Message>,
) -> TestResult<Vec<RecordedRequest>> {
    let provider = RecordingProvider::new("openai", turns.into_iter().map(|m| (vec![m], None)));
    workflow_turn_with_small_context(&f.worker(), run, &provider).await;
    assert_eq!(f.snapshot(run.fence.run_id).await?.status, "succeeded");
    tick(f).await?;
    Ok(provider.recorded())
}

pub(super) fn done() -> Message {
    Message::assistant().with_text("Done")
}

pub(super) async fn succeeded(f: &Fixture, id: WorkflowId) -> TestResult {
    let workflow = workflows::get_workflow(&f.pool, f.scope(), id)
        .await?
        .ok_or("missing outer workflow")?;
    assert!(matches!(workflow.status, WorkflowStatus::Succeeded { .. }));
    Ok(())
}

#[tokio::test]
async fn workflow_step_discovers_parks_and_resumes_pinned_workflow_once() -> TestResult {
    scenario(outer, async move |f, id, run| {
        let parent = run.fence.run_id;
        let (_, targets) = workflows::workflow_targets(&f.pool, run.fence)
            .await?
            .ok_or("missing pins")?;
        let entry = serde_json::from_value(targets[0]["identity"]["id"].clone())?;
        publish(
            &f.pool,
            f.app,
            "changed",
            Publisher::Application,
            Publication::Version(entry, serde_json::from_value(json!({"body":quote(99)}))?),
        )
        .await?;
        let requests = call(&f, &run).await;
        let page: Value = serde_json::from_str(&result(&requests[1].messages))?;
        assert_eq!(page["tools"][0]["version"], 1);
        assert_eq!(f.snapshot(parent).await?.status, "waiting_mcp_task");
        tokio::try_join!(tick(&f), tick(&f))?;
        tick(&f).await?;
        let lost = f.claim().await?;
        assert_eq!(lost.fence.run_id, parent);
        patina_store::mcp_tasks::take_resume(&f.pool, lost.fence)
            .await?
            .ok_or("missing delivery")?;
        execution::release_for_recovery(&f.pool, lost.fence).await?;
        assert_eq!(
            execution::recover_ledger_runs(&f.pool, Some(f.app)).await?,
            1
        );
        tick(&f).await?;
        let resumed = f.claim().await?;
        assert_eq!(resumed.fence.run_id, parent);
        assert!(resumed.fence.fence > lost.fence.fence);
        let replies = answer(&f, &resumed, vec![done()]).await?;
        let responses: Vec<_> = replies[0]
            .messages
            .iter()
            .flat_map(|m| &m.content)
            .filter_map(MessageContentBlock::as_tool_response_text)
            .collect();
        assert_eq!(responses.len(), 2);
        assert_eq!(
            serde_json::from_str::<Value>(&responses[1])?,
            json!({"status":"succeeded","result":42})
        );
        for name in ["workflow.call.started", "workflow.call.completed"] {
            assert_eq!(
                f.events(parent)
                    .await?
                    .iter()
                    .filter(|(_, kind, _)| kind == name)
                    .count(),
                1
            );
        }
        let children: i64 = query_scalar(
            "SELECT count(*) FROM workflow
             WHERE (application_id,execution_parent_run_id)=($1,$2)",
        )
        .bind(f.app.0)
        .bind(parent.0)
        .fetch_one(&f.pool)
        .await?;
        assert_eq!(children, 1);
        succeeded(&f, id).await
    })
    .await
}

#[tokio::test]
async fn workflow_step_resource_observation_preserves_tool_bytes() -> TestResult {
    scenario(outer, async move |f, id, run| {
        let before = call(&f, &run).await;
        tick(&f).await?;
        let resumed = f.claim().await?;
        let after = answer(&f, &resumed, vec![search("again"), done()]).await?;
        let requests = [&before[0], &before[1], &after[0], &after[1]];
        for pair in requests.windows(2) {
            assert!(pair[1].wire.starts_with(&pair[0].wire));
        }
        assert_eq!(result(&before[1].messages), result(&after[1].messages));
        for (request, calls, allowance) in [(&before[0], 16, 1000), (&after[0], 15, 900)] {
            let note = request.messages.last().unwrap().as_concat_text();
            assert!(
                note.contains(&format!("Workflow calls remaining {calls}.")),
                "{note}"
            );
            assert!(note.contains("Invocations remaining in this branch 2."));
            assert!(note.contains(&format!("This run can reserve {allowance} more attempts")));
            assert!(note.contains("The next call can fit up to 2 steps"));
            assert!(note.contains("Remaining depth 2."));
        }
        succeeded(&f, id).await
    })
    .await
}

pub(super) async fn restore_first(
    f: &Fixture,
    first: &patina_contracts::v1::CatalogVersion,
) -> TestResult {
    let request = serde_json::from_value(
        json!({"sourceVersion":1,"expectedLatestVersion":2,"expectedSourceDigest":first.digest}),
    )?;
    let restored = patina_store::catalog::rollback(
        &f.pool,
        f.app,
        first.entry_id,
        "restore",
        Publisher::Application,
        &request,
    )
    .await?;
    assert_eq!(restored.version.version, 3);
    assert_eq!(restored.version.digest, first.digest);
    Ok(())
}

#[tokio::test]
async fn workflow_step_refuses_its_enclosing_workflow_revision() -> TestResult {
    let (f, _, first) = quote_session().await?;
    let body = json!({"kind":"workflow","definition":outer(&f,first.entry_id)["definition"]});
    let second = publish(
        &f.pool,
        f.app,
        "outer",
        Publisher::Application,
        Publication::Version(
            first.entry_id,
            serde_json::from_value(json!({"body":body}))?,
        ),
    )
    .await?;
    nested_fleet::run(f.pool.clone(), f.app.0, None, async move {
        let id = crate::tests::workflows::submit(
            &f,
            json!({"input":{},"definition":{
            "type":"catalog","id":second.entry_id,"version":2}}),
        )
        .await?;
        restore_first(&f, &first).await?;
        tick(&f).await?;
        let run = f.claim().await?;
        let requests = call(&f, &run).await;
        let page: Value = serde_json::from_str(&result(&requests[1].messages))?;
        assert_eq!(page["tools"][0]["version"], 1);
        assert_eq!(f.snapshot(run.fence.run_id).await?.status, "queued");
        let resumed = f.claim().await?;
        let replies = answer(&f, &resumed, vec![done()]).await?;
        assert_eq!(
            result(&replies[0].messages),
            "The workflow would repeat a workflow or agent in this branch."
        );
        assert_eq!(
            query_scalar::<_, i64>("SELECT count(*) FROM workflow_call WHERE application_id=$1")
                .bind(f.app.0)
                .fetch_one(&f.pool)
                .await?,
            0
        );
        succeeded(&f, id).await?;
        ledger::drain(&f.pool, f.scope(), id.0).await?;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn workflow_step_cannot_call_sibling_pin() -> TestResult {
    scenario(
        |f, entry| {
            inline(&json!({"kind":"sequence","id":"pair",
        "steps":[step(f,"left",entry),step(f,"right",entry)]}))
        },
        async move |f, id, left| {
            let first = answer(&f, &left, vec![search("find"), done()]).await?;
            let page: Value = serde_json::from_str(&result(&first[1].messages))?;
            let reference = page["tools"][0]["ref"]
                .as_str()
                .ok_or("missing reference")?;
            let right = f.claim().await?;
            assert_ne!(left.session_id, right.session_id);
            let second =
                answer(&f, &right, vec![search("find"), invoke(reference), done()]).await?;
            let sibling: Value = serde_json::from_str(&result(&second[1].messages))?;
            assert_eq!(sibling["tools"][0]["name"], "quote");
            assert_ne!(sibling["tools"][0]["ref"], reference);
            assert_eq!(
                result(&second[2].messages),
                "Tool unavailable for this workflow step."
            );
            assert_eq!(
                query_scalar::<_, i64>(
                    "SELECT count(*) FROM workflow_call WHERE application_id=$1"
                )
                .bind(f.app.0)
                .fetch_one(&f.pool)
                .await?,
                0
            );
            succeeded(&f, id).await
        },
    )
    .await
}

#[tokio::test]
async fn gemini_schema_still_rejects_explicit_nested_workflow() -> TestResult {
    scenario(outer, async move |f, _, mut run| {
        run.model = Some("gemini-2.5-flash".into());
        run.output_schema = Some(json!({"type":"object"}));
        let provider = &RecordingProvider::new("google", []);
        f.worker()
            .supervise(&run, &CancellationToken::new(), |agent| async move {
                // Isolate explicit discovery from automatic workflow builtins.
                let catalog = Catalog::new(agent.workflow_tools().await?)
                    .unwrap()
                    .with_discovery(true)
                    .unwrap();
                let tools = provider_tools(agent.run, "google", &catalog, false);
                assert_eq!(
                    tools.iter().map(|t| t.name.as_ref()).collect::<Vec<&str>>(),
                    ["call_tool", "search_tools"]
                );
                agent
                    .execute_with_tools(ModelSource::ApiKey(provider), &catalog, &NoTools)
                    .await
            })
            .await;
        assert!(provider.recorded().is_empty());
        assert_eq!(
            f.snapshot(run.fence.run_id).await?.failure_code.as_deref(),
            Some("unsupported_capability")
        );
        tick(&f).await
    })
    .await
}
