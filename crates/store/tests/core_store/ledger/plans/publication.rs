use super::super::{
    advance,
    splits::{self, waits},
};
use super::*;
use patina_contracts::{
    ApplicationId,
    v1::{
        CatalogDefinition, CatalogVersion, CreateCatalogEntry, FailureCode, RunFailure, RunResult,
        WorkflowDefinition,
    },
};
use patina_runtime::workflow::{canonical_digest, publication::PublicationMapping};
use patina_store::{
    catalog::{
        self, CatalogError, Publication, Publisher, Refusal,
        plan_source::{self, Source, SourceAccess},
    },
    evidence::Access,
    ledger::splits::JoinMode,
    session_history::{HistoryTurn, load_history},
};

async fn preview(
    f: &Fixture,
    scope: ActorScope<'_>,
    root: Uuid,
    plan: Uuid,
    revision: i64,
) -> Result<Source, CatalogError> {
    let mut tx = f.pool.begin().await?;
    query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    let source = plan_source::read(
        &mut tx,
        SourceAccess::Preview(Access::Actor(scope)),
        root,
        plan,
        revision,
    )
    .await?;
    tx.commit().await?;
    Ok(source)
}

async fn complete(f: &Fixture, run: RunFence) -> TestResult {
    ledger::drain(&f.pool, f.scope("tenant"), run.run_id.0).await?;
    waits::succeed(f, run, "answer").await?;
    close_root(f, run).await
}

async fn successful(f: &Fixture) -> TestResult<(Uuid, Uuid)> {
    let run = owner(f).await?;
    let receipt = accept(f, run, change(0, "private task")).await?;
    admitted(f, run, 1, "research").await?;
    waits::succeed(f, claim_parent(f).await?, "private result").await?;
    complete(f, run).await?;
    Ok((run.run_id.0, receipt.plan_id))
}

pub(crate) async fn publish_split_step(f: &Fixture) -> TestResult<(CatalogVersion, AgentSelector)> {
    use patina_store::catalog::publication;
    query("UPDATE application SET catalog_management=true WHERE id=$1")
        .bind(f.id.0)
        .execute(&f.pool)
        .await?;
    let (leaf, leaf_digest) = splits::agent(f, "leaf", 1).await?;
    let (step, step_digest) = splits::publish_agent(
        f,
        "splitter",
        json!({
            "formatVersion":1,"profile":{"id":f.profile,"revision":1},
            "model":"fixture","role":"splitter","tools":{"children":[
                {"name":"review","purpose":"Review","id":json!(leaf)["id"],"version":1}
            ]}
        }),
    )
    .await?;
    splits::allow(f, &[leaf_digest, step_digest]).await?;
    let run = queue(f, planner(f, &step).await?).await?;
    let plan = accept(f, run, change(0, "private task")).await?.plan_id;
    admitted(f, run, 1, "research").await?;
    waits::succeed(f, claim_parent(f).await?, "private result").await?;
    complete(f, run).await?;
    let scope = f.scope("tenant");
    let root = run.run_id.0;
    let mut request = json!({"revision":1,
        "destination":{"type":"create","name":"reviews","displayName":"Reviews"},
        "templates":[{"slot":"task_1_1","parts":[{"type":"input","name":"customer"}]}]});
    let preview = publication::preview(
        &f.pool,
        Access::Actor(scope),
        root,
        plan,
        serde_json::from_value(request.clone())?,
    )
    .await?;
    assert!(preview.valid);
    request["approval"] = json!({"approved":true,"previewToken":preview.preview_token});
    let result = publication::publish(
        &f.pool,
        scope,
        root,
        plan,
        "reviews",
        serde_json::from_value(request)?,
    )
    .await?;
    Ok((result.version, leaf))
}

#[tokio::test]
async fn source_requires_the_application_tenant_actor_root_and_final_revision() -> TestResult {
    guarded(async move |f| {
        let (root, plan) = successful(&f).await?;
        let scope = f.scope("tenant");
        preview(&f, scope, root, plan, 1).await?;
        for (other, id) in [
            (
                ActorScope {
                    application_id: ApplicationId(Uuid::now_v7()),
                    ..scope
                },
                root,
            ),
            (f.scope("other"), root),
            (
                ActorScope {
                    actor_id: "other",
                    ..scope
                },
                root,
            ),
            (scope, Uuid::now_v7()),
        ] {
            assert!(matches!(
                preview(&f, other, id, plan, 1).await,
                Err(CatalogError::Refused(Refusal::NotFound))
            ));
        }
        assert!(matches!(
            preview(&f, scope, root, plan, 2).await,
            Err(CatalogError::Refused(Refusal::Conflict))
        ));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn completed_tasks_require_a_successful_owner() -> TestResult {
    guarded(async move |f| {
        let run = owner(&f).await?;
        let receipt = accept(&f, run, change(0, "work")).await?;
        admitted(&f, run, 1, "research").await?;
        waits::succeed(&f, claim_parent(&f).await?, "done").await?;
        let scope = f.scope("tenant");
        let root = run.run_id.0;
        ledger::drain(&f.pool, scope, root).await?;
        assert!(matches!(
            preview(&f, scope, root, receipt.plan_id, 1).await,
            Err(CatalogError::Refused(Refusal::Conflict))
        ));
        cleanup(&f, run).await?;
        assert!(matches!(
            preview(&f, scope, root, receipt.plan_id, 1).await,
            Err(CatalogError::Refused(Refusal::Conflict))
        ));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn saved_successful_owner_answer_cannot_hide_a_failed_task() -> TestResult {
    guarded(async move |f| {
        let run = owner(&f).await?;
        let receipt = accept(&f, run, change(0, "work")).await?;
        admitted(&f, run, 1, "research").await?;
        let child = claim_parent(&f).await?;
        waits::succeed(&f, run, "kept").await?;
        let failed = Finished::Failed(RunFailure {
            code: FailureCode::Internal,
            message: "failed".into(),
            reason: None,
        });
        assert_eq!(
            execution::finish_run(&f.pool, child, failed).await?,
            FinishState::Finished
        );
        advance(&f).await?;
        assert_ineligible(&f, run, receipt.plan_id).await
    })
    .await
}

#[tokio::test]
async fn early_answer_abandons_an_unstarted_suffix_even_after_a_successful_stage() -> TestResult {
    guarded(async move |f| {
        let run = owner(&f).await?;
        let mut input = change(0, "work");
        input
            .remaining
            .stages
            .extend(stages::next(0, "future").remaining.stages);
        let receipt = accept(&f, run, input).await?;
        admitted(&f, run, 1, "research").await?;
        waits::succeed(&f, run, "early").await?;
        waits::succeed(&f, claim_parent(&f).await?, "done").await?;
        advance(&f).await?;
        assert_eq!(read(&f, run, None).await?.abandoned_stages, ["later"]);
        assert_ineligible(&f, run, receipt.plan_id).await
    })
    .await
}

async fn assert_ineligible(f: &Fixture, run: RunFence, plan: Uuid) -> TestResult {
    let scope = f.scope("tenant");
    let root = run.run_id.0;
    assert!(
        query_scalar::<_, bool>(
            "SELECT status='succeeded' FROM run WHERE (application_id,id)=($1,$2)"
        )
        .bind(f.id.0)
        .bind(root)
        .fetch_one(&f.pool)
        .await?
    );
    assert!(matches!(
        preview(f, scope, root, plan, 1).await,
        Err(CatalogError::Refused(Refusal::Conflict))
    ));
    ledger::drain(&f.pool, scope, root).await?;
    close_root(f, run).await
}

#[tokio::test]
async fn uncertain_grandchild_write_blocks_an_otherwise_successful_source() -> TestResult {
    guarded(async move |f| {
        let (run, _) = reservations::tree(&f, 6, 4, 12).await?;
        let receipt = accept(&f, run, change(0, "parent")).await?;
        admitted(&f, run, 1, "research").await?;
        let child = claim_parent(&f).await?;
        let nested = accept(&f, child, change(0, "child")).await?;
        admitted(&f, child, 1, "research").await?;
        let leaf = claim_parent(&f).await?;
        waits::succeed(&f, leaf, "done").await?;
        waits::succeed(&f, child, "done").await?;
        preview(&f, f.scope("tenant"), run.run_id.0, nested.plan_id, 1).await?;
        complete(&f, run).await?;
        let scope = f.scope("tenant");
        let root = run.run_id.0;
        preview(&f, scope, root, receipt.plan_id, 1).await?;
        // Isolate the write check. A sent operation present during normal
        // finalization would also stop the owner, masking a missing subtree check.
        recovery::record_write(&f, leaf, "sent").await?;
        assert!(matches!(
            preview(&f, scope, root, receipt.plan_id, 1).await,
            Err(CatalogError::Refused(Refusal::Conflict))
        ));
        Ok(())
    })
    .await
}

async fn private_owner(
    f: &Fixture,
    first: &AgentSelector,
    second: &AgentSelector,
    marker: &str,
) -> TestResult<(RunFence, SessionId)> {
    let mut agent = planner(f, first).await?;
    let target = json!(second);
    let children = agent["definition"]["tools"]["children"]
        .as_array_mut()
        .ok_or("missing child")?;
    children[0]["name"] = json!(format!("read_{marker}"));
    children[0]["purpose"] = json!(format!("purpose-{marker}"));
    children.push(json!({"name":format!("edit_{marker}"),"purpose":marker,
        "id":target["id"],"version":target["version"]}));
    let id = session(f, agent).await?;
    let input = json!({"kind":"text","text":format!("prompt-{marker}")});
    let tags = json!({"customer":marker});
    let context = format!("context-{marker}");
    let mut admission = f.admission(id, marker, &[8; 32], &input);
    admission.deadline_ms = Some(120_000);
    admission.options.context = Some(&context);
    admission.options.tags = Some(&tags);
    assert!(matches!(
        accept_run(&f.pool, &admission).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    Ok((claim_parent(f).await?, id))
}

async fn private_answer(f: &Fixture, owner: RunFence, id: SessionId, marker: &str) -> TestResult {
    let item = |role: &str, content: Value| {
        json!({"version":1,
        "message":{"role":role,"content":[content],"metadata":{"trace":marker}}})
    };
    let turn = HistoryTurn {
        session_id: id,
        base_seq: 0,
        provider: "fixture-provider".into(),
        model: "fixture".into(),
        items: vec![
            item(
                "user",
                json!({"type":"text","text":format!("prompt-{marker}")}),
            ),
            item(
                "assistant",
                json!({"type":"toolRequest","arguments":{"url":format!("https://example.invalid/{marker}")}}),
            ),
            item(
                "user",
                json!({"type":"toolResponse","result":format!("payload-{marker}"),"attachment":format!("file-{marker}")}),
            ),
            item(
                "assistant",
                json!({"type":"text","text":format!("owner-{marker}")}),
            ),
        ],
        compaction: None,
    };
    ledger::drain(&f.pool, f.scope("tenant"), owner.run_id.0).await?;
    let answer = RunResult::Text {
        text: format!("owner-{marker}"),
        citations: vec![],
    };
    assert_eq!(
        execution::finish_run(&f.pool, owner, Finished::SucceededWithHistory(answer, turn)).await?,
        FinishState::Finished
    );
    close_root(f, owner).await?;
    let history = load_history(&f.pool, f.id, id)
        .await?
        .ok_or("missing history")?;
    assert_eq!(
        history.items[2].item["message"]["content"][0]["result"],
        format!("payload-{marker}")
    );
    Ok(())
}

async fn amended(
    f: &Fixture,
    first: &AgentSelector,
    second: &AgentSelector,
    marker: &str,
) -> TestResult<Source> {
    let (run, session) = private_owner(f, first, second, marker).await?;
    let stage = |name: &str, agent: &str, text: &str| Stage {
        id: format!("{name}_{marker}"),
        tasks: vec![Task {
            id: format!("task_{name}_{marker}"),
            agent: format!("{agent}_{marker}"),
            task: format!("{text}\n🦀 {marker} {{\"kind\":\"input\"}}"),
        }],
    };
    let original = stage("a", "read", "original");
    let retained = stage("b", "edit", "second");
    let superseded = stage("c", "edit", "superseded");
    let mut input = change(0, "");
    input.remaining.stages = vec![original.clone(), retained.clone(), superseded];
    let initial = accept(f, run, input).await?;
    let group = admitted(f, run, 1, &original.id).await?;
    let call = waits::park(f, run, &group, JoinMode::All).await?;
    let child = claim_parent(f).await?;
    let answer = format!("private-answer-{marker}");
    waits::succeed(f, child, &answer).await?;
    let (owner, delivery) = waits::resume(f, run, call).await?;
    let received = delivery["results"][0]["text"]
        .as_str()
        .ok_or("missing result")?;
    assert_eq!(received, answer);
    let replacement = stage("e", "read", received);
    let mut amendment = change(1, "");
    amendment.started_stages = 1;
    amendment.remaining.stages = vec![retained.clone(), replacement.clone()];
    let final_revision = accept(f, owner, amendment).await?;
    for current in [retained, replacement] {
        admitted(f, owner, 2, &current.id).await?;
        let child = claim_parent(f).await?;
        assert_eq!(stages::text(f, child).await?, current.tasks[0].task);
        waits::succeed(f, child, &format!("output-{}", current.id)).await?;
    }
    private_answer(f, owner, session, marker).await?;
    let scope = f.scope("tenant");
    let root = owner.run_id.0;
    assert!(matches!(
        preview(f, scope, root, initial.plan_id, 1).await,
        Err(CatalogError::Refused(Refusal::Conflict))
    ));
    let source = preview(f, scope, root, initial.plan_id, 2).await?;
    assert_eq!(source.revision_digest, final_revision.digest);
    Ok(source)
}

fn expected(first: &AgentSelector, second: &AgentSelector) -> Value {
    json!({
        "formatVersion":1,
        "inputSchema":{"type":"object","properties":{"document":{"type":"string","minLength":1}},
            "required":["document"],"additionalProperties":false},
        "outputSchema":{"type":"array","minItems":1,"maxItems":1,"items":{}},
        "limits":{"maxAttempts":1,"maxParallel":1,"maxInvocations":3},
        "root":{"kind":"sequence","id":"main","steps":[
            {"kind":"parallel","id":"stage_1","branches":[
                {"kind":"agent","id":"task_1_1","agent":first,"gateway":false,"onFailure":"fail",
                 "prompt":[{"kind":"input","path":["document"]}]}]},
            {"kind":"parallel","id":"stage_2","branches":[
                {"kind":"agent","id":"task_2_1","agent":second,"gateway":false,"onFailure":"fail",
                 "prompt":[{"kind":"step","id":"stage_1","path":[0]}]}]},
            {"kind":"parallel","id":"stage_3","branches":[
                {"kind":"agent","id":"task_3_1","agent":first,"gateway":false,"onFailure":"fail",
                 "prompt":["Review ",{"kind":"step","id":"stage_2","path":[0]}]}]}
        ]}
    })
}

async fn publish_workflow(
    f: &Fixture,
    name: &str,
    workflow: WorkflowDefinition,
) -> TestResult<CatalogVersion> {
    query("UPDATE application SET catalog_management=true WHERE id=$1")
        .bind(f.id.0)
        .execute(&f.pool)
        .await?;
    let create = CreateCatalogEntry {
        name: name.into(),
        display_name: name.into(),
        body: CatalogDefinition::Workflow(Box::new(workflow)),
    };
    Ok(catalog::publish(
        &f.pool,
        f.id,
        name,
        Publisher::Application,
        Publication::Create(create),
    )
    .await?)
}

#[tokio::test]
async fn amending_abc_to_abe_keeps_only_verified_pins_and_replacement_prompts() -> TestResult {
    guarded(async move |f| {
        let (first, reader) = splits::agent(&f, "first", 1).await?;
        let (second, editor) = splits::agent(&f, "second", 1).await?;
        splits::allow(&f, &[reader, editor]).await?;
        let left = amended(&f, &first, &second, "canaryalpha").await?;
        let right = amended(&f, &first, &second, "canarybeta").await?;
        assert_ne!(left.revision_digest, right.revision_digest);
        let mapping: PublicationMapping = serde_json::from_value(json!({
            "parameters":["document"],"templates":[
                {"slot":"task_1_1","parts":[{"type":"input","name":"document"}]},
                {"slot":"task_2_1","parts":[{"type":"result","slot":"task_1_1"}]},
                {"slot":"task_3_1","parts":[
                    {"type":"text","applicationAuthored":true,"text":"Review "},
                    {"type":"result","slot":"task_2_1"}
                ]}
            ]
        }))?;
        let expected = expected(&first, &second);
        let digest = canonical_digest("patina/workflow/v1", &expected)?;
        for (name, source) in [("left", left), ("right", right)] {
            let workflow = source.projection.compile(&mapping)?;
            assert_eq!(json!(workflow), expected);
            assert_eq!(canonical_digest("patina/workflow/v1", &workflow)?, digest);
            let version = publish_workflow(&f, name, workflow).await?;
            assert_eq!(version.digest, digest);
            for number in [None, Some(1)] {
                let history = catalog::versions(&f.pool, f.id, version.entry_id, number).await?;
                assert_eq!(json!(history[0].body)["definition"], expected);
                assert!(!serde_json::to_string(&history)?.contains("canary"));
            }
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn frozen_task_keeps_its_version_across_catalog_and_plan_changes() -> TestResult {
    guarded(async move |f| {
        let (target, digest) = splits::agent(&f, "reader", 1).await?;
        splits::allow(&f, std::slice::from_ref(&digest)).await?;
        let run = queue(&f, planner(&f, &target).await?).await?;
        let receipt = accept(&f, run, change(0, "first")).await?;
        admitted(&f, run, 1, "research").await?;
        waits::succeed(&f, claim_parent(&f).await?, "result").await?;
        let AgentSelector::Catalog { id, .. } = target else {
            return Err("missing selector".into());
        };
        let append = serde_json::from_value(json!({"expectedLatestVersion":1,
            "body":{"kind":"agent","definition":{
                "formatVersion":1,"profile":{"id":f.profile,"revision":1},
                "model":"fixture","role":"changed"
            }}
        }))?;
        let next = catalog::publish(
            &f.pool,
            f.id,
            "next",
            Publisher::Operator,
            Publication::Version(id, append),
        )
        .await?;
        assert_ne!(digest, next.digest);
        let mut amendment = change(1, "");
        amendment.started_stages = 1;
        amendment.remaining.stages.clear();
        accept(&f, run, amendment).await?;
        complete(&f, run).await?;
        let root = run.run_id.0;
        let scope = f.scope("tenant");
        let source = preview(&f, scope, root, receipt.plan_id, 2).await?;
        let pins: Vec<_> = source
            .projection
            .slots()
            .map(|(slot, pin)| (slot, pin.id, pin.version.get(), pin.digest.as_str()))
            .collect();
        assert_eq!(pins, [("task_1_1".into(), id, 1, digest.as_str())]);
        catalog::archive(&f.pool, f.id, id, Publisher::Operator).await?;
        assert!(matches!(
            preview(&f, scope, root, receipt.plan_id, 2).await,
            Err(CatalogError::Refused(Refusal::NotFound))
        ));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn expired_events_leave_a_publishable_source_and_purge_waits_for_the_receipt() -> TestResult {
    guarded(expiry).await
}

async fn expiry(f: Fixture) -> TestResult {
    let (root, plan) = successful(&f).await?;
    let app = Some(f.id);
    let scope = f.scope("tenant");
    query(
        "UPDATE run SET finished_at=now()-interval '100 years'
               WHERE (application_id,execution_root_id)=($1,$2)",
    )
    .bind(f.id.0)
    .bind(root)
    .execute(&f.pool)
    .await?;
    assert_eq!(
        retention::purge_expired_run_events(&f.pool, app, 10).await?,
        2
    );
    let mut tx = f.pool.begin().await?;
    let source = plan_source::read(&mut tx, SourceAccess::Publish(scope), root, plan, 1).await?;
    let mapping: PublicationMapping = serde_json::from_value(json!({
        "parameters":["topic"],"templates":[{"slot":"task_1_1","parts":[{"type":"input","name":"topic"}]}]
    }))?;
    let workflow = source.projection.compile(&mapping)?;
    // The sweep uses SKIP LOCKED. Both the owner and the earlier child
    // are due while the source transaction is still preparing the link.
    assert_eq!(retention::delete_expired_runs(&f.pool, app, 10).await?, 0);
    let version = publish_workflow(&f, "published", workflow).await?;
    // Exercise the two retention lifetimes with a receipt for the ordinary
    // catalog version. Approval and atomic publication belong to the writer.
    let receipt: Uuid = query_scalar(
        "INSERT INTO catalog_publication_receipt(application_id,entry_id,version,operation,
             approved_definition_digest,compiler_version,mapping_digest,published_at,approved_by)
         SELECT application_id,entry_id,version,'plan_publication',definition_digest,1,$3,
                published_at,published_by
         FROM catalog_version WHERE (application_id,entry_id,version)=($1,$2,1) RETURNING id",
    )
    .bind(f.id.0)
    .bind(version.entry_id)
    .bind(canonical_digest("mapping/v1", &mapping)?)
    .fetch_one(&mut *tx)
    .await?;
    query(
        "INSERT INTO catalog_publication_source(application_id,receipt_id,root_id,plan_id,revision)
               VALUES ($1,$2,$3,$4,1)",
    )
    .bind(f.id.0)
    .bind(receipt)
    .bind(root)
    .bind(plan)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    let linked = async || {
        sqlx::query_as::<_, (Uuid, Option<Uuid>)>(
            "SELECT r.entry_id,s.plan_id FROM catalog_publication_receipt r
             LEFT JOIN catalog_publication_source s
               ON (s.application_id,s.receipt_id)=(r.application_id,r.id)
             WHERE (r.application_id,r.id)=($1,$2)",
        )
        .bind(f.id.0)
        .bind(receipt)
        .fetch_one(&f.pool)
        .await
    };
    assert_eq!(linked().await?, (version.entry_id, Some(plan)));
    assert_eq!(retention::delete_expired_runs(&f.pool, app, 10).await?, 2);
    assert_eq!(linked().await?, (version.entry_id, None));
    assert!(matches!(
        preview(&f, scope, root, plan, 1).await,
        Err(CatalogError::Refused(Refusal::NotFound))
    ));
    assert_eq!(
        catalog::versions(&f.pool, f.id, version.entry_id, Some(1)).await?[0].digest,
        version.digest
    );
    Ok(())
}
