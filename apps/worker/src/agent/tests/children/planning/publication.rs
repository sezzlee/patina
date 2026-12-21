use super::*;
use chrono::{SecondsFormat, TimeDelta, Utc};
use patina_contracts::{
    RunId, WorkflowId,
    v1::{CatalogVersion, DefinitionIdentity, WorkflowStatus},
};
use patina_store::{
    catalog::{self, Refusal, publication},
    evidence::Access,
    retention,
    workflows::{SubmitWorkflowOutcome, advance_due_workflows, get_workflow, submit_workflow},
};
use uuid::Uuid;

async fn stage(
    f: &Fixture,
    owner: &ClaimedRun,
    amendment: Value,
    revision: i64,
    name: &str,
    task: &str,
    output: &str,
) -> TestResult<ClaimedRun> {
    let turns = [
        turn(&[(
            if revision == 1 { "initial" } else { "revise" },
            "plan_amend",
            amendment,
        )]),
        turn(&[(
            name,
            "plan_start",
            json!({"baseRevision":revision,"stage":name}),
        )]),
    ];
    let join = JoinProvider(
        RecordingProvider::new(
            "openai",
            turns
                .into_iter()
                .map(|m| (vec![m], Some(usage_with_finish(None)))),
        ),
        if revision == 1 {
            "wait_first"
        } else {
            "wait_last"
        },
    );
    run_with_platform(&f.worker(), owner, None, &join, false).await;
    let requests = join.0.recorded();
    assert_eq!(result(&requests[1])?["revision"], revision);
    if revision == 2 {
        assert_eq!(
            result(&requests[0])?["results"][0]["text"],
            "private-evidence"
        );
    }
    assert_eq!(
        f.snapshot(owner.fence.run_id).await?.status,
        "waiting_mcp_task"
    );
    let child = f.claim().await?;
    assert_eq!(child.input["text"], task);
    play(f, &child, "openai", vec![answer(output)]).await;
    assert_eq!(f.snapshot(child.fence.run_id).await?.status, "succeeded");
    workflows::tick(f, 1).await?;
    reclaim(f, owner).await
}

async fn complete_plan(f: &Fixture, owner: ClaimedRun) -> TestResult<Uuid> {
    let initial = json!({"baseRevision":0,"startedStages":0,"remaining":[
        {"id":"collect","tasks":[{"id":"sample","agent":"writer","task":"private-original"}]},
        {"id":"report","tasks":[{"id":"write","agent":"writer","task":"private-obsolete"}]}
    ]});
    let next = stage(
        f,
        &owner,
        initial,
        1,
        "collect",
        "private-original",
        "private-evidence",
    )
    .await?;
    let amendment = json!({"baseRevision":1,"startedStages":1,"remaining":[
        {"id":"report","tasks":[{"id":"write","agent":"writer","task":"Use private-evidence"}]}
    ]});
    let last = stage(
        f,
        &next,
        amendment,
        2,
        "report",
        "Use private-evidence",
        "private-final",
    )
    .await?;
    let requests = play(f, &last, "openai", vec![answer("private-owner")]).await;
    assert_eq!(result(&requests[0])?["results"][0]["text"], "private-final");
    assert_eq!(f.snapshot(owner.fence.run_id).await?.status, "succeeded");
    ledger::drain(&f.pool, f.scope(), owner.fence.run_id.0).await?;
    let revision = ledger::plans::by_owner(&f.pool, f.scope(), owner.fence.run_id, None)
        .await?
        .ok_or("missing completed plan")?;
    assert!(revision.closed);
    assert_eq!(revision.receipt.revision, 2);
    Ok(revision.receipt.plan_id)
}

async fn publish_review(
    f: &Fixture,
    root: Uuid,
    plan: Uuid,
    previous: Option<Uuid>,
    prefix: &str,
) -> TestResult<CatalogVersion> {
    let destination = previous.map_or_else(
        || json!({"type":"create","name":"reports","displayName":"Reports"}),
        |id| json!({"type":"version","entryId":id,"expectedLatestVersion":1}),
    );
    let mut request = json!({"revision":2,"destination":destination,"templates":[
        {"slot":"task_1_1","parts":[{"type":"text","text":prefix,"applicationAuthored":true},{"type":"input","name":"customer"}]},
        {"slot":"task_2_1","parts":[{"type":"text","text":"Report ","applicationAuthored":true},{"type":"result","slot":"task_1_1"}]}
    ]});
    let review = publication::preview(
        &f.pool,
        Access::Actor(f.scope()),
        root,
        plan,
        serde_json::from_value(request.clone())?,
    )
    .await?;
    assert!(review.valid);
    request["approval"] = json!({"approved":true,"previewToken":review.preview_token});
    let published = publication::publish(
        &f.pool,
        f.scope(),
        root,
        plan,
        if previous.is_some() {
            "second"
        } else {
            "first"
        },
        serde_json::from_value(request)?,
    )
    .await?;
    assert_eq!(
        Some(&published.version.digest),
        review.definition_digest.as_ref()
    );
    let persisted = serde_json::to_string(&published)?;
    for canary in [
        "private-",
        "collect",
        "sample",
        "writer",
        &root.to_string(),
        &plan.to_string(),
    ] {
        assert!(!persisted.contains(canary), "{canary}");
    }
    Ok(published.version)
}

async fn admit(
    f: &Fixture,
    version: &CatalogVersion,
    customer: &str,
) -> TestResult<SubmitWorkflowOutcome> {
    let now = Utc::now();
    let request = serde_json::from_value(json!({
        "definition":{"type":"catalog","id":version.entry_id,"version":version.version},
        "input":{"customer":customer},
        "limits":{"maxParallel":1,"maxAttempts":1,"maxInvocations":2},
        "deadlineAt":(now+TimeDelta::minutes(2)).to_rfc3339_opts(SecondsFormat::Millis,true)
    }))?;
    Ok(submit_workflow(&f.pool, f.scope(), customer, &request, now).await?)
}

struct Caller {
    id: WorkflowId,
    customer: &'static str,
    prefix: &'static str,
    attempts: Vec<RunId>,
}

async fn caller(
    f: &Fixture,
    version: &CatalogVersion,
    customer: &'static str,
    prefix: &'static str,
) -> TestResult<Caller> {
    let SubmitWorkflowOutcome::Accepted(workflow) = admit(f, version, customer).await? else {
        return Err("published workflow was not admitted".into());
    };
    assert!(
        matches!(workflow.definition,Some(DefinitionIdentity::Catalog{id,version:n,digest})
        if (id,n)==(version.entry_id,version.version) && digest==version.digest)
    );
    Ok(Caller {
        id: workflow.id,
        customer,
        prefix,
        attempts: Vec::new(),
    })
}

async fn drive(f: &Fixture, callers: &mut [Caller]) -> TestResult {
    for round in 0..=2 * callers.len() {
        advance_due_workflows(
            &f.pool,
            Some(f.app),
            Utc::now() + TimeDelta::seconds(i64::try_from(round)? + 1),
            10,
            Duration::ZERO,
        )
        .await?;
        if round == 2 * callers.len() {
            break;
        }
        // Recreate the worker and its single-slot registration across every attempt.
        let run = f.claim().await?;
        let caller = callers
            .iter_mut()
            .find(|c| Some(c.id) == run.workflow_id)
            .ok_or("foreign attempt")?;
        let customer = caller.customer;
        let (expected, reply) = match caller.attempts.len() {
            0 => (
                format!("{}{customer}", caller.prefix),
                format!("draft-{customer}"),
            ),
            1 => (
                format!("Report draft-{customer}"),
                format!("final-{customer}"),
            ),
            _ => return Err("duplicate workflow attempt".into()),
        };
        assert_eq!(run.input["text"], expected);
        let requests = play(f, &run, "openai", vec![answer(&reply)]).await;
        assert_eq!(requests.len(), 1);
        let wire = String::from_utf8_lossy(&requests[0].wire);
        assert!(wire.contains(&expected));
        assert!(!wire.contains("private-"));
        assert_eq!(f.snapshot(run.fence.run_id).await?.status, "succeeded");
        caller.attempts.push(run.fence.run_id);
    }
    for caller in callers {
        let saved = get_workflow(&f.pool, f.scope(), caller.id)
            .await?
            .ok_or("missing workflow")?;
        assert_eq!(saved.invocations.succeeded, 2);
        let page = list_workflow_invocations(&f.pool, f.scope(), caller.id, 0, 10)
            .await?
            .ok_or("missing invocations")?;
        assert_eq!(page.invocations.len(), 2);
        assert_eq!(caller.attempts.len(), 2);
        for (index, invocation) in page.invocations.iter().enumerate() {
            assert_eq!(invocation.node_id, format!("task_{}_1", index + 1));
            assert_eq!(invocation.attempts, 1);
            assert_eq!(invocation.run_id, Some(caller.attempts[index]));
        }
        assert!(
            matches!(saved.status,WorkflowStatus::Succeeded{result} if result==json!([format!("final-{}",caller.customer)]))
        );
        ledger::drain(&f.pool, f.scope(), caller.id.0).await?;
    }
    Ok(())
}

#[tokio::test]
async fn revised_plan_migrates_callers_and_rolls_back_across_restart_and_source_purge() -> TestResult
{
    let (f, mut agent) = configured(true, true, false).await?;
    enable(&f).await?;
    agent["definition"]["tools"]["planning"] = json!(true);
    query("UPDATE application SET catalog_management=true,max_active_runs=4,max_active_runs_per_tenant=4,max_queued_runs=4,max_queued_runs_per_tenant=4 WHERE id=$1")
        .bind(f.app.0).execute(&f.pool).await?;
    fleet::run(f.pool.clone(), f.app.0, None, Box::pin(lifecycle(f, agent))).await
}

async fn lifecycle(f: Fixture, agent: Value) -> TestResult {
    let owner = submit(&f, agent).await?;
    let root = owner.fence.run_id.0;
    let plan = Box::pin(complete_plan(&f, owner)).await?;
    let first = publish_review(&f, root, plan, None, "Check ").await?;
    let alice = caller(&f, &first, "Alice", "Check ").await?;
    let second = publish_review(&f, root, plan, Some(first.entry_id), "Audit ").await?;
    assert_ne!(first.digest, second.digest);
    let bob = caller(&f, &second, "Bob", "Audit ").await?;
    let rollback = serde_json::from_value(
        json!({"sourceVersion":1,"expectedLatestVersion":2,"expectedSourceDigest":first.digest}),
    )?;
    let third = catalog::rollback(
        &f.pool,
        f.app,
        first.entry_id,
        "restore",
        Publisher::Application,
        &rollback,
    )
    .await?
    .version;
    assert_eq!(third.version, 3);
    assert_eq!(third.digest, first.digest);
    Box::pin(drive(&f, &mut [alice, bob])).await?;
    query("UPDATE run SET finished_at=now()-interval '100 years' WHERE application_id=$1 AND execution_root_id=$2")
        .bind(f.app.0).bind(root).execute(&f.pool).await?;
    retention::purge_expired_run_events(&f.pool, Some(f.app), 10).await?;
    assert_eq!(
        retention::delete_expired_runs(&f.pool, Some(f.app), 10).await?,
        3
    );
    assert!(
        !query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT FROM execution_plan WHERE application_id=$1 AND id=$2)"
        )
        .bind(f.app.0)
        .bind(plan)
        .fetch_one(&f.pool)
        .await?
    );
    let cara = caller(&f, &third, "Cara", "Check ").await?;
    catalog::archive(&f.pool, f.app, first.entry_id, Publisher::Application).await?;
    assert!(matches!(
        admit(&f, &third, "Dara").await?,
        SubmitWorkflowOutcome::Catalog(Refusal::NotFound)
    ));
    Box::pin(drive(&f, &mut [cara])).await
}
