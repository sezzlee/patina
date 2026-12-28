// file-length-exemption: Explicit joins and implicit waits reuse child runs to check when a parent can finish.
use super::super::{advance, split_fleet};
use super::{
    Fixture, Outcome, RunFence, SplitGroup, TestResult, claim_parent, execution, pair, root, split,
    start, task,
};
use patina_contracts::{
    RunStatus, SessionId,
    admin::ProviderFailureDetail,
    v1::{ContextTrimmed, FailureCode, RunFailure, RunResult, WebCitation},
};
use patina_store::{
    execution::{FinishState, Finished},
    ledger::{
        self,
        splits::{JoinMode, empty_result, read},
    },
    mcp_tasks::{Destination, Parked, park_call, take_resume},
    runs::{RunWithProfile, find_run, request_run_cancel},
    session_history::HistoryTurn,
};
use serde_json::{Value, json};
use sqlx::{query, query_as, query_scalar};
use uuid::Uuid;

pub(crate) async fn children(f: &Fixture, group: &SplitGroup) -> TestResult<Vec<RunFence>> {
    let mut claims = Vec::new();
    for _ in &group.children {
        claims.push(claim_parent(f).await?);
    }
    group
        .children
        .iter()
        .map(|child| {
            claims
                .iter()
                .copied()
                .find(|c| c.run_id == child.run_id)
                .ok_or_else(|| "missing split child".into())
        })
        .collect()
}

async fn finish(f: &Fixture, run: RunFence, outcome: Finished) -> TestResult {
    assert_eq!(
        execution::finish_run(&f.pool, run, outcome).await?,
        FinishState::Finished
    );
    Ok(())
}

pub(crate) async fn succeed(f: &Fixture, run: RunFence, text: &str) -> TestResult {
    finish(
        f,
        run,
        Finished::Succeeded(RunResult::Text {
            text: text.into(),
            citations: vec![],
        }),
    )
    .await
}

pub(crate) async fn park(
    f: &Fixture,
    parent: RunFence,
    group: &SplitGroup,
    mode: JoinMode,
) -> TestResult<Uuid> {
    let call = Uuid::now_v7();
    assert_eq!(
        park_call(
            &f.pool,
            parent,
            call,
            "turn",
            Destination::Children {
                group_id: group.id,
                mode
            }
        )
        .await?,
        Parked::Parked
    );
    Ok(call)
}

pub(crate) async fn resume(
    f: &Fixture,
    parent: RunFence,
    call: Uuid,
) -> TestResult<(RunFence, Value)> {
    advance(f).await?;
    let current = claim_parent(f).await?;
    assert_eq!(current.run_id, parent.run_id);
    assert!(current.fence > parent.fence);
    let saved = take_resume(&f.pool, current).await?.ok_or("missing join")?;
    assert_eq!(saved.tool_call_id, call);
    assert_eq!(*saved.checkpoint, "turn");
    Ok((current, serde_json::from_str(&saved.outcome)?))
}

pub(crate) async fn frozen(f: &Fixture, parent: RunFence, call: Uuid) -> TestResult<Vec<Uuid>> {
    Ok(query_scalar("SELECT split_tasks FROM workflow_call
        WHERE (application_id,parent_run_id,tool_call_id)=($1,$2,$3) AND state='waiting' AND reserved_attempts=0")
        .bind(f.id.0).bind(parent.run_id.0).bind(call).fetch_one(&f.pool).await?)
}

async fn asking_tree() -> TestResult<(Fixture, RunFence, [super::AgentSelector; 2])> {
    let f = Fixture::new(8, None).await?;
    let (first, a) = super::agent(&f, "first", 1).await?;
    let (second, b) = super::agent(&f, "second", 1).await?;
    super::allow(&f, &[a, b]).await?;
    query("UPDATE profile_revision p SET settings=settings || $3 FROM application_profile a
           WHERE (a.application_id,a.profile_id)=($1,$2) AND p.profile_id=a.profile_id AND p.revision=1")
        .bind(f.id.0).bind(&f.profile.0).bind(json!({"askUser":true})).execute(&f.pool).await?;
    query("UPDATE application SET root_wall_limit_us=120000000 WHERE id=$1")
        .bind(f.id.0)
        .execute(&f.pool)
        .await?;
    crate::run_messages::queue(&f).await?;
    let parent = claim_parent(&f).await?;
    Ok((f, parent, [first, second]))
}

pub(crate) async fn ask(f: &Fixture, child: RunFence) -> TestResult {
    let wait = patina_tools::InputWait::Questions(
        patina_tools::ask_user::parse(
            &json!({"questions":[{"kind":"text","question":"Which city?"}]}),
        )
        .ok_or("invalid question")?,
    );
    assert_eq!(
        park_call(
            &f.pool,
            child,
            Uuid::now_v7(),
            "turn",
            Destination::Input(&wait)
        )
        .await?,
        Parked::Parked
    );
    Ok(())
}

#[tokio::test]
async fn grandchild_question_is_scoped_to_the_visible_owner_and_its_deadline() -> TestResult {
    use patina_contracts::v1::{AnswerRunInputRequest, ChildInputOrigin, QuestionAnswer};
    use patina_store::run_inputs::{self, Decided};
    let (f, parent, [first, second]) = asking_tree().await?;
    let scope = f.scope("tenant");
    let branch = start(&f, parent, &[task("branch", &first, "go")]).await?;
    park(&f, parent, &branch, JoinMode::All).await?;
    let middle = claim_parent(&f).await?;
    let group = start(
        &f,
        middle,
        &[task("alias", &second, "one"), task("alias", &second, "two")],
    )
    .await?;
    park(&f, middle, &group, JoinMode::All).await?;
    let leaf = children(&f, &group).await?[1];
    ask(&f, leaf).await?;
    let view = snapshot(&f, parent).await?;
    let [pending] = view.pending_inputs.as_slice() else {
        return Err("expected one question".into());
    };
    let origin = ChildInputOrigin {
        agent: "second".into(),
        task_index: 1,
    };
    assert_eq!(pending.origin.as_ref(), Some(&origin));
    let id = pending.input_id;
    let detail = run_inputs::detail(&f.pool, scope, parent.run_id, id)
        .await?
        .ok_or("missing question")?;
    assert_eq!(detail.run_id, parent.run_id);
    assert_eq!(detail.origin, Some(origin));
    assert!(
        query_scalar::<_, bool>(
            "SELECT wall_deadline_at=$3::text::timestamptz FROM execution_root
        WHERE (application_id,id)=($1,$2)"
        )
        .bind(f.id.0)
        .bind(parent.run_id.0)
        .bind(&detail.expires_at)
        .fetch_one(&f.pool)
        .await?
    );
    crate::run_messages::queue(&f).await?;
    let unrelated = claim_parent(&f).await?;
    let other = Fixture::new(4, None).await?;
    let reply = AnswerRunInputRequest::Answer {
        value: QuestionAnswer::Single("Paris".into()),
    };
    for hidden in [middle, leaf] {
        assert!(find_run(&f.pool, scope, hidden.run_id).await?.is_none());
    }
    for (actor, run) in [
        (scope, middle.run_id),
        (scope, leaf.run_id),
        (scope, unrelated.run_id),
        (other.scope("tenant"), parent.run_id),
        (f.scope("elsewhere"), parent.run_id),
    ] {
        assert!(run_inputs::detail(&f.pool, actor, run, id).await?.is_none());
        assert_eq!(
            run_inputs::answer(&f.pool, actor, run, id, &reply).await?,
            Decided::NotFound
        );
    }
    Ok(())
}

#[tokio::test]
async fn cancelling_asking_child_closes_the_input_and_delivers_a_cancelled_join() -> TestResult {
    use patina_contracts::v1::InputState;
    use patina_store::run_inputs;
    let (f, parent, [first, _]) = asking_tree().await?;
    let group = start(&f, parent, &[task("alias", &first, "one")]).await?;
    let call = park(&f, parent, &group, JoinMode::All).await?;
    let child = claim_parent(&f).await?;
    ask(&f, child).await?;
    let id = snapshot(&f, parent).await?.pending_inputs[0].input_id;
    let scope = f.scope("tenant");
    let mut tx = f.pool.begin().await?;
    assert_eq!(
        ledger::cancel(&mut tx, scope, parent.run_id.0, child.run_id.0).await?,
        Outcome::Applied(())
    );
    tx.commit().await?;
    ledger::drain(&f.pool, scope, parent.run_id.0).await?;
    let detail = run_inputs::detail(&f.pool, scope, parent.run_id, id)
        .await?
        .ok_or("missing receipt")?;
    assert_eq!(detail.state, InputState::Closed);
    assert!(snapshot(&f, parent).await?.pending_inputs.is_empty());
    let (_, result) = resume(&f, parent, call).await?;
    assert_eq!(result["results"][0]["status"], "cancelled");
    Ok(())
}

#[tokio::test]
async fn cancelling_implicit_owner_closes_child_question_before_draining() -> TestResult {
    use patina_contracts::v1::{InputResolution, InputState};
    use patina_store::run_inputs;
    let (f, parent, [first, _]) = asking_tree().await?;
    start(&f, parent, &[task("alias", &first, "one")]).await?;
    succeed(&f, parent, "held").await?;
    let child = claim_parent(&f).await?;
    ask(&f, child).await?;
    advance(&f).await?;
    let view = snapshot(&f, parent).await?;
    assert_eq!(view.run.status, RunStatus::Waiting);
    let id = view.pending_inputs[0].input_id;
    let scope = f.scope("tenant");
    let cancelled = request_run_cancel(&f.pool, scope, parent.run_id)
        .await?
        .ok_or("missing owner")?;
    assert!(cancelled.pending_inputs.is_empty());
    let detail = run_inputs::detail(&f.pool, scope, parent.run_id, id)
        .await?
        .ok_or("missing closed input")?;
    assert_eq!(detail.state, InputState::Closed);
    let receipt = detail.receipt.ok_or("missing receipt")?;
    assert_eq!(receipt.run_id, parent.run_id);
    assert_eq!(receipt.resolution, InputResolution::RunCancelled);
    ledger::drain(&f.pool, scope, parent.run_id.0).await?;
    assert_eq!(snapshot(&f, parent).await?.run.status, RunStatus::Cancelled);
    Ok(())
}

#[tokio::test]
async fn split_any_collects_early_results_then_all_returns_the_remainder() -> TestResult {
    let (f, parent, targets) = root().await?;
    let [a, b] = pair(&targets);
    let group = start(
        &f,
        parent,
        &[
            a,
            b,
            task("c", &targets[2], "three"),
            task("d", &targets[3], "four"),
        ],
    )
    .await?;
    let runs = children(&f, &group).await?;
    succeed(&f, runs[2], "third").await?;
    succeed(&f, runs[0], "first").await?;
    let call = park(&f, parent, &group, JoinMode::Any).await?;
    let (parent, result) = resume(&f, parent, call).await?;
    assert_eq!(
        result,
        json!({"key":"research","results":[
        {"index":0,"agent":"z","status":"succeeded","text":"first"},
        {"index":2,"agent":"c","status":"succeeded","text":"third"}
    ],"remaining":2})
    );
    let call = park(&f, parent, &group, JoinMode::All).await?;
    assert_eq!(
        frozen(&f, parent, call).await?,
        [runs[1].run_id.0, runs[3].run_id.0]
    );
    succeed(&f, runs[3], "fourth").await?;
    advance(&f).await?;
    assert_eq!(frozen(&f, parent, call).await?.len(), 2);
    succeed(&f, runs[1], "second").await?;
    let (_, result) = resume(&f, parent, call).await?;
    assert_eq!(
        result,
        json!({"key":"research","results":[
        {"index":1,"agent":"a","status":"succeeded","text":"second"},
        {"index":3,"agent":"d","status":"succeeded","text":"fourth"}
    ],"remaining":0})
    );
    Ok(())
}

#[tokio::test]
async fn split_wait_freezes_only_its_group() -> TestResult {
    let (f, parent, targets) = root().await?;
    let [a, b] = pair(&targets);
    let first = start(&f, parent, &[a]).await?;
    let one = children(&f, &first).await?[0];
    let Outcome::Applied(second) = split(&f.pool, parent, "other", &[b]).await? else {
        return Err("second group refused".into());
    };
    let two = children(&f, &second).await?[0];
    let call = park(&f, parent, &first, JoinMode::Any).await?;
    succeed(&f, two, "other answer").await?;
    advance(&f).await?;
    assert_eq!(frozen(&f, parent, call).await?, [one.run_id.0]);
    succeed(&f, one, "first answer").await?;
    let (parent, result) = resume(&f, parent, call).await?;
    assert_eq!(result["results"][0]["text"], "first answer");
    let call = park(&f, parent, &second, JoinMode::All).await?;
    let (_, result) = resume(&f, parent, call).await?;
    assert_eq!(
        result,
        json!({"key":"other","remaining":0,"results":[
            {"index":0,"agent":"a","status":"succeeded","text":"other answer"}
        ]})
    );
    Ok(())
}

#[tokio::test]
async fn split_wait_on_collected_group_returns_empty_without_parking() -> TestResult {
    let (f, parent, targets) = root().await?;
    let group = start(&f, parent, &pair(&targets)[..1]).await?;
    let child = children(&f, &group).await?[0];
    assert_eq!(
        empty_result(&f.pool, parent, group.id).await?,
        Outcome::Applied(None)
    );
    let call = park(&f, parent, &group, JoinMode::All).await?;
    succeed(&f, child, "done").await?;
    let (parent, _) = resume(&f, parent, call).await?;
    let empty = json!({"key":"research","results":[],"remaining":0});
    assert_eq!(
        empty_result(&f.pool, parent, group.id).await?,
        Outcome::Applied(Some(empty.clone()))
    );
    assert_eq!(
        park_call(
            &f.pool,
            parent,
            Uuid::now_v7(),
            "again",
            Destination::Children {
                group_id: group.id,
                mode: JoinMode::Any
            }
        )
        .await?,
        Parked::Immediate(empty)
    );
    assert_eq!(
        query_scalar::<_, i64>(
            "SELECT count(*) FROM workflow_call WHERE (application_id,parent_run_id)=($1,$2)"
        )
        .bind(f.id.0)
        .bind(parent.run_id.0)
        .fetch_one(&f.pool)
        .await?,
        1
    );
    succeed(&f, parent, "still running").await
}

#[tokio::test]
async fn racing_split_drivers_seal_and_wake_once() -> TestResult {
    let (f, parent, targets) = root().await?;
    let group = start(&f, parent, &pair(&targets)[..1]).await?;
    let call = park(&f, parent, &group, JoinMode::All).await?;
    succeed(&f, claim_parent(&f).await?, "one").await?;
    let parked_at: i32 =
        query_scalar("SELECT last_event_seq FROM run WHERE (application_id,id)=($1,$2)")
            .bind(f.id.0)
            .bind(parent.run_id.0)
            .fetch_one(&f.pool)
            .await?;
    tokio::try_join!(advance(&f), advance(&f))?;
    let (sealed, events, dispatches): (String, i64, i64) = query_as(
        "SELECT c.sealed_outcome,
            (SELECT count(*) FROM run_event e WHERE (e.application_id,e.run_id)=(c.application_id,c.parent_run_id)
              AND e.seq>$4 AND e.type='status.changed' AND e.payload->>'status'='queued'),
            (SELECT count(*) FROM outbox WHERE run_id=c.parent_run_id AND topic='run.dispatch')
         FROM workflow_call c JOIN execution_split_child x
           ON (x.application_id,x.root_id,x.group_id)=(c.application_id,c.execution_root_id,c.split_group_id)
         WHERE (c.application_id,c.parent_run_id,c.tool_call_id)=($1,$2,$3)
           AND c.state='ready' AND x.collected_by=c.tool_call_id::text AND x.collected_at IS NOT NULL")
        .bind(f.id.0).bind(parent.run_id.0).bind(call).bind(parked_at).fetch_one(&f.pool).await?;
    assert_eq!((events, dispatches), (1, 1));
    let (current, result) = resume(&f, parent, call).await?;
    assert_eq!(result["results"][0]["text"], "one");
    assert!(take_resume(&f.pool, current).await?.is_none());
    assert_eq!(
        query_scalar::<_, String>(
            "SELECT sealed_outcome FROM workflow_call
        WHERE (application_id,parent_run_id,tool_call_id)=($1,$2,$3) AND state='consumed'"
        )
        .bind(f.id.0)
        .bind(parent.run_id.0)
        .bind(call)
        .fetch_one(&f.pool)
        .await?,
        sealed
    );
    Ok(())
}

#[tokio::test]
async fn cancelled_or_stale_generation_cannot_deliver_split_results() -> TestResult {
    for cancel in [false, true] {
        let (f, parent, targets) = root().await?;
        let group = start(&f, parent, &pair(&targets)[..1]).await?;
        let call = park(&f, parent, &group, JoinMode::Any).await?;
        succeed(&f, claim_parent(&f).await?, "ready").await?;
        if cancel {
            request_run_cancel(&f.pool, f.scope("tenant"), parent.run_id)
                .await?
                .ok_or("missing parent")?;
        } else {
            query(
                "UPDATE workflow_call SET wait_generation=uuidv7()
                WHERE (application_id,parent_run_id,tool_call_id)=($1,$2,$3)",
            )
            .bind(f.id.0)
            .bind(parent.run_id.0)
            .bind(call)
            .execute(&f.pool)
            .await?;
        }
        advance(&f).await?;
        let state: (String, String) = query_as(
            "SELECT c.state,p.status::text FROM workflow_call c
             JOIN run p ON (p.application_id,p.id)=(c.application_id,c.parent_run_id)
             JOIN execution_split_child x ON (x.application_id,x.root_id,x.group_id)=(c.application_id,c.execution_root_id,c.split_group_id)
             WHERE (c.application_id,c.parent_run_id,c.tool_call_id)=($1,$2,$3)
               AND c.sealed_outcome IS NULL AND x.collected_by IS NULL")
            .bind(f.id.0).bind(parent.run_id.0).bind(call).fetch_one(&f.pool).await?;
        assert_eq!(
            state,
            if cancel {
                ("abandoned".into(), "cancelled".into())
            } else {
                ("waiting".into(), "waiting_mcp_task".into())
            }
        );
    }
    Ok(())
}

#[tokio::test]
async fn split_resume_survives_crash_after_consumption() -> TestResult {
    let (f, parent, targets) = root().await?;
    let group = start(&f, parent, &pair(&targets)).await?;
    let runs = children(&f, &group).await?;
    let call = park(&f, parent, &group, JoinMode::Any).await?;
    succeed(&f, runs[0], "saved").await?;
    advance(&f).await?;
    let first = claim_parent(&f).await?;
    assert_eq!(first.run_id, parent.run_id);
    assert!(take_resume(&f.pool, parent).await?.is_none());
    let saved = take_resume(&f.pool, first).await?.ok_or("missing resume")?;
    execution::release_for_recovery(&f.pool, first).await?;
    succeed(&f, runs[1], "later").await?;
    assert_eq!(
        execution::recover_expired_runs(&f.pool, Some(f.id)).await?,
        1
    );
    let recovered = claim_parent(&f).await?;
    assert_eq!(recovered.run_id, parent.run_id);
    assert!(recovered.fence > first.fence);
    let replay = take_resume(&f.pool, recovered)
        .await?
        .ok_or("missing replay")?;
    assert_eq!(replay.tool_call_id, call);
    assert_eq!(*replay.checkpoint, "turn");
    assert_eq!(*replay.outcome, *saved.outcome);
    let next = park(&f, recovered, &group, JoinMode::All).await?;
    let (_, result) = resume(&f, recovered, next).await?;
    assert_eq!(
        result["results"],
        json!([{"index":1,"agent":"a","status":"succeeded","text":"later"}])
    );
    Ok(())
}

#[tokio::test]
async fn split_failures_expose_only_public_codes() -> TestResult {
    let (f, parent, targets) = root().await?;
    let group = start(&f, parent, &pair(&targets)).await?;
    let runs = children(&f, &group).await?;
    let call = park(&f, parent, &group, JoinMode::All).await?;
    let failure = RunFailure {
        code: FailureCode::DeadlineExceeded,
        message: "private message".into(),
        reason: None,
    };
    let detail = ProviderFailureDetail {
        provider: "upstream".into(),
        model: "fixture".into(),
        http_status: Some(500),
        error_type: None,
        error_code: Some("private-code".into()),
        message: Some("private detail".into()),
    };
    finish(
        &f,
        runs[0],
        Finished::FailedWithProviderDetail(failure, Box::new(detail)),
    )
    .await?;
    finish(&f, runs[1], Finished::Cancelled).await?;
    let (parent, result) = resume(&f, parent, call).await?;
    assert_eq!(
        result,
        json!({"key":"research","remaining":0,"results":[
            {"index":0,"agent":"z","status":"failed","error":{"code":"deadline_exceeded"}},
            {"index":1,"agent":"a","status":"cancelled","error":{"code":"cancelled"}}
        ]})
    );
    assert_eq!(
        read(&f.pool, parent, "research", 0, 0).await?,
        Outcome::NotFound
    );
    Ok(())
}

#[tokio::test]
async fn split_join_truncates_large_answers_and_read_pages_them() -> TestResult {
    let (f, parent, targets) = root().await?;
    let [a, b] = pair(&targets);
    let group = start(&f, parent, &[a, b, task("c", &targets[2], "three")]).await?;
    let runs = children(&f, &group).await?;
    let answer = format!("{}{}", "a".repeat(4095), "🦀".repeat(4500));
    succeed(&f, runs[0], &answer).await?;
    let call = park(&f, parent, &group, JoinMode::Any).await?;
    let (parent, result) = resume(&f, parent, call).await?;
    assert_eq!(
        result["results"],
        json!([{"index":0,"agent":"z","status":"succeeded",
        "text":"a".repeat(4095),"truncated":true,"bytes":answer.len()}])
    );
    let mut full = String::new();
    loop {
        let offset = full.len();
        let Outcome::Applied(page) = read(&f.pool, parent, "research", 0, offset).await? else {
            return Err("missing page".into());
        };
        assert_eq!(page.bytes, answer.len());
        assert!(!page.text.is_empty() && page.text.len() <= 8192);
        full.push_str(&page.text);
        assert_eq!(
            page.next_offset,
            (full.len() < answer.len()).then_some(full.len())
        );
        if page.next_offset.is_none() {
            break;
        }
    }
    assert_eq!(full, answer);
    assert_eq!(
        read(&f.pool, parent, "research", 0, 4096).await?,
        Outcome::InvalidLimits
    );
    let Outcome::Applied(repeated) = read(&f.pool, parent, "research", 0, 0).await? else {
        return Err("missing repeat page".into());
    };
    assert_eq!(repeated.text, &answer[..8191]);
    // JSON escaping alone pushes a single inline prefix over the envelope limit.
    let escaped = "\u{1}".repeat(5000);
    succeed(&f, runs[1], &escaped).await?;
    succeed(&f, runs[2], &"z".repeat(5000)).await?;
    let call = park(&f, parent, &group, JoinMode::All).await?;
    let (_, result) = resume(&f, parent, call).await?;
    assert!(result.to_string().len() <= 16 * 1024);
    let entries = result["results"].as_array().ok_or("missing results")?;
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0]["index"], 1);
    assert_eq!(entries[0]["bytes"], escaped.len());
    assert_eq!(entries[0]["truncated"], true);
    let prefix = entries[0]["text"].as_str().ok_or("missing prefix")?;
    assert!(escaped.starts_with(prefix));
    assert_eq!(entries[1]["text"], "z".repeat(prefix.len()));
    assert_eq!(entries[1]["truncated"], true);
    Ok(())
}

#[tokio::test]
async fn oversized_split_alias_cannot_block_delivery() -> TestResult {
    let (f, parent, targets) = root().await?;
    let alias = "界".repeat(6000);
    let group = start(&f, parent, &[task(&alias, &targets[0], "one")]).await?;
    let call = park(&f, parent, &group, JoinMode::All).await?;
    succeed(&f, claim_parent(&f).await?, "answer").await?;
    let (parent, result) = resume(&f, parent, call).await?;
    assert!(result.to_string().len() <= 16 * 1024);
    assert_eq!(result["results"][0]["status"], "succeeded");
    assert_eq!(result["results"][0]["truncated"], true);
    assert!(matches!(
        read(&f.pool, parent, "research", 0, 0).await?,
        Outcome::Applied(page) if page.text == "answer"
    ));
    Ok(())
}

#[tokio::test]
async fn split_read_refuses_foreign_or_uncollected_children() -> TestResult {
    let (f, parent, targets) = root().await?;
    let group = start(&f, parent, &pair(&targets)).await?;
    let runs = children(&f, &group).await?;
    succeed(&f, runs[0], "private").await?;
    assert_eq!(
        read(&f.pool, parent, "research", 0, 0).await?,
        Outcome::NotFound
    );
    for group_id in [group.id, Uuid::now_v7()] {
        assert_eq!(
            park_call(
                &f.pool,
                runs[1],
                Uuid::now_v7(),
                "foreign",
                Destination::Children {
                    group_id,
                    mode: JoinMode::Any
                }
            )
            .await?,
            Parked::Refused
        );
    }
    let call = park(&f, parent, &group, JoinMode::Any).await?;
    let (current, _) = resume(&f, parent, call).await?;
    assert_eq!(
        read(&f.pool, parent, "research", 0, 0).await?,
        Outcome::FenceLost
    );
    assert_eq!(
        read(&f.pool, runs[1], "research", 0, 0).await?,
        Outcome::NotFound
    );
    let (_, foreign, _) = root().await?;
    assert_eq!(
        read(&f.pool, foreign, "research", 0, 0).await?,
        Outcome::NotFound
    );
    assert!(
        matches!(read(&f.pool,current,"research",0,0).await?,Outcome::Applied(page) if page.text=="private")
    );
    Ok(())
}

#[tokio::test]
async fn oversized_split_resume_keeps_the_call_ready() -> TestResult {
    let (f, parent, targets) = root().await?;
    let group = start(&f, parent, &pair(&targets)[..1]).await?;
    let call = Uuid::now_v7();
    // The hex-sealed turn fits in a park step, but leaves too little room for the answer.
    let checkpoint =
        "x".repeat(usize::try_from(patina_store::run_steps::MAX_STEP_BYTES)? / 2 - 1024);
    assert_eq!(
        park_call(
            &f.pool,
            parent,
            call,
            &checkpoint,
            Destination::Children {
                group_id: group.id,
                mode: JoinMode::All
            }
        )
        .await?,
        Parked::Parked
    );
    succeed(&f, claim_parent(&f).await?, &"y".repeat(4096)).await?;
    advance(&f).await?;
    let current = claim_parent(&f).await?;
    assert!(matches!(
        take_resume(&f.pool, current).await,
        Err(patina_store::StoreError::ResumeTooLarge)
    ));
    assert!(query_scalar::<_,bool>(
        "SELECT c.state='ready' AND NOT r.ledger_unresumable AND NOT EXISTS (
             SELECT FROM run_step WHERE (application_id,run_id)=($1,$2) AND kind='task_resume')
         FROM run r JOIN workflow_call c ON (c.application_id,c.parent_run_id,c.wait_generation)=(r.application_id,r.id,r.wait_generation)
         WHERE (r.application_id,r.id,c.tool_call_id)=($1,$2,$3)")
        .bind(f.id.0).bind(parent.run_id.0).bind(call).fetch_one(&f.pool).await?);
    Ok(())
}

async fn one_slot() -> TestResult<(Fixture, RunFence, [super::AgentSelector; 2])> {
    use crate::run_messages::{claim, queue};
    let f = Fixture::new(8, None).await?;
    let (first, a) = super::agent(&f, "first", 1).await?;
    let (second, b) = super::agent(&f, "second", 1).await?;
    super::allow(&f, &[a, b]).await?;
    query("UPDATE application SET root_max_parallel=1 WHERE id=$1")
        .bind(f.id.0)
        .execute(&f.pool)
        .await?;
    query("WITH key AS (INSERT INTO provider_key(name,provider,hint,key_id,sealed_secret,updated_at)
           VALUES ($2,'openai','test','steer-test','fixture',now()) RETURNING name)
           UPDATE profile_revision p SET credential_ref='apikey:'||key.name FROM key,application_profile a
           WHERE (a.application_id,a.profile_id)=($1,$2) AND p.profile_id=a.profile_id AND p.revision=1")
        .bind(f.id.0).bind(&f.profile.0).execute(&f.pool).await?;
    queue(&f).await?;
    let parent = claim(&f).await?;
    Ok((f, parent, [first, second]))
}

#[tokio::test]
async fn one_slot_parent_child_grandchild_completes_and_releases_each_permit() -> TestResult {
    use crate::run_messages::{claim, try_claim};
    let (f, parent, [first, second]) = one_slot().await?;
    let holds = async || {
        query_as::<_,(Vec<Uuid>,Vec<Uuid>)>(
        "SELECT ARRAY(SELECT id FROM execution_node WHERE (application_id,root_id)=($1,$2) AND slot_state IS NOT NULL),
                ARRAY(SELECT run_id FROM provider_run_permit WHERE application_id=$1)")
        .bind(f.id.0).bind(parent.run_id.0).fetch_one(&f.pool).await
    };
    let mut owner = parent;
    let mut parked = Vec::new();
    for selector in [&first, &second] {
        let group = start(&f, owner, &[task("next", selector, "go")]).await?;
        assert!(try_claim(&f).await?.is_none());
        assert_eq!(holds().await?, (vec![owner.run_id.0], vec![owner.run_id.0]));
        let call = park(&f, owner, &group, JoinMode::All).await?;
        parked.push((owner, call));
        assert_eq!(holds().await?, (vec![], vec![]));
        owner = claim(&f).await?;
        assert_eq!(owner.run_id, group.children[0].run_id);
    }
    assert_eq!(holds().await?, (vec![owner.run_id.0], vec![owner.run_id.0]));
    succeed(&f, owner, "done").await?;
    for (prior, call) in parked.into_iter().rev() {
        assert_eq!(holds().await?, (vec![], vec![]));
        advance(&f).await?;
        let current = claim(&f).await?;
        assert_eq!(current.run_id, prior.run_id);
        let saved = take_resume(&f.pool, current).await?.ok_or("missing join")?;
        assert_eq!(saved.tool_call_id, call);
        assert_eq!(
            serde_json::from_str::<Value>(&saved.outcome)?["results"][0]["text"],
            "done"
        );
        assert_eq!(
            holds().await?,
            (vec![current.run_id.0], vec![current.run_id.0])
        );
        succeed(&f, current, "done").await?;
    }
    assert_eq!(holds().await?, (vec![], vec![]));
    Ok(())
}

#[tokio::test]
async fn cancelled_parent_ignores_late_child_completion() -> TestResult {
    let (f, parent, targets) = root().await?;
    let group = start(&f, parent, &pair(&targets)[..1]).await?;
    let call = park(&f, parent, &group, JoinMode::All).await?;
    let child = claim_parent(&f).await?;
    request_run_cancel(&f.pool, f.scope("tenant"), parent.run_id)
        .await?
        .ok_or("missing parent")?;
    assert_eq!(
        execution::finish_run(
            &f.pool,
            child,
            Finished::Succeeded(RunResult::Text {
                text: "late".into(),
                citations: vec![]
            })
        )
        .await?,
        FinishState::FenceLost
    );
    finish(&f, child, Finished::Cancelled).await?;
    advance(&f).await?;
    assert!(query_scalar::<_,bool>("SELECT r.status='cancelled' AND c.state='abandoned' AND c.sealed_outcome IS NULL
         AND x.collected_by IS NULL AND NOT EXISTS(SELECT FROM outbox WHERE run_id=r.id AND topic='run.dispatch')
         FROM run r JOIN workflow_call c ON (c.application_id,c.parent_run_id)=(r.application_id,r.id)
         JOIN execution_split_child x ON (x.application_id,x.root_id,x.group_id)=(c.application_id,c.execution_root_id,c.split_group_id)
         WHERE (r.application_id,r.id,c.tool_call_id)=($1,$2,$3)")
        .bind(f.id.0).bind(parent.run_id.0).bind(call).fetch_one(&f.pool).await?);
    Ok(())
}

async fn snapshot(f: &Fixture, parent: RunFence) -> TestResult<RunWithProfile> {
    find_run(&f.pool, f.scope("tenant"), parent.run_id)
        .await?
        .ok_or_else(|| "missing parent".into())
}

fn answer(session_id: SessionId) -> Finished {
    let item = |role: &str, text: &str| {
        json!({"version":1,"message":{
            "role":role,"content":[{"type":"text","text":text}],"metadata":{}
        }})
    };
    let mut reply = item("assistant", "early");
    reply["message"]["metadata"] = json!({"opaque":"a+b/c==","score":0.123_456_789_012_345_6});
    Finished::SucceededWithHistory(
        RunResult::Text {
            text: "early".into(),
            citations: vec![WebCitation {
                url: "https://example.com".into(),
                title: None,
                cited_text: Some("quoted".into()),
            }],
        },
        HistoryTurn {
            session_id,
            base_seq: 0,
            provider: "fixture-provider".into(),
            model: "fixture".into(),
            items: vec![item("user", "question"), reply],
            compaction: Some(vec![item("assistant", "summary")]),
        },
    )
}

async fn answer_with_history(f: &Fixture, parent: RunFence) -> TestResult {
    let session = snapshot(f, parent).await?.run.session_id;
    let trimmed = ContextTrimmed {
        turns_dropped: 2,
        tool_results_shortened: 1,
    };
    assert_eq!(
        execution::finish_run_with_context(&f.pool, parent, answer(session), trimmed).await?,
        FinishState::Finished
    );
    Ok(())
}

async fn committed_answer(f: &Fixture, parent: RunFence) -> TestResult<Vec<String>> {
    Ok(query_scalar(
        "SELECT jsonb_build_array(t.first_seq,t.last_seq,t.payload_digest,t.provider,t.model,
            (SELECT jsonb_agg(i.item ORDER BY i.seq) FROM session_history_item i
              WHERE (i.application_id,i.session_id,i.run_id)=(t.application_id,t.session_id,t.run_id)),
            c.items,r.result,e.payload)::text
         FROM run r JOIN session_history_turn t ON (t.application_id,t.session_id,t.run_id,t.fence)=
             (r.application_id,r.session_id,r.id,r.fence)
         JOIN session_history_compaction c ON (c.application_id,c.session_id,c.run_id)=
             (t.application_id,t.session_id,t.run_id)
         JOIN run_event e ON (e.application_id,e.run_id)=(r.application_id,r.id)
         WHERE (r.application_id,r.id,r.fence)=($1,$2,$3) AND r.status='succeeded' AND e.type='run.succeeded'"
    ).bind(f.id.0).bind(parent.run_id.0).bind(parent.fence).fetch_all(&f.pool).await?)
}

async fn waiting_parent() -> TestResult<(Fixture, RunFence, patina_contracts::RunId)> {
    let (f, parent, targets) = root().await?;
    let group = start(&f, parent, &pair(&targets)[..1]).await?;
    answer_with_history(&f, parent).await?;
    assert_eq!(snapshot(&f, parent).await?.run.status, RunStatus::Waiting);
    Ok((f, parent, group.children[0].run_id))
}

async fn assert_no_answer(f: &Fixture, parent: RunFence, ending: Option<&str>) -> TestResult {
    assert!(query_scalar::<_,bool>(
        "SELECT r.result IS NULL AND NOT EXISTS (SELECT FROM run_agent_checkpoint WHERE (application_id,run_id)=($1,$2))
             AND NOT EXISTS (SELECT FROM run_event WHERE (application_id,run_id)=($1,$2) AND type='run.succeeded')
         FROM run r WHERE (r.application_id,r.id)=($1,$2)"
    ).bind(f.id.0).bind(parent.run_id.0).fetch_one(&f.pool).await?);
    let items = query_scalar::<_, String>(
        "SELECT item->'message'->'content'->0->>'text' FROM session_history_item
        WHERE (application_id,run_id)=($1,$2) ORDER BY seq",
    )
    .bind(f.id.0)
    .bind(parent.run_id.0)
    .fetch_all(&f.pool)
    .await?;
    if let Some(note) = ending {
        assert_eq!(items, ["question", "early", note]);
    } else {
        assert!(items.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn parent_answer_waits_for_live_split_children_then_succeeds_with_the_kept_answer()
-> TestResult {
    let (f, parent, targets) = root().await?;
    let [a, b] = pair(&targets);
    start(&f, parent, &[a]).await?;
    let first = claim_parent(&f).await?;
    assert!(matches!(
        split(&f.pool, parent, "other", &[b]).await?,
        Outcome::Applied(_)
    ));
    let second = claim_parent(&f).await?;
    answer_with_history(&f, parent).await?;
    succeed(&f, first, "one").await?;
    advance(&f).await?;
    assert_eq!(snapshot(&f, parent).await?.run.status, RunStatus::Waiting);
    assert!(crate::run_messages::try_claim(&f).await?.is_none());
    assert!(
        query_scalar::<_, bool>(
            "SELECT sealed_state LIKE 'v1.%' AND position('early' in sealed_state)=0
          AND NOT EXISTS (SELECT FROM session_history_turn WHERE (application_id,run_id)=($1,$2))
         FROM run_agent_checkpoint WHERE (application_id,run_id)=($1,$2)"
        )
        .bind(f.id.0)
        .bind(parent.run_id.0)
        .fetch_one(&f.pool)
        .await?
    );
    succeed(&f, second, "two").await?;
    advance(&f).await?;
    let view = snapshot(&f, parent).await?;
    assert_eq!(view.run.status, RunStatus::Succeeded);
    assert_eq!(view.result.ok_or("missing result")?["text"], "early");
    assert_eq!(view.fence, parent.fence);
    let (control, immediate, _) = root().await?;
    answer_with_history(&control, immediate).await?;
    let expected = committed_answer(&control, immediate).await?;
    assert_eq!(expected.len(), 1);
    assert_eq!(committed_answer(&f, parent).await?, expected);
    let uncollected: Vec<String> = query_scalar(
        "SELECT r.result->>'text' FROM execution_split_child x JOIN run r
           ON (r.application_id,r.execution_root_id,r.id)=(x.application_id,x.root_id,x.child_node_id)
         WHERE (x.application_id,x.root_id)=($1,$2) AND x.collected_by IS NULL ORDER BY r.result->>'text'"
    ).bind(f.id.0).bind(parent.run_id.0).fetch_all(&f.pool).await?;
    assert_eq!(uncollected, ["one", "two"]);
    Ok(())
}

#[tokio::test]
async fn implicit_wait_releases_the_slot_and_permits() -> TestResult {
    use crate::run_messages::{claim, try_claim};
    let (f, parent, targets) = one_slot().await?;
    let held = async || {
        query_as::<_,(i64,i64,i64)>(
        "SELECT (SELECT count(*) FROM execution_node WHERE (application_id,root_id)=($1,$2) AND slot_state IS NOT NULL),
                (SELECT count(*) FROM provider_run_permit WHERE application_id=$1),
                (SELECT count(*) FROM attempt a JOIN run r ON r.id=a.run_id
                 WHERE (r.application_id,r.execution_root_id)=($1,$2) AND a.ended_at IS NULL)"
    ).bind(f.id.0).bind(parent.run_id.0).fetch_one(&f.pool).await
    };
    let mut owner = parent;
    for target in &targets {
        let group = start(&f, owner, &[task("next", target, "go")]).await?;
        assert_eq!(held().await?, (1, 1, 1));
        assert!(try_claim(&f).await?.is_none());
        succeed(&f, owner, "kept").await?;
        assert_eq!(held().await?, (0, 0, 0));
        owner = claim(&f).await?;
        assert_eq!(owner.run_id, group.children[0].run_id);
    }
    advance(&f).await?;
    assert_eq!(snapshot(&f, parent).await?.run.status, RunStatus::Waiting);
    succeed(&f, owner, "leaf").await?;
    advance(&f).await?;
    advance(&f).await?;
    assert_eq!(held().await?, (0, 0, 0));
    assert_eq!(snapshot(&f, parent).await?.run.status, RunStatus::Succeeded);
    Ok(())
}

#[tokio::test]
async fn implicit_wait_succeeds_when_children_fail_or_are_cancelled() -> TestResult {
    let (f, parent, targets) = root().await?;
    let group = start(&f, parent, &pair(&targets)).await?;
    let runs = children(&f, &group).await?;
    succeed(&f, parent, "kept").await?;
    finish(
        &f,
        runs[0],
        Finished::Failed(RunFailure {
            code: FailureCode::Internal,
            message: "child failed".into(),
            reason: None,
        }),
    )
    .await?;
    advance(&f).await?;
    assert_eq!(snapshot(&f, parent).await?.run.status, RunStatus::Waiting);
    finish(&f, runs[1], Finished::Cancelled).await?;
    advance(&f).await?;
    let view = snapshot(&f, parent).await?;
    assert_eq!(view.run.status, RunStatus::Succeeded);
    assert_eq!(view.result, Some(json!({"kind":"text","text":"kept"})));
    Ok(())
}

#[tokio::test]
async fn implicit_wait_child_attention_makes_parent_need_attention() -> TestResult {
    let (f, parent, _) = waiting_parent().await?;
    finish(&f, claim_parent(&f).await?, Finished::NeedsAttention).await?;
    advance(&f).await?;
    let view = snapshot(&f, parent).await?;
    assert_eq!(view.run.status, RunStatus::NeedsAttention);
    assert_eq!(view.attention.as_deref(), Some("recovery_unsupported"));
    assert_no_answer(&f, parent, None).await
}

#[tokio::test]
async fn implicit_wait_cancel_keeps_history_without_publishing_the_answer_and_cancels_children()
-> TestResult {
    for through_root in [false, true] {
        let (f, parent, child) = waiting_parent().await?;
        let scope = f.scope("tenant");
        if through_root {
            let mut tx = f.pool.begin().await?;
            assert_eq!(
                ledger::cancel(&mut tx, scope, parent.run_id.0, parent.run_id.0).await?,
                Outcome::Applied(())
            );
            tx.commit().await?;
        } else {
            request_run_cancel(&f.pool, scope, parent.run_id)
                .await?
                .ok_or("missing parent")?;
        }
        ledger::drain(&f.pool, scope, parent.run_id.0).await?;
        advance(&f).await?;
        assert_eq!(snapshot(&f, parent).await?.run.status, RunStatus::Cancelled);
        assert!(
            query_scalar::<_, bool>(
                "SELECT status='cancelled' FROM run WHERE (application_id,id)=($1,$2)"
            )
            .bind(f.id.0)
            .bind(child.0)
            .fetch_one(&f.pool)
            .await?
        );
        assert_no_answer(
            &f,
            parent,
            Some("This turn ended without an answer: the run was cancelled."),
        )
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn implicit_wait_deadline_fails_parent_and_cancels_children() -> TestResult {
    let (f, parent, targets) = root().await?;
    start(&f, parent, &pair(&targets)[..1]).await?;
    let nested = claim_parent(&f).await?;
    let group = start(&f, nested, &pair(&targets)[1..]).await?;
    succeed(&f, nested, "nested answer").await?;
    answer_with_history(&f, parent).await?;
    assert_eq!(snapshot(&f, parent).await?.run.status, RunStatus::Waiting);
    query("UPDATE execution_root SET execution_used_us=execution_limit_us WHERE (application_id,id)=($1,$2)")
        .bind(f.id.0).bind(parent.run_id.0).execute(&f.pool).await?;
    execution::recover_expired_runs(&f.pool, Some(f.id)).await?;
    advance(&f).await?;
    let view = snapshot(&f, parent).await?;
    assert_eq!(view.run.status, RunStatus::Failed);
    assert_eq!(view.failure_code.as_deref(), Some("resource_exhausted"));
    assert_eq!(view.failure_reason.as_deref(), Some("execution"));
    assert!(query_scalar::<_, bool>(
        "SELECT status='failed' AND failure_code='resource_exhausted' AND failure_reason='execution'
         FROM run WHERE (application_id,id)=($1,$2)"
    ).bind(f.id.0).bind(nested.run_id.0).fetch_one(&f.pool).await?);
    assert!(
        query_scalar::<_, bool>(
            "SELECT status='cancelled' FROM run WHERE (application_id,id)=($1,$2)"
        )
        .bind(f.id.0)
        .bind(group.children[0].run_id.0)
        .fetch_one(&f.pool)
        .await?
    );
    assert_no_answer(&f, nested, None).await?;
    assert_no_answer(
        &f,
        parent,
        Some("This turn ended without an answer: the run failed."),
    )
    .await
}

#[tokio::test]
async fn implicit_wait_survives_parent_lease_loss_and_completes_once() -> TestResult {
    let (f, parent, _) = waiting_parent().await?;
    assert_eq!(
        execution::release_for_recovery(&f.pool, parent).await?,
        execution::LeaseState::FenceLost
    );
    assert_eq!(
        execution::recover_expired_runs(&f.pool, Some(f.id)).await?,
        0
    );
    assert_eq!(
        execution::finish_run(&f.pool, parent, Finished::Cancelled).await?,
        FinishState::FenceLost
    );
    succeed(&f, claim_parent(&f).await?, "done").await?;
    tokio::try_join!(advance(&f), advance(&f))?;
    answer_with_history(&f, parent).await?;
    advance(&f).await?;
    assert_eq!(committed_answer(&f, parent).await?.len(), 1);
    assert!(query_scalar::<_,bool>("SELECT NOT EXISTS(SELECT FROM run_agent_checkpoint WHERE (application_id,run_id)=($1,$2))
        AND NOT EXISTS(SELECT FROM outbox WHERE run_id=r.id AND topic='run.dispatch')
        AND (SELECT count(*) FROM attempt WHERE run_id=r.id)=1
        FROM run r WHERE (application_id,id)=($1,$2)")
        .bind(f.id.0).bind(parent.run_id.0).fetch_one(&f.pool).await?);
    Ok(())
}

#[tokio::test]
async fn parent_answer_without_live_children_finishes_immediately() -> TestResult {
    for already_finished in [false, true] {
        let (f, parent, targets) = root().await?;
        if already_finished {
            start(&f, parent, &pair(&targets)[..1]).await?;
            succeed(&f, claim_parent(&f).await?, "done").await?;
        }
        answer_with_history(&f, parent).await?;
        assert_eq!(snapshot(&f, parent).await?.run.status, RunStatus::Succeeded);
        assert_eq!(committed_answer(&f, parent).await?.len(), 1);
    }
    Ok(())
}

#[tokio::test]
async fn implicit_wait_is_reported_as_waiting_in_the_run_snapshot() -> TestResult {
    let (f, parent, _) = waiting_parent().await?;
    let view = snapshot(&f, parent).await?;
    assert_eq!(view.run.status, RunStatus::Waiting);
    assert!(
        view.result.is_none()
            && view.finished_at.is_none()
            && view.lease_owner.is_none()
            && view.lease_expires_at.is_none()
    );
    assert_eq!(
        view.coordination_wait.map(|r| r.0),
        Some(patina_contracts::v1::WaitReason::Children)
    );
    assert!(!view.waiting_for_box);
    let details = ledger::resource_snapshot(
        &f.pool,
        ledger::Reader::Actor(f.scope("tenant")),
        parent.run_id.0,
        None,
    )
    .await?
    .ok_or("missing resources")?;
    assert_eq!(details.resources.wait_reason.as_deref(), Some("children"));
    let event:Value=query_scalar("SELECT payload FROM run_event WHERE (application_id,run_id,seq)=($1,$2,$3) AND type='status.changed'")
        .bind(f.id.0).bind(parent.run_id.0).bind(view.last_event_seq).fetch_one(&f.pool).await?;
    assert_eq!(event["status"], "waiting");
    assert_eq!(event["waitReason"], "children");
    Ok(())
}

#[tokio::test]
async fn root_cancel_drains_split_siblings_and_grandchildren_under_late_usage() -> TestResult {
    use super::super::teams::{authorize_agent, settle};
    use patina_store::ledger::{self, provider};
    let (f, parent, targets) = root().await?;
    let id = parent.run_id.0;
    let scope = f.scope("tenant");
    let siblings = start(&f, parent, &pair(&targets)).await?;
    let owners = children(&f, &siblings).await?;
    park(&f, parent, &siblings, JoinMode::All).await?;
    let deeper = start(
        &f,
        owners[0],
        &[
            task("third", &targets[2], "work"),
            task("fourth", &targets[3], "work"),
        ],
    )
    .await?;
    park(&f, owners[0], &deeper, JoinMode::All).await?;
    let active = claim_parent(&f).await?;
    assert!(deeper.children.iter().any(|c| c.run_id == active.run_id));
    let sent = authorize_agent(&f, active, 1).await?;
    assert_eq!(
        provider::dispatch(&f.pool, active, sent).await?,
        Outcome::Applied(())
    );
    let mut tx = f.pool.begin().await?;
    assert_eq!(
        ledger::cancel(&mut tx, scope, id, id).await?,
        Outcome::Applied(())
    );
    tx.commit().await?;
    ledger::drain(&f.pool, scope, id).await?;
    for running in [active, owners[1]] {
        assert!(execution::run_has_cancel_request(&f.pool, running).await?);
        finish(&f, running, Finished::Cancelled).await?;
    }
    assert!(matches!(settle(&f.pool, sent).await?, Outcome::Applied(_)));
    assert!(matches!(settle(&f.pool, sent).await?, Outcome::Replayed(_)));
    for _ in 0..3 {
        ledger::drain(&f.pool, scope, id).await?;
    }
    advance(&f).await?;
    let end:(String,i64,i64,i64,i64)=query_as(
        "SELECT e.state,(SELECT sum(input_tokens+output_tokens)::bigint FROM operator_model_call WHERE (application_id,execution_root_id)=(e.application_id,e.id)),
           (SELECT count(*) FROM run WHERE (application_id,execution_root_id)=($1,$2) AND status='cancelled'),
           (SELECT count(*) FROM execution_node WHERE (application_id,root_id)=($1,$2) AND released_at IS NOT NULL),
           (SELECT count(*) FROM workflow_call WHERE (application_id,execution_root_id)=($1,$2) AND state='abandoned' AND sealed_outcome IS NULL)
         FROM execution_root e
         WHERE (e.application_id,e.id)=($1,$2)")
         .bind(f.id.0).bind(id).fetch_one(&f.pool).await?;
    assert_eq!(end, ("closed".into(), 11, 5, 5, 2));
    Ok(())
}

fn worker() -> execution::WorkerRegistration {
    execution::WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 4,
        provider_key_id: None,
        subscriptions_resolved: false,
    }
}

#[tokio::test]
async fn incompatible_worker_cannot_register_while_a_split_root_is_live() -> TestResult {
    let (f, parent, _) = waiting_parent().await?;
    let old = worker();
    let register = async |renew: bool| {
        let mut tx = split_fleet::registration(&f.pool, f.id.0).await?;
        let inserted = query(
            "INSERT INTO worker_registration(instance_id,worker_id,adapters,registered_at,expires_at)
             SELECT $1,$1::uuid::text,adapters #- '{patina,splitVersion}',now()-interval '2 minutes',
                    CASE WHEN $3 THEN now()-interval '1 minute' ELSE now()+interval '2 minutes' END
             FROM worker_registration WHERE instance_id=$2",
        )
        .bind(old.instance_id)
        .bind(Uuid::nil())
        .bind(renew)
        .execute(&mut *tx)
        .await;
        let result = if renew {
            assert_eq!(inserted.unwrap().rows_affected(), 1);
            query("UPDATE worker_registration SET expires_at=now()+interval '2 minutes' WHERE instance_id=$1")
                .bind(old.instance_id).execute(&mut *tx).await
        } else {
            inserted
        };
        tx.rollback().await?;
        result
    };
    let child = claim_parent(&f).await?;
    succeed(&f, child, "done").await?;
    // A sealed answer still needs the driver even after the last child succeeds.
    for renew in [false, true] {
        let err = register(renew).await.unwrap_err();
        let db = err
            .as_database_error()
            .ok_or("expected registration refusal")?;
        assert_eq!(db.code().as_deref(), Some("23514"));
        assert_eq!(db.constraint(), Some("require_split_worker"));
    }
    advance(&f).await?;
    assert_eq!(snapshot(&f, parent).await?.run.status, RunStatus::Succeeded);
    ledger::drain(&f.pool, f.scope("tenant"), parent.run_id.0).await?;
    assert!(
        query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT FROM execution_root e JOIN execution_split g
             ON (g.application_id,g.root_id)=(e.application_id,e.id)
         WHERE (e.application_id,e.id)=($1,$2) AND e.state='closed')",
        )
        .bind(f.id.0)
        .bind(parent.run_id.0)
        .fetch_one(&f.pool)
        .await?
    );
    for renew in [false, true] {
        assert_eq!(register(renew).await?.rows_affected(), 1);
    }
    Ok(())
}

#[tokio::test]
async fn capable_worker_heartbeats_do_not_wait_for_split_admission() -> TestResult {
    let (f, parent, _) = root().await?;
    let worker = worker();
    worker.heartbeat(&f.pool, 120_000).await?;
    let mut tx = f.pool.begin().await?;
    query(
        "INSERT INTO execution_split(application_id,root_id,parent_run_id,group_key,request_digest)
         VALUES ($1,$2,$2,'pending',sha256('pending'::bytea))",
    )
    .bind(f.id.0)
    .bind(parent.run_id.0)
    .execute(&mut *tx)
    .await?;
    assert!(
        query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT FROM pg_locks WHERE pid=pg_backend_pid()
         AND locktype='advisory' AND mode='ShareLock' AND granted)",
        )
        .fetch_one(&mut *tx)
        .await?
    );
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        worker.heartbeat(&f.pool, 120_000),
    )
    .await??;
    tx.rollback().await?;
    worker.expire(&f.pool).await?;
    Ok(())
}

#[tokio::test]
async fn split_readiness_change_preserves_existing_roots_and_policy_digests() -> TestResult {
    let (f, parent, targets) = root().await?;
    let pinned = || {
        query_as::<_, (Uuid, String, Vec<u8>, Vec<u8>)>(
            "SELECT e.id,e.policy_version,e.policy_digest,n.authority_digest FROM execution_root e
             JOIN execution_node n ON (n.application_id,n.root_id)=(e.application_id,e.id)
             WHERE (e.application_id,n.run_id)=($1,$2) AND n.delegation_id IS NULL",
        )
        .bind(f.id.0)
        .bind(parent.run_id.0)
        .fetch_one(&f.pool)
    };
    let original = pinned().await?;
    let tasks = pair(&targets);
    let old = worker();
    old.heartbeat(&f.pool, 120_000).await?;
    old.drain(&f.pool).await?;
    let mut tx = split_fleet::registration(&f.pool, f.id.0).await?;
    query("UPDATE worker_registration SET adapters=adapters #- '{patina,splitVersion}' WHERE instance_id=$1")
        .bind(old.instance_id).execute(&mut *tx).await?;
    tx.commit().await?;
    assert_eq!(
        split(&f.pool, parent, "research", &tasks).await?,
        Outcome::Unavailable
    );
    assert_eq!(pinned().await?, original);
    old.heartbeat(&f.pool, 120_000).await?;
    old.expire(&f.pool).await?;
    start(&f, parent, &tasks).await?;
    assert_eq!(pinned().await?, original);
    Ok(())
}
