use super::super::advance;
use super::{
    Fixture, Outcome, RunFence, SplitGroup, TestResult, claim_parent, execution, pair, root, split,
    start, task,
};
use patina_contracts::{
    admin::ProviderFailureDetail,
    v1::{FailureCode, RunFailure, RunResult},
};
use patina_store::{
    execution::{FinishState, Finished},
    ledger::splits::{JoinMode, empty_result, read},
    mcp_tasks::{Destination, Parked, park_call, take_resume},
    runs::request_run_cancel,
};
use serde_json::{Value, json};
use sqlx::{query, query_as, query_scalar};
use uuid::Uuid;

async fn children(f: &Fixture, group: &SplitGroup) -> TestResult<Vec<RunFence>> {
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

pub(super) async fn succeed(f: &Fixture, run: RunFence, text: &str) -> TestResult {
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

async fn resume(f: &Fixture, parent: RunFence, call: Uuid) -> TestResult<(RunFence, Value)> {
    advance(f).await?;
    let current = claim_parent(f).await?;
    assert_eq!(current.run_id, parent.run_id);
    assert!(current.fence > parent.fence);
    let saved = take_resume(&f.pool, current).await?.ok_or("missing join")?;
    assert_eq!(saved.tool_call_id, call);
    assert_eq!(*saved.checkpoint, "turn");
    Ok((current, serde_json::from_str(&saved.outcome)?))
}

async fn frozen(f: &Fixture, parent: RunFence, call: Uuid) -> TestResult<Vec<Uuid>> {
    Ok(query_scalar("SELECT split_tasks FROM workflow_call
        WHERE (application_id,parent_run_id,tool_call_id)=($1,$2,$3) AND state='waiting' AND reserved_attempts=0")
        .bind(f.id.0).bind(parent.run_id.0).bind(call).fetch_one(&f.pool).await?)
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

#[tokio::test]
async fn one_slot_parent_child_grandchild_completes_and_releases_each_permit() -> TestResult {
    use crate::run_messages::{claim, queue, try_claim};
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

#[tokio::test]
async fn parent_answer_with_live_split_children_keeps_current_behaviour() -> TestResult {
    let (f, parent, targets) = root().await?;
    let group = start(&f, parent, &pair(&targets)[..1]).await?;
    let child = children(&f, &group).await?[0];
    succeed(&f, parent, "early").await?;
    patina_store::ledger::drain(&f.pool, f.scope("tenant"), parent.run_id.0).await?;
    let state:(String,String,String)=query_as("SELECT p.status::text,c.status::text,e.state
        FROM execution_root e JOIN run p ON (p.application_id,p.id)=(e.application_id,e.id)
        JOIN run c ON (c.application_id,c.execution_root_id,c.execution_parent_run_id)=(e.application_id,e.id,p.id)
        WHERE (e.application_id,e.id,c.id)=($1,$2,$3)")
        .bind(f.id.0).bind(parent.run_id.0).bind(child.run_id.0).fetch_one(&f.pool).await?;
    assert_eq!(
        state,
        ("succeeded".into(), "running".into(), "open".into()),
        "The parent succeeds immediately while the child keeps running and the root stays open."
    );
    succeed(&f, child, "later").await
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
        "SELECT e.state,a.consumed,
           (SELECT count(*) FROM run WHERE (application_id,execution_root_id)=($1,$2) AND status='cancelled'),
           (SELECT count(*) FROM execution_node WHERE (application_id,root_id)=($1,$2) AND released_at IS NOT NULL),
           (SELECT count(*) FROM workflow_call WHERE (application_id,execution_root_id)=($1,$2) AND state='abandoned' AND sealed_outcome IS NULL)
         FROM execution_root e JOIN execution_allocation a ON (a.application_id,a.root_id,a.node_id)=(e.application_id,e.id,e.id)
         WHERE (e.application_id,e.id,a.dimension)=($1,$2,'credit')")
         .bind(f.id.0).bind(id).fetch_one(&f.pool).await?;
    assert_eq!(end, ("closed".into(), 14, 5, 5, 2));
    Ok(())
}
