mod explicit;
mod fleet;
mod implicit;
mod questions;
mod slots;

use super::super::advance;
use super::{AgentSelector, agent, allow};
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

async fn waiting_parent() -> TestResult<(Fixture, RunFence, patina_contracts::RunId)> {
    let (f, parent, targets) = root().await?;
    let group = start(&f, parent, &pair(&targets)[..1]).await?;
    answer_with_history(&f, parent).await?;
    assert_eq!(snapshot(&f, parent).await?.run.status, RunStatus::Waiting);
    Ok((f, parent, group.children[0].run_id))
}
