use super::{spawn::claim_parent, teams::assigned_member};
use crate::{
    common::{Fixture, TestResult},
    run_messages,
};
use patina_contracts::{RunId, SessionId, v1::AgentSelector};
use patina_runtime::authority::{Authority, Right};
use patina_store::{
    catalog::{Publication, Publisher, publish},
    execution::{self, RunFence},
    ledger::{
        Outcome,
        splits::{SplitGroup, SplitTask, split},
    },
    sessions::find_session,
};
use serde_json::{Value, json};
use sqlx::{query, query_as, query_scalar, types::Json};
use uuid::Uuid;

pub(crate) async fn agent(
    f: &Fixture,
    role: &str,
    revision: i32,
) -> TestResult<(AgentSelector, String)> {
    publish_agent(
        f,
        role,
        json!({
            "formatVersion":1,"profile":{"id":f.profile,"revision":revision},
            "model":"fixture","role":role
        }),
    )
    .await
}

pub(super) async fn publish_agent(
    f: &Fixture,
    role: &str,
    definition: Value,
) -> TestResult<(AgentSelector, String)> {
    let entry = publish(
        &f.pool,
        f.id,
        role,
        Publisher::Operator,
        Publication::Create(serde_json::from_value(json!({
            "name":role, "displayName":role, "body":{"kind":"agent","definition":definition}
        }))?),
    )
    .await?;
    Ok((
        AgentSelector::Catalog {
            id: entry.entry_id,
            version: serde_json::from_value(entry.version.into())?,
        },
        entry.digest,
    ))
}

pub(crate) async fn allow(f: &Fixture, targets: &[String]) -> TestResult {
    query("UPDATE profile_revision p SET deadline_ms=120000,allowed_models=ARRAY['peer'],
           settings=settings||$3 FROM application_profile a
           WHERE (a.application_id,a.profile_id)=($1,$2) AND p.profile_id=a.profile_id AND p.revision=1")
        .bind(f.id.0).bind(&f.profile.0)
        .bind(json!({"callTargets":targets,"callModels":["fixture","peer"],"modelTiers":{"fixture":1,"peer":1}}))
        .execute(&f.pool).await?;
    Ok(())
}

async fn root() -> TestResult<(Fixture, RunFence, Vec<AgentSelector>)> {
    let f = Fixture::new(16, None).await?;
    let mut selectors = vec![];
    let mut targets = vec![];
    for role in ["first", "second", "third", "fourth"] {
        let (selector, digest) = agent(&f, role, 1).await?;
        selectors.push(selector);
        targets.push(digest);
    }
    allow(&f, &targets).await?;
    run_messages::queue(&f).await?;
    let parent = claim_parent(&f).await?;
    Ok((f, parent, selectors))
}

pub(crate) fn task<'a>(
    agent: &'a str,
    selector: &'a AgentSelector,
    input: &'a str,
) -> SplitTask<'a> {
    SplitTask {
        agent,
        selector,
        input,
    }
}

fn pair(targets: &[AgentSelector]) -> [SplitTask<'_>; 2] {
    [task("z", &targets[0], "one"), task("a", &targets[1], "two")]
}

pub(crate) async fn start(
    f: &Fixture,
    parent: RunFence,
    tasks: &[SplitTask<'_>],
) -> TestResult<SplitGroup> {
    match split(&f.pool, parent, "research", tasks).await? {
        Outcome::Applied(group) => Ok(group),
        other => Err(format!("split refused: {other:?}").into()),
    }
}

pub(super) async fn state(f: &Fixture) -> TestResult<Value> {
    Ok(query_scalar("SELECT jsonb_build_array(
        (SELECT count(*) FROM execution_split WHERE application_id=$1),
        (SELECT count(*) FROM execution_split_child WHERE application_id=$1),
        (SELECT count(*) FROM execution_node WHERE application_id=$1),
        (SELECT count(*) FROM run WHERE application_id=$1),
        (SELECT count(*) FROM session WHERE application_id=$1),
        (SELECT count(*) FROM execution_charge WHERE application_id=$1),
        (SELECT jsonb_agg(to_jsonb(c) ORDER BY node_id,dimension) FROM execution_counter c WHERE application_id=$1))")
        .bind(f.id.0).fetch_one(&f.pool).await?)
}

#[tokio::test]
async fn split_starts_every_child_in_order_with_internal_sessions() -> TestResult {
    let (f, parent, targets) = root().await?;
    let tasks = pair(&targets);
    let group = start(&f, parent, &tasks).await?;
    assert_eq!(group.key, "research");
    assert_eq!(group.children.len(), 2);
    assert_ne!(group.children[0].run_id, group.children[1].run_id);
    for (i, (child, task)) in group.children.iter().zip(tasks).enumerate() {
        assert_eq!(child.ordinal, i16::try_from(i)?);
        assert_eq!(child.agent, task.agent);
        assert_eq!(child.run_id, RunId(child.node_id));
        let (session, input, owner, identity): (Uuid, Value, Uuid, Value) = query_as(
            "SELECT s.id,r.input,s.split_owner_node_id,s.agent_identity
             FROM run r JOIN session s ON (s.application_id,s.id)=(r.application_id,r.session_id)
             WHERE (r.application_id,r.id,r.execution_parent_run_id)=($1,$2,$3)
               AND r.status='queued' AND r.gateway_version IS NULL",
        )
        .bind(f.id.0)
        .bind(child.run_id.0)
        .bind(parent.run_id.0)
        .fetch_one(&f.pool)
        .await?;
        assert_eq!(input, json!({"kind":"text","text":task.input}));
        assert_eq!(owner, parent.run_id.0);
        assert_eq!(identity["id"], json!(task.selector)["id"]);
        assert!(
            find_session(&f.pool, f.scope("tenant"), SessionId(session))
                .await?
                .is_none()
        );
    }
    Ok(())
}

#[tokio::test]
async fn parent_lease_loss_preserves_children_without_duplicate_admission() -> TestResult {
    use patina_store::{
        ledger::splits::{JoinMode, read},
        mcp_tasks::{Destination, Parked, park_call, take_resume},
    };
    let (f, parent, targets) = root().await?;
    let tasks = pair(&targets);
    let group = start(&f, parent, &tasks).await?;
    execution::release_for_recovery(&f.pool, parent).await?;
    assert_eq!(
        split(&f.pool, parent, "research", &tasks).await?,
        Outcome::FenceLost
    );
    assert_eq!(
        execution::recover_expired_runs(&f.pool, Some(f.id)).await?,
        1
    );
    // Older outbox entries can deliver both children before the recovered parent.
    let mut claims = Vec::new();
    for _ in 0..=tasks.len() {
        claims.push(claim_parent(&f).await?);
    }
    let current = claims
        .iter()
        .find(|r| r.run_id == parent.run_id)
        .copied()
        .ok_or("missing recovered owner")?;
    assert_eq!(current.run_id, parent.run_id);
    assert!(current.fence > parent.fence);
    let before = state(&f).await?;
    for retry in [&tasks[..], &tasks[..1]] {
        assert_eq!(
            split(&f.pool, parent, "research", retry).await?,
            Outcome::FenceLost
        );
    }
    assert!(
        matches!(split(&f.pool, current, "research", &tasks).await?, Outcome::Replayed(replayed) if replayed==group)
    );
    assert_eq!(state(&f).await?, before);
    assert_eq!(
        split(&f.pool, parent, "fresh", &tasks).await?,
        Outcome::FenceLost
    );
    assert_eq!(
        park_call(
            &f.pool,
            parent,
            Uuid::now_v7(),
            "stale",
            Destination::Children {
                group_id: group.id,
                mode: JoinMode::All
            }
        )
        .await?,
        Parked::FenceLost
    );
    let call = waits::park(&f, current, &group, JoinMode::All).await?;
    for child in claims.into_iter().filter(|c| c.run_id != parent.run_id) {
        assert!(group.children.iter().any(|c| c.run_id == child.run_id));
        waits::succeed(&f, child, "saved").await?;
    }
    super::advance(&f).await?;
    let resumed = claim_parent(&f).await?;
    assert_eq!(resumed.run_id, parent.run_id);
    assert!(take_resume(&f.pool, parent).await?.is_none());
    assert_eq!(
        take_resume(&f.pool, resumed)
            .await?
            .ok_or("missing join")?
            .tool_call_id,
        call
    );
    assert_eq!(
        read(&f.pool, parent, "research", 0, 0).await?,
        Outcome::FenceLost
    );
    assert!(
        matches!(read(&f.pool,resumed,"research",0,0).await?,Outcome::Applied(page) if page.text=="saved")
    );
    Ok(())
}

#[tokio::test]
async fn split_rejects_shortened_reordered_or_changed_replay() -> TestResult {
    let (f, parent, targets) = root().await?;
    let tasks = pair(&targets);
    let [a, b] = tasks;
    start(&f, parent, &tasks).await?;
    let AgentSelector::Catalog { id, .. } = b.selector else {
        return Err("expected a catalog target".into());
    };
    // A new version is a different target even if it republishes the same definition.
    let original = patina_store::catalog::versions(&f.pool, f.id, *id, Some(1)).await?;
    let version = publish(
        &f.pool,
        f.id,
        "republish",
        Publisher::Operator,
        Publication::Version(
            *id,
            serde_json::from_value(json!({"body":original[0].body}))?,
        ),
    )
    .await?;
    assert_eq!(version.digest, original[0].digest);
    let next = AgentSelector::Catalog {
        id: *id,
        version: serde_json::from_value(version.version.into())?,
    };
    let before = state(&f).await?;
    for retry in [
        &[a][..],
        &[b, a],
        &[a, task(b.agent, b.selector, "other")],
        &[a, task("other", b.selector, b.input)],
        &[a, task(b.agent, &targets[2], b.input)],
        &[a, task(b.agent, &next, b.input)],
        &[a, b, a],
    ] {
        assert_eq!(
            split(&f.pool, parent, "research", retry).await?,
            Outcome::Conflict
        );
    }
    assert_eq!(state(&f).await?, before);
    Ok(())
}

#[tokio::test]
async fn split_replay_rechecks_parent_authority() -> TestResult {
    let (f, parent, targets) = root().await?;
    let tasks = pair(&targets);
    start(&f, parent, &tasks).await?;
    query("DELETE FROM application_profile WHERE (application_id,profile_id)=($1,$2)")
        .bind(f.id.0)
        .bind(&f.profile.0)
        .execute(&f.pool)
        .await?;
    assert_eq!(
        split(&f.pool, parent, "research", &tasks).await?,
        Outcome::AuthorityExceeded
    );
    Ok(())
}

#[tokio::test]
async fn split_last_target_refusal_leaves_no_children_or_charges() -> TestResult {
    let (f, parent, targets) = root().await?;
    let (denied, _) = agent(&f, "denied", 1).await?;
    let tasks = [task("ok", &targets[0], "one"), task("no", &denied, "two")];
    let before = state(&f).await?;
    assert_eq!(
        split(&f.pool, parent, "research", &tasks).await?,
        Outcome::AuthorityExceeded
    );
    assert_eq!(state(&f).await?, before);
    start(&f, parent, &tasks[..1]).await?;
    Ok(())
}

#[tokio::test]
async fn split_from_member_rejects_its_underlying_agent() -> TestResult {
    let f = Fixture::new(8, None).await?;
    let (selector, digest) = agent(&f, "assignee", 1).await?;
    allow(&f, &[digest]).await?;
    let (f, member) = assigned_member(f, &selector).await?;
    let tasks = [task("alias", &selector, "repeat")];
    assert_eq!(
        split(&f.pool, member, "research", &tasks).await?,
        Outcome::CallCycle
    );
    Ok(())
}

#[tokio::test]
async fn split_descendants_cannot_regain_permissions_or_destinations() -> TestResult {
    let f = Fixture::new(8, None).await?;
    let (wide, wide_digest) = agent(&f, "wide", 1).await?;
    let (extra, extra_digest) = agent(&f, "extra", 1).await?;
    query(
        "INSERT INTO profile_revision(profile_id,revision,adapter_kind,adapter,capabilities,
               settings,deadline_ms,max_output_tokens)
           SELECT profile_id,2,'agent','patina','{}',$3,120000,128 FROM application_profile
           WHERE (application_id,profile_id)=($1,$2)",
    )
    .bind(f.id.0)
    .bind(&f.profile.0)
    .bind(json!({"model":"fixture","callTargets":[wide_digest],"callModels":["fixture"]}))
    .execute(&f.pool)
    .await?;
    let (narrow, narrow_digest) = agent(&f, "narrow", 2).await?;
    allow(&f, &[wide_digest, extra_digest.clone(), narrow_digest]).await?;
    run_messages::queue(&f).await?;
    let parent = claim_parent(&f).await?;
    start(&f, parent, &[task("narrow", &narrow, "one")]).await?;
    let middle = claim_parent(&f).await?;
    let group = start(&f, middle, &[task("wide", &wide, "two")]).await?;
    let child = claim_parent(&f).await?;
    assert_eq!(child.run_id, group.children[0].run_id);
    let Json(binding): Json<Authority> = query_scalar(
        "SELECT effective FROM execution_authority WHERE (application_id,root_id,node_id)=($1,$2,$3)",
    ).bind(f.id.0).bind(parent.run_id.0).bind(child.run_id.0).fetch_one(&f.pool).await?;
    assert_eq!(binding.destinations, ["fixture".into()].into());
    assert!(
        !binding
            .permissions
            .rights
            .contains(&Right::Call(extra_digest))
    );
    assert_eq!(
        split(
            &f.pool,
            child,
            "research",
            &[task("extra", &extra, "three")]
        )
        .await?,
        Outcome::AuthorityExceeded
    );
    Ok(())
}

#[tokio::test]
async fn split_respects_root_depth() -> TestResult {
    let (f, mut parent, targets) = root().await?;
    for target in &targets[..3] {
        let group = start(&f, parent, &[task("next", target, "go")]).await?;
        parent = claim_parent(&f).await?;
        assert_eq!(parent.run_id, group.children[0].run_id);
    }
    let before = state(&f).await?;
    assert_eq!(
        split(
            &f.pool,
            parent,
            "research",
            &[task("fourth", &targets[3], "go")]
        )
        .await?,
        Outcome::DepthExceeded
    );
    assert_eq!(state(&f).await?, before);
    Ok(())
}

#[tokio::test]
async fn split_refuses_inline_selectors() -> TestResult {
    let (f, parent, targets) = root().await?;
    let inline = serde_json::from_value(json!({"type":"inline","definition":{
        "formatVersion":1,"profile":{"id":f.profile,"revision":1},"model":"fixture","role":"first"
    }}))?;
    let tasks = [
        task("one", &targets[0], "go"),
        task("inline", &inline, "go"),
    ];
    assert_eq!(
        split(&f.pool, parent, "research", &tasks).await?,
        Outcome::InvalidLimits
    );
    Ok(())
}

#[tokio::test]
async fn split_enforces_key_batch_and_utf8_limits() -> TestResult {
    let (f, parent, targets) = root().await?;
    let text = "é".repeat(4096);
    let t = task("alias", &targets[0], &text);
    let key = "aB_9-z".repeat(8);
    for invalid in ["", "bad:key", "é", &format!("{key}x")] {
        assert_eq!(
            split(&f.pool, parent, invalid, &[t]).await?,
            Outcome::InvalidLimits
        );
    }
    let long = format!("{text}x");
    for invalid in [
        &[][..],
        &[t; 9],
        &[t; 5],
        &[task("", t.selector, "go")],
        &[task("a", t.selector, " ")],
        &[task("a", t.selector, &long)],
    ] {
        assert_eq!(
            split(&f.pool, parent, &key, invalid).await?,
            Outcome::InvalidLimits
        );
    }
    let tasks = [task("alias", &targets[0], &text[..4096]); 8];
    let submit = || split(&f.pool, parent, &key, &tasks);
    let ((Outcome::Applied(a), Outcome::Replayed(b)) | (Outcome::Replayed(a), Outcome::Applied(b))) =
        tokio::try_join!(submit(), submit())?
    else {
        return Err("expected one group and one replay".into());
    };
    assert_eq!(a.children.len(), 8);
    assert_eq!(a, b);
    Ok(())
}

#[path = "ledger_split_waits.rs"]
pub(crate) mod waits;
