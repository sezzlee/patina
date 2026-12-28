use super::spawn::claim_parent;
use crate::common::{Fixture, TestResult};
use patina_contracts::{SessionId, v1::AgentSelector};
use patina_runtime::workflow::plan::{Plan, PlanError, Stage, Task};
use patina_store::{
    execution::{self, FinishState, Finished, RunFence},
    ledger::{
        self,
        plans::{self, Change, Outcome, Receipt, Revision},
    },
    retention,
    runs::{AcceptRunOutcome, accept_run},
    session_files,
    sessions::{
        self, ActorScope, CreateSessionOutcome, RequestSessionDeletionOutcome, create_agent_session,
    },
    test_support::nested_fleet,
    workflows::delete_expired_workflows,
};
use serde_json::{Value, json};
use sqlx::{query, query_scalar};
use uuid::Uuid;

pub(crate) async fn guarded(
    scenario: impl AsyncFnOnce(Fixture) -> TestResult + 'static,
) -> TestResult {
    let f = Fixture::new(16, None).await?;
    nested_fleet::run(
        f.pool.clone(),
        f.id.0,
        None,
        Box::pin(async move { scenario(f).await }),
    )
    .await
}

pub(crate) async fn planner(f: &Fixture, target: &AgentSelector) -> TestResult<Value> {
    query("UPDATE profile_revision p SET settings=settings||$3 FROM application_profile a
           WHERE (a.application_id,a.profile_id)=($1,$2) AND p.profile_id=a.profile_id AND p.revision=1")
        .bind(f.id.0).bind(&f.profile.0).bind(json!({"planning":true,"split":true})).execute(&f.pool).await?;
    let child = json!(target);
    Ok(
        json!({"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1},
        "tools":{"planning":true,"children":[{"name":"reader","purpose":"Review","id":child["id"],"version":child["version"]}]}}}),
    )
}

async fn session(f: &Fixture, agent: Value) -> TestResult<SessionId> {
    let CreateSessionOutcome::Created(s) = create_agent_session(
        &f.pool,
        f.scope("tenant"),
        &serde_json::from_value(agent)?,
        None,
    )
    .await?
    else {
        return Err("agent session refused".into());
    };
    Ok(s.id)
}

async fn queue(f: &Fixture, agent: Value) -> TestResult<RunFence> {
    let id = session(f, agent).await?;
    queue_session(f, id).await
}

async fn queue_session(f: &Fixture, id: SessionId) -> TestResult<RunFence> {
    let input = json!({"kind":"text","text":"work"});
    let mut admission = f.admission(id, "run", &[8; 32], &input);
    admission.deadline_ms = Some(120_000);
    assert!(matches!(
        accept_run(&f.pool, &admission).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    claim_parent(f).await
}

async fn start(
    f: &Fixture,
    owner: RunFence,
    revision: i64,
    stage: &str,
) -> TestResult<ledger::Outcome<ledger::splits::SplitGroup>> {
    let mut tx = f.pool.begin().await?;
    let outcome = plans::start(&mut tx, f.scope("tenant"), owner, revision, stage).await?;
    tx.commit().await?;
    Ok(outcome)
}

pub(crate) async fn admitted(
    f: &Fixture,
    owner: RunFence,
    revision: i64,
    stage: &str,
) -> TestResult<ledger::splits::SplitGroup> {
    match start(f, owner, revision, stage).await? {
        ledger::Outcome::Applied(group) => Ok(group),
        other => Err(format!("stage refused: {other:?}").into()),
    }
}

async fn owner(f: &Fixture) -> TestResult<RunFence> {
    let (target, digest) = super::splits::agent(f, "reader", 1).await?;
    super::splits::allow(f, &[digest]).await?;
    queue(f, planner(f, &target).await?).await
}

pub(crate) fn change(base_revision: i64, text: &str) -> Change {
    Change {
        operation_key: Uuid::now_v7(),
        base_revision,
        started_stages: 0,
        remaining: Plan {
            format_version: 1,
            stages: vec![Stage {
                id: "research".into(),
                tasks: vec![Task {
                    id: "read".into(),
                    agent: "reader".into(),
                    task: text.into(),
                }],
            }],
        },
        snapshot_id: None,
    }
}

async fn submit(f: &Fixture, run: RunFence, input: Change) -> TestResult<Outcome> {
    let mut tx = f.pool.begin().await?;
    let outcome = plans::write(&mut tx, f.scope("tenant"), run, input).await?;
    tx.commit().await?;
    Ok(outcome)
}

pub(crate) async fn accept(f: &Fixture, run: RunFence, input: Change) -> TestResult<Receipt> {
    match submit(f, run, input).await? {
        Outcome::Applied(receipt) => Ok(receipt),
        other => Err(format!("expected accepted plan, got {other:?}").into()),
    }
}

async fn read(f: &Fixture, run: RunFence, number: Option<i64>) -> TestResult<Revision> {
    Ok(
        plans::by_owner(&f.pool, f.scope("tenant"), run.run_id, number)
            .await?
            .ok_or("missing plan")?,
    )
}

async fn race(f: &Fixture, run: RunFence, base: i64) -> TestResult {
    let (left, right) = tokio::try_join!(
        submit(f, run, change(base, "left")),
        submit(f, run, change(base, "right"))
    )?;
    let (winner, text, active) = match (left, right) {
        (Outcome::Applied(receipt), Outcome::RevisionConflict { active_revision }) => {
            (receipt, "left", active_revision)
        }
        (Outcome::RevisionConflict { active_revision }, Outcome::Applied(receipt)) => {
            (receipt, "right", active_revision)
        }
        other => return Err(format!("expected a single winner, got {other:?}").into()),
    };
    assert_eq!(active, base + 1);
    assert_eq!(winner.revision, active);
    let head = read(f, run, None).await?;
    assert_eq!(head.receipt, winner);
    assert_eq!(head.base_revision, base);
    assert_eq!(head.definition, change(base, text).remaining);
    Ok(())
}

#[tokio::test]
async fn concurrent_creators_leave_one_plan_per_owner() -> TestResult {
    guarded(async move |f| {
        let run = owner(&f).await?;
        race(&f, run, 0).await?;
        assert_eq!(
            query_scalar::<_, i64>(
                "SELECT count(*) FROM execution_plan WHERE (application_id,owner_node_id)=($1,$2)"
            )
            .bind(f.id.0)
            .bind(run.run_id.0)
            .fetch_one(&f.pool)
            .await?,
            1
        );
        cleanup(&f, run).await
    })
    .await
}

#[tokio::test]
async fn same_base_writers_advance_once_and_keep_the_previous_definition() -> TestResult {
    guarded(async move |f| {
        let run = owner(&f).await?;
        let first = accept(&f, run, change(0, "original")).await?;
        race(&f, run, 1).await?;
        let old = read(&f, run, Some(1)).await?;
        assert_eq!(old.receipt, first);
        assert_eq!(old.definition, change(0, "original").remaining);
        cleanup(&f, run).await
    })
    .await
}

#[tokio::test]
async fn reclaimed_owner_replays_original_receipt_before_comparing_the_head() -> TestResult {
    guarded(async move |f| {
        let run = owner(&f).await?;
        accept(&f, run, change(0, "first")).await?;
        let key = Uuid::now_v7();
        let retry = || Change {
            operation_key: key,
            ..change(1, "second")
        };
        let original = accept(&f, run, retry()).await?;
        let third = accept(&f, run, change(2, "third")).await?;
        let held = reservations::calls(&f, run).await?;
        execution::release_for_recovery(&f.pool, run).await?;
        execution::recover_expired_runs(&f.pool, Some(f.id)).await?;
        let reclaimed = claim_parent(&f).await?;
        assert!(reclaimed.fence > run.fence);
        assert!(matches!(
            submit(&f, run, retry()).await?,
            Outcome::FenceLost
        ));
        let Outcome::Replayed(receipt) = submit(&f, reclaimed, retry()).await? else {
            return Err("lost amendment was not replayed".into());
        };
        assert_eq!(receipt, original);
        assert_eq!(reservations::calls(&f, reclaimed).await?, held);
        assert_eq!(read(&f, reclaimed, None).await?.receipt, third);
        assert_eq!(
            query_scalar::<_, i64>(
                "SELECT count(*) FROM execution_plan_receipt WHERE (application_id,plan_id)=($1,$2)"
            )
            .bind(f.id.0)
            .bind(third.plan_id)
            .fetch_one(&f.pool)
            .await?,
            3
        );
        cleanup(&f, reclaimed).await
    })
    .await
}

#[tokio::test]
async fn operation_key_binds_text_base_and_snapshot_even_when_stale() -> TestResult {
    guarded(async move |f| {
        let run = owner(&f).await?;
        let original = change(0, "original");
        let key = original.operation_key;
        let receipt = accept(&f, run, original).await?;
        for mut other in [
            change(0, "different"),
            change(1, "original"),
            Change {
                started_stages: 1,
                ..change(0, "original")
            },
            Change {
                snapshot_id: Some(Uuid::now_v7()),
                ..change(0, "original")
            },
        ] {
            other.operation_key = key;
            assert!(matches!(
                submit(&f, run, other).await?,
                Outcome::OperationConflict
            ));
        }
        assert_eq!(read(&f, run, None).await?.receipt, receipt);
        cleanup(&f, run).await
    })
    .await
}

#[tokio::test]
async fn foreign_application_tenant_and_actor_cannot_read_or_replay() -> TestResult {
    guarded(async move |f| {
        let run = owner(&f).await?;
        let other = Fixture::new(1, None).await?;
        let key = Uuid::now_v7();
        let retry = || Change {
            operation_key: key,
            ..change(0, "private")
        };
        accept(&f, run, retry()).await?;
        for scope in [
            other.scope("tenant"),
            f.scope("other"),
            ActorScope {
                actor_id: "other",
                ..f.scope("tenant")
            },
        ] {
            for number in [None, Some(1)] {
                assert!(
                    plans::by_owner(&f.pool, scope, run.run_id, number)
                        .await?
                        .is_none()
                );
            }
            let mut tx = f.pool.begin().await?;
            assert!(matches!(
                plans::write(&mut tx, scope, run, retry()).await?,
                Outcome::NotFound
            ));
            tx.commit().await?;
        }
        assert_eq!(read(&f, run, Some(1)).await?.definition, retry().remaining);
        cleanup(&f, run).await
    })
    .await
}

#[tokio::test]
async fn revisions_and_receipts_cannot_be_rewritten_or_removed_in_isolation() -> TestResult {
    guarded(async move |f| {
        let run = owner(&f).await?;
        let first = accept(&f, run, change(0, "original")).await?;
        accept(&f, run, change(1, "later")).await?;
        for sql in [
            "UPDATE execution_plan_revision SET definition=jsonb_set(definition,'{stages}','[]')
             WHERE (application_id,plan_id,revision)=($1,$2,1)",
            "DELETE FROM execution_plan_revision WHERE (application_id,plan_id,revision)=($1,$2,1)",
            "UPDATE execution_plan_receipt SET operation_key=uuidv7() WHERE (application_id,plan_id)=($1,$2)",
            "DELETE FROM execution_plan_receipt WHERE (application_id,plan_id)=($1,$2)",
        ] {
            let error = query(sql)
                .bind(f.id.0)
                .bind(first.plan_id)
                .execute(&f.pool)
                .await
                .unwrap_err();
            assert_eq!(
                error
                    .as_database_error()
                    .and_then(sqlx::error::DatabaseError::code)
                    .as_deref(),
                Some("23514")
            );
        }
        cleanup(&f, run).await
    })
    .await
}

#[tokio::test]
async fn admitted_task_cannot_be_rewritten_and_survives_empty_remainder() -> TestResult {
    guarded(async move |f| {
        let (run, _) = reservations::tree(&f, 1, 2, 4).await?;
        let first = accept(&f, run, change(0, "original")).await?;
        admitted(&f, run, first.revision, "research").await?;
        finish_owner(&f, claim_parent(&f).await?).await?;
        ledger::drain(&f.pool, f.scope("tenant"), run.run_id.0).await?;
        let mut rewrite = change(1, "different");
        rewrite.started_stages = 1;
        rewrite.remaining.stages[0].id = "later".into();
        assert!(matches!(submit(&f, run, rewrite).await?,
        Outcome::Invalid(PlanError::FrozenId(id)) if id=="read"));
        let mut empty = change(1, "unused");
        empty.started_stages = 1;
        empty.remaining.stages.clear();
        let second = accept(&f, run, empty).await?;
        assert_eq!(second.digest, first.digest);
        assert_eq!(
            read(&f, run, None).await?.definition,
            change(0, "original").remaining
        );
        cleanup(&f, run).await
    })
    .await
}

#[tokio::test]
async fn removed_stage_and_task_ids_stay_retired_across_revisions() -> TestResult {
    guarded(async move |f| {
        let run = owner(&f).await?;
        accept(&f, run, change(0, "original")).await?;
        let mut empty = change(1, "unused");
        empty.remaining.stages.clear();
        let second = accept(&f, run, empty).await?;
        for (stage, retired) in [("research", "research"), ("later", "read")] {
            let mut reuse = change(2, "reused");
            reuse.remaining.stages[0].id = stage.into();
            assert!(matches!(submit(&f, run, reuse).await?,
            Outcome::Invalid(PlanError::RetiredId(id)) if id==retired));
        }
        assert_eq!(read(&f, run, None).await?.receipt, second);
        cleanup(&f, run).await
    })
    .await
}

pub(super) async fn cleanup(f: &Fixture, run: RunFence) -> TestResult {
    finish_owner(f, run).await?;
    close_root(f, run).await
}

async fn finish_owner(f: &Fixture, run: RunFence) -> TestResult {
    assert_eq!(
        execution::finish_run(&f.pool, run, Finished::Cancelled).await?,
        FinishState::Finished
    );
    Ok(())
}

async fn close_root(f: &Fixture, run: RunFence) -> TestResult {
    let mut tx = f.pool.begin().await?;
    assert!(matches!(
        ledger::close_root(&mut tx, f.scope("tenant"), run.run_id.0).await?,
        ledger::Outcome::Applied(()) | ledger::Outcome::Replayed(())
    ));
    tx.commit().await?;
    Ok(())
}

async fn close_plan(f: &Fixture, run: RunFence) -> TestResult {
    query(
        "UPDATE execution_plan SET state='closed',closed_at=clock_timestamp()
           WHERE (application_id,owner_run_id)=($1,$2) AND state='open'",
    )
    .bind(f.id.0)
    .bind(run.run_id.0)
    .execute(&f.pool)
    .await?;
    Ok(())
}

#[tokio::test]
async fn historical_snapshot_survives_collection_until_session_purge() -> TestResult {
    guarded(async move |f| {
        let run = owner(&f).await?;
        let pool = &f.pool;
        let app = Some(f.id);
        let snapshot: Uuid = query_scalar(
            "INSERT INTO execution_snapshot(application_id,digest,manifest) VALUES ($1,'pin','{}') RETURNING id"
        ).bind(f.id.0).fetch_one(pool).await?;
        accept(
            &f,
            run,
            Change {
                snapshot_id: Some(snapshot),
                ..change(0, "pinned")
            },
        )
        .await?;
        accept(&f, run, change(1, "new")).await?;
        finish_owner(&f, run).await?;
        let session = SessionId(
            query_scalar("SELECT session_id FROM run WHERE (application_id,id)=($1,$2)")
                .bind(f.id.0)
                .bind(run.run_id.0)
                .fetch_one(pool)
                .await?,
        );
        assert_eq!(
            sessions::request_session_deletion(pool, f.scope("tenant"), session).await?,
            RequestSessionDeletionOutcome::Accepted
        );
        query("UPDATE session SET session_file_prefix_pending=true WHERE (application_id,id)=($1,$2)")
            .bind(f.id.0)
            .bind(session.0)
            .execute(pool)
            .await?;
        assert!(
            session_files::next_session_file_cleanup(pool, app, None)
                .await?
                .is_none()
        );
        query("UPDATE session SET session_file_prefix_pending=false WHERE (application_id,id)=($1,$2)")
            .bind(f.id.0)
            .bind(session.0)
            .execute(pool)
            .await?;
        assert!(!retention::delete_pending_session_batch(pool, app, 10, 100).await?);
        close_root(&f, run).await?;
        let retained = async || {
            query_scalar::<_, bool>(
                "SELECT EXISTS(SELECT FROM execution_snapshot WHERE (application_id,id)=($1,$2))",
            )
            .bind(f.id.0)
            .bind(snapshot)
            .fetch_one(pool)
            .await
        };
        delete_expired_workflows(pool, app, 10).await?;
        assert!(retained().await?);
        assert_eq!(read(&f, run, Some(1)).await?.snapshot_id, Some(snapshot));
        while retention::delete_pending_session_batch(pool, app, 10, 100).await? {}
        delete_expired_workflows(pool, app, 10).await?;
        assert!(!retained().await?);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn event_expiry_preserves_plan_history_until_root_closure() -> TestResult {
    guarded(async move |f| {
        let run = owner(&f).await?;
        let receipt = accept(&f, run, change(0, "retained")).await?;
        accept(&f, run, change(1, "replacement")).await?;
        finish_owner(&f, run).await?;
        assert!(read(&f, run, None).await?.closed);
        query(
            "UPDATE run SET finished_at=now()-interval '60 days' WHERE (application_id,id)=($1,$2)",
        )
        .bind(f.id.0)
        .bind(run.run_id.0)
        .execute(&f.pool)
        .await?;
        let app = Some(f.id);
        assert_eq!(
            retention::purge_expired_run_events(&f.pool, app, 10).await?,
            1
        );
        assert_eq!(retention::delete_expired_runs(&f.pool, app, 10).await?, 0);
        let head = plans::reads::detail(&f.pool, f.scope("tenant"), run.run_id.0, receipt.plan_id)
            .await?
            .ok_or("missing retained head")?;
        assert_eq!(head.summary.abandoned_stages, ["research"]);
        assert_eq!(head.revision.stages[0].tasks[0].task, "replacement");
        let historical =
            plans::reads::revision(&f.pool, f.scope("tenant"), run.run_id.0, receipt.plan_id, 1)
                .await?
                .ok_or("missing retained revision")?;
        assert_eq!(historical.stages[0].tasks[0].task, "retained");
        assert_eq!(read(&f, run, Some(1)).await?.receipt, receipt);
        close_root(&f, run).await?;
        assert_eq!(retention::delete_expired_runs(&f.pool, app, 10).await?, 1);
        assert!(
            plans::by_owner(&f.pool, f.scope("tenant"), run.run_id, None)
                .await?
                .is_none()
        );
        Ok(())
    })
    .await
}

#[path = "ledger_plan_recovery.rs"]
mod recovery;

#[path = "ledger_stages.rs"]
mod stages;

#[path = "ledger_planning.rs"]
mod planning;

#[path = "ledger_reservations.rs"]
mod reservations;

#[path = "ledger_plan_publication.rs"]
pub(crate) mod publication;
