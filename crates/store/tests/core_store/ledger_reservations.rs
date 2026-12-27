use super::super::{
    advance,
    splits::{agent, allow, task},
    teams::{authorize_agent, pending_agent, settle},
};
use super::*;
use ledger::{Dimension, Outcome as Admission, fenced_resource_snapshot, provider, splits::split};
use patina_contracts::v1::{AgentSelector, FailureCode, RunFailure, RunResult};

pub(super) async fn tree(
    f: &Fixture,
    descendants: i32,
    parallel: i32,
    calls: i32,
) -> TestResult<(RunFence, AgentSelector)> {
    let (leaf, leaf_digest) = agent(f, "leaf", 1).await?;
    let mut definition = planner(f, &leaf).await?["definition"].take();
    definition["model"] = json!("fixture");
    let (target, digest) = super::super::splits::publish_agent(f, "reader", definition).await?;
    allow(f, &[digest, leaf_digest]).await?;
    query(
        "UPDATE application SET root_max_children=8,root_max_descendants=$2,root_max_parallel=$3,
           root_max_model_attempts=$4,root_max_model_turns=$4 WHERE id=$1",
    )
    .bind(f.id.0)
    .bind(descendants)
    .bind(parallel)
    .bind(calls)
    .execute(&f.pool)
    .await?;
    let run = queue(f, planner(f, &target).await?).await?;
    Ok((run, target))
}

pub(super) fn pair(base: i64) -> Change {
    let mut input = change(base, "one");
    input.remaining.stages[0].tasks.push(Task {
        id: "check".into(),
        agent: "reader".into(),
        task: "two".into(),
    });
    input
}

async fn snapshot(f: &Fixture, run: RunFence) -> TestResult<ledger::FencedResources> {
    Ok(fenced_resource_snapshot(&f.pool, run)
        .await?
        .ok_or("missing fenced resources")?)
}

pub(super) async fn calls(f: &Fixture, run: RunFence) -> TestResult<i64> {
    Ok(query_scalar("SELECT plan_model_reserved($1,$2)")
        .bind(f.id.0)
        .bind(run.run_id.0)
        .fetch_one(&f.pool)
        .await?)
}

async fn drain(f: &Fixture, root: RunFence) -> TestResult {
    ledger::drain(&f.pool, f.scope("tenant"), root.run_id.0).await?;
    close_root(f, root).await
}

#[tokio::test]
async fn amendment_and_unrelated_split_compete_for_the_final_descendant() -> TestResult {
    guarded(async move |f| {
        let (run, target) = tree(&f, 2, 4, 10).await?;
        let initial = accept(&f, run, change(0, "one")).await?;
        let tasks = [task("reader", &target, "unrelated")];
        let (amendment, split) = tokio::join!(
            submit(&f, run, pair(1)),
            split(&f.pool, run, "other", &tasks)
        );
        match (amendment?, split?) {
            (Outcome::Applied(_), Admission::AllocationExceeded(Dimension::Descendants)) => {
                assert_eq!(calls(&f, run).await?, 3);
            }
            (Outcome::AllocationExceeded(Dimension::Descendants), Admission::Applied(_)) => {
                assert_eq!(read(&f, run, None).await?.receipt, initial);
                assert_eq!(calls(&f, run).await?, 2);
                finish_owner(&f, claim_parent(&f).await?).await?;
            }
            other => return Err(format!("expected exactly one winner: {other:?}").into()),
        }
        assert_eq!(
            snapshot(&f, run)
                .await?
                .view
                .resources
                .work
                .remaining_descendants,
            Some(0)
        );
        finish_owner(&f, run).await?;
        drain(&f, run).await
    })
    .await
}

#[tokio::test]
async fn sibling_plans_compete_at_the_root_and_owner_finish_frees_the_last_descendant() -> TestResult
{
    guarded(async move |f| {
        let (root, target) = tree(&f, 3, 4, 10).await?;
        let tasks = [task("a", &target, "one"), task("b", &target, "two")];
        super::super::splits::start(&f, root, &tasks).await?;
        let a = claim_parent(&f).await?;
        let b = claim_parent(&f).await?;
        let results =
            tokio::try_join!(submit(&f, a, change(0, "a")), submit(&f, b, change(0, "b")))?;
        let (winner, other) = match results {
            (Outcome::Applied(_), Outcome::AllocationExceeded(Dimension::Descendants)) => (a, b),
            (Outcome::AllocationExceeded(Dimension::Descendants), Outcome::Applied(_)) => (b, a),
            results => return Err(format!("expected one winner: {results:?}").into()),
        };
        let before = snapshot(&f, other).await?;
        assert_eq!(before.view.resources.work.remaining_descendants, Some(0));
        assert_eq!(before.view.resources.work.remaining_children, Some(8));
        // Even on a split root, a caller with its own pins cannot use a direct
        // child slot while a sibling holds the last descendant.
        let workflow = before.workflow.ok_or("missing workflow capacity")?;
        assert_eq!((workflow.calls, workflow.per_call), (0, 0));
        assert_eq!(
            snapshot(&f, root)
                .await?
                .view
                .resources
                .work
                .remaining_children,
            Some(6)
        );
        finish_owner(&f, winner).await?;
        accept(&f, other, change(0, "retry")).await?;
        let mut tx = f.pool.begin().await?;
        assert_eq!(
            ledger::cancel(&mut tx, f.scope("tenant"), root.run_id.0, root.run_id.0).await?,
            Admission::Applied(())
        );
        tx.commit().await?;
        assert_eq!(calls(&f, root).await?, 0);
        for run in [other, root] {
            finish_owner(&f, run).await?;
        }
        for run in [a, b] {
            assert!(read(&f, run, None).await?.closed);
        }
        drain(&f, root).await
    })
    .await
}

#[tokio::test]
async fn shrinking_and_regrowing_cannot_reclaim_a_started_child() -> TestResult {
    guarded(async move |f| {
        let (run, _) = tree(&f, 2, 4, 10).await?;
        let mut initial = change(0, "one");
        let mut later = change(1, "two");
        later.remaining.stages[0].id = "later".into();
        later.remaining.stages[0].tasks[0].id = "later_task".into();
        initial.remaining.stages.extend(later.remaining.stages);
        let first = accept(&f, run, initial).await?;
        admitted(&f, run, first.revision, "research").await?;
        finish_owner(&f, claim_parent(&f).await?).await?;
        let mut shrink = change(1, "unused");
        shrink.started_stages = 1;
        shrink.remaining.stages.clear();
        accept(&f, run, shrink).await?;
        let after = snapshot(&f, run).await?;
        assert_eq!(after.view.resources.work.remaining_descendants, Some(1));
        assert_eq!(after.capacity.unwrap().reserved_model_calls, 1);
        let mut regrow = pair(2);
        regrow.started_stages = 1;
        regrow.remaining.stages[0].id = "new".into();
        regrow.remaining.stages[0].tasks[0].id = "new_task".into();
        assert!(matches!(
            submit(&f, run, regrow).await?,
            Outcome::AllocationExceeded(Dimension::Descendants)
        ));
        let mut fits = change(2, "fits");
        fits.started_stages = 1;
        fits.remaining.stages[0].id = "new".into();
        fits.remaining.stages[0].tasks[0].id = "new_task".into();
        accept(&f, run, fits).await?;
        assert_eq!(
            snapshot(&f, run)
                .await?
                .view
                .resources
                .work
                .remaining_descendants,
            Some(0)
        );
        close_plan(&f, run).await?;
        assert_eq!(calls(&f, run).await?, 0);
        assert_eq!(
            snapshot(&f, run)
                .await?
                .view
                .resources
                .work
                .remaining_descendants,
            Some(1)
        );
        finish_owner(&f, run).await?;
        drain(&f, run).await
    })
    .await
}

#[tokio::test]
async fn conversion_debits_once_and_protects_both_first_call_and_continuation() -> TestResult {
    guarded(async move |f| {
        let (run, target) = tree(&f, 1, 4, 2).await?;
        let first = accept(&f, run, change(0, "one")).await?;
        let before = snapshot(&f, run).await?;
        assert_eq!(before.view.resources.work.remaining_model_attempts, Some(0));
        assert_eq!(before.view.resources.work.remaining_model_turns, Some(0));
        let capacity = before.capacity.unwrap();
        assert_eq!((capacity.reserved_depth, capacity.max_queued_width), (1, 1));
        assert_eq!(capacity.reserved_model_calls, 2);
        let decision = pending_agent(&f, run, 1).await?;
        assert!(matches!(
            provider::authorize(&f.pool, &decision).await?,
            Admission::AllocationExceeded(Dimension::ModelAttempts)
        ));
        let group = admitted(&f, run, first.revision, "research").await?;
        let key = group.key.clone();
        let tasks = [task("reader", &target, "one")];
        assert_eq!(
            start(&f, run, first.revision, "research").await?,
            Admission::Replayed(group)
        );
        assert_eq!(
            split(&f.pool, run, &key, &tasks).await?,
            Admission::Conflict
        );
        let after = snapshot(&f, run).await?.capacity.unwrap();
        assert_eq!(after.reserved_for_node, 1);
        for d in [Dimension::Descendants, Dimension::Children] {
            let counter = after.counters.iter().find(|c| c.dimension == d).unwrap();
            assert_eq!((counter.consumed, counter.reserved), (1, 0));
        }
        let child = claim_parent(&f).await?;
        let sent = authorize_agent(&f, child, 1).await?;
        assert_eq!(
            provider::dispatch(&f.pool, child, sent).await?,
            Admission::Applied(())
        );
        assert!(matches!(
            settle(&f.pool, sent).await?,
            Admission::Applied(_)
        ));
        assert_eq!(calls(&f, run).await?, 1);
        let another = pending_agent(&f, child, 2).await?;
        assert!(matches!(
            provider::authorize(&f.pool, &another).await?,
            Admission::AllocationExceeded(Dimension::ModelAttempts)
        ));
        let Admission::Applied(next) = provider::authorize(&f.pool, &decision).await? else {
            return Err("owner could not use its continuation".into());
        };
        assert_eq!(calls(&f, run).await?, 0);
        assert_eq!(
            provider::dispatch(&f.pool, run, next).await?,
            Admission::Applied(())
        );
        assert!(matches!(
            settle(&f.pool, next).await?,
            Admission::Applied(_)
        ));
        finish_owner(&f, child).await?;
        finish_owner(&f, run).await?;
        drain(&f, run).await
    })
    .await
}

#[tokio::test]
async fn last_target_refusal_rolls_back_the_group_and_preserves_the_stage() -> TestResult {
    guarded(async move |f| {
        let (target, digest) = agent(&f, "reader", 1).await?;
        let (denied, _) = agent(&f, "denied", 1).await?;
        let (temporary, temporary_digest) = agent(&f, "temporary", 1).await?;
        let AgentSelector::Catalog { id, .. } = temporary else {
            return Err("missing catalog target".into());
        };
        allow(&f, &[digest, temporary_digest]).await?;
        let mut agent = planner(&f, &target).await?;
        let children = agent["definition"]["tools"]["children"]
            .as_array_mut()
            .unwrap();
        for (name, target) in [("denied", denied), ("temporary", temporary)] {
            children.push(json!({
                "name":name,"purpose":"Review","id":json!(target)["id"],"version":1
            }));
        }
        let run = queue(&f, agent).await?;
        let mut input = pair(0);
        input.remaining.stages[0].tasks[1].agent = "denied".into();
        assert!(matches!(submit(&f, run, input).await?,
            Outcome::Invalid(PlanError::MissingTarget(step)) if step == "check"));
        assert_eq!(calls(&f, run).await?, 0);

        let mut input = pair(0);
        input.remaining.stages[0].tasks[1].agent = "temporary".into();
        let mut retry = pair(0);
        retry.remaining = input.remaining.clone();
        retry.operation_key = input.operation_key;
        let first = accept(&f, run, input).await?;
        patina_store::catalog::archive(
            &f.pool,
            f.id,
            id,
            patina_store::catalog::Publisher::Operator,
        )
        .await?;
        assert!(
            matches!(submit(&f,run,retry).await?, Outcome::Replayed(receipt) if receipt == first)
        );
        let before = super::super::splits::state(&f).await?;
        assert_eq!(
            start(&f, run, first.revision, "research").await?,
            Admission::NotFound
        );
        assert_eq!(super::super::splits::state(&f).await?, before);
        assert_eq!(calls(&f, run).await?, 3);
        let second = accept(&f, run, pair(1)).await?;
        admitted(&f, run, second.revision, "research").await?;
        for _ in 0..2 {
            finish_owner(&f, claim_parent(&f).await?).await?;
        }
        finish_owner(&f, run).await?;
        drain(&f, run).await
    })
    .await
}

#[tokio::test]
async fn wide_stage_runs_progressively_and_a_parked_answer_drops_only_future_work() -> TestResult {
    guarded(async move |f| {
        let (run, _) = tree(&f, 3, 1, 5).await?;
        let mut input = pair(0);
        input.remaining.stages.push(Stage {
            id: "later".into(),
            tasks: vec![Task {
                id: "later_task".into(),
                agent: "reader".into(),
                task: "more".into(),
            }],
        });
        let first = accept(&f, run, input).await?;
        let before = snapshot(&f, run).await?;
        assert_eq!(before.capacity.unwrap().max_queued_width, 2);
        assert_eq!(before.view.resources.work.available_parallel_slots, 0);
        let group = admitted(&f, run, first.revision, "research").await?;
        assert_eq!(group.children.len(), 2);
        assert_eq!(calls(&f, run).await?, 5);
        let answer = Finished::Succeeded(RunResult::Text {
            text: "done".into(),
            citations: vec![],
        });
        assert_eq!(
            execution::finish_run(&f.pool, run, answer).await?,
            FinishState::Finished
        );
        assert_eq!(calls(&f, run).await?, 2);
        let parked = read(&f, run, None).await?;
        assert!(parked.closed);
        let abandoned=async || ->TestResult<usize>{
            Ok(patina_store::events::list_run_events(&f.pool,f.id,run.run_id,0,100).await?.iter()
              .filter(|e| e.r#type=="plan.abandoned" && e.payload["reason"]=="unstarted_stages").count())
        };
        assert_eq!(abandoned().await?,1);
        assert_eq!(parked.abandoned_stages, ["later"]);
        assert_eq!(parked.receipt, first);
        assert_eq!(start(&f, run, 1, "later").await?, Admission::FenceLost);
        for remaining in [1, 0] {
            let child = claim_parent(&f).await?;
            assert!(group.children.iter().any(|c| c.run_id == child.run_id));
            let view = snapshot(&f, child).await?;
            assert_eq!(view.view.resources.work.remaining_descendants, Some(1));
            assert_eq!(view.view.resources.work.available_parallel_slots, 0);
            finish_owner(&f, child).await?;
            assert_eq!(calls(&f, run).await?, remaining);
        }
        advance(&f).await?;
        assert_eq!(read(&f, run, None).await?.abandoned_stages, ["later"]);
        let kept: String = query_scalar(
            "SELECT result->>'text' FROM run WHERE (application_id,id)=($1,$2) AND status='succeeded'",
        )
        .bind(f.id.0)
        .bind(run.run_id.0)
        .fetch_one(&f.pool)
        .await?;
        assert_eq!(kept, "done");
        assert_eq!(abandoned().await?,1);
        drain(&f, run).await
    })
    .await
}

#[tokio::test]
async fn blocked_budget_exhausted_counts_and_missing_depth_refuse_before_creation() -> TestResult {
    for limit in [
        Some(Dimension::ModelAttempts),
        Some(Dimension::ModelTurns),
        Some(Dimension::ApplicationBudget),
        None,
    ] {
        guarded(async move |f| {
            query("UPDATE application SET root_max_model_attempts=$2,root_max_model_turns=$3,root_max_depth=$4 WHERE id=$1")
                    .bind(f.id.0)
                    .bind(if limit==Some(Dimension::ModelAttempts) {1} else {2})
                    .bind(if limit==Some(Dimension::ModelTurns) {1} else {2})
                    .bind(i32::from(limit.is_some())).execute(&f.pool).await?;
            let run = owner(&f).await?;
            if limit == Some(Dimension::ApplicationBudget) {
                query("WITH updated AS (UPDATE application SET monthly_budget_usd=1 WHERE id=$1 RETURNING id)
                    INSERT INTO operator_reported_usage(application_id,idempotency_key,request_digest,service,quantity,unit,cost_usd,occurred_at)
                    SELECT id,'usage',sha256('usage'::bytea),'search',1,'call',1,now() FROM updated")
                    .bind(f.id.0)
                    .execute(&f.pool)
                    .await?;
            }
            match (limit, submit(&f, run, change(0, "one")).await?) {
                (Some(d), Outcome::AllocationExceeded(reason)) => assert_eq!(reason, d),
                (None, Outcome::DepthExceeded) => (),
                result => return Err(format!("unexpected limit: {result:?}").into()),
            }
            assert!(
                plans::by_owner(&f.pool, f.scope("tenant"), run.run_id, None)
                    .await?
                    .is_none()
            );
            assert_eq!(calls(&f, run).await?, 0);
            finish_owner(&f, run).await?;
            close_root(&f, run).await?;
            Ok(())
        })
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn expansion_past_bigint_max_cannot_wrap_into_a_smaller_reservation() -> TestResult {
    guarded(async move |f| {
        let run = owner(&f).await?;
        // The public ceiling is narrower than the ledger. Seed the last unit
        // of a bigint counter before the first reservation.
        let mut tx = f.pool.begin().await?;
        query("DELETE FROM execution_counter WHERE (application_id,root_id,node_id,dimension)=($1,$2,$2,'descendants')")
            .bind(f.id.0).bind(run.run_id.0).execute(&mut *tx).await?;
        query(
            "INSERT INTO execution_counter(application_id,root_id,node_id,dimension,ceiling,consumed)
               VALUES ($1,$2,$2,'descendants',$3,$4)",
        )
        .bind(f.id.0)
        .bind(run.run_id.0)
        .bind(i64::MAX)
        .bind(i64::MAX - 1)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        let first = accept(&f, run, change(0, "one")).await?;
        assert!(matches!(
            submit(&f, run, pair(1)).await?,
            Outcome::AllocationExceeded(Dimension::Descendants)
        ));
        assert_eq!(read(&f, run, None).await?.receipt, first);
        assert_eq!(
            snapshot(&f, run)
                .await?
                .view
                .resources
                .work
                .remaining_descendants,
            Some(0)
        );
        cleanup(&f, run).await
    })
    .await
}

#[tokio::test]
async fn only_accepted_replacements_spend_the_six_amendments() -> TestResult {
    guarded(async move |f| {
        let run = owner(&f).await?;
        accept(&f, run, change(0, "first")).await?;
        assert_eq!(
            snapshot(&f, run)
                .await?
                .capacity
                .unwrap()
                .amendments_remaining,
            Some(6)
        );
        let key = Uuid::now_v7();
        let retry = || Change {
            operation_key: key,
            ..change(1, "second")
        };
        let second = accept(&f, run, retry()).await?;
        for base in 2..=6 {
            assert!(matches!(
                submit(&f, run, change(1, "stale")).await?,
                Outcome::RevisionConflict { .. }
            ));
            accept(&f, run, change(base, "replace")).await?;
        }
        assert!(matches!(
            submit(&f, run, change(7, "extra")).await?,
            Outcome::AllocationExceeded(Dimension::Amendments)
        ));
        assert!(matches!(submit(&f,run,retry()).await?,Outcome::Replayed(saved) if saved==second));
        assert_eq!(
            snapshot(&f, run)
                .await?
                .capacity
                .unwrap()
                .amendments_remaining,
            Some(0)
        );
        assert_eq!(calls(&f, run).await?, 2);
        cleanup(&f, run).await
    })
    .await
}

#[tokio::test]
async fn terminal_owner_releases_unstarted_stages_without_erasing_history() -> TestResult {
    for outcome in [
        Finished::Succeeded(RunResult::Text {
            text: "done".into(),
            citations: vec![],
        }),
        Finished::Cancelled,
        Finished::Failed(RunFailure {
            code: FailureCode::Internal,
            message: "failed".into(),
            reason: None,
        }),
    ] {
        guarded(async move |f| {
            let run = owner(&f).await?;
            let first = accept(&f, run, pair(0)).await?;
            assert_eq!(calls(&f, run).await?, 3);
            assert_eq!(
                execution::finish_run(&f.pool, run, outcome).await?,
                FinishState::Finished
            );
            assert_eq!(calls(&f, run).await?, 0);
            let closed = read(&f, run, None).await?;
            assert!(closed.closed);
            assert_eq!(closed.abandoned_stages, ["research"]);
            assert_eq!(closed.receipt, first);
            close_root(&f, run).await?;
            Ok(())
        })
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn only_the_matching_stage_can_spend_the_owners_last_child() -> TestResult {
    guarded(async move |f| {
        let (run, target) = tree(&f, 10, 2, 20).await?;
        let mut input = change(0, "one");
        input.remaining.stages[0].tasks = (0..8)
            .map(|i| Task {
                id: format!("read_{i}"),
                agent: "reader".into(),
                task: "one".into(),
            })
            .collect();
        let first = accept(&f, run, input).await?;
        let tasks = [task("reader", &target, "one"); 8];
        assert_eq!(
            split(&f.pool, run, "research", &tasks[..1]).await?,
            Admission::AllocationExceeded(Dimension::Children)
        );
        for (revision, stage) in [(2, "research"), (first.revision, "other")] {
            assert_eq!(start(&f, run, revision, stage).await?, Admission::Conflict);
        }
        // A caller cannot provide substitute text to start. A direct split
        // carrying it must still compete with the entire reserved stage.
        let mut changed = tasks;
        changed[7].input = "another task";
        // Both balances are short. Counter checks visit descendants first.
        assert_eq!(
            split(&f.pool, run, "research", &changed).await?,
            Admission::AllocationExceeded(Dimension::Descendants)
        );
        let held = snapshot(&f, run).await?;
        assert_eq!(held.view.resources.work.remaining_children, Some(0));
        assert_eq!(held.view.resources.work.remaining_descendants, Some(2));
        for reader in [
            ledger::Reader::Actor(f.scope("tenant")),
            ledger::Reader::Operator(f.id),
        ] {
            let work = ledger::resource_snapshot(&f.pool, reader, run.run_id.0, None)
                .await?
                .ok_or("missing resource view")?
                .resources
                .work;
            assert_eq!(work.remaining_children, Some(0));
            assert_eq!(work.remaining_descendants, Some(2));
            assert_eq!(work.used_model_attempts, Some(0));
            assert_eq!(work.used_model_turns, Some(0));
            assert_eq!(
                work.remaining_model_attempts,
                held.view.resources.work.remaining_model_attempts
            );
            assert_eq!(
                work.remaining_model_turns,
                held.view.resources.work.remaining_model_turns
            );
        }
        assert!(
            fenced_resource_snapshot(
                &f.pool,
                RunFence {
                    fence: run.fence + 1,
                    ..run
                }
            )
            .await?
            .is_none()
        );
        cleanup(&f, run).await
    })
    .await
}
