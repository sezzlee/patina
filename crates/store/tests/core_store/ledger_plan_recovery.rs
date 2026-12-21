use super::super::{
    advance,
    splits::{self, waits},
    teams::{authorize_agent, settle},
};
use super::*;
use ledger::{Outcome as Admission, provider, splits::JoinMode};
use patina_contracts::{RunStatus, v1::RunResult};
use patina_store::{mcp_tasks::take_resume, runs::request_run_cancel};
use sqlx::query_as;

fn answer() -> Finished {
    Finished::Succeeded(RunResult::Text {
        text: "done".into(),
        citations: vec![],
    })
}

async fn drain(f: &Fixture, root: RunFence) -> TestResult {
    ledger::drain(&f.pool, f.scope("tenant"), root.run_id.0).await?;
    Ok(())
}

#[tokio::test]
async fn cancelling_child_owner_before_admission_closes_only_its_plan() -> TestResult {
    guarded(async move |f| {
        let (parent, target) = reservations::tree(&f, 4, 3, 10).await?;
        accept(&f, parent, change(0, "parent")).await?;
        splits::start(&f, parent, &[splits::task("reader", &target, "child")]).await?;
        let child = claim_parent(&f).await?;
        accept(&f, child, change(0, "never")).await?;
        let mut tx = f.pool.begin().await?;
        for outcome in [Admission::Applied(()), Admission::Replayed(())] {
            assert_eq!(
                ledger::cancel(&mut tx, f.scope("tenant"), parent.run_id.0, child.run_id.0).await?,
                outcome
            );
        }
        tx.commit().await?;
        assert_eq!(reservations::calls(&f, parent).await?, 2);
        assert_eq!(read(&f, child, None).await?.abandoned_stages, ["research"]);
        let events =
            patina_store::events::list_run_events(&f.pool, f.id, parent.run_id, 0, 100).await?;
        assert_eq!(
            events
                .iter()
                .filter(|e| e.r#type == "plan.cancelled"
                    && e.payload["ownerNodeId"] == json!(child.run_id))
                .count(),
            1
        );
        assert!(!read(&f, parent, None).await?.closed);
        let before = splits::state(&f).await?;
        assert_eq!(start(&f, child, 1, "research").await?, Admission::FenceLost);
        assert!(matches!(
            submit(&f, child, change(1, "late")).await?,
            Outcome::FenceLost
        ));
        assert_eq!(splits::state(&f).await?, before);
        drain(&f, parent).await?;
        finish_owner(&f, child).await?;
        drain(&f, parent).await?;
        cleanup(&f, parent).await
    })
    .await
}

async fn cancel_stage(f: &Fixture, owner: RunFence) -> TestResult<Admission<()>> {
    let mut tx = f.pool.begin().await?;
    let result = plans::cancel_stage(&mut tx, f.scope("tenant"), owner, "research").await?;
    tx.commit().await?;
    Ok(result)
}

#[tokio::test]
async fn stage_cancel_drains_running_and_queued_attempts_without_thawing_them() -> TestResult {
    guarded(async move |f| {
        let (run, _) = reservations::tree(&f, 3, 2, 8).await?;
        let mut input = reservations::pair(0);
        input
            .remaining
            .stages
            .extend(stages::next(0, "later").remaining.stages);
        accept(&f, run, input).await?;
        assert_eq!(cancel_stage(&f, run).await?, Admission::NotFound);
        let group = admitted(&f, run, 1, "research").await?;
        let active = claim_parent(&f).await?;
        let stale = RunFence {
            fence: run.fence + 1,
            ..run
        };
        assert_eq!(cancel_stage(&f, stale).await?, Admission::FenceLost);
        assert_eq!(cancel_stage(&f, run).await?, Admission::Applied(()));
        assert_eq!(cancel_stage(&f, run).await?, Admission::Replayed(()));
        assert_eq!(start(&f, run, 1, "later").await?, Admission::Busy);
        drain(&f, run).await?;
        assert!(execution::run_has_cancel_request(&f.pool, active).await?);
        finish_owner(&f, active).await?;
        let view = stages::view(&f, run).await?;
        assert_eq!(view.attempts.len(), 2);
        assert!(
            view.attempts
                .iter()
                .all(|a| a.status == RunStatus::Cancelled)
        );
        let mut rewrite = change(1, "reuse");
        rewrite.started_stages = 1;
        assert!(matches!(
            submit(&f, run, rewrite).await?,
            Outcome::Invalid(PlanError::FrozenId(_))
        ));
        assert_eq!(
            start(&f, run, 1, "research").await?,
            Admission::Replayed(group)
        );
        admitted(&f, run, 1, "later").await?;
        finish_owner(&f, claim_parent(&f).await?).await?;
        drain(&f, run).await?;
        cleanup(&f, run).await
    })
    .await
}

#[tokio::test]
async fn cancelled_group_wait_cannot_wake_and_late_usage_settles_once() -> TestResult {
    guarded(async move |f| {
        let run = owner(&f).await?;
        accept(&f, run, change(0, "work")).await?;
        let group = admitted(&f, run, 1, "research").await?;
        let call = waits::park(&f, run, &group, JoinMode::All).await?;
        let child = claim_parent(&f).await?;
        let sent = authorize_agent(&f, child, 1).await?;
        assert_eq!(
            provider::dispatch(&f.pool, child, sent).await?,
            Admission::Applied(())
        );
        request_run_cancel(&f.pool, f.scope("tenant"), run.run_id)
            .await?
            .ok_or("missing owner")?;
        assert!(read(&f, run, None).await?.closed);
        assert_eq!(reservations::calls(&f, run).await?, 0);
        drain(&f, run).await?;
        assert!(execution::run_has_cancel_request(&f.pool, child).await?);
        assert_eq!(
            execution::finish_run(&f.pool, child, answer()).await?,
            FinishState::FenceLost
        );
        finish_owner(&f, child).await?;
        let mut tx = f.pool.begin().await?;
        assert_eq!(
            ledger::close_root(&mut tx, f.scope("tenant"), run.run_id.0).await?,
            Admission::Busy
        );
        tx.rollback().await?;
        assert!(matches!(
            settle(&f.pool, sent).await?,
            Admission::Applied(_)
        ));
        assert!(matches!(
            settle(&f.pool, sent).await?,
            Admission::Replayed(_)
        ));
        drain(&f, run).await?;
        advance(&f).await?;
        assert!(take_resume(&f.pool, run).await?.is_none());
        let end: (String, i64, bool) = query_as(
                "SELECT e.state,a.consumed,c.state='abandoned' AND c.sealed_outcome IS NULL AND x.collected_by IS NULL
                   AND r.status='cancelled' AND NOT EXISTS(SELECT FROM outbox WHERE run_id=r.id AND topic='run.dispatch')
                 FROM execution_root e JOIN execution_allocation a
                   ON (a.application_id,a.root_id,a.node_id)=(e.application_id,e.id,e.id)
                 JOIN run r ON (r.application_id,r.id)=(e.application_id,e.id)
                 JOIN workflow_call c ON (c.application_id,c.parent_run_id)=(r.application_id,r.id)
                 JOIN execution_split_child x ON (x.application_id,x.root_id,x.group_id)=(e.application_id,e.id,c.split_group_id)
                 WHERE (e.application_id,e.id,c.tool_call_id,a.dimension)=($1,$2,$3,'credit')",
            ).bind(f.id.0).bind(run.run_id.0).bind(call).fetch_one(&f.pool).await?;
        assert_eq!(end, ("closed".into(), 14, true));
        Ok(())
    }).await
}

#[tokio::test]
async fn lost_attempt_fence_recovers_the_same_task_and_join_generation() -> TestResult {
    guarded(async move |f| {
        let run = owner(&f).await?;
        accept(&f, run, change(0, "work")).await?;
        let group = admitted(&f, run, 1, "research").await?;
        let before = stages::view(&f, run).await?;
        let call = waits::park(&f, run, &group, JoinMode::All).await?;
        let child = claim_parent(&f).await?;
        execution::release_for_recovery(&f.pool, child).await?;
        assert_eq!(
            execution::recover_expired_runs(&f.pool, Some(f.id)).await?,
            1
        );
        let recovered = claim_parent(&f).await?;
        assert_eq!(recovered.run_id, child.run_id);
        assert!(recovered.fence > child.fence);
        assert_eq!(
            execution::finish_run(&f.pool, child, answer()).await?,
            FinishState::FenceLost
        );
        waits::succeed(&f, recovered, "recovered").await?;
        let (owner, result) = waits::resume(&f, run, call).await?;
        assert_eq!(result["results"][0]["text"], "recovered");
        let after = stages::view(&f, owner).await?;
        assert_eq!(after.attempts.len(), 1);
        assert_eq!(
            after.attempts[0].logical_work_id,
            before.attempts[0].logical_work_id
        );
        assert_eq!(after.attempts[0].collected_by, Some(call));
        assert_eq!(
            start(&f, owner, 1, "research").await?,
            Admission::Replayed(group)
        );
        drain(&f, owner).await?;
        cleanup(&f, owner).await
    })
    .await
}

pub(super) async fn record_write(f: &Fixture, run: RunFence, state: &str) -> TestResult<Uuid> {
    Ok(query_scalar(
        "INSERT INTO gateway_operation(application_id,run_id,fence,invocation_key,effect,state,
             server_id,connection_id,tool_call_id,tool_name,arguments_sha256,consent_digest)
         VALUES($1,$2,$3,uuidv7(),'write',$4,uuidv7(),uuidv7(),uuidv7(),'save',$5,$5) RETURNING id",
    )
    .bind(f.id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(state)
    .bind([0_u8; 32].as_slice())
    .fetch_one(&f.pool)
    .await?)
}

async fn expire_attention(f: &Fixture, run: RunFence, count: u64) -> TestResult {
    let mut tx = f.pool.begin().await?;
    assert_eq!(
        ledger::close_root(&mut tx, f.scope("tenant"), run.run_id.0).await?,
        Admission::Busy
    );
    tx.rollback().await?;
    let changed = query("UPDATE run SET attention_at=now()-interval '100 years'
         WHERE (application_id,execution_root_id)=($1,$2) AND status='needs_attention' AND result IS NULL")
        .bind(f.id.0).bind(run.run_id.0).execute(&f.pool).await?;
    assert_eq!(changed.rows_affected(), count);
    assert_eq!(
        execution::expire_parked_runs(&f.pool, Some(f.id), 10).await?,
        count
    );
    drain(f, run).await?;
    close_root(f, run).await
}

#[tokio::test]
async fn uncertain_grandchild_racing_amendment_retains_both_logical_sources() -> TestResult {
    guarded(async move |f| {
        let (run, _) = reservations::tree(&f, 6, 4, 12).await?;
        let first = accept(&f, run, change(0, "parent")).await?;
        admitted(&f, run, 1, "research").await?;
        let child = claim_parent(&f).await?;
        let second = accept(&f, child, change(0, "child")).await?;
        admitted(&f, child, 1, "research").await?;
        let leaf = claim_parent(&f).await?;
        let outer = stages::view(&f, run).await?.attempts[0].logical_work_id;
        let inner = stages::view(&f, child).await?.attempts[0].logical_work_id;
        assert_ne!(outer, inner);
        let operation = record_write(&f, leaf, "sent").await?;
        execution::release_for_recovery(&f.pool, leaf).await?;
        let (recovery, amendment) = tokio::join!(
            execution::recover_expired_runs(&f.pool, Some(f.id)),
            submit(&f, run, stages::next(1, "future"))
        );
        assert_eq!(recovery?, 1);
        let revision = match amendment? {
            Outcome::Applied(receipt) => receipt.revision,
            Outcome::FenceLost => 1,
            other => return Err(format!("unexpected amendment outcome {other:?}").into()),
        };
        let head = read(&f, run, None).await?;
        assert!(head.closed);
        assert_eq!(head.receipt.revision, revision);
        assert_eq!(reservations::calls(&f, run).await?, 0);
        assert_eq!(
            execution::finish_run(&f.pool, run, answer()).await?,
            FinishState::FenceLost
        );
        assert_eq!(
            start(&f, run, revision, "later").await?,
            Admission::FenceLost
        );
        let events =
            patina_store::events::list_run_events(&f.pool, f.id, run.run_id, 0, 100).await?;
        for (owner, plan, work) in [(run, first.plan_id, outer), (child, second.plan_id, inner)] {
            let detail = plans::reads::detail(&f.pool, f.scope("tenant"), run.run_id.0, plan)
                .await?
                .ok_or("missing uncertain plan")?;
            assert_eq!(
                detail.progress.attempts[0].uncertain_operations[0].operation_id,
                operation
            );
            assert!(events.iter().any(|e| e.r#type == "plan.needs_attention"
                && e.payload["planId"] == json!(plan)
                && e.payload["stepId"] == "read"
                && e.payload["operationId"] == json!(operation)));
            let sources =
                plans::source_operations(&f.pool, f.scope("tenant"), owner.run_id).await?;
            assert_eq!(
                sources,
                [plans::SourceOperation {
                    plan_id: plan,
                    step_id: "read".into(),
                    logical_work_id: work,
                    source_run_id: leaf.run_id.0,
                    operation_id: operation,
                    disposition: plans::WriteDisposition::Uncertain,
                }]
            );
            assert!(
                plans::source_operations(&f.pool, f.scope("another"), owner.run_id)
                    .await?
                    .is_empty()
            );
        }
        request_run_cancel(&f.pool, f.scope("tenant"), run.run_id)
            .await?
            .ok_or("missing owner")?;
        expire_attention(&f, run, 3).await?;
        assert!(
            query_scalar::<_, bool>("SELECT plan_blocks_retention($1,$2)")
                .bind(f.id.0)
                .bind(run.run_id.0)
                .fetch_one(&f.pool)
                .await?
        );
        let sources = plans::source_operations(&f.pool, f.scope("tenant"), run.run_id).await?;
        assert_eq!(sources[0].operation_id, operation);
        assert_eq!(sources[0].disposition, plans::WriteDisposition::Uncertain);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn completed_planned_write_blocks_owner_recovery_and_survives_event_expiry() -> TestResult {
    guarded(async move |f| {
        let run = owner(&f).await?;
        accept(&f, run, change(0, "work")).await?;
        admitted(&f, run, 1, "research").await?;
        let child = claim_parent(&f).await?;
        let id = record_write(&f, child, "succeeded").await?;
        waits::succeed(&f, child, "done").await?;
        query(
            "UPDATE run SET finished_at=now()-interval '100 years' WHERE (application_id,id)=($1,$2)",
        )
        .bind(f.id.0)
        .bind(child.run_id.0)
        .execute(&f.pool)
        .await?;
        assert_eq!(
            retention::purge_expired_run_events(&f.pool, Some(f.id), 10).await?,
            1
        );
        assert_eq!(
            retention::delete_expired_runs(&f.pool, Some(f.id), 10).await?,
            0
        );
        execution::release_for_recovery(&f.pool, run).await?;
        assert_eq!(
            execution::recover_expired_runs(&f.pool, Some(f.id)).await?,
            1
        );
        let evidence = plans::source_operations(&f.pool, f.scope("tenant"), run.run_id).await?;
        assert_eq!(evidence.len(), 1);
        assert_eq!(evidence[0].operation_id, id);
        assert_eq!(evidence[0].disposition, plans::WriteDisposition::Succeeded);
        expire_attention(&f, run, 1).await?;
        assert_eq!(
            retention::delete_expired_runs(&f.pool, Some(f.id), 10).await?,
            1
        );
        Ok(())
    }).await
}

#[tokio::test]
async fn drain_finalizes_a_pre_upgrade_head_before_root_closure() -> TestResult {
    guarded(async move |f| {
        let run = owner(&f).await?;
        finish_owner(&f, run).await?;
        // Reproduce a terminal node left by a writer that only released capacity.
        let definition = Plan {
            format_version: 1,
            stages: Vec::new(),
        }
        .validate(&std::collections::BTreeSet::new())?;
        let mut tx = f.pool.begin().await?;
        query(
                "WITH head AS (
                    INSERT INTO execution_plan(application_id,root_id,id,owner_node_id,owner_run_id)
                    VALUES($1,$2,uuidv7(),$2,$2) RETURNING id
                 ) INSERT INTO execution_plan_revision(application_id,root_id,plan_id,revision,base_revision,
                      format_version,definition,digest)
                   SELECT $1,$2,id,1,0,1,$3,$4 FROM head",
            )
            .bind(f.id.0)
            .bind(run.run_id.0)
            .bind(sqlx::types::Json(definition.definition()))
            .bind(definition.digest()?)
            .execute(&mut *tx)
            .await?;
        assert_eq!(
            ledger::close_root(&mut tx, f.scope("tenant"), run.run_id.0).await?,
            Admission::Busy
        );
        tx.commit().await?;
        drain(&f, run).await?;
        assert!(read(&f, run, None).await?.closed);
        let mut tx = f.pool.begin().await?;
        assert_eq!(
            ledger::close_root(&mut tx, f.scope("tenant"), run.run_id.0).await?,
            Admission::Replayed(())
        );
        tx.commit().await?;
        Ok(())
    }).await
}

#[tokio::test]
async fn batch_termination_orders_both_plan_outcomes_before_the_visible_terminal() -> TestResult {
    guarded(batch_termination).await
}

async fn batch_termination(f: Fixture) -> TestResult {
    let (owner, _) = reservations::tree(&f, 6, 4, 12).await?;
    accept(&f, owner, change(0, "parent")).await?;
    admitted(&f, owner, 1, "research").await?;
    let child = claim_parent(&f).await?;
    accept(&f, child, change(0, "child")).await?;
    let root = owner.run_id.0;
    for ids in [[child.run_id.0, root], [root, child.run_id.0]] {
        let mut tx = f.pool.begin().await?;
        // Drive the target tid lookup from the ordered input and check the
        // actual update order. Both rows also belong to the visible stream.
        for setting in [
            "SET LOCAL enable_hashjoin=off",
            "SET LOCAL enable_mergejoin=off",
            "SET LOCAL enable_material=off",
        ] {
            query(setting).execute(&mut *tx).await?;
        }
        let order = query_scalar::<_,Uuid>(
                "WITH ended AS (
                    UPDATE run r SET status='cancelled',finished_at=clock_timestamp(),
                           lease_owner=NULL,lease_expires_at=NULL,last_event_seq=r.last_event_seq+1
                    FROM unnest($3::uuid[]) wanted(id)
                    CROSS JOIN LATERAL (SELECT application_id,ctid AS tid FROM run
                        WHERE (application_id,execution_root_id,id)=($1,$2,wanted.id) OFFSET 0) target
                    WHERE (r.application_id,r.ctid)=(target.application_id,target.tid)
                    RETURNING r.application_id,r.id,r.last_event_seq
                ) INSERT INTO run_event(application_id,run_id,seq,type,payload)
                  SELECT application_id,id,last_event_seq,'run.cancelled','{}' FROM ended RETURNING run_id")
                .bind(f.id.0).bind(root).bind(ids.as_slice()).fetch_all(&mut *tx).await?;
        assert_eq!(order, ids);
        let events = query_as::<_, (String, Option<Uuid>)>(
            "SELECT e.type,(e.payload->>'ownerNodeId')::uuid
             FROM run r JOIN run_event e ON (e.application_id,e.run_id)=(r.application_id,r.id)
             WHERE (r.application_id,r.id)=($1,$2) AND e.seq BETWEEN r.last_event_seq-3 AND r.last_event_seq
             ORDER BY e.seq",
        )
                .bind(f.id.0).bind(root).fetch_all(&mut *tx).await?;
        assert_eq!(events.len(), 4);
        assert_eq!(events[3], ("run.cancelled".into(), None));
        for id in ids {
            assert!(events.contains(&("plan.cancelled".into(), Some(id))));
        }
        assert!(events.contains(&("plan.step.completed".into(), Some(root))));
        tx.rollback().await?;
    }
    finish_owner(&f, child).await?;
    drain(&f, owner).await?;
    cleanup(&f, owner).await
}
