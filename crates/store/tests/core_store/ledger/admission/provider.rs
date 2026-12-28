use super::super::{finish_slot, recover_expired_runs};
use super::*;
use patina_store::{
    ledger::{Reader, resource_snapshot},
    retention,
};

async fn work(f: &Fixture, root: Uuid) -> TestResult<patina_contracts::v1::ResourceWork> {
    Ok(
        resource_snapshot(&f.pool, Reader::Actor(f.scope("tenant")), root, None)
            .await?
            .ok_or("missing root")?
            .resources
            .work,
    )
}

#[tokio::test]
async fn authorization_survives_reclaim_and_only_one_fence_can_dispatch() -> TestResult {
    let (f, run) = running().await?;
    let root = run.run_id.0;
    let d = pending(&f, run, request(run)).await?;
    let gate = Barrier::new(2);
    let race = || async {
        gate.wait().await;
        authorize(&f.pool, &d).await
    };
    let (a, b) = tokio::join!(race(), race());
    let ((Outcome::Applied(receipt), Outcome::Replayed(replay))
    | (Outcome::Replayed(replay), Outcome::Applied(receipt))) = (a?, b?)
    else {
        return Err("duplicate authorization".into());
    };
    assert_eq!(receipt.id(), replay.id());
    assert_eq!(close(&f, root).await?, Outcome::Busy);
    assert_eq!(
        settle(&f.pool, receipt, Observation::Rejected).await?,
        Outcome::Busy
    );
    assert!(matches!(
        patina_store::run_steps::append(
            &f.pool,
            run,
            patina_store::run_steps::StepKind::ModelRequest,
            &serde_json::json!({})
        )
        .await?,
        patina_store::run_steps::AppendStep::Committed
    ));
    patina_store::execution::release_for_recovery(&f.pool, run).await?;
    recover_expired_runs(&f.pool, Some(f.id)).await?;
    let next = crate::run_messages::claim(&f).await?;
    assert_eq!(next.run_id, run.run_id);
    assert_eq!(next.fence, run.fence + 2);
    assert_eq!(recover_abandoned(&f.pool, f.id, run.run_id).await?, 0);
    assert_eq!(dispatch(&f.pool, run, receipt).await?, Outcome::FenceLost);
    let d = pending(&f, next, request(next)).await?;
    let Outcome::Replayed(reused) = authorize(&f.pool, &d).await? else {
        return Err("lost receipt".into());
    };
    assert_eq!(reused.id(), receipt.id());
    let send = || async {
        gate.wait().await;
        dispatch(&f.pool, next, reused).await
    };
    let (a, b) = tokio::join!(send(), send());
    assert!(matches!(
        (a?, b?),
        (Outcome::Applied(()), Outcome::Replayed(()))
            | (Outcome::Replayed(()), Outcome::Applied(()))
    ));
    assert_eq!(close(&f, root).await?, Outcome::Busy);
    assert_eq!(balance(&f, root, root, ModelAttempts).await?, (9, 0, 1, 0));
    assert_eq!(balance(&f, root, root, ModelTurns).await?, (1, 0, 0, 0));
    let pending = work(&f, root).await?;
    assert_eq!(pending.used_model_attempts, Some(1));
    assert_eq!(pending.used_model_turns, Some(1));
    assert_eq!(pending.remaining_model_turns, Some(1));
    assert_eq!(
        complete(&f, receipt, 20).await?,
        Outcome::Applied(Settlement { estimated: false })
    );
    assert_eq!(
        complete(&f, receipt, 1).await?,
        Outcome::Replayed(Settlement { estimated: false })
    );
    assert_eq!(query_as::<_,(i64,i64,i64)>("SELECT c.observed_overshoot::bigint,o.input_tokens,o.recovery_estimated_input_tokens
        FROM execution_charge c JOIN operator_model_call o ON (c.application_id,c.operator_call_id)=(o.application_id,o.id)
        WHERE (c.application_id,c.id)=($1,$2)").bind(f.id.0).bind(receipt.id()).fetch_one(&f.pool).await?,(0,20,10));
    assert!(
        matches!(checkpoint(&f.pool,next,request(next)).await?,Outcome::Replayed(Checkpoint::Completed(b)) if b==b"answer")
    );
    let mut changed = request(next);
    changed.checkpoint = b"different";
    assert!(matches!(
        checkpoint(&f.pool, next, changed).await?,
        Outcome::Conflict
    ));
    conserved(&f, root).await
}

#[tokio::test]
async fn abandoned_send_is_estimated_once_and_blocks_close_until_corrected() -> TestResult {
    let (f, run) = running().await?;
    let root = run.run_id.0;
    let receipt = start(&f, run, request(run)).await?;
    assert_eq!(recover_abandoned(&f.pool, f.id, run.run_id).await?, 0);
    query("UPDATE run SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE (application_id,id)=($1,$2)")
        .bind(f.id.0).bind(root).execute(&f.pool).await?;
    let gate = Barrier::new(2);
    let recover = || async {
        gate.wait().await;
        recover_abandoned(&f.pool, f.id, run.run_id).await
    };
    let (a, b) = tokio::join!(recover(), recover());
    assert_eq!(a? + b?, 1);
    finish_slot(&f, run).await?;
    assert_eq!(close(&f, root).await?, Outcome::Busy);
    assert_eq!(
        complete(&f, receipt, 2).await?,
        Outcome::Applied(Settlement { estimated: false })
    );
    assert_eq!(close(&f, root).await?, Outcome::Applied(()));
    assert_eq!(
        complete(&f, receipt, 30).await?,
        Outcome::Replayed(Settlement { estimated: false })
    );
    conserved(&f, root).await
}

#[tokio::test]
async fn rejection_only_consumes_an_attempt() -> TestResult {
    use patina_store::execution::{FinishState, Finished, finish_run};

    let (f, run) = running().await?;
    let root = run.run_id.0;
    let first = start(&f, run, request(run)).await?;
    settle(&f.pool, first, Observation::Rejected).await?;
    assert_eq!(balance(&f, root, root, ModelTurns).await?, (2, 0, 0, 0));
    let second = start(&f, run, request(run)).await?;
    assert_ne!(first.id(), second.id());
    complete(&f, second, 2).await?;
    assert_eq!(balance(&f, root, root, ModelTurns).await?, (1, 0, 1, 0));
    assert_eq!(balance(&f, root, root, ModelAttempts).await?, (8, 0, 2, 0));
    let open = work(&f, root).await?;
    assert_eq!(open.used_model_attempts, Some(2));
    assert_eq!(open.used_model_turns, Some(1));
    assert_eq!(open.remaining_model_attempts, Some(8));
    assert_eq!(open.remaining_model_turns, Some(1));
    conserved(&f, root).await?;

    assert_eq!(
        finish_run(&f.pool, run, Finished::Cancelled).await?,
        FinishState::Finished
    );
    assert_eq!(close(&f, root).await?, Outcome::Applied(()));
    query("UPDATE run SET finished_at=now()-interval '60 days' WHERE (application_id,id)=($1,$2)")
        .bind(f.id.0)
        .bind(root)
        .execute(&f.pool)
        .await?;
    assert_eq!(
        retention::purge_expired_run_events(&f.pool, Some(f.id), 1).await?,
        1
    );
    let closed = work(&f, root).await?;
    assert_eq!(closed.used_model_attempts, Some(2));
    assert_eq!(closed.used_model_turns, Some(1));
    assert_eq!(closed.remaining_model_attempts, Some(0));
    assert_eq!(closed.remaining_model_turns, Some(0));
    assert_eq!(
        retention::delete_expired_runs(&f.pool, Some(f.id), 1).await?,
        1
    );
    assert!(
        resource_snapshot(&f.pool, Reader::Actor(f.scope("tenant")), root, None)
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn terminal_before_dispatch_voids_authorization_without_billing() -> TestResult {
    let (f, run) = running().await?;
    let root = run.run_id.0;
    let d = pending(&f, run, request(run)).await?;
    let Outcome::Applied(receipt) = authorize(&f.pool, &d).await? else {
        return Err("authorization refused".into());
    };
    query("UPDATE run SET status='cancelled',lease_owner=NULL,lease_expires_at=NULL,finished_at=clock_timestamp()
        WHERE (application_id,id)=($1,$2)").bind(f.id.0).bind(root).execute(&f.pool).await?;
    assert_eq!(recover_abandoned(&f.pool, f.id, run.run_id).await?, 1);
    assert_eq!(recover_abandoned(&f.pool, f.id, run.run_id).await?, 0);
    assert!(!matches!(
        dispatch(&f.pool, run, receipt).await?,
        Outcome::Applied(())
    ));
    assert_eq!(balance(&f, root, root, ModelAttempts).await?, (10, 0, 0, 0));
    assert_eq!(balance(&f, root, root, ModelTurns).await?, (2, 0, 0, 0));
    let refunded = work(&f, root).await?;
    assert_eq!(refunded.used_model_attempts, Some(0));
    assert_eq!(refunded.used_model_turns, Some(0));
    finish_slot(&f, run).await?;
    assert_eq!(close(&f, root).await?, Outcome::Applied(()));
    Ok(())
}

#[tokio::test]
async fn reloaded_receipt_is_scoped_and_correction_can_race_closure() -> TestResult {
    let (f, run) = running().await?;
    let root = run.run_id.0;
    let original = start(&f, run, request(run)).await?;
    let other = Fixture::new(1, None).await?;
    for scope in [
        other.scope("tenant"),
        f.scope("other"),
        ActorScope {
            actor_id: "other",
            ..f.scope("tenant")
        },
    ] {
        assert!(matches!(
            find_receipt(&f.pool, scope, root, original.id()).await?,
            Outcome::NotFound
        ));
    }
    let estimated = settle(
        &f.pool,
        original,
        Observation::Usage {
            usage: &ModelCallUsage::default(),
            search: WebSearchUsage::default(),
            estimated_output: None,
            completion: Completion::default(),
            response: None,
        },
    )
    .await?;
    assert_eq!(estimated, Outcome::Applied(Settlement { estimated: true }));
    let Outcome::Replayed(receipt) =
        find_receipt(&f.pool, f.scope("tenant"), root, original.id()).await?
    else {
        return Err("missing receipt".into());
    };
    let gate = Barrier::new(2);
    finish_slot(&f, run).await?;
    let (closed, corrected) = tokio::join!(
        async {
            gate.wait().await;
            close(&f, root).await
        },
        async {
            gate.wait().await;
            complete(&f, receipt, 1).await
        },
    );
    assert_eq!(
        corrected?,
        Outcome::Applied(Settlement { estimated: false })
    );
    // An estimated charge holds the root open, so closure succeeds only after the correction.
    match closed? {
        Outcome::Applied(()) => {}
        Outcome::Busy => assert_eq!(close(&f, root).await?, Outcome::Applied(())),
        other => return Err(format!("unexpected closure: {other:?}").into()),
    }
    conserved(&f, root).await
}

#[tokio::test]
async fn compaction_and_output_recovery_spend_turns() -> TestResult {
    let (f, run) = running().await?;
    let root = run.run_id.0;
    for purpose in [Purpose::Compaction, Purpose::TruncationRecovery] {
        let mut req = request(run);
        req.generation = purpose.generation(run, 1, "");
        let receipt = start(&f, run, req).await?;
        complete(&f, receipt, 1).await?;
    }
    {
        let mut req = request(run);
        req.generation = Purpose::Main.generation(run, 2, "");
        let d = pending(&f, run, req).await?;
        assert!(matches!(
            authorize(&f.pool, &d).await?,
            Outcome::AllocationExceeded(ModelTurns)
        ));
    }
    assert_eq!(balance(&f, root, root, ModelTurns).await?, (0, 0, 2, 0));
    assert_eq!(balance(&f, root, root, ModelAttempts).await?, (8, 0, 2, 0));
    let used = work(&f, root).await?;
    assert_eq!(used.used_model_attempts, Some(2));
    assert_eq!(used.used_model_turns, Some(2));
    conserved(&f, root).await
}

#[tokio::test]
async fn attention_blocks_closure_until_expiry() -> TestResult {
    use patina_store::execution::{FinishState, Finished, expire_parked_runs, finish_run};

    let (f, run) = running().await?;
    let id = run.run_id.0;
    assert_eq!(
        finish_run(&f.pool, run, Finished::NeedsAttention).await?,
        FinishState::Finished
    );
    assert_eq!(close(&f, id).await?, Outcome::Busy);
    query(
        "UPDATE run SET attention_at=now()-interval '100 years' WHERE (application_id,id)=($1,$2)",
    )
    .bind(f.id.0)
    .bind(id)
    .execute(&f.pool)
    .await?;
    assert_eq!(expire_parked_runs(&f.pool, Some(f.id), 10).await?, 1);
    assert_eq!(close(&f, id).await?, Outcome::Applied(()));
    assert_eq!(
        query_scalar::<_, String>(
            "SELECT failure_code FROM run WHERE (application_id,id)=($1,$2) AND status='failed'"
        )
        .bind(f.id.0)
        .bind(id)
        .fetch_one(&f.pool)
        .await?,
        "attention_expired"
    );
    Ok(())
}
