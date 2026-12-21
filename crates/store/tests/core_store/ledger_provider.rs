use super::*;
use Dimension::ModelTurns;
use patina_contracts::admin::ModelCallUsage;
use patina_store::{
    costs::{CallCreditEstimate, Completion, Purpose, WebSearchUsage},
    execution::RunFence,
    ledger::{Transition, provider::*, transition},
};

async fn running(service: bool, priced: bool) -> TestResult<(Fixture, RunFence)> {
    let f = Fixture::new(4, None).await?;
    configure(&f).await?;
    if !service {
        publish(&f, 1, 100, false).await?;
    }
    if priced {
        query("UPDATE application SET service_input_token_rate=2,service_output_token_rate=3 WHERE id=$1")
            .bind(f.id.0).execute(&f.pool).await?;
    }
    let session = f.session("tenant").await?;
    let mut input = submission(session);
    input.profile.amounts.insert(ModelTurns, 2);
    let Outcome::Applied(run_id) = admit(&f, &input).await? else {
        return Err("root refused".into());
    };
    query("INSERT INTO run(application_id,id,session_id,idempotency_key,request_digest,input,max_output_tokens,
        execution_policy_version,execution_node_id,deadline_ms,status,fence,lease_owner,lease_expires_at)
        VALUES ($1,$2,$3,'ledger',sha256('request'::bytea),'{}',128,'root-ledger-v1',$2,60000,
                'running',1,'fixture',clock_timestamp()+interval '5 minutes')")
        .bind(f.id.0).bind(run_id.0).bind(session.0).execute(&f.pool).await?;
    let run = RunFence {
        application_id: f.id,
        run_id,
        fence: 1,
    };
    attempt(&f, run).await?;
    Ok((f, run))
}

async fn change_slot(f: &Fixture, run: RunFence, event: Transition) -> TestResult {
    let mut tx = f.pool.begin().await?;
    assert_eq!(
        transition(
            &mut tx,
            f.scope("tenant"),
            run.run_id.0,
            run.run_id.0,
            event
        )
        .await?,
        Outcome::Applied(())
    );
    tx.commit().await?;
    Ok(())
}

async fn finish_slot(f: &Fixture, run: RunFence) -> TestResult {
    change_slot(
        f,
        run,
        Transition::Complete {
            fence: i64::from(run.fence),
        },
    )
    .await
}

async fn attempt(f: &Fixture, run: RunFence) -> TestResult {
    if run.fence > 1 {
        change_slot(
            f,
            run,
            Transition::Release {
                fence: i64::from(run.fence - 1),
            },
        )
        .await?;
    }
    change_slot(
        f,
        run,
        Transition::Claim {
            fence: i64::from(run.fence),
            until: chrono::Utc::now() + chrono::TimeDelta::minutes(5),
            prepared: None,
        },
    )
    .await?;
    query(
        "INSERT INTO attempt(run_id,fence,worker_id) SELECT id,fence,lease_owner FROM run
        WHERE (application_id,id,fence)=($1,$2,$3)",
    )
    .bind(f.id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .execute(&f.pool)
    .await?;
    Ok(())
}

fn request(run: RunFence) -> Request<'static> {
    Request {
        generation: Purpose::Main.generation(run, 1, ""),
        delegation: None,
        model: "fixture",
        subscription: false,
        estimate: CallCreditEstimate {
            input_tokens: 10,
            output_tokens: 5,
            search_microusd: 0,
        },
        checkpoint: b"recorded request",
        context_remaining: Some(2000),
    }
}

async fn pending(f: &Fixture, run: RunFence, request: Request<'_>) -> TestResult<Decision> {
    let Outcome::Applied(Checkpoint::Pending(d)) = checkpoint(&f.pool, run, request).await? else {
        return Err("checkpoint refused".into());
    };
    Ok(*d)
}

async fn start(f: &Fixture, run: RunFence, request: Request<'_>) -> TestResult<Receipt> {
    let d = pending(f, run, request).await?;
    let Outcome::Applied(receipt) = authorize(&f.pool, &d).await? else {
        return Err("authorization refused".into());
    };
    assert_eq!(dispatch(&f.pool, run, receipt).await?, Outcome::Applied(()));
    conserved(f, run.run_id.0).await?;
    Ok(receipt)
}

async fn complete(f: &Fixture, receipt: Receipt, tokens: i64) -> TestResult<Outcome<Settlement>> {
    let usage = ModelCallUsage {
        input_tokens: Some(tokens),
        output_tokens: Some(1),
        ..Default::default()
    };
    Ok(settle(
        &f.pool,
        receipt,
        Observation::Usage {
            usage: &usage,
            search: WebSearchUsage::default(),
            estimated_output: None,
            completion: Completion::default(),
            response: Some(b"answer"),
        },
    )
    .await?)
}

#[tokio::test]
async fn authorization_survives_reclaim_and_only_one_fence_can_dispatch() -> TestResult {
    let (f, run) = running(false, false).await?;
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
    query("UPDATE run SET fence=2 WHERE (application_id,id)=($1,$2)")
        .bind(f.id.0)
        .bind(root)
        .execute(&f.pool)
        .await?;
    let next = RunFence { fence: 2, ..run };
    attempt(&f, next).await?;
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
    assert_eq!(
        complete(&f, receipt, 20).await?,
        Outcome::Applied(Settlement {
            credit: 15,
            estimated: false
        })
    );
    assert_eq!(
        complete(&f, receipt, 1).await?,
        Outcome::Replayed(Settlement {
            credit: 15,
            estimated: false
        })
    );
    assert_eq!(liability(&f).await?, (85, 15));
    assert_eq!(query_as::<_,(i64,i64,i64)>("SELECT c.observed_overshoot::bigint,o.input_tokens,o.recovery_estimated_input_tokens
        FROM execution_charge c JOIN operator_model_call o ON (c.application_id,c.operator_call_id)=(o.application_id,o.id)
        WHERE (c.application_id,c.id)=($1,$2)").bind(f.id.0).bind(receipt.id()).fetch_one(&f.pool).await?,(6,20,10));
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
async fn abandoned_send_is_estimated_once_then_corrected_after_close() -> TestResult {
    let (f, run) = running(false, false).await?;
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
    assert_eq!(liability(&f).await?, (85, 15));
    finish_slot(&f, run).await?;
    assert_eq!(close(&f, root).await?, Outcome::Applied(()));
    assert_eq!(liability(&f).await?, (0, 15));
    assert_eq!(
        complete(&f, receipt, 2).await?,
        Outcome::Applied(Settlement {
            credit: 3,
            estimated: false
        })
    );
    assert_eq!(
        complete(&f, receipt, 30).await?,
        Outcome::Replayed(Settlement {
            credit: 3,
            estimated: false
        })
    );
    assert_eq!(liability(&f).await?, (0, 3));
    assert_eq!(balance(&f, root, root, Credit).await?, (0, 0, 3, 97));
    conserved(&f, root).await
}

#[tokio::test]
async fn released_delegate_passes_unused_pending_to_root() -> TestResult {
    let (f, run) = running(false, false).await?;
    let root = run.run_id.0;
    let mut spec = child("delegate", 30);
    spec.kind = ChildKind::Delegate;
    spec.shares.extend([(ModelAttempts, 2), (ModelTurns, 1)]);
    let node = one(&f, root, root, spec).await?;
    let mut req = request(run);
    req.delegation = Some(node);
    let receipt = start(&f, run, req).await?;
    assert_eq!(
        release(&f, root, node, Release::Completed).await?,
        Outcome::Applied(())
    );
    assert_eq!(balance(&f, root, root, Credit).await?, (85, 0, 0, 0));
    complete(&f, receipt, 3).await?;
    assert_eq!(balance(&f, root, node, Credit).await?, (0, 0, 4, 26));
    assert_eq!(balance(&f, root, root, Credit).await?, (96, 0, 4, 0));
    conserved(&f, root).await
}

#[tokio::test]
async fn missing_pricing_and_overflow_rollback_every_debit() -> TestResult {
    for service in [true, false] {
        let (f, run) = running(service, false).await?;
        let root = run.run_id.0;
        let mut req = request(run);
        if !service {
            req.estimate.input_tokens = i64::MAX;
        }
        let d = pending(&f, run, req).await?;
        for _ in 0..2 {
            assert!(matches!(
                (service, authorize(&f.pool, &d).await?),
                (true, Outcome::Unavailable) | (false, Outcome::Overflow)
            ));
        }
        assert_eq!(
            query_as::<_, (i64, i64)>(
                "SELECT (SELECT count(*) FROM execution_charge WHERE application_id=$1),
             (SELECT count(*) FROM operator_model_call WHERE application_id=$1)"
            )
            .bind(f.id.0)
            .fetch_one(&f.pool)
            .await?,
            (0, 0)
        );
        assert_eq!(balance(&f, root, root, ModelAttempts).await?, (10, 0, 0, 0));
        conserved(&f, root).await?;
    }
    Ok(())
}

#[tokio::test]
async fn service_rates_stay_pinned_and_rejection_only_consumes_an_attempt() -> TestResult {
    let (f, run) = running(true, true).await?;
    let root = run.run_id.0;
    query("UPDATE application SET service_input_token_rate=NULL,service_output_token_rate=NULL WHERE id=$1")
        .bind(f.id.0).execute(&f.pool).await?;
    publish(&f, 1, 100, false).await?;
    let first = start(&f, run, request(run)).await?;
    assert_eq!(balance(&f, root, root, Credit).await?, (25, 0, 0, 0));
    settle(&f.pool, first, Observation::Rejected).await?;
    assert_eq!(balance(&f, root, root, Credit).await?, (60, 0, 0, 0));
    assert_eq!(balance(&f, root, root, ModelTurns).await?, (2, 0, 0, 0));
    let second = start(&f, run, request(run)).await?;
    assert_ne!(first.id(), second.id());
    complete(&f, second, 2).await?;
    assert_eq!(balance(&f, root, root, Credit).await?, (53, 0, 7, 0));
    assert_eq!(balance(&f, root, root, ModelTurns).await?, (1, 0, 1, 0));
    assert_eq!(balance(&f, root, root, ModelAttempts).await?, (8, 0, 2, 0));
    assert_eq!(liability(&f).await?, (0, 0));
    conserved(&f, root).await
}

#[tokio::test]
async fn service_search_needs_a_price_and_converts_measured_spend_once() -> TestResult {
    let (f, run) = running(true, true).await?;
    let root = run.run_id.0;
    let mut req = request(run);
    let model = Uuid::now_v7().to_string();
    req.model = &model;
    req.estimate.search_microusd = 10_000;
    let d = pending(&f, run, req).await?;
    assert!(matches!(
        authorize(&f.pool, &d).await?,
        Outcome::Unavailable
    ));
    query("INSERT INTO operator_model_price(provider,model,effective_from,uncached_input,cache_read,cache_write,output)
        VALUES ('openai',$1,now(),1,1,1,2000)").bind(&model).execute(&f.pool).await?;
    let receipt = start(&f, run, req).await?;
    assert_eq!(balance(&f, root, root, Credit).await?, (10, 0, 0, 0));
    let usage = ModelCallUsage {
        input_tokens: Some(2),
        output_tokens: Some(1),
        ..Default::default()
    };
    let result = settle(
        &f.pool,
        receipt,
        Observation::Usage {
            usage: &usage,
            search: WebSearchUsage {
                requests: Some(1),
                grounded_prompts: None,
            },
            estimated_output: None,
            completion: Completion::default(),
            response: None,
        },
    )
    .await?;
    assert_eq!(
        result,
        Outcome::Applied(Settlement {
            credit: 22,
            estimated: false
        })
    );
    assert!(
        query_scalar::<_, bool>(
            "SELECT web_search_cost_usd=0.01 AND cost_usd=0.012002
        FROM operator_model_call WHERE (application_id,execution_charge_id)=($1,$2)"
        )
        .bind(f.id.0)
        .bind(receipt.id())
        .fetch_one(&f.pool)
        .await?
    );
    assert_eq!(balance(&f, root, root, Credit).await?, (38, 0, 22, 0));
    conserved(&f, root).await
}

#[tokio::test]
async fn repeated_denial_and_revocation_preserve_attempts_and_pinned_tariff() -> TestResult {
    let (f, run) = running(false, false).await?;
    let root = run.run_id.0;
    let child = one(&f, root, root, child("sibling", 90)).await?;
    let d = pending(&f, run, request(run)).await?;
    for _ in 0..3 {
        assert!(matches!(
            authorize(&f.pool, &d).await?,
            Outcome::AllocationExceeded(Credit)
        ));
    }
    assert_eq!(balance(&f, root, root, ModelAttempts).await?, (10, 0, 0, 0));
    assert_eq!(balance(&f, root, root, ModelTurns).await?, (2, 0, 0, 0));
    release(&f, root, child, Release::Cancelled).await?;
    publish(&f, 2, 100, false).await?;
    let receipt = start(&f, run, request(run)).await?;
    assert_eq!(balance(&f, root, root, Credit).await?, (85, 0, 0, 0));
    complete(&f, receipt, 3).await?;
    assert_eq!(liability(&f).await?, (96, 4));
    let mut req = request(run);
    req.generation = Purpose::LimitSummary.generation(run, 2, "");
    let next = pending(&f, run, req).await?;
    publish(&f, 3, 100, true).await?;
    assert!(matches!(authorize(&f.pool, &next).await?, Outcome::Stopped));
    assert_eq!(balance(&f, root, root, ModelAttempts).await?, (9, 0, 1, 0));
    conserved(&f, root).await
}

#[tokio::test]
async fn exact_usage_races_abandonment_and_child_release_without_double_refund() -> TestResult {
    let (f, run) = running(false, false).await?;
    let root = run.run_id.0;
    let mut spec = child("delegate", 30);
    spec.kind = ChildKind::Delegate;
    spec.shares.extend([(ModelAttempts, 2), (ModelTurns, 1)]);
    let node = one(&f, root, root, spec).await?;
    let mut req = request(run);
    req.delegation = Some(node);
    let receipt = start(&f, run, req).await?;
    query("UPDATE run SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE (application_id,id)=($1,$2)")
        .bind(f.id.0).bind(root).execute(&f.pool).await?;
    let gate = Barrier::new(3);
    let (recover, exact, released) = tokio::join!(
        async {
            gate.wait().await;
            recover_abandoned(&f.pool, f.id, run.run_id).await
        },
        async {
            gate.wait().await;
            complete(&f, receipt, 4).await
        },
        async {
            gate.wait().await;
            release(&f, root, node, Release::Cancelled).await
        },
    );
    assert!(recover? <= 1);
    assert_eq!(
        exact?,
        Outcome::Applied(Settlement {
            credit: 5,
            estimated: false
        })
    );
    assert_eq!(released?, Outcome::Applied(()));
    assert_eq!(balance(&f, root, node, Credit).await?, (0, 0, 5, 25));
    assert_eq!(balance(&f, root, root, Credit).await?, (95, 0, 5, 0));
    assert_eq!(liability(&f).await?, (95, 5));
    conserved(&f, root).await
}

#[tokio::test]
async fn terminal_before_dispatch_voids_authorization_without_billing() -> TestResult {
    let (f, run) = running(false, false).await?;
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
    finish_slot(&f, run).await?;
    assert_eq!(close(&f, root).await?, Outcome::Applied(()));
    assert_eq!(liability(&f).await?, (0, 0));
    Ok(())
}

#[tokio::test]
async fn reloaded_receipt_is_scoped_and_correction_can_race_closure() -> TestResult {
    let (f, run) = running(false, false).await?;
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
    assert_eq!(
        estimated,
        Outcome::Applied(Settlement {
            credit: 15,
            estimated: true
        })
    );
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
    assert_eq!(closed?, Outcome::Applied(()));
    assert_eq!(
        corrected?,
        Outcome::Applied(Settlement {
            credit: 2,
            estimated: false
        })
    );
    assert_eq!(liability(&f).await?, (0, 2));
    assert_eq!(balance(&f, root, root, Credit).await?, (0, 0, 2, 98));
    conserved(&f, root).await
}

#[tokio::test]
async fn compaction_and_output_recovery_spend_turns_with_no_summary_exception() -> TestResult {
    let (f, run) = running(false, false).await?;
    let root = run.run_id.0;
    for purpose in [Purpose::Compaction, Purpose::TruncationRecovery] {
        let mut req = request(run);
        req.generation = purpose.generation(run, 1, "");
        let receipt = start(&f, run, req).await?;
        complete(&f, receipt, 1).await?;
    }
    for purpose in [Purpose::LoopSummary, Purpose::LimitSummary] {
        let mut req = request(run);
        req.generation = purpose.generation(run, 1, "");
        let d = pending(&f, run, req).await?;
        assert!(matches!(
            authorize(&f.pool, &d).await?,
            Outcome::AllocationExceeded(ModelTurns)
        ));
    }
    assert_eq!(balance(&f, root, root, ModelTurns).await?, (0, 0, 2, 0));
    assert_eq!(balance(&f, root, root, ModelAttempts).await?, (8, 0, 2, 0));
    assert_eq!(liability(&f).await?, (96, 4));
    conserved(&f, root).await
}

#[path = "ledger_fences.rs"]
mod fences;

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "One admission is followed through override rollback, dispatch, settlement and closure"
)]
async fn pins_one_hold_and_projects_each_call_after_rollback() -> TestResult {
    use patina_store::{
        admin::applications::{UpdateApplication, update_application},
        credits::find_run_accounting,
        execution::{Finished, WorkerRegistration, claim_run, finish_run},
        ledger::{Reader, resource_snapshot},
        runs::{AcceptRunOutcome, accept_run},
    };
    let f = Fixture::new(4, None).await?;
    publish(&f, 1, 100, false).await?;
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    worker.heartbeat(&f.pool, 60000).await?;
    query("UPDATE application SET execution_policy_version='root-ledger-v1',root_credit_limit=80 WHERE id=$1")
        .bind(f.id.0)
        .execute(&f.pool)
        .await?;
    let defaults = serde_json::json!({"rootDefaults":{"limits":{"executionMs":60000,"wallMs":120_000,"maxDepth":0,"maxParallel":1,"maxModelAttempts":3,"maxModelTurns":2}}});
    assert!(matches!(
        update_application(&f.pool, f.id, serde_json::from_value(defaults)?).await?,
        UpdateApplication::Updated(_)
    ));
    let session = f.session("tenant").await?;
    let input = serde_json::json!({"text":"test"});
    let mut admission = f.admission(session, "key", &[2; 32], &input);
    admission.deadline_ms = Some(30000);
    admission.options.resource_limits = Some(patina_contracts::v1::ResourceLimits {
        max_model_turns: Some(1),
        ..Default::default()
    });
    let (a, b) = tokio::try_join!(
        accept_run(&f.pool, &admission),
        accept_run(&f.pool, &admission)
    )?;
    let ((AcceptRunOutcome::Accepted(a), AcceptRunOutcome::Replayed(b))
    | (AcceptRunOutcome::Replayed(b), AcceptRunOutcome::Accepted(a))) = (a, b)
    else {
        return Err("expected one admission and one replay".into());
    };
    let id = a.run.id;
    assert_eq!(id, b.run.id);
    assert_eq!(liability(&f).await?, (80, 0));
    let second = f.session("tenant").await?;
    assert!(matches!(
        accept_run(&f.pool, &f.admission(second, "other", &[4; 32], &input)).await?,
        AcceptRunOutcome::LedgerAllowanceExhausted { .. }
    ));
    query("UPDATE application SET execution_policy_version=NULL WHERE id=$1")
        .bind(f.id.0)
        .execute(&f.pool)
        .await?;
    assert!(matches!(
        accept_run(&f.pool, &admission).await?,
        AcceptRunOutcome::Replayed(_)
    ));
    let claimed = claim_run(&f.pool, &worker, Some(f.id), 60000, 60000)
        .await?
        .ok_or("not claimed")?;
    assert!(claimed.effective_deadline.is_some());
    let run = claimed.fence;
    let receipt = start(&f, run, request(run)).await?;
    let view = resource_snapshot(&f.pool, Reader::Actor(f.scope("tenant")), id.0, None)
        .await?
        .ok_or("snapshot missing")?;
    assert_eq!(view.resources.estimated_context_remaining, Some(2000));
    let held:(i64,i64)=sqlx::query_as("SELECT pending,free FROM execution_allocation WHERE (application_id,root_id,node_id,dimension)=($1,$2,$2,'credit')").bind(f.id.0).bind(id.0).fetch_one(&f.pool).await?;
    assert_eq!(held, (15, 65));
    assert_eq!(view.effective_resource_limits.execution_ms, Some(30000));
    assert_eq!(view.resources.work.remaining_model_turns, Some(0));
    assert_eq!(
        find_run_accounting(&f.pool, f.scope("tenant"), id)
            .await?
            .ok_or("missing run accounting")?
            .held,
        15
    );
    complete(&f, receipt, 5).await?;
    assert_eq!(liability(&f).await?, (74, 6));
    assert_eq!(
        find_run_accounting(&f.pool, f.scope("tenant"), id)
            .await?
            .ok_or("missing run accounting")?
            .committed,
        6
    );
    let run = resume_credit(&f, run, &worker).await?;
    finish_run(&f.pool, run, Finished::Cancelled).await?;
    patina_store::execution::recover_expired_runs(&f.pool, Some(f.id)).await?;
    assert_eq!(liability(&f).await?, (0, 6));
    check_feed(&f, id).await?;
    assert_eq!(
        query_scalar::<_, i64>("SELECT count(*) FROM credit_entry WHERE application_id=$1")
            .bind(f.id.0)
            .fetch_one(&f.pool)
            .await?,
        0
    );
    assert!(
        query("UPDATE worker_registration SET adapters='{}' WHERE instance_id=$1")
            .bind(worker.instance_id)
            .execute(&f.pool)
            .await
            .is_err()
    );
    worker.expire(&f.pool).await?;
    Ok(())
}

async fn check_feed(f: &Fixture, id: RunId) -> TestResult {
    use patina_store::settlements::{SettlementOffset, read_settlements};
    let page = read_settlements(&f.pool, f.id, SettlementOffset::Feed(0), None, 100)
        .await?
        .ok_or("no feed")?;
    let records = page
        .rows
        .iter()
        .filter(|r| r.subject_id == id.0)
        .map(|r| serde_json::to_value(&r.record.0))
        .collect::<Result<Vec<_>, _>>()?;
    assert!(records.iter().all(|r| r.get("accounting").is_none()));
    let committed:Vec<i64>=query_scalar("SELECT (record#>>'{accounting,committed}')::bigint FROM settlement_record WHERE application_id=$1 AND subject_id=$2 AND record#>>'{accounting,committed}' IS NOT NULL ORDER BY position").bind(f.id.0).bind(id.0).fetch_all(&f.pool).await?;
    assert_eq!(committed.last(), Some(&6));
    Ok(())
}

#[tokio::test]
async fn attention_expiry_after_close_preserves_the_final_ledger() -> TestResult {
    use patina_store::execution::{FinishState, Finished, expire_parked_runs, finish_run};

    let (f, run) = running(true, true).await?;
    let id = run.run_id.0;
    assert_eq!(
        finish_run(&f.pool, run, Finished::NeedsAttention).await?,
        FinishState::Finished
    );
    assert_eq!(close(&f, id).await?, Outcome::Applied(()));
    let revision = async || {
        query_scalar::<_, i64>("SELECT revision FROM execution_root WHERE (application_id,id)=($1,$2) AND state='closed'")
            .bind(f.id.0).bind(id).fetch_one(&f.pool).await
    };
    let closed = revision().await?;
    query(
        "UPDATE run SET attention_at=now()-interval '100 years' WHERE (application_id,id)=($1,$2)",
    )
    .bind(f.id.0)
    .bind(id)
    .execute(&f.pool)
    .await?;
    assert_eq!(expire_parked_runs(&f.pool, Some(f.id), 10).await?, 1);
    assert_eq!(revision().await?, closed);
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

async fn resume_credit(
    f: &Fixture,
    run: RunFence,
    worker: &patina_store::execution::WorkerRegistration,
) -> TestResult<RunFence> {
    use patina_contracts::v1::LimitReason;
    use patina_store::{
        execution::claim_run,
        limit_waits::{Resume, park, resume},
        mcp_tasks::Parked,
    };
    assert_eq!(
        park(&f.pool, run, LimitReason::Usd, None).await?,
        Parked::Parked
    );
    for (amount, expected) in [
        (21, Resume::InvalidDelta),
        (10, Resume::Accepted),
        (10, Resume::Replayed),
    ] {
        let body = patina_store::limit_waits::Amendment::LegacyUnits(amount);
        assert_eq!(
            resume(&f.pool, f.scope("tenant"), run.run_id, "grant", body).await?,
            expected
        );
    }
    assert_eq!(liability(f).await?, (84, 6));
    let claim = claim_run(&f.pool, worker, Some(f.id), 60000, 60000)
        .await?
        .ok_or("resume was not claimed")?;
    assert_eq!(claim.fence.run_id, run.run_id);
    Ok(claim.fence)
}

#[tokio::test]
async fn format_one_still_prices_maximum_output_before_dispatch() -> TestResult {
    let (f, run) = running(false, false).await?;
    let mut req = request(run);
    req.estimate.output_tokens = 101;
    let d = pending(&f, run, req).await?;
    assert!(matches!(
        authorize(&f.pool, &d).await?,
        Outcome::AllocationExceeded(Credit)
    ));
    assert_eq!(liability(&f).await?, (100, 0));
    conserved(&f, run.run_id.0).await
}
