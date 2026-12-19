use super::*;
use patina_contracts::{
    admin::ModelCallUsage,
    v1::{LimitReason, ResumeRunRequest},
};
use patina_store::{
    costs::{CallCreditEstimate, Completion, Purpose, WebSearchUsage},
    execution::RunFence,
    ledger::{self, Outcome, provider::*},
    limit_waits::{self, Resume},
    mcp_tasks::Parked,
};

async fn coordinated(parallel: i32) -> TestResult<Scenario> {
    coordinated_with_settings(parallel, json!({})).await
}

async fn coordinated_with_settings(parallel: i32, settings: Value) -> TestResult<Scenario> {
    let (fixture, _) = setup().await?;
    query("UPDATE profile_revision SET settings=settings || $2 WHERE profile_id=$1 AND revision=1")
        .bind(&fixture.profile.0)
        .bind(settings)
        .execute(&fixture.pool)
        .await?;
    let registration = worker(&fixture).await?;
    query(
        "UPDATE application SET execution_policy_version='root-ledger-v2',
        root_service_limit=100,service_input_token_rate=1,service_output_token_rate=1,
        root_execution_limit_us=120000000,root_wall_limit_us=240000000,root_max_parallel=$2,
        root_max_model_attempts=20,root_max_model_turns=20,max_active_workflow_runs=5,
        max_active_runs_per_tenant=4 WHERE id=$1",
    )
    .bind(fixture.id.0)
    .bind(parallel)
    .execute(&fixture.pool)
    .await?;
    let mut wire = submission(&fixture);
    wire["limits"]["maxParallel"] = json!(3);
    let id = accept(&fixture, &serde_json::from_value(wire)?).await?;
    registration.expire(&fixture.pool).await?;
    Ok(Scenario {
        fixture,
        id,
        now: Utc::now() + TimeDelta::seconds(1),
    })
}

async fn counts(s: &Scenario) -> TestResult<(i64, i64, i64)> {
    Ok(query_as("SELECT max(consumed) FILTER(WHERE dimension='invocations'),max(consumed) FILTER(WHERE dimension='invocation_attempts'),
      (SELECT count(*) FROM run WHERE application_id=$1 AND workflow_id=$2)
      FROM execution_counter WHERE (application_id,root_id,node_id)=($1,$2,$2)").bind(s.fixture.id.0).bind(s.id.0).fetch_one(&s.fixture.pool).await?)
}

#[test]
fn ledger_opt_in_workflow_restart_keeps_batch_and_retry_identities_with_two_slots() -> TestResult {
    crate::ledger_guards::run(workflow_restart_keeps_batch_and_retry_identities_with_two_slots())
}

async fn workflow_restart_keeps_batch_and_retry_identities_with_two_slots() -> TestResult {
    let mut s = coordinated(2).await?;
    s.tick().await?;
    assert_eq!(counts(&s).await?, (2, 2, 2));
    let first = s.claim().await?;
    let second = s.claim().await?;
    s.tick().await?;
    assert_eq!(counts(&s).await?, (2, 2, 2));
    s.finish(&first, timeout()).await?;
    s.tick().await?;
    let retry = s.claim().await?;
    assert_ne!(first.fence.run_id, retry.fence.run_id);
    assert_eq!(counts(&s).await?, (2, 3, 3));
    for run in [&retry, &second] {
        s.finish(run, answer("ok".into())).await?;
    }
    s.tick().await?;
    let last = s.claim().await?;
    s.finish(&last, answer("last".into())).await?;
    s.tick().await?;
    assert_eq!(counts(&s).await?, (3, 4, 4));
    assert!(matches!(
        s.terminal(4).await?.status,
        WorkflowStatus::Succeeded { .. }
    ));
    Ok(())
}

async fn send(s: &Scenario, run: RunFence) -> TestResult<Receipt> {
    let pool = &s.fixture.pool;
    let req = Request {
        generation: Purpose::Main.generation(run, 1, ""),
        delegation: None,
        model: "fixture",
        subscription: false,
        estimate: CallCreditEstimate {
            input_tokens: 1,
            output_tokens: 1,
            search_microusd: 0,
        },
        checkpoint: b"request",
        context_remaining: None,
    };
    let Outcome::Applied(Checkpoint::Pending(d)) = checkpoint(pool, run, req).await? else {
        return Err("checkpoint refused".into());
    };
    let Outcome::Applied(receipt) = authorize(pool, &d).await? else {
        return Err("authorization refused".into());
    };
    assert_eq!(dispatch(pool, run, receipt).await?, Outcome::Applied(()));
    Ok(receipt)
}

async fn observe(s: &Scenario, receipt: Receipt, n: i64) -> TestResult {
    let usage = ModelCallUsage {
        input_tokens: Some(n - 1),
        output_tokens: Some(1),
        ..Default::default()
    };
    assert_eq!(
        settle(
            &s.fixture.pool,
            receipt,
            Observation::Usage {
                usage: &usage,
                search: WebSearchUsage::default(),
                estimated_output: None,
                completion: Completion::default(),
                response: Some(b"answer")
            }
        )
        .await?,
        Outcome::Applied(Settlement {
            credit: n,
            estimated: false
        })
    );
    Ok(())
}

#[test]
fn ledger_opt_in_workflow_overshoot_pauses_driver_until_one_replayed_root_grant() -> TestResult {
    crate::ledger_guards::run(workflow_overshoot_pauses_driver_until_one_replayed_root_grant())
}

async fn workflow_overshoot_pauses_driver_until_one_replayed_root_grant() -> TestResult {
    let mut s = coordinated(2).await?;
    s.tick().await?;
    let a = s.claim().await?;
    let b = s.claim().await?;
    let first = send(&s, a.fence).await?;
    let second = send(&s, b.fence).await?;
    observe(&s, first, 110).await?;
    assert_eq!(
        limit_waits::park(&s.fixture.pool, a.fence, LimitReason::Credit, None).await?,
        Parked::Parked
    );
    observe(&s, second, 11).await?;
    s.finish(&b, answer("second".into())).await?;
    s.tick().await?;
    assert_eq!(counts(&s).await?, (2, 2, 2));
    assert_eq!(s.snapshot().await?.outstanding_overshoot, Some(21));
    let scope = s.fixture.scope("tenant");
    let grant = |key, n| {
        limit_waits::resume_workflow_root(
            &s.fixture.pool,
            scope,
            s.id,
            key,
            ResumeRunRequest {
                extra_credit: Some(n),
                extra_model_calls: None,
            },
        )
    };
    assert_eq!(
        grant("exact", 21).await?,
        Resume::WaitingOnCredit { replayed: false }
    );
    let mut listener =
        sqlx::postgres::PgListener::connect(&std::env::var("TEST_DATABASE_URL")?).await?;
    listener
        .listen(patina_store::notifications::WORKFLOW)
        .await?;
    assert_eq!(grant("more", 7).await?, Resume::Accepted);
    let event = tokio::time::timeout(std::time::Duration::from_secs(5), listener.recv()).await??;
    assert!(event.payload().is_empty());
    assert_eq!(grant("more", 7).await?, Resume::Replayed);
    let view = ledger::resource_snapshot(
        &s.fixture.pool,
        ledger::Reader::Actor(scope),
        s.id.0,
        None,
        None,
    )
    .await?
    .ok_or("missing workflow snapshot")?;
    assert_eq!(view.resources.credit.root_available, 7);
    let resumed = s.claim().await?;
    assert_eq!(resumed.fence.run_id, a.fence.run_id);
    s.finish(&resumed, answer("first".into())).await?;
    s.tick().await?;
    assert_eq!(counts(&s).await?, (3, 3, 3));
    Ok(())
}

#[test]
fn ledger_opt_in_workflow_cancel_stops_all_attempts_and_settles_late_usage() -> TestResult {
    crate::ledger_guards::run(workflow_cancel_stops_all_attempts_and_settles_late_usage())
}

async fn workflow_cancel_stops_all_attempts_and_settles_late_usage() -> TestResult {
    let mut s = coordinated(2).await?;
    s.tick().await?;
    let a = s.claim().await?;
    let b = s.claim().await?;
    let receipt = send(&s, a.fence).await?;
    patina_store::workflows::cancel_workflow(&s.fixture.pool, s.fixture.scope("tenant"), s.id)
        .await?
        .ok_or("missing workflow")?;
    s.tick().await?;
    let stopped:i64=query_scalar("SELECT count(*) FROM run WHERE application_id=$1 AND workflow_id=$2 AND cancel_requested_at IS NOT NULL")
        .bind(s.fixture.id.0).bind(s.id.0).fetch_one(&s.fixture.pool).await?;
    assert_eq!(stopped, 2);
    observe(&s, receipt, 17).await?;
    for run in [&a, &b] {
        s.finish(run, Finished::Cancelled).await?;
    }
    s.tick().await?;
    assert!(matches!(
        s.terminal(2).await?.status,
        WorkflowStatus::Cancelled {}
    ));
    let consumed:i64=query_scalar("SELECT consumed FROM execution_allocation WHERE application_id=$1 AND root_id=$2 AND node_id=$2 AND dimension='credit'")
        .bind(s.fixture.id.0).bind(s.id.0).fetch_one(&s.fixture.pool).await?;
    assert_eq!(consumed, 17);
    Ok(())
}

#[test]
fn ledger_opt_in_workflow_parallel_refusal_and_interrupted_batch_leave_no_attempts() -> TestResult {
    crate::ledger_guards::run(workflow_parallel_refusal_and_interrupted_batch_leave_no_attempts())
}

async fn workflow_parallel_refusal_and_interrupted_batch_leave_no_attempts() -> TestResult {
    use ledger::{Spawn, SpawnLimits, SpawnParent, Work, spawn_batch};
    let mut s = coordinated(1).await?;
    let f = &s.fixture;
    let request: sqlx::types::Json<SubmitWorkflowRequest> =
        query_scalar("SELECT request FROM workflow WHERE application_id=$1 AND id=$2")
            .bind(f.id.0)
            .bind(s.id.0)
            .fetch_one(&f.pool)
            .await?;
    let invocations = super::super::super::evaluate(&request)?;
    patina_store::workflows::record_workflow_invocations(
        &f.pool,
        f.id,
        s.id,
        &invocations,
        Utc::now(),
    )
    .await?;
    let generation =
        query_scalar("SELECT last_event_seq FROM workflow WHERE application_id=$1 AND id=$2")
            .bind(f.id.0)
            .bind(s.id.0)
            .fetch_one(&f.pool)
            .await?;
    let parent = SpawnParent::Workflow {
        id: s.id,
        generation,
    };
    let inputs = serde_json::to_value(&invocations)?;
    let restrictions = patina_runtime::authority::Restrictions::default();
    let batch: Vec<_> = invocations
        .iter()
        .enumerate()
        .map(|(i, inv)| Spawn {
            key: &inv.path,
            work: Work::WorkflowAttempt {
                path: &inv.path,
                attempt: 1,
            },
            input: &inputs[i],
            restrictions: &restrictions,
            limits: SpawnLimits::default(),
        })
        .collect();
    let mut tx = f.pool.begin().await?;
    assert_eq!(
        spawn_batch(&mut tx, f.scope("tenant"), s.id.0, parent, &batch[..2]).await?,
        Outcome::Busy
    );
    tx.commit().await?;
    assert_eq!(counts(&s).await?, (0, 0, 0));
    let mut interrupted = f.pool.begin().await?;
    assert!(matches!(
        spawn_batch(
            &mut interrupted,
            f.scope("tenant"),
            s.id.0,
            parent,
            &batch[..1]
        )
        .await?,
        Outcome::Applied(_)
    ));
    interrupted.rollback().await?;
    assert_eq!(counts(&s).await?, (0, 0, 0));
    s.tick().await?;
    s.tick().await?;
    assert_eq!(counts(&s).await?, (1, 1, 1));
    Ok(())
}

#[test]
fn ledger_opt_in_delegate_preserves_a_workflow_pinned_without_delegation() -> TestResult {
    crate::ledger_guards::run(async {
        let mut s = coordinated(1).await?;
        // Simulate a pre-upgrade digest that omitted the right on an enabled profile.
        query(
            "UPDATE profile_revision SET settings=settings || jsonb_build_object('delegate',true)
            WHERE profile_id=$1 AND revision=1",
        )
        .bind(&s.fixture.profile.0)
        .execute(&s.fixture.pool)
        .await?;
        s.tick().await?;
        let owner = s.claim().await?;
        assert_eq!(owner.settings["delegate"], false);
        Ok(())
    })
}

#[test]
fn ledger_opt_in_delegate_stops_at_parent_or_root_cancel_and_grant_revocation() -> TestResult {
    crate::ledger_guards::run(async {
        for stop in ["parent", "root", "revoke"] {
            let mut s =
                coordinated_with_settings(1, json!({"delegate":true,"callModels":["fixture"]}))
                    .await?;
            s.tick().await?;
            let owner = s.claim().await?;
            assert_eq!(owner.settings["delegate"], true);
            let pool = &s.fixture.pool;
            let run = owner.fence;
            let scope = s.fixture.scope("tenant");
            let Outcome::Applied(saved) = ledger::delegate::open(
                pool,
                run,
                "check",
                &json!({"task":"check"}),
                b"baseline",
                "masked",
            )
            .await?
            else {
                return Err("missing workflow delegate".into());
            };
            let req = Request {
                generation: Purpose::Delegate.generation(run, 0, "check"),
                delegation: Some(saved.node),
                model: "fixture",
                subscription: false,
                // Any conversion would reject admission, even for a small call.
                estimate: NoEstimate,
                checkpoint: b"private request",
                context_remaining: None,
            };
            for forbidden in [
                Request {
                    subscription: true,
                    ..req
                },
                Request {
                    model: "other",
                    ..req
                },
            ] {
                assert!(matches!(
                    checkpoint(pool, run, forbidden).await?,
                    Outcome::AuthorityExceeded
                ));
            }
            let Outcome::Applied(Checkpoint::Pending(d)) = checkpoint(pool, run, req).await? else {
                return Err("checkpoint refused".into());
            };
            let Outcome::Applied(receipt) = authorize(pool, &d).await? else {
                return Err("authorization refused".into());
            };
            assert_eq!(dispatch(pool, run, receipt).await?, Outcome::Applied(()));
            if stop == "revoke" {
                query("DELETE FROM application_profile WHERE (application_id,profile_id)=($1,$2)")
                    .bind(s.fixture.id.0)
                    .bind(&s.fixture.profile.0)
                    .execute(pool)
                    .await?;
            } else {
                let mut tx = pool.begin().await?;
                let id = if stop == "parent" {
                    run.run_id.0
                } else {
                    s.id.0
                };
                assert_eq!(
                    ledger::cancel(&mut tx, scope, s.id.0, id).await?,
                    Outcome::Applied(())
                );
                tx.commit().await?;
            }
            assert!(matches!(
                checkpoint(pool, run, req).await?,
                Outcome::Stopped
            ));
            assert_eq!(
                ledger::delegate::check(pool, run, saved.node).await?,
                Outcome::Stopped
            );
            observe(&s, receipt, 17).await?;
            let view = ledger::resource_snapshot(
                pool,
                ledger::Reader::Actor(scope),
                s.id.0,
                Some(saved.node),
                None,
            )
            .await?
            .unwrap();
            assert_eq!(view.resources.credit.root_consumed, 17);
        }
        Ok(())
    })
}

#[derive(Clone, Copy)]
struct NoEstimate;

impl TryFrom<NoEstimate> for CallCreditEstimate {
    type Error = ();
    fn try_from(_: NoEstimate) -> Result<Self, ()> {
        Err(())
    }
}
