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

// Legacy admission only accepts workflows without a ledger binding. Supply
// the tree separately, leaving the workflow and run policies untouched.
async fn legacy_attempt_tree(s: &Scenario, attempt: &ClaimedRun) -> TestResult {
    let f = &s.fixture;
    let mut tx = f.pool.begin().await?;
    query("INSERT INTO execution_root(application_id,id,tenant_id,actor_id,kind,policy_version,
               policy_digest,funding_kind,reserved_credit,wall_deadline_at,execution_limit_us,max_depth,max_parallel)
           SELECT application_id,id,tenant_id,actor_id,'workflow','root-ledger-v1',digest,'service',
                  1,deadline_at,60000000,3,3 FROM workflow WHERE (application_id,id)=($1,$2)")
        .bind(f.id.0).bind(s.id.0).execute(&mut *tx).await?;
    query(
        "INSERT INTO execution_node(application_id,root_id,id,parent_id,kind,depth,admission_key,
               request_digest,run_id,state,depth_ceiling,parallel_ceiling,authority_digest)
           VALUES ($1,$2,$2,NULL,'workflow',0,'root',$4,NULL,'open',3,3,$4),
                  ($1,$2,$3,$2,'workflow_step',1,'step',$4,$3,'open',3,3,$4)",
    )
    .bind(f.id.0)
    .bind(s.id.0)
    .bind(attempt.fence.run_id.0)
    .bind([0_u8; 32].as_slice())
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

// A queued agent under a workflow step has no admission API yet. Reuse
// the parent's profile and authority and let the worker create its fence.
async fn claim_child(s: &Scenario, parent: &ClaimedRun) -> TestResult<ClaimedRun> {
    let f = &s.fixture;
    let session = f.session("tenant").await?;
    let child = uuid::Uuid::now_v7();
    let mut tx = f.pool.begin().await?;
    query("INSERT INTO execution_node(application_id,root_id,id,parent_id,kind,depth,admission_key,
               request_digest,run_id,state,depth_ceiling,parallel_ceiling,authority_digest,admission_fence)
           SELECT application_id,root_id,$4,id,'task',depth+1,'child',request_digest,$4,'open',
                  depth_ceiling,parallel_ceiling,authority_digest,$5
           FROM execution_node WHERE (application_id,root_id,id)=($1,$2,$3)")
        .bind(f.id.0).bind(s.id.0).bind(parent.fence.run_id.0).bind(child).bind(parent.fence.fence)
        .execute(&mut *tx).await?;
    query("INSERT INTO execution_authority(application_id,root_id,node_id,format_version,effective,authority_digest)
           SELECT application_id,root_id,$4,format_version,effective,authority_digest
           FROM execution_authority WHERE (application_id,root_id,node_id)=($1,$2,$3)")
        .bind(f.id.0).bind(s.id.0).bind(parent.fence.run_id.0).bind(child).execute(&mut *tx).await?;
    query(
        "INSERT INTO run(application_id,id,session_id,idempotency_key,request_digest,input,
               max_output_tokens,deadline_ms,model,execution_parent_run_id,execution_node_id)
           SELECT application_id,$3,$4,$3::uuid::text,request_digest,input,max_output_tokens,
                  deadline_ms,model,id,CASE WHEN execution_node_id IS NOT NULL THEN $3 END
           FROM run WHERE (application_id,id)=($1,$2)",
    )
    .bind(f.id.0)
    .bind(parent.fence.run_id.0)
    .bind(child)
    .bind(session.0)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    let claimed = s.claim().await?;
    assert_eq!(claimed.fence.run_id.0, child);
    Ok(claimed)
}

async fn attempt_with_child(legacy: bool) -> TestResult<(Scenario, ClaimedRun, ClaimedRun)> {
    let mut s = Scenario::with_parallelism(agent(), None, 2, legacy, 3).await?;
    s.tick().await?;
    let attempt = s.claim().await?;
    if legacy {
        legacy_attempt_tree(&s, &attempt).await?;
    }
    let child = claim_child(&s, &attempt).await?;
    Ok((s, attempt, child))
}

#[tokio::test]
async fn succeeded_child_write_makes_a_timed_out_step_uncertain() -> TestResult {
    let (mut s, attempt, child) = attempt_with_child(false).await?;
    gateway_operation(&s.fixture, &child, "write").await?;
    s.finish(&child, answer("saved".into())).await?;
    s.finish(&attempt, timeout()).await?;
    s.tick().await?;
    assert_uncertain(&s, 1).await
}

#[tokio::test]
async fn declined_child_write_allows_a_step_retry() -> TestResult {
    let (mut s, attempt, child) = attempt_with_child(false).await?;
    gateway_operation(&s.fixture, &child, "write").await?;
    refuse_write(&s, &child, "decline").await?;
    s.finish(&child, timeout()).await?;
    s.finish(&attempt, timeout()).await?;
    s.tick().await?;
    assert_ne!(s.claim().await?.fence.run_id, attempt.fence.run_id);
    Ok(())
}

#[tokio::test]
async fn child_read_allows_a_step_retry() -> TestResult {
    let (mut s, attempt, child) = attempt_with_child(false).await?;
    gateway_operation(&s.fixture, &child, "read").await?;
    s.finish(&child, timeout()).await?;
    s.finish(&attempt, timeout()).await?;
    s.tick().await?;
    assert_ne!(s.claim().await?.fence.run_id, attempt.fence.run_id);
    Ok(())
}

// Reproduce the pending retry left by a driver that missed a descendant write.
async fn pending_retry(s: &Scenario, attempt: &ClaimedRun, child: &ClaimedRun) -> TestResult {
    s.finish(child, answer("done".into())).await?;
    s.finish(attempt, timeout()).await?;
    mark_pending(s, attempt).await
}

async fn mark_pending(s: &Scenario, attempt: &ClaimedRun) -> TestResult {
    query(
        "UPDATE workflow_invocation SET status='pending',run_id=NULL
           WHERE (application_id,workflow_id,run_id)=($1,$2,$3) RETURNING ordinal",
    )
    .bind(s.fixture.id.0)
    .bind(s.id.0)
    .bind(attempt.fence.run_id.0)
    .fetch_one(&s.fixture.pool)
    .await?;
    Ok(())
}

#[tokio::test]
async fn pending_retry_fails_after_an_uncertain_grandchild_write() -> TestResult {
    let (mut s, attempt, child) = attempt_with_child(false).await?;
    let grandchild = claim_child(&s, &child).await?;
    s.finish(&grandchild, answer("done".into())).await?;
    pending_retry(&s, &attempt, &child).await?;
    prior_mcp_write(&s, &grandchild, "sent").await?;
    s.tick().await?;
    assert_uncertain(&s, 1).await
}

#[tokio::test]
async fn legacy_admission_refuses_a_retry_after_a_child_write() -> TestResult {
    use patina_store::workflows::{AcceptWorkflowRunOutcome, accept_workflow_run};
    let (s, attempt, child) = attempt_with_child(true).await?;
    pending_retry(&s, &attempt, &child).await?;
    prior_mcp_write(&s, &child, "succeeded").await?;
    let f = &s.fixture;
    let request: sqlx::types::Json<SubmitWorkflowRequest> =
        query_scalar("SELECT request FROM workflow WHERE (application_id,id)=($1,$2)")
            .bind(f.id.0)
            .bind(s.id.0)
            .fetch_one(&f.pool)
            .await?;
    let invocations = super::super::evaluate(&request)?;
    let retry = || accept_workflow_run(&f.pool, f.id, s.id, 1, 2, &invocations[0], s.now);
    assert!(matches!(retry().await?, AcceptWorkflowRunOutcome::Conflict));
    // A pre-0140 operation is evidence only for its own run.
    query(
        "UPDATE gateway_operation SET execution_root_id=NULL WHERE (application_id,run_id)=($1,$2)",
    )
    .bind(f.id.0)
    .bind(child.fence.run_id.0)
    .execute(&f.pool)
    .await?;
    assert!(matches!(
        retry().await?,
        AcceptWorkflowRunOutcome::Accepted(_)
    ));
    Ok(())
}

async fn retry_admission(s: &Scenario) -> TestResult<Outcome<Vec<uuid::Uuid>>> {
    use ledger::{Spawn, SpawnLimits, SpawnParent, Work, spawn_batch};
    let f = &s.fixture;
    let (generation, path, input): (i32, String, Value) = query_as(
        "SELECT w.last_event_seq,i.path,i.request FROM workflow w JOIN workflow_invocation i
           ON (i.application_id,i.workflow_id)=(w.application_id,w.id)
         WHERE (w.application_id,w.id,i.ordinal)=($1,$2,1)",
    )
    .bind(f.id.0)
    .bind(s.id.0)
    .fetch_one(&f.pool)
    .await?;
    let parent = SpawnParent::Workflow {
        id: s.id,
        generation,
    };
    let batch = [Spawn {
        key: &format!("workflow:{}:1:2", s.id.0),
        work: Work::WorkflowAttempt {
            path: &path,
            attempt: 2,
        },
        input: &input,
        restrictions: &patina_runtime::authority::Restrictions::default(),
        limits: SpawnLimits::default(),
    }];
    let mut tx = f.pool.begin().await?;
    let result = spawn_batch(&mut tx, f.scope("tenant"), s.id.0, parent, &batch).await?;
    tx.rollback().await?;
    Ok(result)
}

#[tokio::test]
async fn coordinated_admission_refuses_a_retry_after_a_child_write() -> TestResult {
    let (s, attempt, child) = attempt_with_child(false).await?;
    pending_retry(&s, &attempt, &child).await?;
    assert!(matches!(retry_admission(&s).await?, Outcome::Applied(_)));
    prior_mcp_write(&s, &child, "succeeded").await?;
    assert_eq!(retry_admission(&s).await?, Outcome::Conflict);
    Ok(())
}

#[tokio::test]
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

#[tokio::test]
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

#[tokio::test]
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

#[tokio::test]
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

#[tokio::test]
async fn delegate_preserves_a_workflow_pinned_without_delegation() -> TestResult {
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
}

#[tokio::test]
async fn delegate_stops_at_parent_or_root_cancel_and_grant_revocation() -> TestResult {
    for stop in ["parent", "root", "revoke"] {
        let mut s =
            coordinated_with_settings(1, json!({"delegate":true,"callModels":["fixture"]})).await?;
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
}

#[derive(Clone, Copy)]
struct NoEstimate;

impl TryFrom<NoEstimate> for CallCreditEstimate {
    type Error = ();
    fn try_from(_: NoEstimate) -> Result<Self, ()> {
        Err(())
    }
}

async fn split_step(
    parallel: i32,
) -> TestResult<(
    Scenario,
    ClaimedRun,
    ledger::splits::SplitGroup,
    patina_contracts::v1::AgentSelector,
)> {
    use crate::ledger::splits;
    let (fixture, _) = setup().await?;
    let (target, a) = splits::agent(&fixture, "first", 1).await?;
    let (nested, b) = splits::agent(&fixture, "second", 1).await?;
    splits::allow(&fixture, &[a, b]).await?;
    query("UPDATE application SET root_max_parallel=$2,max_active_runs=4,max_active_runs_per_tenant=4,
          max_queued_runs=4,max_queued_runs_per_tenant=4 WHERE id=$1")
        .bind(fixture.id.0).bind(parallel).execute(&fixture.pool).await?;
    let mut wire = submission(&fixture);
    wire["definition"]["definition"]["root"] = agent();
    wire["definition"]["definition"]["root"]["agent"] = json!({"type":"inline","definition":{
        "formatVersion":1,"profile":{"id":fixture.profile,"revision":1}
    }});
    wire["limits"] = json!({"maxParallel":parallel,"maxAttempts":2,"maxInvocations":3});
    let id = accept(&fixture, &serde_json::from_value(wire)?).await?;
    let mut s = Scenario {
        fixture,
        id,
        now: Utc::now() + TimeDelta::seconds(1),
    };
    s.tick().await?;
    let step = s.claim().await?;
    let group = splits::start(
        &s.fixture,
        step.fence,
        &[splits::task("review", &target, "read")],
    )
    .await?;
    Ok((s, step, group, nested))
}

#[tokio::test]
async fn one_slot_workflow_step_splits_and_resumes() -> TestResult {
    let (mut s, step, group, _) = split_step(1).await?;
    finish_split(&mut s, &step, &group).await
}

#[tokio::test]
async fn published_split_resumes_in_one_slot_and_rechecks_the_profile_before_dispatch() -> TestResult
{
    use crate::ledger::{plans, splits};
    plans::guarded(async move |fixture| {
        let (version, leaf) = plans::publication::publish_split_step(&fixture).await?;
        query("UPDATE application SET root_max_parallel=1,max_active_workflow_runs=1 WHERE id=$1")
            .bind(fixture.id.0)
            .execute(&fixture.pool)
            .await?;
        let mut wire = submission(&fixture);
        wire["definition"] =
            json!({"type":"catalog","id":version.entry_id,"version":version.version});
        wire["input"] = json!({"customer":"Fresh review"});
        wire["limits"] = json!({"maxParallel":1,"maxInvocations":1,"maxAttempts":1});
        let request = serde_json::from_value(wire)?;
        let id = accept(&fixture, &request).await?;
        let mut s = Scenario {
            fixture,
            id,
            now: Utc::now() + TimeDelta::seconds(1),
        };
        s.tick().await?;
        let step = s.claim().await?;
        assert_eq!(step.input["text"], "Fresh review");
        let group = splits::start(
            &s.fixture,
            step.fence,
            &[splits::task("review", &leaf, "read")],
        )
        .await?;
        finish_split(&mut s, &step, &group).await?;
        let f = &s.fixture;
        ledger::drain(&f.pool, f.scope("tenant"), id.0).await?;
        s.id = accept_for(f, &request, "tenant", "revoke").await?;
        let revoked =
            query("DELETE FROM application_profile WHERE application_id=$1 AND profile_id=$2")
                .bind(f.id.0)
                .bind(&f.profile.0)
                .execute(&f.pool)
                .await?;
        assert_eq!(revoked.rows_affected(), 1);
        s.tick().await?;
        // The ledger checks the root's grants before evaluating any invocation.
        let cancelled = s.terminal(0).await?;
        assert!(matches!(cancelled.status, WorkflowStatus::Cancelled {}));
        assert_eq!(cancelled.invocations.failed, 0);
        Ok(())
    })
    .await
}

async fn finish_split(
    s: &mut Scenario,
    step: &ClaimedRun,
    group: &ledger::splits::SplitGroup,
) -> TestResult {
    use crate::ledger::splits::waits::park;
    let call = park(&s.fixture, step.fence, group, ledger::splits::JoinMode::All).await?;
    let child = s.claim().await?;
    assert_eq!(child.fence.run_id, group.children[0].run_id);
    s.finish(&child, answer("reviewed".into())).await?;
    s.tick().await?;
    let next = s.claim().await?;
    assert_eq!(next.fence.run_id, step.fence.run_id);
    assert!(next.fence.fence > step.fence.fence);
    let saved = patina_store::mcp_tasks::take_resume(&s.fixture.pool, next.fence)
        .await?
        .ok_or("missing join")?;
    assert_eq!(saved.tool_call_id, call);
    assert_eq!(
        serde_json::from_str::<Value>(&saved.outcome)?["results"][0]["text"],
        "reviewed"
    );
    s.finish(&next, answer("{}".into())).await?;
    s.tick().await?;
    assert!(matches!(
        s.terminal(1).await?.status,
        WorkflowStatus::Succeeded { .. }
    ));
    Ok(())
}

#[tokio::test]
async fn cancelling_a_step_drains_its_split_tree_without_workflow_intents() -> TestResult {
    use crate::ledger::splits::{start, task, waits::park};
    use ledger::splits::JoinMode;
    let (s, step, group, target) = split_step(1).await?;
    let f = &s.fixture;
    park(f, step.fence, &group, JoinMode::All).await?;
    let child = s.claim().await?;
    let nested = start(f, child.fence, &[task("nested", &target, "work")]).await?;
    park(f, child.fence, &nested, JoinMode::All).await?;
    let leaf = s.claim().await?;
    let mut tx = f.pool.begin().await?;
    patina_store::runs::cancel_run_in_transaction(&mut tx, f.id, step.fence.run_id).await?;
    tx.commit().await?;
    ledger::drain(&f.pool, f.scope("tenant"), s.id.0).await?;
    assert!(patina_store::execution::run_has_cancel_request(&f.pool, leaf.fence).await?);
    s.finish(&leaf, Finished::Cancelled).await?;
    ledger::drain(&f.pool, f.scope("tenant"), s.id.0).await?;
    let state: (i64,i64,i64) = query_as(
        "SELECT (SELECT count(*) FROM run WHERE (application_id,execution_root_id)=($1,$2) AND status='cancelled'),
                (SELECT count(*) FROM workflow_call WHERE (application_id,execution_root_id)=($1,$2)
                   AND state='abandoned' AND sealed_outcome IS NULL),
                (SELECT count(*) FROM workflow_cancel_intent WHERE application_id=$1)"
    ).bind(f.id.0).bind(s.id.0).fetch_one(&f.pool).await?;
    assert_eq!(state, (3, 2, 0));
    Ok(())
}

#[tokio::test]
async fn failed_step_with_live_split_descendant_waits_for_quiescence_before_retry() -> TestResult {
    use crate::ledger::splits;
    for write in [false, true] {
        let (mut s, step, group, target) = split_step(3).await?;
        let child = s.claim().await?;
        assert_eq!(child.fence.run_id, group.children[0].run_id);
        let nested = splits::start(
            &s.fixture,
            child.fence,
            &[splits::task("nested", &target, "work")],
        )
        .await?;
        let leaf = s.claim().await?;
        assert_eq!(leaf.fence.run_id, nested.children[0].run_id);
        s.finish(&child, answer("early".into())).await?;
        s.finish(&step, timeout()).await?;
        if write {
            mark_pending(&s, &step).await?;
            assert_eq!(retry_admission(&s).await?, Outcome::Busy);
        }
        s.tick().await?;
        assert_eq!(counts(&s).await?, (1, 1, 1));
        ledger::drain(&s.fixture.pool, s.fixture.scope("tenant"), s.id.0).await?;
        assert!(
            patina_store::execution::run_has_cancel_request(&s.fixture.pool, leaf.fence).await?
        );
        s.tick().await?;
        assert_eq!(counts(&s).await?, (1, 1, 1));
        if write {
            // A previously dispatched write is recorded while cancellation drains.
            prior_mcp_write(&s, &leaf, "succeeded").await?;
        }
        s.finish(&leaf, Finished::Cancelled).await?;
        s.tick().await?;
        if write {
            assert_uncertain(&s, 1).await?;
        } else {
            let retry = s.claim().await?;
            assert_ne!(retry.fence.run_id, step.fence.run_id);
            assert_eq!(counts(&s).await?, (1, 2, 2));
            s.finish(&retry, answer("{}".into())).await?;
            s.tick().await?;
            assert!(matches!(
                s.terminal(2).await?.status,
                WorkflowStatus::Succeeded { .. }
            ));
        }
    }
    Ok(())
}

#[tokio::test]
async fn uncertain_child_write_blocks_parent_success_retry_and_root_close() -> TestResult {
    use crate::ledger::splits::{start, task, waits::park};
    use ledger::splits::JoinMode;
    for source in ["finish", "recovery", "attention"] {
        let (mut s, step, group, target) = split_step(3).await?;
        let child = s.claim().await?;
        assert_eq!(child.fence.run_id, group.children[0].run_id);
        let mut tasks = vec![task("nested", &target, "save")];
        if source == "attention" {
            tasks.push(task("sibling", &target, "read"));
        }
        let nested = start(&s.fixture, child.fence, &tasks).await?;
        let call = park(&s.fixture, child.fence, &nested, JoinMode::All).await?;
        let leaf = s.claim().await?;
        assert!(
            nested
                .children
                .iter()
                .any(|c| c.run_id == leaf.fence.run_id)
        );
        if source == "attention" {
            let sibling = s.claim().await?;
            s.finish(&leaf, Finished::NeedsAttention).await?;
            let f = &s.fixture;
            ledger::drain(&f.pool, f.scope("tenant"), s.id.0).await?;
            assert!(patina_store::execution::run_has_cancel_request(&f.pool, sibling.fence).await?);
            s.finish(&sibling, Finished::Cancelled).await?;
        } else {
            prior_mcp_write(&s, &leaf, "sent").await?;
            if source == "recovery" {
                assert_eq!(expire_attempt(&s, &leaf).await?, "needs_attention");
            } else {
                s.finish(&leaf, answer("unsafe".into())).await?;
            }
        }
        let f = &s.fixture;
        assert_eq!(
            finish_run(&f.pool, step.fence, answer("{}".into())).await?,
            FinishState::FenceLost
        );
        assert_eq!(
            query_scalar::<_, i64>(
                "SELECT count(*) FROM run WHERE (application_id,execution_root_id)=($1,$2)
                   AND status='needs_attention' AND result IS NULL AND lease_owner IS NULL"
            )
            .bind(f.id.0)
            .bind(s.id.0)
            .fetch_one(&f.pool)
            .await?,
            3
        );
        assert!(query_scalar::<_,bool>("SELECT c.state='abandoned' AND c.sealed_outcome IS NOT NULL
                   AND x.collected_by=c.tool_call_id::text AND NOT EXISTS(SELECT FROM outbox WHERE run_id=c.parent_run_id AND topic='run.dispatch')
                 FROM workflow_call c JOIN execution_split_child x
                   ON (x.application_id,x.root_id,x.group_id)=(c.application_id,c.execution_root_id,c.split_group_id)
                 WHERE (c.application_id,c.parent_run_id,c.tool_call_id,x.child_node_id)=($1,$2,$3,$4)")
            .bind(f.id.0).bind(child.fence.run_id.0).bind(call).bind(leaf.fence.run_id.0).fetch_one(&f.pool).await?);
        s.tick().await?;
        assert_uncertain(&s, 1).await?;
        let f = &s.fixture;
        ledger::drain(&f.pool, f.scope("tenant"), s.id.0).await?;
        let mut tx = f.pool.begin().await?;
        assert_eq!(
            ledger::close_root(&mut tx, f.scope("tenant"), s.id.0).await?,
            Outcome::Busy
        );
        tx.rollback().await?;
    }
    Ok(())
}

#[tokio::test]
async fn planned_split_write_blocks_retry_and_null_fallback_unless_declined() -> TestResult {
    use crate::ledger::{fleet, plans, splits};
    use ledger::plans::{WriteDisposition, source_operations};
    for expected in [
        WriteDisposition::Succeeded,
        WriteDisposition::Declined,
        WriteDisposition::Uncertain,
    ] {
        let (fixture, _) = setup().await?;
        fleet::run(fixture.pool.clone(), fixture.id.0, None, async move {
            let (target, digest) = splits::agent(&fixture, "reader", 1).await?;
            splits::allow(&fixture, &[digest]).await?;
            query(
                "UPDATE application SET root_max_parallel=2,max_active_runs=4,max_active_runs_per_tenant=4,
                           max_queued_runs=4,max_queued_runs_per_tenant=4 WHERE id=$1",
            )
            .bind(fixture.id.0)
            .execute(&fixture.pool)
            .await?;
            let mut wire = submission(&fixture);
            let mut root = agent();
            root["agent"] = plans::planner(&fixture, &target).await?;
            root["onFailure"] = json!("null");
            wire["definition"]["definition"]["root"] = root;
            wire["limits"] = json!({"maxParallel":2,"maxAttempts":2,"maxInvocations":3});
            let id = accept(&fixture, &serde_json::from_value(wire)?).await?;
            let mut s = Scenario {
                fixture,
                id,
                now: Utc::now() + TimeDelta::seconds(1),
            };
            s.tick().await?;
            let step = s.claim().await?;
            plans::accept(&s.fixture, step.fence, plans::change(0, "read")).await?;
            let group = plans::admitted(&s.fixture, step.fence, 1, "research").await?;
            let child = s.claim().await?;
            assert_eq!(child.fence.run_id, group.children[0].run_id);
            // Seed historical evidence without granting a split child external writes.
            let declined = expected == WriteDisposition::Declined;
            let operation = if expected == WriteDisposition::Uncertain {
                s.finish(&child, answer("done".into())).await?;
                s.finish(&step, answer("{}".into())).await?;
                // Late evidence must override even a valid result before harvest.
                prior_mcp_write(&s, &child, "sent").await?;
                None
            } else {
                let operation = gateway_operation(&s.fixture, &child, "write").await?;
                if declined {
                    refuse_write(&s, &child, "decline").await?;
                }
                s.finish(&child, answer("done".into())).await?;
                s.finish(&step, timeout()).await?;
                Some(operation)
            };
            let evidence = source_operations(
                &s.fixture.pool,
                s.fixture.scope("tenant"),
                step.fence.run_id,
            )
            .await?;
            assert_eq!(evidence.len(), 1);
            if let Some(id) = operation {
                assert_eq!(evidence[0].operation_id, id);
            }
            assert_eq!(evidence[0].disposition, expected);
            s.tick().await?;
            if declined {
                let retry = s.claim().await?;
                assert_ne!(retry.fence.run_id, step.fence.run_id);
                s.finish(&retry, answer("{}".into())).await?;
                s.tick().await?;
                assert!(matches!(
                    s.terminal(2).await?.status,
                    WorkflowStatus::Succeeded { .. }
                ));
            } else {
                assert_uncertain(&s, 1).await?;
            }
            ledger::drain(&s.fixture.pool, s.fixture.scope("tenant"), id.0).await?;
            Ok(())
        }).await?;
    }
    Ok(())
}
