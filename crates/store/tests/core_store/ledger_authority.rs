use super::*;
use patina_contracts::v1::{AgentSelector, RunNativeTools, RunToolOverrides, RunWebSearch};
use patina_runtime::authority::Restrictions;
use patina_store::{
    PolicyRefusal,
    admin::applications::{UpdateApplication, update_application},
    execution::{WorkerRegistration, claim_run},
    ledger::{Call, spawn},
    runs::{AcceptRunOutcome, accept_run},
};
use serde_json::{Value, json};

#[path = "ledger_split.rs"]
mod split;

async fn admit_call(
    f: &Fixture,
    root: Uuid,
    parent: RunFence,
    call: &Call<'_>,
) -> TestResult<Outcome<RunId>> {
    let mut tx = f.pool.begin().await?;
    let outcome = spawn(&mut tx, f.scope("tenant"), root, parent, call).await?;
    tx.commit().await?;
    Ok(outcome)
}

fn call<'a>(target: &'a AgentSelector, input: &'a Value, key: &'a str, amount: i64) -> Call<'a> {
    Call {
        target,
        input,
        key,
        shares: Amounts::from([
            (Credit, amount),
            (ModelAttempts, amount),
            (ModelTurns, amount),
        ]),
        restrictions: Restrictions::default(),
    }
}

async fn enable(f: &Fixture, worker: &WorkerRegistration) -> TestResult<Vec<AgentSelector>> {
    let mut targets = vec![];
    let mut ids = vec![];
    for role in ["first", "second", "third", "fourth"] {
        let body = json!({"formatVersion":1,"profile":{"id":f.profile.0,"revision":1},"model":"fixture","role":role});
        ids.push(patina_runtime::workflow::canonical_digest(
            "patina/agent/v1",
            &body,
        )?);
        targets.push(serde_json::from_value(
            json!({"type":"inline","definition":body}),
        )?);
    }
    query("UPDATE profile_revision SET deadline_ms=120_000,allowed_models=ARRAY['higher','peer'],settings=settings||$2 WHERE profile_id=$1 AND revision=1")
        .bind(&f.profile.0).bind(json!({"callTargets":ids,"callModels":["fixture","peer","higher"],"modelTiers":{"fixture":1,"peer":1,"higher":2}})).execute(&f.pool).await?;
    worker.heartbeat(&f.pool, 120_000).await?;
    let defaults = json!({"executionPolicyVersion":"root-ledger-v2","rootDefaults":{"serviceLimit":100,"serviceInputTokenRate":1,"serviceOutputTokenRate":1,"limits":{"executionMs":120_000,"wallMs":240_000,"maxParallel":50,"maxModelAttempts":100,"maxModelTurns":100}}});
    assert!(matches!(
        update_application(&f.pool, f.id, serde_json::from_value(defaults)?).await?,
        UpdateApplication::Updated(_)
    ));
    assert!(query("UPDATE worker_registration SET adapters=jsonb_set(adapters,'{patina,maintenancePolicyVersions}','[\"root-ledger-v1\"]') WHERE instance_id=$1")
        .bind(worker.instance_id).execute(&f.pool).await.is_err());
    Ok(targets)
}

async fn claim(f: &Fixture, worker: &WorkerRegistration) -> TestResult<RunFence> {
    let claimed = claim_run(&f.pool, worker, Some(f.id), 120_000, 120_000)
        .await?
        .ok_or("missing claim")?;
    assert!(matches!(
        claimed.web_search,
        execution::EffectiveWebSearch::Off
    ));
    Ok(claimed.fence)
}

async fn check_path(
    f: &Fixture,
    worker: &WorkerRegistration,
    root: RunFence,
    targets: &[AgentSelector],
    input: &Value,
) -> TestResult {
    let id = root.run_id.0;
    let mut first = call(&targets[0], input, "first", 10);
    first.restrictions.model = Some("higher".into());
    assert_eq!(
        admit_call(f, id, root, &first).await?,
        Outcome::AuthorityExceeded
    );
    first.restrictions.model = Some("peer".into());
    let (one, two) = tokio::try_join!(
        admit_call(f, id, root, &first),
        admit_call(f, id, root, &first)
    )?;
    let ((Outcome::Applied(a), Outcome::Replayed(b)) | (Outcome::Replayed(a), Outcome::Applied(b))) =
        (one, two)
    else {
        return Err("expected one call and a replay".into());
    };
    assert_eq!(a, b);
    first.shares.insert(Credit, 9);
    assert_eq!(admit_call(f, id, root, &first).await?, Outcome::Conflict);
    first.shares.insert(Credit, 10);
    first.restrictions.model = None;
    assert_eq!(admit_call(f, id, root, &first).await?, Outcome::Conflict);
    let parent = claim(f, worker).await?;
    assert_eq!(parent.run_id, a);
    assert_eq!(
        execution::append_box_mutation_event(
            &f.pool,
            parent,
            Uuid::now_v7(),
            BoxMutationEvent::Requested,
            &json!({"name":"bash"})
        )
        .await?,
        LeaseState::CancelRequested
    );
    let mut foreign = f.pool.begin().await?;
    assert_eq!(
        spawn(&mut foreign, f.scope("other"), id, parent, &first).await?,
        Outcome::NotFound
    );
    foreign.rollback().await?;
    assert!(
        ledger::evidence(
            &f.pool,
            patina_contracts::ApplicationId(Uuid::now_v7()),
            a.0
        )
        .await?
        .is_none()
    );
    assert!(matches!(
        checkpoint(&f.pool, parent, request(parent)).await?,
        Outcome::AuthorityExceeded
    ));
    assert_eq!(admit_call(f, id, parent, &first).await?, Outcome::CallCycle);
    let second = call(&targets[1], input, "second", 5);
    assert!(matches!(
        admit_call(f, id, parent, &second).await?,
        Outcome::Applied(_)
    ));
    let middle = claim(f, worker).await?;
    assert_eq!(admit_call(f, id, middle, &first).await?, Outcome::CallCycle);
    let third = call(&targets[2], input, "third", 3);
    assert!(matches!(
        admit_call(f, id, middle, &third).await?,
        Outcome::Applied(_)
    ));
    let leaf = claim(f, worker).await?;
    let evidence = ledger::evidence(&f.pool, f.id, leaf.run_id.0)
        .await?
        .ok_or("no authority evidence")?;
    assert_eq!(evidence.ancestors, [middle.run_id.0, parent.run_id.0, id]);
    assert_eq!(evidence.model_source, "definition");
    let fourth = call(&targets[3], input, "fourth", 1);
    assert_eq!(
        admit_call(f, id, leaf, &fourth).await?,
        Outcome::DepthExceeded
    );
    assert_eq!(
        execution::finish_run(&f.pool, leaf, success()).await?,
        FinishState::Finished
    );
    let count: i64 = query_scalar(
        "SELECT count(*) FROM execution_authority WHERE (application_id,root_id)=($1,$2)",
    )
    .bind(f.id.0)
    .bind(id)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(count, 4);
    conserved(f, id).await
}

async fn admit_authority_root(
    stored_depth: Option<i32>,
) -> TestResult<(
    Fixture,
    WorkerRegistration,
    AcceptRunOutcome,
    Vec<AgentSelector>,
)> {
    let f = Fixture::new(100, None).await?;
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 60,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    let targets = enable(&f, &worker).await?;
    if let Some(depth) = stored_depth {
        // The admin API rejects values above three, so write the column directly.
        query("UPDATE application SET root_max_depth=$2 WHERE id=$1")
            .bind(f.id.0)
            .bind(depth)
            .execute(&f.pool)
            .await?;
    }
    let session = f.session("tenant").await?;
    let input = json!({"text":"test"});
    let mut admission = f.admission(session, "first", &[4; 32], &input);
    admission.deadline_ms = Some(120_000);
    let tools = RunToolOverrides {
        native: Some(RunNativeTools::None),
        web_search: Some(RunWebSearch::Off),
    };
    admission.options.tools = Some(&tools);
    let outcome = accept_run(&f.pool, &admission).await?;
    Ok((f, worker, outcome, targets))
}

async fn running_authority_root()
-> TestResult<(Fixture, WorkerRegistration, RunFence, Vec<AgentSelector>)> {
    let (f, worker, outcome, targets) = admit_authority_root(None).await?;
    let AcceptRunOutcome::Accepted(a) = outcome else {
        return Err("root was refused".into());
    };
    let root = claim(&f, &worker).await?;
    assert_eq!(root.run_id, a.run.id);
    Ok((f, worker, root, targets))
}

#[tokio::test]
async fn authority_refuses_a_root_whose_stored_depth_exceeds_three() -> TestResult {
    let (f, worker, outcome, _) = admit_authority_root(Some(4)).await?;
    assert!(matches!(
        outcome,
        AcceptRunOutcome::PolicyRefused(PolicyRefusal::VersionUnavailable)
    ));
    worker.expire(&f.pool).await?;
    Ok(())
}

#[tokio::test]
async fn automatic_drain_does_not_resolve_an_uncertain_operation() -> TestResult {
    let (f, worker, run, _) = running_authority_root().await?;
    let root = run.run_id.0;
    let mut tx = blocker(&f, root).await?;
    ledger::cancel(&mut tx, f.scope("tenant"), root, root).await?;
    tx.commit().await?;
    execution::finish_run(&f.pool, run, Finished::NeedsAttention).await?;
    for _ in 0..2 {
        ledger::drain(&f.pool, f.scope("tenant"), root).await?;
        let status: String =
            query_scalar("SELECT status::text FROM run WHERE (application_id,id)=($1,$2)")
                .bind(f.id.0)
                .bind(root)
                .fetch_one(&f.pool)
                .await?;
        assert_eq!(status, "needs_attention");
        assert_eq!(close(&f, root).await?, Outcome::Busy);
    }
    worker.expire(&f.pool).await?;
    Ok(())
}

#[tokio::test]
async fn authority_binds_each_run_and_cancels_beyond_one_batch() -> TestResult {
    let (f, worker, root, targets) = running_authority_root().await?;
    let id = root.run_id.0;
    let input = json!({"text":"test"});
    assert_eq!(
        allocate(&f, id, id, &[child("unbound", 1)]).await?,
        Outcome::AuthorityExceeded
    );
    check_path(&f, &worker, root, &targets, &input).await?;
    for index in 0..36 {
        let key = format!("sibling-{index}");
        let sibling = call(&targets[0], &input, &key, 1);
        assert!(matches!(
            admit_call(&f, id, root, &sibling).await?,
            Outcome::Applied(_)
        ));
    }
    let mut tx = blocker(&f, id).await?;
    let late = call(&targets[1], &input, "late", 1);
    let (cancelled, result) = tokio::join!(
        async {
            wait_for_lock(&mut tx).await?;
            ledger::cancel(&mut tx, f.scope("tenant"), id, id).await?;
            tx.commit().await?;
            Ok::<_, Box<dyn std::error::Error>>(())
        },
        admit_call(&f, id, root, &late)
    );
    cancelled?;
    assert_eq!(result?, Outcome::Stopped);
    for _ in 0..2 {
        ledger::drain(&f.pool, f.scope("tenant"), id).await?;
    }
    let pending:i64=query_scalar("SELECT count(*) FROM run WHERE (application_id,execution_root_id)=($1,$2) AND status<>'succeeded' AND cancel_requested_at IS NULL")
        .bind(f.id.0).bind(id).fetch_one(&f.pool).await?;
    assert_eq!(pending, 0);
    assert_eq!(close(&f, id).await?, Outcome::Busy);
    worker.expire(&f.pool).await?;
    Ok(())
}
