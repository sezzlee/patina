use patina_contracts::{RunId, SessionId, v1::AllocationPolicy};
use patina_store::{
    credits::{AllocationWrite, publish_allocation},
    ledger::{
        Amounts, Child, ChildKind,
        Dimension::{self, Credit, Descendants, ModelAttempts, Tasks, WorkflowCalls},
        Limits, Outcome, Release, RootAdmission, admit_root, allocate_children, close_root,
        release_child,
    },
    sessions::ActorScope,
};
use sqlx::{query, query_as, query_scalar};
use tokio::sync::Barrier;
use uuid::Uuid;

use crate::common::{Fixture, TestResult};

async fn configure(f: &Fixture) -> TestResult {
    query(
        "UPDATE application SET execution_policy_version='root-ledger-v1',service_input_token_rate=NULL,service_output_token_rate=NULL,root_max_model_attempts=NULL,root_max_model_turns=NULL,root_human_wait_limit_us=NULL,root_credit_limit=100,root_service_limit=60,
           root_execution_limit_us=60000000,root_wall_limit_us=3600000000,
           root_max_depth=2,root_max_parallel=3 WHERE id=$1",
    )
    .bind(f.id.0)
    .execute(&f.pool)
    .await?;
    Ok(())
}

async fn publish(
    f: &Fixture,
    revision: i64,
    ceiling: i64,
    revoked: bool,
) -> TestResult<AllocationWrite> {
    Ok(publish_allocation(
        &f.pool,
        f.id,
        "tenant",
        &AllocationPolicy {
            revision,
            ceiling,
            max_attempt_charge: 7,
            input_token_rate: revision,
            output_token_rate: 1,
            declared_provider_overshoot: 0,
            revoked,
        },
    )
    .await?)
}

fn submission(session: SessionId) -> RootAdmission<'static> {
    RootAdmission {
        session,
        key: "first",
        request_digest: b"run",
        policy_digest: b"policy",
        authority_digest: b"owner",
        experiment_variant: Some("variant"),
        profile: Limits {
            amounts: Amounts::from([
                (ModelAttempts, 10),
                (Tasks, 10),
                (Descendants, 10),
                (WorkflowCalls, 2),
            ]),
            ..Limits::default()
        },
        request: Limits::default(),
    }
}

async fn admit(f: &Fixture, input: &RootAdmission<'_>) -> TestResult<Outcome<RunId>> {
    let mut tx = f.pool.begin().await?;
    let outcome = admit_root(&mut tx, f.scope("tenant"), input).await?;
    tx.commit().await?;
    Ok(outcome)
}

async fn funded() -> TestResult<(Fixture, Uuid)> {
    let f = Fixture::new(4, None).await?;
    configure(&f).await?;
    assert!(matches!(
        publish(&f, 1, 100, false).await?,
        AllocationWrite::Accepted(_)
    ));
    let input = submission(f.session("tenant").await?);
    let Outcome::Applied(id) = admit(&f, &input).await? else {
        return Err("root was refused".into());
    };
    conserved(&f, id.0).await?;
    Ok((f, id.0))
}

fn child(key: &str, amount: i64) -> Child<'_> {
    Child {
        key,
        request_digest: key.as_bytes(),
        authority_digest: b"child",
        kind: ChildKind::Task,
        max_parallel: None,
        execution_us: None,
        wall_deadline_at: None,
        shares: Amounts::from([(Credit, amount)]),
    }
}

async fn conserved(f: &Fixture, root: Uuid) -> TestResult {
    let valid: bool = query_scalar(
        "SELECT bool_and(a.granted<=a.ceiling AND a.granted=a.returned::numeric+a.free+a.allocated_below+a.pending+a.consumed
             AND a.allocated_below=coalesce(children.unused,0)
             AND a.pending>=coalesce(children.pending,0) AND a.consumed>=coalesce(children.consumed,0))
         FROM execution_allocation a CROSS JOIN LATERAL (
             SELECT sum(c.free::numeric+c.allocated_below) AS unused,sum(c.pending) AS pending,sum(c.consumed) AS consumed
             FROM execution_node n JOIN execution_allocation c
               ON (c.application_id,c.root_id,c.node_id)=(n.application_id,n.root_id,n.id)
             WHERE (n.application_id,n.root_id,n.parent_id,c.dimension)=($1,$2,a.node_id,a.dimension)
         ) children WHERE (a.application_id,a.root_id)=($1,$2)")
        .bind(f.id.0).bind(root).fetch_one(&f.pool).await?;
    assert!(valid);
    Ok(())
}

async fn liability(f: &Fixture) -> TestResult<(i64, i64)> {
    Ok(query_as("SELECT held,committed FROM credit_budget WHERE application_id=$1 AND tenant_id='tenant' AND period_start=credit_period_start()")
        .bind(f.id.0).fetch_one(&f.pool).await?)
}

async fn balance(
    f: &Fixture,
    root: Uuid,
    node: Uuid,
    dimension: Dimension,
) -> TestResult<(i64, i64, i64, i64)> {
    Ok(query_as(
        "SELECT free,allocated_below,consumed,returned FROM execution_allocation
                 WHERE (application_id,root_id,node_id,dimension)=($1,$2,$3,$4::text)",
    )
    .bind(f.id.0)
    .bind(root)
    .bind(node)
    .bind(dimension)
    .fetch_one(&f.pool)
    .await?)
}

async fn allocate(
    f: &Fixture,
    root: Uuid,
    parent: Uuid,
    batch: &[Child<'_>],
) -> TestResult<Outcome<Vec<Uuid>>> {
    let mut tx = f.pool.begin().await?;
    let outcome = allocate_children(
        &mut tx,
        f.scope("tenant"),
        root,
        parent,
        if root == parent { b"owner" } else { b"child" },
        batch,
    )
    .await?;
    tx.commit().await?;
    conserved(f, root).await?;
    Ok(outcome)
}

async fn one(f: &Fixture, root: Uuid, parent: Uuid, input: Child<'_>) -> TestResult<Uuid> {
    let Outcome::Applied(ids) = allocate(f, root, parent, &[input]).await? else {
        return Err("child was refused".into());
    };
    Ok(ids[0])
}

async fn release(
    f: &Fixture,
    root: Uuid,
    node: Uuid,
    reason: Release<'_>,
) -> TestResult<Outcome<()>> {
    let mut tx = f.pool.begin().await?;
    let result = release_child(&mut tx, f.scope("tenant"), root, node, reason).await?;
    tx.commit().await?;
    conserved(f, root).await?;
    Ok(result)
}

async fn close(f: &Fixture, root: Uuid) -> TestResult<Outcome<()>> {
    let mut tx = f.pool.begin().await?;
    let result = close_root(&mut tx, f.scope("tenant"), root).await?;
    tx.commit().await?;
    conserved(f, root).await?;
    Ok(result)
}

#[tokio::test]
async fn simultaneous_submissions_pin_one_narrowed_hold_and_replay_before_revocation() -> TestResult
{
    let f = Fixture::new(4, None).await?;
    let mut input = submission(f.session("tenant").await?);
    input.profile.amounts.insert(Credit, 85);
    input.request.amounts.insert(Credit, 80);
    input.request.amounts.insert(ModelAttempts, 15);
    input.request.max_parallel = Some(2);
    query("UPDATE application SET root_service_limit=NULL WHERE id=$1")
        .bind(f.id.0)
        .execute(&f.pool)
        .await?;
    assert_eq!(admit(&f, &input).await?, Outcome::Unconfigured);
    configure(&f).await?;
    publish(&f, 1, 79, false).await?;
    assert_eq!(admit(&f, &input).await?, Outcome::AllowanceExhausted);
    assert_eq!(liability(&f).await?, (0, 0));
    publish(&f, 2, 100, false).await?;
    let mut outer = f.pool.begin().await?;
    assert!(matches!(
        admit_root(&mut outer, f.scope("tenant"), &input).await?,
        Outcome::Applied(_)
    ));
    outer.rollback().await?;
    assert_eq!(liability(&f).await?, (0, 0));

    let barrier = Barrier::new(2);
    let submit = || async {
        let mut tx = f.pool.begin().await?;
        barrier.wait().await;
        let result = admit_root(&mut tx, f.scope("tenant"), &input).await?;
        tx.commit().await?;
        Ok::<_, Box<dyn std::error::Error>>(result)
    };
    let (first, second) = tokio::try_join!(submit(), submit())?;
    let ((Outcome::Applied(id), Outcome::Replayed(replay))
    | (Outcome::Replayed(replay), Outcome::Applied(id))) = (first, second)
    else {
        return Err("expected one reservation".into());
    };
    assert_eq!(id, replay);
    let pinned: (String,i64,i64,i32,bool) = query_as(
        "SELECT funding_kind,reserved_credit,allocation_revision,max_parallel,period_start=credit_period_start()
         FROM execution_root WHERE (application_id,id)=($1,$2)")
        .bind(f.id.0).bind(id.0).fetch_one(&f.pool).await?;
    assert_eq!(pinned, ("tenant".into(), 80, 2, 2, true));
    assert_eq!(balance(&f, id.0, id.0, ModelAttempts).await?, (10, 0, 0, 0));
    assert_eq!(liability(&f).await?, (80, 0));
    assert!(matches!(
        publish(&f, 3, 79, false).await?,
        AllocationWrite::BelowLiability
    ));
    publish(&f, 3, 100, true).await?;
    assert_eq!(admit(&f, &input).await?, Outcome::Replayed(id));
    input.request_digest = b"other";
    assert_eq!(admit(&f, &input).await?, Outcome::Conflict);
    assert_eq!(
        allocate(&f, id.0, id.0, &[child("task", 1)]).await?,
        Outcome::AllowanceExhausted
    );
    assert_eq!(close(&f, id.0).await?, Outcome::Applied(()));
    assert_eq!(liability(&f).await?, (0, 0));
    Ok(())
}

#[tokio::test]
async fn service_funding_stays_finite_and_never_debits_a_new_tenant_budget() -> TestResult {
    let f = Fixture::new(4, None).await?;
    configure(&f).await?;
    let mut input = submission(f.session("tenant").await?);
    input.profile.amounts.insert(Credit, 50);
    input.request.amounts.insert(Credit, 70);
    let Outcome::Applied(id) = admit(&f, &input).await? else {
        return Err("service admission failed".into());
    };
    let service: bool = query_scalar(
        "SELECT funding_kind='service' AND period_start IS NULL AND allocation_revision IS NULL
            AND NOT EXISTS(SELECT FROM credit_budget WHERE application_id=$1)
         FROM execution_root WHERE (application_id,id)=($1,$2)",
    )
    .bind(f.id.0)
    .bind(id.0)
    .fetch_one(&f.pool)
    .await?;
    assert!(service);
    assert_eq!(balance(&f, id.0, id.0, Credit).await?, (50, 0, 0, 0));
    let other = submission(f.session("tenant").await?);
    let Outcome::Applied(second) = admit(&f, &other).await? else {
        return Err("another session could not reuse the key".into());
    };
    assert_ne!(second, id);
    assert_eq!(
        balance(&f, second.0, second.0, Credit).await?,
        (60, 0, 0, 0)
    );
    publish(&f, 1, 100, false).await?;
    assert_eq!(close(&f, second.0).await?, Outcome::Applied(()));
    assert_eq!(
        allocate(&f, id.0, id.0, &[child("big", 51)]).await?,
        Outcome::AllocationExceeded(Credit)
    );
    let node = one(&f, id.0, id.0, child("fits", 50)).await?;
    assert_eq!(liability(&f).await?, (0, 0));
    assert_eq!(
        release(&f, id.0, node, Release::Completed).await?,
        Outcome::Applied(())
    );
    assert_eq!(close(&f, id.0).await?, Outcome::Applied(()));
    assert_eq!(liability(&f).await?, (0, 0));
    Ok(())
}

#[tokio::test]
async fn last_credit_race_returns_one_share_and_closes_one_hold() -> TestResult {
    let (f, root) = funded().await?;
    let scope = f.scope("tenant");
    let barrier = Barrier::new(2);
    let reserve = |key: &'static str| async {
        let mut tx = f.pool.begin().await?;
        barrier.wait().await;
        let result =
            allocate_children(&mut tx, scope, root, root, b"owner", &[child(key, 100)]).await?;
        tx.commit().await?;
        Ok::<_, Box<dyn std::error::Error>>(result)
    };
    let (left, right) = tokio::try_join!(reserve("a"), reserve("b"))?;
    let ((Outcome::Applied(nodes), Outcome::AllocationExceeded(Credit))
    | (Outcome::AllocationExceeded(Credit), Outcome::Applied(nodes))) = (left, right)
    else {
        return Err("expected only one funded child".into());
    };
    let winner = nodes[0];
    conserved(&f, root).await?;
    assert_eq!(balance(&f, root, root, Credit).await?, (0, 100, 0, 0));
    assert_eq!(liability(&f).await?, (100, 0));
    assert_eq!(close(&f, root).await?, Outcome::Busy);
    let give_back = || async {
        let mut tx = f.pool.begin().await?;
        barrier.wait().await;
        let result = release_child(&mut tx, scope, root, winner, Release::Cancelled).await?;
        tx.commit().await?;
        Ok::<_, Box<dyn std::error::Error>>(result)
    };
    assert!(matches!(
        tokio::try_join!(give_back(), give_back())?,
        (Outcome::Applied(()), Outcome::Replayed(()))
            | (Outcome::Replayed(()), Outcome::Applied(()))
    ));
    conserved(&f, root).await?;
    assert_eq!(balance(&f, root, root, Credit).await?, (100, 0, 0, 0));
    assert_eq!(balance(&f, root, winner, Credit).await?, (0, 0, 0, 100));
    assert_eq!(balance(&f, root, root, Tasks).await?, (9, 0, 1, 0));
    let counts: (i64, i64, i64) = query_as(
        "SELECT (SELECT count(*) FROM execution_node WHERE (application_id,root_id)=($1,$2)),
         (SELECT count(*) FROM execution_charge WHERE (application_id,root_id)=($1,$2)),
         (SELECT count(*) FROM credit_entry WHERE application_id=$1)",
    )
    .bind(f.id.0)
    .bind(root)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(counts, (2, 1, 0));
    assert_eq!(liability(&f).await?, (100, 0));
    let finish = || async {
        let mut tx = f.pool.begin().await?;
        barrier.wait().await;
        let result = close_root(&mut tx, scope, root).await?;
        tx.commit().await?;
        Ok::<_, Box<dyn std::error::Error>>(result)
    };
    assert!(matches!(
        tokio::try_join!(finish(), finish())?,
        (Outcome::Applied(()), Outcome::Replayed(()))
            | (Outcome::Replayed(()), Outcome::Applied(()))
    ));
    conserved(&f, root).await?;
    assert_eq!(liability(&f).await?, (0, 0));
    assert_eq!(
        allocate(&f, root, root, &[child("late", 1)]).await?,
        Outcome::Stopped
    );
    Ok(())
}

#[tokio::test]
async fn nested_workflows_race_for_local_credit_even_as_a_sibling_returns_its_share() -> TestResult
{
    let (f, root) = funded().await?;
    let mut task = child("member", 40);
    task.shares.extend([(WorkflowCalls, 2), (Descendants, 2)]);
    let sibling = child("sibling", 60);
    let Outcome::Applied(nodes) = allocate(&f, root, root, &[task, sibling]).await? else {
        return Err("batch refused".into());
    };
    let parent = nodes[0];
    let barrier = Barrier::new(3);
    let launch = |key: &'static str| async {
        let mut tx = f.pool.begin().await?;
        let flow = Child {
            kind: ChildKind::Workflow,
            ..child(key, 40)
        };
        barrier.wait().await;
        let result =
            allocate_children(&mut tx, f.scope("tenant"), root, parent, b"child", &[flow]).await?;
        tx.commit().await?;
        Ok::<_, Box<dyn std::error::Error>>(result)
    };
    let give_back = async {
        let mut tx = f.pool.begin().await?;
        barrier.wait().await;
        let result = release_child(
            &mut tx,
            f.scope("tenant"),
            root,
            nodes[1],
            Release::Completed,
        )
        .await?;
        tx.commit().await?;
        Ok::<_, Box<dyn std::error::Error>>(result)
    };
    let (left, right, result) = tokio::try_join!(launch("flow1"), launch("flow2"), give_back)?;
    assert_eq!(result, Outcome::Applied(()));
    let ((Outcome::Applied(ids), Outcome::AllocationExceeded(Credit))
    | (Outcome::AllocationExceeded(Credit), Outcome::Applied(ids))) = (left, right)
    else {
        return Err("expected one nested share".into());
    };
    conserved(&f, root).await?;
    assert_eq!(balance(&f, root, root, Credit).await?, (60, 40, 0, 0));
    assert_eq!(balance(&f, root, parent, Credit).await?, (0, 40, 0, 0));
    assert_eq!(balance(&f, root, root, Descendants).await?, (6, 1, 3, 0));
    assert_eq!(balance(&f, root, root, WorkflowCalls).await?, (0, 1, 1, 0));
    assert_eq!(liability(&f).await?, (100, 0));
    assert_eq!(
        allocate(&f, root, ids[0], &[child("deep", 1)]).await?,
        Outcome::DepthExceeded
    );
    assert_eq!(
        release(&f, root, parent, Release::Cancelled).await?,
        Outcome::Busy
    );
    assert_eq!(
        release(&f, root, ids[0], Release::Completed).await?,
        Outcome::Applied(())
    );
    assert_eq!(balance(&f, root, parent, Credit).await?, (40, 0, 0, 0));
    assert_eq!(
        release(&f, root, parent, Release::Cancelled).await?,
        Outcome::Applied(())
    );
    assert_eq!(balance(&f, root, root, Credit).await?, (100, 0, 0, 0));
    assert_eq!(balance(&f, root, root, Descendants).await?, (7, 0, 3, 0));
    assert_eq!(balance(&f, root, root, WorkflowCalls).await?, (1, 0, 1, 0));
    Ok(())
}

#[tokio::test]
async fn refused_batches_leave_no_debits_or_receipts_and_replay_cannot_regrant() -> TestResult {
    let (f, root) = funded().await?;
    let mut too_many = child("a", 50);
    too_many.shares.insert(ModelAttempts, 11);
    assert_eq!(
        allocate(&f, root, root, &[too_many, child("b", 50)]).await?,
        Outcome::AllocationExceeded(ModelAttempts)
    );
    assert_eq!(
        allocate(&f, root, root, &[child("a", i64::MAX), child("b", 1)]).await?,
        Outcome::Overflow
    );
    assert_eq!(
        allocate(&f, root, root, &[child("a", -1)]).await?,
        Outcome::InvalidLimits
    );
    assert_eq!(balance(&f, root, root, Credit).await?, (100, 0, 0, 0));
    let id = one(&f, root, root, child("a", 50)).await?;
    let other = Child {
        request_digest: b"changed",
        ..child("a", 40)
    };
    assert_eq!(allocate(&f, root, root, &[other]).await?, Outcome::Conflict);
    assert_eq!(
        release(&f, root, id, Release::Completed).await?,
        Outcome::Applied(())
    );
    assert_eq!(
        allocate(&f, root, root, &[child("a", 50)]).await?,
        Outcome::Replayed(vec![id])
    );
    assert_eq!(balance(&f, root, root, Credit).await?, (100, 0, 0, 0));
    assert_eq!(balance(&f, root, root, Descendants).await?, (9, 0, 1, 0));
    query(
        "UPDATE execution_allocation SET revision=$3
           WHERE (application_id,root_id,node_id,dimension)=($1,$2,$2,'tasks')",
    )
    .bind(f.id.0)
    .bind(root)
    .bind(i64::MAX)
    .execute(&f.pool)
    .await?;
    assert_eq!(
        allocate(&f, root, root, &[child("overflow", 5)]).await?,
        Outcome::Overflow
    );
    assert_eq!(balance(&f, root, root, Credit).await?, (100, 0, 0, 0));
    Ok(())
}

#[tokio::test]
async fn running_child_only_surrenders_explicitly_and_keeps_its_pending_liability() -> TestResult {
    let (f, root) = funded().await?;
    let node = one(&f, root, root, child("running", 60)).await?;
    let mut tx = f.pool.begin().await?;
    query("UPDATE execution_node SET state='running' WHERE (application_id,root_id,id)=($1,$2,$3)")
        .bind(f.id.0)
        .bind(root)
        .bind(node)
        .execute(&mut *tx)
        .await?;
    query("UPDATE execution_allocation SET pending=20,free=CASE WHEN node_id=$3 THEN free-20 ELSE free END,
           allocated_below=CASE WHEN node_id=$2 THEN allocated_below-20 ELSE allocated_below END
           WHERE (application_id,root_id,dimension)=($1,$2,'credit')")
        .bind(f.id.0).bind(root).bind(node).execute(&mut *tx).await?;
    tx.commit().await?;
    for reason in [Release::Completed, Release::Cancelled] {
        assert_eq!(release(&f, root, node, reason).await?, Outcome::Busy);
    }
    let revision =
        query_scalar("SELECT revision FROM execution_root WHERE (application_id,id)=($1,$2)")
            .bind(f.id.0)
            .bind(root)
            .fetch_one(&f.pool)
            .await?;
    let surrender = |authority_digest| Release::Surrender {
        authority_digest,
        revision,
    };
    assert_eq!(
        release(&f, root, node, surrender(b"other")).await?,
        Outcome::NotFound
    );
    assert_eq!(balance(&f, root, root, Credit).await?, (40, 40, 0, 0));
    assert_eq!(
        release(&f, root, node, surrender(b"child")).await?,
        Outcome::Applied(())
    );
    assert_eq!(
        release(&f, root, node, surrender(b"child")).await?,
        Outcome::Conflict
    );
    assert_eq!(balance(&f, root, node, Credit).await?, (0, 0, 0, 40));
    assert_eq!(balance(&f, root, root, Credit).await?, (80, 0, 0, 0));
    assert_eq!(liability(&f).await?, (100, 0));
    assert_eq!(close(&f, root).await?, Outcome::Busy);
    Ok(())
}

#[tokio::test]
async fn root_and_child_operations_hide_other_applications_tenants_and_actors() -> TestResult {
    let (f, root) = funded().await?;
    let node = one(&f, root, root, child("private", 10)).await?;
    let other = Fixture::new(1, None).await?;
    let mut tx = f.pool.begin().await?;
    assert_eq!(
        allocate_children(
            &mut tx,
            f.scope("tenant"),
            root,
            root,
            b"other",
            &[child("private", 10)]
        )
        .await?,
        Outcome::NotFound
    );
    for scope in [
        other.scope("tenant"),
        f.scope("foreign"),
        ActorScope {
            actor_id: "other",
            ..f.scope("tenant")
        },
    ] {
        assert_eq!(
            allocate_children(
                &mut tx,
                scope,
                root,
                root,
                b"owner",
                &[child("private", 10)]
            )
            .await?,
            Outcome::NotFound
        );
        assert_eq!(
            release_child(&mut tx, scope, root, node, Release::Cancelled).await?,
            Outcome::NotFound
        );
        assert_eq!(close_root(&mut tx, scope, root).await?, Outcome::NotFound);
    }
    tx.commit().await?;
    assert_eq!(balance(&f, root, root, Credit).await?, (90, 10, 0, 0));
    assert_eq!(liability(&f).await?, (100, 0));
    Ok(())
}

#[tokio::test]
async fn draining_parent_passes_unused_credit_to_the_open_root() -> TestResult {
    let (f, root) = funded().await?;
    let mut member = child("member", 60);
    member.shares.extend([(Tasks, 1), (Descendants, 1)]);
    let parent = one(&f, root, root, member).await?;
    let leaf = one(&f, root, parent, child("leaf", 50)).await?;
    query(
        "UPDATE execution_node SET state='draining',cancel_requested_at=clock_timestamp()
           WHERE (application_id,root_id,id)=($1,$2,$3)",
    )
    .bind(f.id.0)
    .bind(root)
    .bind(parent)
    .execute(&f.pool)
    .await?;
    assert_eq!(
        allocate(&f, root, parent, &[child("other", 1)]).await?,
        Outcome::Stopped
    );
    assert_eq!(
        release(&f, root, leaf, Release::Cancelled).await?,
        Outcome::Applied(())
    );
    assert_eq!(balance(&f, root, parent, Credit).await?, (10, 0, 0, 50));
    assert_eq!(balance(&f, root, root, Credit).await?, (90, 10, 0, 0));
    assert_eq!(
        release(&f, root, parent, Release::Cancelled).await?,
        Outcome::Applied(())
    );
    assert_eq!(balance(&f, root, root, Credit).await?, (100, 0, 0, 0));
    Ok(())
}

#[tokio::test]
async fn configured_defaults_do_not_enable_ordinary_admission() -> TestResult {
    use patina_store::{
        PolicyRefusal,
        runs::{AcceptRunOutcome, accept_run},
    };
    let f = Fixture::new(1, None).await?;
    configure(&f).await?;
    let session = f.session("tenant").await?;
    query("UPDATE application SET execution_policy_version='root-ledger-v1' WHERE id=$1")
        .bind(f.id.0)
        .execute(&f.pool)
        .await?;
    let input = serde_json::json!({"text":"test"});
    let admission = f.admission(session, "disabled", &[1; 32], &input);
    assert!(matches!(
        accept_run(&f.pool, &admission).await?,
        AcceptRunOutcome::PolicyRefused(PolicyRefusal::VersionUnavailable)
    ));
    assert!(
        !query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT FROM execution_root WHERE application_id=$1)"
        )
        .bind(f.id.0)
        .fetch_one(&f.pool)
        .await?
    );
    Ok(())
}

#[path = "ledger_provider.rs"]
mod provider;

#[path = "ledger_clock.rs"]
mod clock;
