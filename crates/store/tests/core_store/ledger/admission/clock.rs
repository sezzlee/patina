use super::*;
use chrono::{DateTime, TimeDelta, Utc};
use patina_store::ledger::{self, Transition, Wait};
use patina_store::ledger::{Limits, Release, release_child};

fn until() -> DateTime<Utc> {
    Utc::now() + TimeDelta::minutes(5)
}

fn claim(fence: i64) -> Transition {
    Transition::Claim {
        fence,
        until: until(),
        prepared: None,
    }
}

fn park(fence: i64, generation: Uuid, wait: Wait) -> Transition {
    Transition::Park {
        fence,
        generation,
        wait,
    }
}

async fn change(f: &Fixture, root: Uuid, node: Uuid, event: Transition) -> TestResult<Outcome<()>> {
    let mut tx = f.pool.begin().await?;
    let result = ledger::transition(&mut tx, f.scope("tenant"), root, node, event).await?;
    tx.commit().await?;
    Ok(result)
}

async fn apply(f: &Fixture, root: Uuid, node: Uuid, event: Transition) -> TestResult {
    assert_eq!(change(f, root, node, event).await?, Outcome::Applied(()));
    Ok(())
}

async fn phase(f: &Fixture, root: Uuid) -> TestResult<(bool, bool, i64, i64)> {
    Ok(query_as("SELECT running_since IS NOT NULL,human_since IS NOT NULL,execution_used_us,human_wait_used_us
        FROM execution_root WHERE (application_id,id)=($1,$2)").bind(f.id.0).bind(root).fetch_one(&f.pool).await?)
}

async fn configure(f: &Fixture) -> TestResult {
    query("UPDATE profile_revision SET deadline_ms=60000 WHERE profile_id=$1")
        .bind(&f.profile.0)
        .execute(&f.pool)
        .await?;
    query("UPDATE application SET root_max_depth=3,root_max_parallel=3,root_execution_limit_us=60000000,root_wall_limit_us=3600000000,root_max_model_attempts=10 WHERE id=$1").bind(f.id.0).execute(&f.pool).await?;
    Ok(())
}
async fn limited(limits: Limits) -> TestResult<(Fixture, Uuid)> {
    let f = Fixture::new(4, None).await?;
    configure(&f).await?;
    query("UPDATE application SET root_max_parallel=coalesce($2,3),root_wall_limit_us=coalesce($3,3600000000),root_human_wait_limit_us=$4 WHERE id=$1").bind(f.id.0).bind(limits.max_parallel).bind(limits.wall_us).bind(limits.human_wait_us).execute(&f.pool).await?;
    crate::run_messages::queue(&f).await?;
    let root = query_scalar("SELECT id FROM run WHERE application_id=$1")
        .bind(f.id.0)
        .fetch_one(&f.pool)
        .await?;
    Ok((f, root))
}
struct Branch<'a> {
    key: &'a str,
    max_parallel: Option<i32>,
    execution_us: Option<i64>,
    delegated: bool,
}
fn child(key: &str) -> Branch<'_> {
    Branch {
        key,
        max_parallel: None,
        execution_us: None,
        delegated: false,
    }
}
// Isolate clock transitions from the run driver. Each node inherits its parent's authority.
async fn one(f: &Fixture, root: Uuid, parent: Uuid, spec: Branch<'_>) -> TestResult<Uuid> {
    let id = Uuid::now_v7();
    let mut tx = f.pool.begin().await?;
    let mut authority=sqlx::query_scalar::<_,sqlx::types::Json<patina_runtime::authority::Authority>>("SELECT effective FROM execution_authority WHERE (application_id,root_id,node_id)=($1,$2,$3)").bind(f.id.0).bind(root).bind(parent).fetch_one(&mut *tx).await?;
    if spec.delegated {
        authority.subject = patina_runtime::authority::Subject::Delegate;
    }
    let digest = authority.digest()?;
    query("INSERT INTO execution_node(application_id,root_id,id,parent_id,kind,depth,admission_key,request_digest,state,depth_ceiling,parallel_ceiling,authority_digest,execution_limit_us,wall_deadline_at,run_id,delegation_id,admission_fence)
    SELECT n.application_id,n.root_id,$4,n.id,CASE WHEN $5 THEN 'delegate' ELSE 'task' END,n.depth+1,$6,n.request_digest,'open',n.depth_ceiling,least(n.parallel_ceiling,$7),$9,least(n.execution_limit_us,$8),n.wall_deadline_at,CASE WHEN $5 THEN n.run_id ELSE $4 END,CASE WHEN $5 THEN $4 END,r.fence
    FROM execution_node n JOIN run r ON (r.application_id,r.id)=(n.application_id,n.run_id)
    WHERE (n.application_id,n.root_id,n.id)=($1,$2,$3)").bind(f.id.0).bind(root).bind(parent).bind(id).bind(spec.delegated).bind(spec.key).bind(spec.max_parallel).bind(spec.execution_us).bind(&digest[..]).execute(&mut *tx).await?;
    query("INSERT INTO execution_authority(application_id,root_id,node_id,format_version,effective,authority_digest) VALUES ($1,$2,$3,2,$4,$5)").bind(f.id.0).bind(root).bind(id).bind(authority).bind(&digest[..]).execute(&mut *tx).await?;
    if !spec.delegated {
        let session = f.session("tenant").await?;
        query("INSERT INTO run(application_id,id,session_id,idempotency_key,request_digest,input,max_output_tokens,execution_policy_version,execution_node_id,execution_parent_run_id,deadline_ms)
 VALUES($1,$2,$3,'task',sha256('task'),'{}',128,'root-ledger-v2',$2,$4,60000)").bind(f.id.0).bind(id).bind(session.0).bind(parent).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(id)
}

#[tokio::test]
async fn preparation_conversion_and_limit_wait_share_one_slot() -> TestResult {
    let (f, root) = limited(Limits {
        max_parallel: Some(1),
        ..Limits::default()
    })
    .await?;
    let child = one(&f, root, root, child("task")).await?;
    let gate = Barrier::new(2);
    let reserve = async |node| {
        gate.wait().await;
        change(
            &f,
            root,
            node,
            Transition::Prepare {
                fence: 11,
                until: until(),
            },
        )
        .await
    };
    let (a, b) = tokio::join!(reserve(root), reserve(child));
    let (first, other) = match (a?, b?) {
        (Outcome::Applied(()), Outcome::Busy) => (root, child),
        (Outcome::Busy, Outcome::Applied(())) => (child, root),
        _ => return Err("slot was not exclusive".into()),
    };
    assert_eq!(phase(&f, root).await?, (false, false, 0, 0));
    apply(
        &f,
        root,
        first,
        Transition::Claim {
            fence: 12,
            until: until(),
            prepared: Some(11),
        },
    )
    .await?;
    assert_eq!(
        change(&f, root, first, Transition::Release { fence: 11 }).await?,
        Outcome::FenceLost
    );
    assert_eq!(change(&f, root, other, claim(1)).await?, Outcome::Busy);
    let generation = Uuid::now_v7();
    apply(
        &f,
        root,
        first,
        park(12, generation, Wait::Funding { retry_at: until() }),
    )
    .await?;
    assert!(phase(&f, root).await?.0);
    apply(&f, root, other, claim(1)).await?;
    assert_eq!(
        change(
            &f,
            root,
            first,
            Transition::Wake {
                generation: Uuid::now_v7()
            }
        )
        .await?,
        Outcome::FenceLost
    );
    apply(&f, root, first, Transition::Wake { generation }).await?;
    assert_eq!(change(&f, root, first, claim(13)).await?, Outcome::Busy);
    apply(&f, root, other, Transition::Complete { fence: 1 }).await?;
    apply(&f, root, first, claim(13)).await?;
    conserved(&f, root).await
}

#[tokio::test]
async fn expired_preparation_is_reclaimable_and_ancestor_limits_apply() -> TestResult {
    let (f, root) = limited(Limits::default()).await?;
    let mut spec = child("parent");
    spec.max_parallel = Some(1);
    spec.execution_us = Some(10_000_000);
    let parent = one(&f, root, root, spec).await?;
    let a = one(&f, root, parent, child("a")).await?;
    let b = one(&f, root, parent, child("b")).await?;
    apply(&f, root, parent, claim(1)).await?;
    apply(&f, root, parent, park(1, Uuid::now_v7(), Wait::Children)).await?;
    apply(
        &f,
        root,
        a,
        Transition::Prepare {
            fence: 8,
            until: until(),
        },
    )
    .await?;
    assert_eq!(change(&f, root, b, claim(1)).await?, Outcome::Busy);
    query("UPDATE execution_node SET slot_expires_at=clock_timestamp() WHERE (application_id,root_id,id)=($1,$2,$3)")
        .bind(f.id.0).bind(root).bind(a).execute(&f.pool).await?;
    apply(&f, root, b, claim(1)).await?;
    assert_eq!(
        change(
            &f,
            root,
            a,
            Transition::Claim {
                fence: 9,
                until: until(),
                prepared: Some(8)
            }
        )
        .await?,
        Outcome::FenceLost
    );
    apply(&f, root, root, claim(1)).await?;
    let mut tx = f.pool.begin().await?;
    let Outcome::Applied(deadline) = ledger::deadline(&mut tx, f.scope("tenant"), root, b).await?
    else {
        return Err("no deadline".into());
    };
    assert!((1..=10000).contains(&deadline.remaining_ms));
    query("UPDATE execution_root SET execution_used_us=11000000 WHERE (application_id,id)=($1,$2)")
        .bind(f.id.0)
        .bind(root)
        .execute(&mut *tx)
        .await?;
    assert_eq!(
        ledger::deadline(&mut tx, f.scope("tenant"), root, b).await?,
        Outcome::Stopped
    );
    assert!(matches!(
        ledger::deadline(&mut tx, f.scope("tenant"), root, root).await?,
        Outcome::Applied(_)
    ));
    tx.rollback().await?;
    Ok(())
}

#[tokio::test]
async fn overlapping_questions_pause_only_the_blocked_tree_and_expire_logically() -> TestResult {
    let (f, root) = limited(Limits::default()).await?;
    let a = one(&f, root, root, child("a")).await?;
    let b = one(&f, root, root, child("b")).await?;
    for node in [root, a, b] {
        apply(&f, root, node, claim(1)).await?;
    }
    apply(&f, root, root, park(1, Uuid::now_v7(), Wait::Children)).await?;
    let generation = Uuid::now_v7();
    apply(
        &f,
        root,
        a,
        park(
            1,
            generation,
            Wait::Human {
                expires_at: until(),
            },
        ),
    )
    .await?;
    let (running, paused, _, human) = phase(&f, root).await?;
    assert!(running && !paused && human == 0);
    apply(
        &f,
        root,
        b,
        park(
            1,
            Uuid::now_v7(),
            Wait::Human {
                expires_at: until(),
            },
        ),
    )
    .await?;
    let (running, paused, used, human) = phase(&f, root).await?;
    assert!(!running && paused && human == 0);
    query(
        "UPDATE execution_node n SET retry_at=r.human_since+interval '1 microsecond'
        FROM execution_root r WHERE (n.application_id,n.root_id,n.id)=($1,$2,$3)
        AND (r.application_id,r.id)=(n.application_id,n.root_id)",
    )
    .bind(f.id.0)
    .bind(root)
    .bind(a)
    .execute(&f.pool)
    .await?;
    assert_eq!(ledger::sweep(&f.pool, Some(f.id)).await?, 0);
    let (running, paused, after, human) = phase(&f, root).await?;
    assert!(running && !paused && after > used);
    assert_eq!(human, 1);
    apply(&f, root, a, Transition::Wake { generation }).await?;
    assert_eq!(phase(&f, root).await?.3, 1);
    apply(&f, root, a, claim(2)).await?;
    apply(
        &f,
        root,
        a,
        park(2, Uuid::now_v7(), Wait::Provider { retry_at: until() }),
    )
    .await?;
    assert!(phase(&f, root).await?.0);
    Ok(())
}

#[tokio::test]
async fn wall_and_cumulative_human_expiry_are_independent_and_sweep_skips_locked_roots()
-> TestResult {
    for (limits, reason) in [
        (
            Limits {
                wall_us: Some(10_000),
                ..Limits::default()
            },
            "wall",
        ),
        (
            Limits {
                human_wait_us: Some(0),
                ..Limits::default()
            },
            "human_wait",
        ),
    ] {
        let (f, root) = limited(limits).await?;
        if reason == "wall" {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        if reason == "human_wait" {
            apply(&f, root, root, claim(1)).await?;
            apply(
                &f,
                root,
                root,
                park(
                    1,
                    Uuid::now_v7(),
                    Wait::Human {
                        expires_at: until(),
                    },
                ),
            )
            .await?;
        }
        let mut tx = f.pool.begin().await?;
        assert_eq!(
            ledger::deadline(&mut tx, f.scope("tenant"), root, root).await?,
            Outcome::Stopped
        );
        assert_eq!(ledger::sweep(&f.pool, Some(f.id)).await?, 0);
        tx.commit().await?;
        assert_eq!(ledger::sweep(&f.pool, Some(f.id)).await?, 1);
        let stop: String = query_scalar(
            "SELECT stop_reason FROM execution_root WHERE (application_id,id)=($1,$2)",
        )
        .bind(f.id.0)
        .bind(root)
        .fetch_one(&f.pool)
        .await?;
        assert_eq!(stop, reason);
        assert_eq!(change(&f, root, root, claim(2)).await?, Outcome::Stopped);
        ledger::drain(&f.pool, f.scope("tenant"), root).await?;
        assert_eq!(close(&f, root).await?, Outcome::Replayed(()));
    }
    Ok(())
}

#[tokio::test]
async fn child_cancellation_fences_descendants_and_drains_only_that_branch() -> TestResult {
    let (f, root) = limited(Limits::default()).await?;
    let parent = child("parent");
    let parent = one(&f, root, root, parent).await?;
    let leaf = one(&f, root, parent, child("leaf")).await?;
    apply(
        &f,
        root,
        leaf,
        Transition::Prepare {
            fence: 3,
            until: until(),
        },
    )
    .await?;
    let mut tx = f.pool.begin().await?;
    assert_eq!(
        ledger::cancel(&mut tx, f.scope("other"), root, parent).await?,
        Outcome::NotFound
    );
    assert_eq!(
        ledger::cancel(&mut tx, f.scope("tenant"), root, parent).await?,
        Outcome::Applied(())
    );
    tx.commit().await?;
    assert_eq!(change(&f, root, leaf, claim(4)).await?, Outcome::Stopped);
    assert_eq!(
        ledger::drain(&f.pool, f.scope("tenant"), root).await?,
        Outcome::Applied(2)
    );
    assert_eq!(
        ledger::drain(&f.pool, f.scope("tenant"), root).await?,
        Outcome::Applied(0)
    );
    apply(&f, root, root, claim(1)).await?;
    conserved(&f, root).await
}

#[tokio::test]
async fn compatible_claim_converts_preparation_and_delivers_absolute_deadline() -> TestResult {
    use patina_store::{
        box_capacity::{BoxHosting, Dispatch, record_box_start_failure, release_box_preparation},
        execution::{self, WorkerRegistration},
    };
    let f = Fixture::new(4, None).await?;
    configure(&f).await?;
    query("UPDATE profile_revision SET settings=settings || '{\"sandboxMode\":\"always\"}' WHERE profile_id=$1 AND revision=1")
        .bind(&f.profile.0).execute(&f.pool).await?;
    crate::run_messages::queue(&f).await?;
    let id = RunId(
        query_scalar("SELECT id FROM run WHERE application_id=$1")
            .bind(f.id.0)
            .fetch_one(&f.pool)
            .await?,
    );
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    worker.heartbeat(&f.pool, 60000).await?;
    let dispatch = || {
        patina_store::test_support::dispatch_run(
            &f.pool,
            &worker,
            Some(f.id),
            60_000,
            120_000,
            Some(BoxHosting {
                max_lifetime_ms: 120_000,
                named_network: false,
            }),
        )
    };

    worker.expire(&f.pool).await?;
    assert!(matches!(dispatch().await?, Dispatch::Idle));
    worker.heartbeat(&f.pool, 60000).await?;
    let Dispatch::PrepareBox(first) = dispatch().await? else {
        return Err("no preparation".into());
    };
    record_box_start_failure(&f.pool, &first).await?;
    let Dispatch::PrepareBox(next) = dispatch().await? else {
        return Err("no replacement".into());
    };
    release_box_preparation(&f.pool, &first).await?;
    assert_eq!(phase(&f, id.0).await?, (false, false, 0, 0));
    let claimed =
        execution::claim_with_ready_box(&f.pool, &worker, Some(f.id), 60_000, 120_000, next)
            .await?
            .ok_or("no claim")?;
    let deadline = claimed.effective_deadline.ok_or("no effective deadline")?;
    assert!(query_scalar::<_,bool>("SELECT r.execution_deadline_at=$3 AND n.slot_fence=r.fence
        AND n.slot_state='running' AND n.slot_expires_at=r.lease_expires_at
        FROM run r JOIN execution_node n ON (n.application_id,n.id)=(r.application_id,r.execution_node_id)
        WHERE (r.application_id,r.id)=($1,$2)").bind(f.id.0).bind(id.0).bind(deadline).fetch_one(&f.pool).await?);
    assert_eq!(
        execution::renew_lease(&f.pool, claimed.fence, 30_000).await?,
        execution::LeaseState::Active
    );
    let done = execution::Finished::Succeeded(patina_contracts::v1::RunResult::Text {
        text: "done".into(),
        citations: Vec::new(),
    });
    assert_eq!(
        execution::finish_run(&f.pool, claimed.fence, done).await?,
        execution::FinishState::Finished
    );
    assert!(!phase(&f, id.0).await?.0);
    assert_eq!(close(&f, id.0).await?, Outcome::Applied(()));
    Ok(())
}

#[tokio::test]
async fn lead_completion_keeps_admitted_child_running_and_delegate_borrows_its_slot() -> TestResult
{
    let (f, root) = limited(Limits {
        max_parallel: Some(1),
        ..Limits::default()
    })
    .await?;
    let spec = child("task");
    let task = one(&f, root, root, spec).await?;
    apply(&f, root, root, claim(1)).await?;
    apply(&f, root, root, Transition::Complete { fence: 1 }).await?;
    assert_eq!(close(&f, root).await?, Outcome::Busy);
    apply(&f, root, task, claim(2)).await?;
    let delegate = one(
        &f,
        root,
        task,
        Branch {
            delegated: true,
            ..child("delegate")
        },
    )
    .await?;
    assert_eq!(
        change(&f, root, delegate, claim(1)).await?,
        Outcome::FenceLost
    );
    apply(&f, root, delegate, claim(2)).await?;
    assert_eq!(
        query_scalar::<_, i64>(
            "SELECT count(*) FROM execution_node WHERE (application_id,root_id)=($1,$2)
        AND slot_state IS NOT NULL"
        )
        .bind(f.id.0)
        .bind(root)
        .fetch_one(&f.pool)
        .await?,
        1
    );
    apply(&f, root, delegate, Transition::Complete { fence: 2 }).await?;
    release(&f, root, delegate, Release::Completed).await?;
    apply(&f, root, task, Transition::Complete { fence: 2 }).await?;
    release(&f, root, task, Release::Completed).await?;
    assert_eq!(close(&f, root).await?, Outcome::Applied(()));
    Ok(())
}

#[tokio::test]
async fn absolute_wall_expiry_ends_an_open_pause_at_the_wall() -> TestResult {
    let (f, root) = limited(Limits {
        wall_us: Some(10_000),
        ..Limits::default()
    })
    .await?;
    query("UPDATE execution_root SET human_since=admitted_at WHERE (application_id,id)=($1,$2)")
        .bind(f.id.0)
        .bind(root)
        .execute(&f.pool)
        .await?;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    assert_eq!(ledger::sweep(&f.pool, Some(f.id)).await?, 1);
    assert_eq!(phase(&f, root).await?, (false, false, 0, 10_000));
    Ok(())
}

#[tokio::test]
async fn root_and_child_operations_hide_other_applications_tenants_and_actors() -> TestResult {
    let (f, root) = limited(Limits::default()).await?;
    let node = one(&f, root, root, child("private")).await?;
    let other = Fixture::new(1, None).await?;
    let before = balance(&f, root, root, ModelAttempts).await?;
    let mut tx = f.pool.begin().await?;
    for scope in [
        other.scope("tenant"),
        f.scope("foreign"),
        ActorScope {
            actor_id: "other",
            ..f.scope("tenant")
        },
    ] {
        assert_eq!(
            ledger::deadline(&mut tx, scope, root, node).await?,
            Outcome::NotFound
        );
        assert_eq!(
            release_child(&mut tx, scope, root, node, Release::Cancelled).await?,
            Outcome::NotFound
        );
        assert_eq!(close_root(&mut tx, scope, root).await?, Outcome::NotFound);
    }
    tx.commit().await?;
    assert_eq!(balance(&f, root, root, ModelAttempts).await?, before);
    Ok(())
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
