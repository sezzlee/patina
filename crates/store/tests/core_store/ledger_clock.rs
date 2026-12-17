use super::*;
use chrono::{DateTime, TimeDelta, Utc};
use patina_store::ledger::{self, Transition, Wait};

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

async fn limited(limits: Limits) -> TestResult<(Fixture, Uuid)> {
    let f = Fixture::new(4, None).await?;
    configure(&f).await?;
    let mut input = submission(f.session("tenant").await?);
    input.request = limits;
    let Outcome::Applied(id) = admit(&f, &input).await? else {
        return Err("root refused".into());
    };
    Ok((f, id.0))
}

#[tokio::test]
async fn preparation_conversion_and_funding_wait_share_one_slot() -> TestResult {
    let (f, root) = limited(Limits {
        max_parallel: Some(1),
        ..Limits::default()
    })
    .await?;
    let child = one(&f, root, root, child("task", 10)).await?;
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
    let (f, root) = funded().await?;
    let mut spec = child("parent", 60);
    spec.shares.extend([(Tasks, 2), (Descendants, 2)]);
    spec.max_parallel = Some(1);
    spec.execution_us = Some(10_000_000);
    let parent = one(&f, root, root, spec).await?;
    let a = one(&f, root, parent, child("a", 20)).await?;
    let b = one(&f, root, parent, child("b", 20)).await?;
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
    let (f, root) = funded().await?;
    let a = one(&f, root, root, child("a", 20)).await?;
    let b = one(&f, root, root, child("b", 20)).await?;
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
                wall_us: Some(1),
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
    let (f, root) = funded().await?;
    let mut parent = child("parent", 60);
    parent.shares.extend([(Tasks, 1), (Descendants, 1)]);
    let parent = one(&f, root, root, parent).await?;
    let leaf = one(&f, root, parent, child("leaf", 10)).await?;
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
    assert_eq!(balance(&f, root, root, Credit).await?, (100, 0, 0, 0));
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
    let session = f.session("tenant").await?;
    let Outcome::Applied(id) = admit(&f, &submission(session)).await? else {
        return Err("admission refused".into());
    };
    query("INSERT INTO run(application_id,id,session_id,idempotency_key,request_digest,input,max_output_tokens,
        execution_policy_version,execution_node_id,deadline_ms)
        VALUES ($1,$2,$3,'ledger',sha256('request'::bytea),'{}',128,'root-ledger-v1',$2,60000)")
        .bind(f.id.0).bind(id.0).bind(session.0).execute(&f.pool).await?;
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    worker.heartbeat(&f.pool, 60000).await?;
    let dispatch = || {
        execution::dispatch_run(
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

    query("UPDATE worker_registration SET adapters=jsonb_set(adapters,'{patina,executionPolicyVersions}','[]') WHERE instance_id=$1").bind(worker.instance_id).execute(&f.pool).await?;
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
    let mut spec = child("task", 40);
    spec.shares.insert(Descendants, 1);
    let task = one(&f, root, root, spec).await?;
    apply(&f, root, root, claim(1)).await?;
    apply(&f, root, root, Transition::Complete { fence: 1 }).await?;
    assert_eq!(close(&f, root).await?, Outcome::Busy);
    apply(&f, root, task, claim(2)).await?;
    let delegate = one(
        &f,
        root,
        task,
        Child {
            kind: ChildKind::Delegate,
            ..child("delegate", 10)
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
    let f = Fixture::new(4, None).await?;
    let root = Uuid::now_v7();
    query("WITH admitted AS (
        INSERT INTO execution_root(application_id,id,tenant_id,actor_id,kind,policy_version,policy_digest,
           funding_kind,reserved_credit,admitted_at,wall_deadline_at,human_since,execution_limit_us,max_depth,max_parallel)
        VALUES($1,$2,'tenant','actor','run','root-ledger-v1',sha256('wall'::bytea),'service',10,
           now()-interval '10 seconds',now()-interval '1 second',now()-interval '5 seconds',60000000,1,1)
        RETURNING application_id,id)
        INSERT INTO execution_node(application_id,root_id,id,kind,depth,admission_key,request_digest,
           run_id,state,wait_kind,wait_generation,retry_at,depth_ceiling,parallel_ceiling,authority_digest)
        SELECT application_id,id,id,'run',0,'test',sha256('wall'::bytea),id,'open','human',uuidv7(),
            now()+interval '1 hour',1,1,sha256('owner'::bytea) FROM admitted")
        .bind(f.id.0).bind(root).execute(&f.pool).await?;
    assert_eq!(ledger::sweep(&f.pool, Some(f.id)).await?, 1);
    assert_eq!(phase(&f, root).await?, (false, false, 0, 4_000_000));
    Ok(())
}
