use super::*;

#[tokio::test]
async fn shared_usd_ceiling_resumes_a_lone_child() -> TestResult {
    let t = Tree::new(Kind::Assignment).await?;
    let member = t.member_run().await?;
    let pool = &t.f.pool;
    let receipt = t.send(member, request(member, 1)).await?;

    assert_eq!(
        t.observe(receipt, Some(110)).await?,
        Outcome::Applied(Settlement { estimated: false })
    );
    assert_eq!(
        park(pool, member, LimitReason::Usd, None).await?,
        Parked::Parked
    );
    assert_eq!(t.top_up("grant", 20).await?, Resume::Accepted);
    assert!(matches!(Tree::claim(&t.f).await?,SpawnParent::Run(r) if r.run_id==member.run_id));
    Ok(())
}

#[tokio::test]
async fn shared_budget_resume_leaves_provider_wait_to_operator() -> TestResult {
    use patina_store::limit_waits::{Authority as ResumeAuthority, resume_with_authority};
    for lead_limited in [false, true] {
        let t = Tree::new(Kind::Assignment).await?;
        let root = t.lead_run();
        let member = t.member_run().await?;
        let (provider_wait, spending) = if lead_limited {
            (root, member)
        } else {
            (member, root)
        };
        let pool = &t.f.pool;
        let scope = t.f.scope("tenant");
        assert_eq!(
            park(pool, provider_wait, LimitReason::ProviderCredit, None).await?,
            Parked::Parked
        );
        let receipt = t.send(spending, request(spending, 1)).await?;
        t.observe(receipt, Some(99)).await?;
        assert_eq!(
            park(pool, spending, LimitReason::Usd, None).await?,
            Parked::Parked
        );
        let empty = ResumeRunRequest {
            extra_usd: None,
            extra_model_calls: None,
        };
        assert_eq!(
            resume(
                pool,
                scope,
                root.run_id,
                "grant",
                ResumeRunRequest {
                    extra_usd: Some(10.0),
                    ..empty
                }
            )
            .await?,
            Resume::Accepted
        );
        assert_eq!(
            resume(pool, scope, provider_wait.run_id, "probe", empty).await?,
            Resume::OperatorRequired
        );
        assert_eq!(
            resume_with_authority(
                pool,
                scope,
                provider_wait.run_id,
                "probe",
                empty,
                ResumeAuthority::Operator
            )
            .await?,
            Resume::Accepted
        );
    }
    Ok(())
}

#[tokio::test]
async fn shared_budget_team_clock_tracks_human_wait_when_other_work_is_limited() -> TestResult {
    use ledger::{Transition, Wait, transition};
    let t = Tree::new(Kind::Assignment).await?;
    let root = t.lead_run();
    let member = t.member_run().await?;
    let pool = &t.f.pool;
    let scope = t.f.scope("tenant");
    let generation = Uuid::now_v7();
    let mut tx = pool.begin().await?;
    let human = Transition::Park {
        fence: i64::from(member.fence),
        generation,
        wait: Wait::Human {
            expires_at: chrono::Utc::now() + chrono::TimeDelta::minutes(5),
        },
    };
    assert_eq!(
        transition(&mut tx, scope, t.id, member.run_id.0, human).await?,
        Outcome::Applied(())
    );
    tx.commit().await?;
    let clock = || {
        sqlx::query_as::<_,(bool,bool,i64,i64,chrono::DateTime<chrono::Utc>)>(
        "SELECT running_since IS NOT NULL,human_since IS NOT NULL,execution_used_us,human_wait_used_us,wall_deadline_at
          FROM execution_root WHERE (application_id,id)=($1,$2)").bind(t.f.id.0).bind(t.id).fetch_one(pool)
    };
    let before = clock().await?;
    assert!(before.0 && !before.1);
    assert_eq!(
        park(pool, root, LimitReason::ProviderCredit, None).await?,
        Parked::Parked
    );
    let paused = clock().await?;
    assert!(!paused.0 && paused.1);
    let mut tx = pool.begin().await?;
    assert_eq!(
        transition(
            &mut tx,
            scope,
            t.id,
            member.run_id.0,
            Transition::Wake { generation }
        )
        .await?,
        Outcome::Applied(())
    );
    tx.commit().await?;
    let after = clock().await?;
    assert!(after.0 && !after.1);
    assert_eq!(after.2, paused.2);
    assert!(after.3 > before.3);
    assert_eq!(after.4, before.4);
    Ok(())
}

#[tokio::test]
async fn shared_budget_grant_before_sibling_parks_does_not_strand_its_continuation() -> TestResult {
    let t = Tree::new(Kind::Assignment).await?;
    let root = t.lead_run();
    let member = t.member_run().await?;
    let pool = &t.f.pool;
    let receipt = t.send(root, request(root, 1)).await?;
    t.observe(receipt, Some(99)).await?;
    assert!(matches!(
        checkpoint(pool, member, request(member, 1)).await?,
        Outcome::AllocationExceeded(Dimension::Usd)
    ));
    assert_eq!(
        park(pool, root, LimitReason::Usd, None).await?,
        Parked::Parked
    );
    assert_eq!(
        resume(
            pool,
            t.f.scope("tenant"),
            root.run_id,
            "grant",
            ResumeRunRequest {
                extra_usd: Some(5.0),
                extra_model_calls: None
            }
        )
        .await?,
        Resume::Accepted
    );
    assert_eq!(
        park(pool, member, LimitReason::Usd, None).await?,
        Parked::Parked
    );
    let queued: bool = query_scalar(
        "SELECT status='queued' AND limit_wait IS NULL FROM run WHERE (application_id,id)=($1,$2)",
    )
    .bind(t.f.id.0)
    .bind(member.run_id.0)
    .fetch_one(pool)
    .await?;
    assert!(queued);
    Ok(())
}

#[tokio::test]
async fn shared_budget_only_root_can_extend_shared_attempts_for_a_waiting_member() -> TestResult {
    let t = Tree::new(Kind::Assignment).await?;
    let pool = &t.f.pool;
    let member = t.member_run().await?;
    query("INSERT INTO execution_allocation(application_id,root_id,node_id,dimension,ceiling,granted,free)
        VALUES($1,$2,$2,'model_attempts',1,1,1)").bind(t.f.id.0).bind(t.id).execute(pool).await?;
    let first = t.send(member, request(member, 1)).await?;
    t.observe(first, Some(4)).await?;
    let Outcome::Applied(Checkpoint::Pending(d)) =
        checkpoint(pool, member, request(member, 2)).await?
    else {
        return Err("missing decision".into());
    };
    assert!(matches!(
        authorize(pool, &d).await?,
        Outcome::AllocationExceeded(Dimension::ModelAttempts)
    ));
    assert_eq!(
        park(pool, member, LimitReason::ModelCalls, None).await?,
        Parked::Parked
    );
    let grant = ResumeRunRequest {
        extra_usd: None,
        extra_model_calls: Some(2),
    };
    let scope = t.f.scope("tenant");
    assert_eq!(
        resume(pool, scope, member.run_id, "calls", grant).await?,
        Resume::InvalidDelta
    );
    assert_eq!(
        resume(pool, scope, RunId(t.id), "calls", grant).await?,
        Resume::Accepted
    );
    let SpawnParent::Run(resumed) = Tree::claim(&t.f).await? else {
        return Err("missing member".into());
    };
    assert_eq!(resumed.run_id, member.run_id);
    let second = t.send(resumed, request(resumed, 2)).await?;
    t.observe(second, Some(4)).await?;
    let view = resource_snapshot(pool, Reader::Actor(scope), t.id, None)
        .await?
        .ok_or("missing view")?;
    assert_eq!(view.resources.work.remaining_model_attempts, Some(1));
    assert_eq!(view.resources.spend.root.usd.to_bits(), 10_f64.to_bits());
    Ok(())
}
