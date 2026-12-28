use super::*;

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "Trace both dispatched calls and each idempotent ceiling increase through settlement"
)]
async fn shared_usd_overshoot_blocks_spawns_and_dispatch_but_keeps_inflight_usage() -> TestResult {
    let t = Tree::new(Kind::Assignment).await?;
    let root = t.lead_run();
    let member = t.member_run().await?;
    let pool = &t.f.pool;
    let first = t.send(root, request(root, 1)).await?;
    let second = t.send(member, request(member, 1)).await?;
    let Outcome::Applied(Checkpoint::Pending(d)) =
        checkpoint(pool, member, request(member, 2)).await?
    else {
        return Err("decision refused".into());
    };
    let Outcome::Applied(unsent) = authorize(pool, &d).await? else {
        return Err("authorization refused".into());
    };
    assert_eq!(
        t.observe(first, Some(104)).await?,
        Outcome::Applied(Settlement { estimated: false })
    );
    assert_eq!(
        dispatch(pool, member, unsent).await?,
        Outcome::AllocationExceeded(Dimension::Usd)
    );
    assert_eq!(
        t.submit(t.parent, &[t.request(1)]).await?,
        Outcome::AllocationExceeded(Dimension::Usd)
    );
    assert_eq!(
        park(pool, root, LimitReason::Usd, None).await?,
        Parked::Parked
    );
    assert_eq!(
        t.observe(second, Some(6)).await?,
        Outcome::Applied(Settlement { estimated: false })
    );
    let scope = t.f.scope("tenant");
    for (run, cost) in [(root, "105"), (member, "7")] {
        let view = resource_snapshot(pool, Reader::Actor(scope), run.run_id.0, None)
            .await?
            .ok_or("missing view")?;
        assert_eq!(view.resources.spend.root.usd.to_bits(), 112_f64.to_bits());
        assert_eq!(
            view.resources.spend.overshoot_usd.to_bits(),
            12_f64.to_bits()
        );
        assert_eq!(view.root_limit, Some(LimitReason::Usd));
        assert_eq!(
            view.resources
                .spend
                .root
                .tokens
                .api_key
                .unwrap()
                .input_tokens,
            110
        );
        assert_eq!(view.resources.spend.node.usd.to_string(), cost);
        let charges = ledger::charges(pool, t.f.id, run.run_id.0).await?;
        let charge = charges
            .iter()
            .find(|c| c.cost_usd.is_some())
            .ok_or("missing settlement")?;
        assert_eq!(charge.cost_usd.as_deref(), Some(cost));
    }
    assert_eq!(
        park(pool, member, LimitReason::Usd, None).await?,
        Parked::Parked
    );
    let grant = ResumeRunRequest {
        extra_usd: Some(20.0),
        extra_model_calls: None,
    };
    assert_eq!(
        resume(pool, scope, member.run_id, "grant", grant).await?,
        Resume::InvalidDelta
    );
    assert_eq!(
        resume(
            pool,
            scope,
            root.run_id,
            "grant",
            ResumeRunRequest {
                extra_usd: None,
                ..grant
            }
        )
        .await?,
        Resume::InvalidDelta
    );
    let amend = || resume(pool, scope, root.run_id, "grant", grant);
    let (a, b) = tokio::try_join!(amend(), amend())?;
    assert!(matches!(
        (a, b),
        (Resume::Accepted, Resume::Replayed) | (Resume::Replayed, Resume::Accepted)
    ));
    let queued:i64=query_scalar("SELECT count(*) FROM run WHERE application_id=$1 AND status='queued' AND limit_wait IS NULL").bind(t.f.id.0).fetch_one(pool).await?;
    assert_eq!(queued, 2);
    let view = resource_snapshot(pool, Reader::Actor(scope), t.id, None)
        .await?
        .ok_or("missing root")?;
    assert_eq!(view.resources.spend.max_usd, Some(120.0));
    assert_eq!(view.resources.spend.overshoot_usd.to_bits(), 0);
    assert_eq!(view.resources.spend.root.usd.to_bits(), 112_f64.to_bits());
    Ok(())
}

#[tokio::test]
async fn shared_budget_recovers_an_unknown_send_and_bills_late_evidence_once() -> TestResult {
    let t = Tree::new(Kind::Assignment).await?;
    let member = t.member_run().await?;
    let receipt = t.send(member, request(member, 1)).await?;
    let pool = &t.f.pool;
    query("UPDATE run SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE (application_id,id)=($1,$2)")
        .bind(t.f.id.0).bind(member.run_id.0).execute(pool).await?;
    assert_eq!(
        patina_store::execution::recover_ledger_runs(pool, Some(t.f.id)).await?,
        1
    );
    let estimate = resource_snapshot(pool, Reader::Actor(t.f.scope("tenant")), t.id, None)
        .await?
        .ok_or("missing recovered root")?
        .resources
        .spend
        .root;
    assert_eq!(estimate.estimated_usd.to_bits(), 1_f64.to_bits());
    assert_eq!(estimate.usd.to_bits(), estimate.estimated_usd.to_bits());
    let scope = t.f.scope("tenant");
    let Outcome::Replayed(reloaded) = find_receipt(pool, scope, t.id, receipt.id()).await? else {
        return Err("lost receipt".into());
    };
    assert_eq!(
        t.observe(reloaded, Some(6)).await?,
        Outcome::Applied(Settlement { estimated: false })
    );
    assert_eq!(
        t.observe(receipt, Some(88)).await?,
        Outcome::Replayed(Settlement { estimated: false })
    );
    let view = resource_snapshot(pool, Reader::Actor(scope), t.id, None)
        .await?
        .ok_or("missing root")?;
    assert_eq!(view.resources.work.used_model_attempts, Some(1));
    assert_eq!(view.resources.work.used_model_turns, Some(1));
    assert_eq!(view.resources.spend.root.usd.to_bits(), 7_f64.to_bits());
    Ok(())
}

#[tokio::test]
async fn empty_usage_after_server_error_counts_only_against_configured_limits() -> TestResult {
    for (max, monthly, expected) in [
        (None, None, None),
        (Some(2), None, Some(Dimension::Usd)),
        (None, Some(2), Some(Dimension::ApplicationBudget)),
    ] {
        let t = Tree::new(Kind::Delegate).await?;
        let pool = &t.f.pool;
        query("UPDATE execution_root SET max_usd=$3 WHERE (application_id,id)=($1,$2)")
            .bind(t.f.id.0)
            .bind(t.id)
            .bind(max)
            .execute(pool)
            .await?;
        query("UPDATE application SET monthly_budget_usd=$2 WHERE id=$1")
            .bind(t.f.id.0)
            .bind(monthly)
            .execute(pool)
            .await?;
        let run = t.lead_run();
        let mut req = request(run, 1);
        req.recovery_input = Some(2);
        let receipt = t.send(run, req).await?;
        // A 5xx after dispatch follows finish_error's empty-usage path.
        let result = settle_for_worker(
            pool,
            receipt,
            Observation::Usage {
                usage: &ModelCallUsage::default(),
                search: WebSearchUsage::default(),
                estimated_output: None,
                completion: Completion::default(),
                response: None,
            },
        )
        .await?;
        if let Some(limit) = expected {
            assert_eq!(result, Outcome::AllocationExceeded(limit));
            assert!(
                matches!(checkpoint(pool,run,request(run,2)).await?,Outcome::AllocationExceeded(d) if d==limit)
            );
        } else {
            assert!(matches!(result,Outcome::Applied(s) if s.estimated));
            assert!(matches!(
                checkpoint(pool, run, request(run, 2)).await?,
                Outcome::Applied(Checkpoint::Pending(_))
            ));
        }
        let view = resource_snapshot(pool, Reader::Actor(t.f.scope("tenant")), t.id, None)
            .await?
            .ok_or("missing root")?
            .resources
            .spend;
        assert_eq!(view.root.usd.to_bits(), 2_f64.to_bits());
        assert_eq!(view.root.estimated_usd.to_bits(), 2_f64.to_bits());
        assert_eq!(
            view.application_budget.map(|b| b.spent_usd),
            monthly.map(f64::from)
        );
        if let Some(limit) = expected {
            let reason = if limit == Dimension::Usd {
                LimitReason::Usd
            } else {
                LimitReason::ApplicationBudget
            };
            assert_eq!(park(pool, run, reason, None).await?, Parked::Parked);
            assert_eq!(
                patina_store::limit_waits::maintain(pool, Some(t.f.id), 1).await?,
                0
            );
        }
        assert!(matches!(t.observe(receipt,Some(0)).await?,Outcome::Applied(s) if !s.estimated));
        let exact = resource_snapshot(pool, Reader::Actor(t.f.scope("tenant")), t.id, None)
            .await?
            .ok_or("missing corrected root")?
            .resources
            .spend;
        assert_eq!(exact.root.estimated_usd.to_bits(), 0);
        assert_eq!(exact.root.usd.to_bits(), 1_f64.to_bits());
        if expected.is_some() {
            assert_eq!(
                patina_store::limit_waits::maintain(pool, Some(t.f.id), 1).await?,
                1
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn shared_budget_workflow_siblings_settle_concurrently_and_pause_one_clock() -> TestResult {
    let t = Tree::new(Kind::Attempt).await?;
    let pool = &t.f.pool;
    assert!(matches!(
        t.submit(t.parent, &[t.request(0), t.request(1)]).await?,
        Outcome::Applied(_)
    ));
    let SpawnParent::Run(a) = Tree::claim(&t.f).await? else {
        return Err("missing claim".into());
    };
    let SpawnParent::Run(b) = Tree::claim(&t.f).await? else {
        return Err("missing claim".into());
    };
    let huge = request(a, 1);
    let first = t.send(a, huge).await?;
    let second = t.send(b, request(b, 1)).await?;
    let (first_result, second_result) =
        tokio::try_join!(t.observe(first, Some(59)), t.observe(second, Some(60)))?;
    assert_eq!(
        first_result,
        Outcome::Applied(Settlement { estimated: false })
    );
    assert_eq!(
        second_result,
        Outcome::Applied(Settlement { estimated: false })
    );
    let spend = resource_snapshot(pool, Reader::Actor(t.f.scope("tenant")), t.id, None)
        .await?
        .ok_or("missing root")?
        .resources
        .spend;
    assert_eq!(spend.overshoot_usd.to_bits(), 21_f64.to_bits());
    let paused: bool = query_scalar(
        "SELECT running_since IS NULL AND human_since IS NULL AND execution_used_us>0
       FROM execution_root WHERE (application_id,id)=($1,$2)",
    )
    .bind(t.f.id.0)
    .bind(t.id)
    .fetch_one(pool)
    .await?;
    assert!(paused);
    for run in [a, b] {
        assert_eq!(
            park(pool, run, LimitReason::Usd, None).await?,
            Parked::Parked
        );
    }
    let grant = |key, amount| {
        patina_store::limit_waits::resume_workflow_root(
            pool,
            t.f.scope("tenant"),
            WorkflowId(t.id),
            key,
            usd(amount),
        )
    };
    let queued = || {
        query_scalar::<_,i64>("SELECT count(*) FROM run WHERE (application_id,execution_root_id)=($1,$2) AND status='queued'").bind(t.f.id.0).bind(t.id).fetch_one(pool)
    };
    assert_eq!(
        grant("exact", 21).await?,
        Resume::WaitingOnUsd { replayed: false }
    );
    assert_eq!(
        grant("exact", 21).await?,
        Resume::WaitingOnUsd { replayed: true }
    );
    let view = resource_snapshot(pool, Reader::Actor(t.f.scope("tenant")), a.run_id.0, None)
        .await?
        .ok_or("missing attempt")?;
    assert_eq!(view.resources.spend.overshoot_usd.to_bits(), 0);
    assert_eq!(view.root_limit, Some(LimitReason::Usd));
    assert_eq!(queued().await?, 0);
    assert_eq!(grant("grant", 10).await?, Resume::Accepted);
    assert_eq!(grant("grant", 10).await?, Resume::Replayed);
    assert_eq!(queued().await?, 2);

    Ok(())
}
