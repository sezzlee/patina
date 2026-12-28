use super::*;

impl Tree {
    async fn overspend_four(&self) -> TestResult {
        let root = self.lead_run();
        let first = self.send(root, request(root, 1)).await?;
        self.observe(first, Some(89)).await?;
        let view = resource_snapshot(
            &self.f.pool,
            Reader::Actor(self.f.scope("tenant")),
            self.id,
            None,
        )
        .await?
        .ok_or("missing view")?;
        assert_eq!(view.resources.spend.root.usd.to_bits(), 90_f64.to_bits());
        let last = self.send(root, request(root, 2)).await?;
        self.observe(last, Some(13)).await?;
        assert_eq!(
            park(&self.f.pool, root, LimitReason::Usd, None).await?,
            Parked::Parked
        );
        Ok(())
    }

    async fn balance(&self) -> TestResult<(i64, i64, i64, bool)> {
        Ok(sqlx::query_as(
            "SELECT e.max_usd::bigint, (execution_spend(e.application_id,e.id,e.id)#>>'{root,usd}')::bigint,
            (execution_spend(e.application_id,e.id,e.id)->>'overshootUsd')::bigint,
            r.status='waiting_mcp_task' AND r.limit_wait->>'reason'='usd'
            FROM execution_root e
            JOIN run r ON (r.application_id,r.id)=(e.application_id,e.id)
            WHERE (e.application_id,e.id)=($1,$2)",
        )
        .bind(self.f.id.0)
        .bind(self.id)
        .fetch_one(&self.f.pool)
        .await?)
    }
}

#[tokio::test]
async fn shared_budget_payoff_leaves_only_the_remainder_and_wakes_once() -> TestResult {
    let t = Tree::new(Kind::Delegate).await?;
    t.overspend_four().await?;
    assert_eq!(t.top_up("grant", 50).await?, Resume::Accepted);
    assert_eq!(t.top_up("grant", 50).await?, Resume::Replayed);
    let view = resource_snapshot(&t.f.pool, Reader::Actor(t.f.scope("tenant")), t.id, None)
        .await?
        .ok_or("missing root")?;
    assert_eq!(view.resources.spend.max_usd, Some(150.0));
    assert_eq!(view.resources.spend.root.usd.to_bits(), 104_f64.to_bits());
    assert!(view.exhaustion.is_none());
    let queued:i64=query_scalar("SELECT count(*) FROM run_event WHERE (application_id,run_id)=($1,$2) AND payload->>'status'='queued'").bind(t.f.id.0).bind(t.id).fetch_one(&t.f.pool).await?;
    assert_eq!(queued, 1);
    Ok(())
}

#[tokio::test]
async fn shared_budget_partial_payoff_commits_three_and_keeps_the_wait() -> TestResult {
    let t = Tree::new(Kind::Assignment).await?;
    t.overspend_four().await?;
    assert_eq!(t.balance().await?, (100, 104, 4, true));
    assert_eq!(
        t.top_up("partial", 3).await?,
        Resume::WaitingOnUsd { replayed: false }
    );
    assert_eq!(t.balance().await?, (103, 104, 1, true));
    let detail = patina_store::admin::runs::find_run_detail(&t.f.pool, RunId(t.id))
        .await?
        .ok_or("missing admin run")?;
    assert_eq!(
        detail.run.limit_wait.map(|wait| wait.0.reason),
        Some(LimitReason::Usd)
    );
    let view = resource_snapshot(&t.f.pool, Reader::Actor(t.f.scope("tenant")), t.id, None)
        .await?
        .ok_or("missing root")?;
    assert_eq!(view.resources.spend.max_usd, Some(103.0));
    assert_eq!(
        view.resources.spend.overshoot_usd.to_bits(),
        1_f64.to_bits()
    );
    assert_eq!(view.root_limit, Some(LimitReason::Usd));
    Ok(())
}

#[tokio::test]
async fn shared_budget_partial_payoff_replays_without_paying_twice() -> TestResult {
    let t = Tree::new(Kind::Assignment).await?;
    t.overspend_four().await?;
    let (first, second) = tokio::try_join!(t.top_up("partial", 3), t.top_up("partial", 3))?;
    assert!(matches!(
        (first, second),
        (
            Resume::WaitingOnUsd { replayed: false },
            Resume::WaitingOnUsd { replayed: true }
        ) | (
            Resume::WaitingOnUsd { replayed: true },
            Resume::WaitingOnUsd { replayed: false }
        )
    ));
    assert_eq!(t.balance().await?, (103, 104, 1, true));
    assert_eq!(t.top_up("partial", 4).await?, Resume::IdempotencyConflict);
    assert_eq!(t.top_up("more", 5).await?, Resume::Accepted);
    assert_eq!(
        t.top_up("partial", 3).await?,
        Resume::WaitingOnUsd { replayed: true }
    );
    assert_eq!(t.balance().await?, (108, 104, 0, false));
    Ok(())
}
