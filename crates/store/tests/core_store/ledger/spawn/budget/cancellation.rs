use super::*;

#[tokio::test]
async fn shared_budget_cancel_stops_the_lineage_and_preserves_the_last_charge() -> TestResult {
    use patina_store::execution::{LeaseState, renew_lease};
    let t = Tree::new(Kind::Assignment).await?;
    let member = t.member_run().await?;
    let pool = &t.f.pool;
    let receipt = t.send(member, request(member, 1)).await?;
    let scope = t.f.scope("tenant");
    let mut tx = pool.begin().await?;
    assert_eq!(
        ledger::cancel(&mut tx, scope, t.id, t.id).await?,
        Outcome::Applied(())
    );
    tx.commit().await?;
    assert_eq!(
        renew_lease(pool, member, 60000).await?,
        LeaseState::CancelRequested
    );
    assert!(matches!(
        checkpoint(pool, member, request(member, 2)).await?,
        Outcome::Stopped
    ));
    assert_eq!(t.submit(t.parent, &[t.request(1)]).await?, Outcome::Stopped);
    ledger::drain(pool, scope, t.id).await?;
    assert_eq!(
        t.observe(receipt, Some(100)).await?,
        Outcome::Applied(Settlement { estimated: false })
    );
    let grant = ResumeRunRequest {
        extra_usd: Some(1.0),
        extra_model_calls: None,
    };
    assert_eq!(
        resume(pool, scope, RunId(t.id), "grant", grant).await?,
        Resume::Conflict
    );
    Ok(())
}

#[tokio::test]
async fn shared_budget_delegate_cancel_leaves_its_owner_live() -> TestResult {
    let t = Tree::new(Kind::Delegate).await?;
    let pool = &t.f.pool;
    let root = t.lead_run();
    let Outcome::Applied(ids) = t.submit(t.parent, &[t.request(0)]).await? else {
        return Err("delegate refused".into());
    };
    let child = ids[0];
    let mut delegated = request(root, 1);
    delegated.delegation = Some(child);
    query(
        "INSERT INTO execution_allocation(application_id,root_id,node_id,dimension,mode)
           VALUES ($1,$2,$2,'model_attempts','unmetered')",
    )
    .bind(t.f.id.0)
    .bind(t.id)
    .execute(pool)
    .await?;
    let initial = resource_snapshot(pool, Reader::Actor(t.f.scope("tenant")), t.id, None)
        .await?
        .ok_or("missing root")?
        .resources
        .work;
    assert_eq!(
        initial.model_attempts_mode,
        patina_contracts::v1::CounterMode::Unmetered
    );
    assert_eq!(initial.used_model_attempts, Some(0));
    assert!(
        serde_json::to_value(initial)?
            .get("usedModelTurns")
            .is_none()
    );
    let idle = resource_snapshot(pool, Reader::Actor(t.f.scope("tenant")), t.id, Some(child))
        .await?
        .ok_or("missing delegate")?
        .resources
        .work;
    assert_eq!(idle.used_model_attempts, Some(0));
    assert_eq!(idle.used_model_turns, None);
    let rejected = t.send(root, delegated).await?;
    settle(pool, rejected, Observation::Rejected).await?;
    let receipt = t.send(root, delegated).await?;
    let mut tx = pool.begin().await?;
    assert_eq!(
        ledger::cancel(&mut tx, t.f.scope("tenant"), t.id, child).await?,
        Outcome::Applied(())
    );
    tx.commit().await?;
    assert!(matches!(
        checkpoint(pool, root, delegated).await?,
        Outcome::Stopped
    ));
    t.observe(receipt, Some(4)).await?;
    let own = t.send(root, request(root, 1)).await?;
    t.observe(own, Some(9)).await?;
    let view = resource_snapshot(pool, Reader::Actor(t.f.scope("tenant")), t.id, None)
        .await?
        .ok_or("missing view")?;
    assert_eq!(view.resources.work.used_model_attempts, Some(3));
    assert_eq!(view.resources.work.used_model_turns, Some(2));
    let node = resource_snapshot(pool, Reader::Actor(t.f.scope("tenant")), t.id, Some(child))
        .await?
        .ok_or("missing delegate")?
        .resources
        .work;
    assert_eq!(node.used_model_attempts, Some(2));
    assert_eq!(node.used_model_turns, Some(1));
    assert_eq!(view.resources.spend.root.usd.to_bits(), 15_f64.to_bits());
    Ok(())
}

#[tokio::test]
async fn shared_budget_cancel_workflow_drains_queued_attempt_before_closing() -> TestResult {
    let t = Tree::new(Kind::Attempt).await?;
    let pool = &t.f.pool;
    let scope = t.f.scope("tenant");
    let Outcome::Applied(ids) = t.submit(t.parent, &[t.request(0)]).await? else {
        return Err("attempt refused".into());
    };
    patina_store::workflows::cancel_workflow(pool, scope, WorkflowId(t.id))
        .await?
        .ok_or("missing workflow")?;
    ledger::drain(pool, scope, t.id).await?;
    let closed: bool = query_scalar(
        "SELECT w.status='cancelled' AND r.status='cancelled' AND e.state='closed'
      FROM execution_root e JOIN workflow w ON (w.application_id,w.id)=(e.application_id,e.id)
      JOIN run r ON (r.application_id,r.execution_root_id)=(e.application_id,e.id)
      WHERE (e.application_id,e.id,r.id)=($1,$2,$3)",
    )
    .bind(t.f.id.0)
    .bind(t.id)
    .bind(ids[0])
    .fetch_one(pool)
    .await?;
    assert!(closed);
    Ok(())
}
