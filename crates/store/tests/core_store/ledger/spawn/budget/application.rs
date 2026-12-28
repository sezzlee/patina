use super::*;

#[tokio::test]
async fn monthly_budget_blocks_authorized_dispatch_and_new_children_at_equality() -> TestResult {
    let t = Tree::new(Kind::Assignment).await?;
    let pool = &t.f.pool;
    let root = t.lead_run();
    query("UPDATE application SET monthly_budget_usd=7 WHERE id=$1")
        .bind(t.f.id.0)
        .execute(pool)
        .await?;
    let sent = t.send(root, request(root, 1)).await?;
    assert_eq!(dispatch(pool, root, sent).await?, Outcome::Replayed(()));
    let Outcome::Applied(Checkpoint::Pending(d)) = checkpoint(pool, root, request(root, 2)).await?
    else {
        return Err("missing decision".into());
    };
    let Outcome::Applied(unsent) = authorize(pool, &d).await? else {
        return Err("missing receipt".into());
    };
    t.observe(sent, Some(6)).await?;
    assert_eq!(
        dispatch(pool, root, unsent).await?,
        Outcome::AllocationExceeded(Dimension::ApplicationBudget)
    );
    assert_eq!(
        t.submit(t.parent, &[t.request(0)]).await?,
        Outcome::AllocationExceeded(Dimension::ApplicationBudget)
    );
    let payload: serde_json::Value = query_scalar(
        "SELECT payload FROM run_event WHERE (application_id,run_id,type)=($1,$2,'spend.updated')",
    )
    .bind(t.f.id.0)
    .bind(t.id)
    .fetch_one(pool)
    .await?;
    assert_eq!(payload["spend"]["root"]["usd"].as_f64(), Some(7.0));
    assert_eq!(
        payload["spend"]["applicationBudget"]["spentUsd"].as_f64(),
        Some(7.0)
    );
    assert_eq!(
        payload["spend"]["applicationBudget"]["monthlyBudgetUsd"].as_f64(),
        Some(7.0)
    );
    assert_eq!(
        payload["spend"]["node"]["tokens"]["apiKey"]["inputTokens"],
        6
    );
    query("UPDATE application SET monthly_budget_usd=8 WHERE id=$1")
        .bind(t.f.id.0)
        .execute(pool)
        .await?;
    assert_eq!(dispatch(pool, root, unsent).await?, Outcome::Applied(()));
    Ok(())
}

#[tokio::test]
async fn shared_root_records_subscription_tokens_without_usd() -> TestResult {
    let t = Tree::new(Kind::Assignment).await?;
    let pool = &t.f.pool;
    let run = t.lead_run();
    let call = t.send(run, request(run, 1)).await?;
    // Exercise the persisted credential classification independently of provider selection.
    query("UPDATE operator_model_call SET credential_kind='subscription',catalog_prices=NULL,price_revision_id=NULL
          WHERE (application_id,execution_charge_id)=($1,$2)").bind(t.f.id.0).bind(call.id()).execute(pool).await?;
    assert!(matches!(t.observe(call, None).await?, Outcome::Applied(s) if s.estimated));
    let provisional = resource_snapshot(pool, Reader::Actor(t.f.scope("tenant")), t.id, None)
        .await?
        .ok_or("missing root")?
        .resources
        .spend
        .root;
    assert_eq!(provisional.usd.to_bits(), 0);
    assert_eq!(provisional.estimated_usd.to_bits(), 0);
    assert!(matches!(
        t.observe(call, Some(13)).await?,
        Outcome::Applied(_)
    ));
    let view = resource_snapshot(pool, Reader::Actor(t.f.scope("tenant")), t.id, None)
        .await?
        .ok_or("missing root")?;
    for total in [view.resources.spend.root, view.resources.spend.node] {
        let tokens = total.tokens.subscription.ok_or("missing subscription")?;
        assert_eq!((tokens.input_tokens, tokens.output_tokens), (13, 1));
        assert!(total.tokens.api_key.is_none());
        assert_eq!(total.usd.to_bits(), 0);
    }
    Ok(())
}

#[tokio::test]
async fn application_wait_rechecks_the_budget_before_waking() -> TestResult {
    use patina_store::limit_waits::maintain;
    let t = Tree::new(Kind::Assignment).await?;
    let pool = &t.f.pool;
    let root = t.lead_run();
    let receipt = t.send(root, request(root, 1)).await?;
    query("UPDATE application SET monthly_budget_usd=1 WHERE id=$1")
        .bind(t.f.id.0)
        .execute(pool)
        .await?;
    t.observe(receipt, Some(5)).await?;
    assert_eq!(
        park(pool, root, LimitReason::ApplicationBudget, None).await?,
        Parked::Parked
    );
    assert_eq!(maintain(pool, Some(t.f.id), 10).await?, 0);
    assert_eq!(t.top_up("run-only", 10).await?, Resume::Conflict);
    query("UPDATE application SET monthly_budget_usd=7 WHERE id=$1")
        .bind(t.f.id.0)
        .execute(pool)
        .await?;
    assert_eq!(maintain(pool, Some(t.f.id), 10).await?, 1);
    assert_eq!(maintain(pool, Some(t.f.id), 10).await?, 0);
    let ready: bool = query_scalar(
        "SELECT status='queued' AND limit_wait IS NULL FROM run WHERE (application_id,id)=($1,$2)",
    )
    .bind(t.f.id.0)
    .bind(t.id)
    .fetch_one(pool)
    .await?;
    assert!(ready);
    Ok(())
}
