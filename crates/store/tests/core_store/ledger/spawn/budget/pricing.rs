use super::*;

#[tokio::test]
async fn readiness_checks_allowed_api_key_models_under_a_usd_limit() -> TestResult {
    let f = Fixture::new(1, None).await?;
    crate::ledger::price_fixture(&f.pool).await?;
    query(
        "UPDATE profile_revision p SET allowed_models=ARRAY['gpt-4o','test-unpriced-override']
           FROM application_profile a WHERE (a.application_id,a.profile_id)=($1,$2)
           AND (p.profile_id,p.revision)=(a.profile_id,1)",
    )
    .bind(f.id.0)
    .bind(&f.profile.0)
    .execute(&f.pool)
    .await?;
    for capped in [false, true] {
        query("UPDATE application SET monthly_budget_usd=CASE WHEN $2 THEN 10 END WHERE id=$1")
            .bind(f.id.0)
            .bind(capped)
            .execute(&f.pool)
            .await?;
        let row = patina_store::admin::readiness::check(&f.pool)
            .await?
            .applications
            .into_iter()
            .find(|r| r.application_id == f.id)
            .ok_or("missing readiness result")?;
        let prices: Vec<_> = row
            .blockers
            .iter()
            .filter(|s| s.contains("unpriced API key"))
            .collect();
        assert_eq!(prices.len(), usize::from(capped));
        if capped {
            assert!(prices[0].contains("openai/test-unpriced-override"));
        }
    }
    Ok(())
}

#[tokio::test]
async fn unpriced_model_requires_a_price_only_under_a_usd_limit() -> TestResult {
    let f = Fixture::new(4, None).await?;
    let model = "no-such-price-for-this-test";
    query(
        "UPDATE profile_revision p SET settings=settings||$3,deadline_ms=120000 FROM application_profile a
         WHERE (a.application_id,a.profile_id)=($1,$2) AND (p.profile_id,p.revision)=(a.profile_id,1)",
    )
    .bind(f.id.0)
    .bind(&f.profile.0)
    .bind(json!({"model":model}))
    .execute(&f.pool)
    .await?;
    let session = f.session("tenant").await?;
    let input = json!({"kind":"text","text":"test"});
    let mut admission = f.admission(session, "unpriced", &[1; 32], &input);
    admission.deadline_ms = Some(120_000);
    patina_store::runs::accept_run(&f.pool, &admission).await?;
    let run = claim_parent(&f).await?;
    let mut req = request(run, 1);
    req.model = model;
    let Outcome::Applied(Checkpoint::Pending(d)) = checkpoint(&f.pool, run, req).await? else {
        return Err("missing decision".into());
    };
    for monthly in [true, false] {
        query("UPDATE application SET monthly_budget_usd=CASE WHEN $2 THEN 10 END WHERE id=$1")
            .bind(f.id.0)
            .bind(monthly)
            .execute(&f.pool)
            .await?;
        query("UPDATE execution_root SET max_usd=CASE WHEN NOT $3 THEN 10 END WHERE (application_id,id)=($1,$2)")
            .bind(f.id.0).bind(run.run_id.0).bind(monthly).execute(&f.pool).await?;
        assert!(matches!(
            authorize(&f.pool, &d).await?,
            Outcome::UnpricedModel
        ));
        assert!(
            ledger::charges(&f.pool, f.id, run.run_id.0)
                .await?
                .is_empty()
        );
    }
    query("UPDATE execution_root SET max_usd=NULL WHERE (application_id,id)=($1,$2)")
        .bind(f.id.0)
        .bind(run.run_id.0)
        .execute(&f.pool)
        .await?;
    let Outcome::Applied(receipt) = authorize(&f.pool, &d).await? else {
        return Err("uncapped request refused".into());
    };
    query("UPDATE application SET monthly_budget_usd=10 WHERE id=$1")
        .bind(f.id.0)
        .execute(&f.pool)
        .await?;
    assert_eq!(
        dispatch(&f.pool, run, receipt).await?,
        Outcome::UnpricedModel
    );
    query("UPDATE application SET monthly_budget_usd=NULL WHERE id=$1")
        .bind(f.id.0)
        .execute(&f.pool)
        .await?;
    assert_eq!(dispatch(&f.pool, run, receipt).await?, Outcome::Applied(()));
    Ok(())
}
