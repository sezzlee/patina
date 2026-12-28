use crate::admin::ADMIN_UNAUTHENTICATED;

use super::*;

#[tokio::test]
async fn model_catalog_joins_discovery_and_effective_prices() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = router_with_admin(
        fixture.pool.clone(),
        Duration::from_millis(500),
        Some(ADMIN_KEY),
    );
    let name = format!("catalog-{}", Uuid::now_v7());
    let alias = "gpt-4o-2024-08-06";
    let models = json!([
        {"id": "gpt-5.4", "displayName": null, "efforts": []},
        {"id": alias, "displayName": null, "efforts": []},
        {"id": "unknown-model", "displayName": null, "efforts": []}
    ]);
    query(
        "INSERT INTO provider_key (name, provider, sealed_secret, key_id, hint, updated_at, models)
         VALUES ($1, 'openai', decode('42', 'hex'), 'fixture', 'fixture', now(), $2)",
    )
    .bind(&name)
    .bind(&models)
    .execute(&fixture.pool)
    .await?;
    query("INSERT INTO subscription_account (name, provider, models) VALUES ($1, 'chatgpt', $2)")
        .bind(&name)
        .bind(&models)
        .execute(&fixture.pool)
        .await?;
    let path = format!("/admin/v1/models?credentialRef=apikey:{name}");
    assert_eq!(
        call(&router, Request::get(&path), None).await?.status,
        StatusCode::UNAUTHORIZED
    );
    let missing_path = format!("/admin/v1/models?credentialRef=apikey:missing-{name}");
    let missing = admin(&router, "GET", &missing_path, None).await?;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
    assert_eq!(missing.json["code"], "not_found");
    let before = admin(&router, "GET", &path, None).await?;
    assert_eq!(before.status, StatusCode::OK, "{}", before.json);
    assert_eq!(
        before.json["models"],
        json!([
            {
                "id": "gpt-5.4", "displayName": "GPT-5.4", "contextWindow": 1_050_000,
                "maxOutputTokens": 128_000, "reasoningEfforts": ["none", "low", "medium", "high", "xhigh"],
                "imageInput": true, "catalogMatch": "exact", "contextSource":"catalog", "thinkingSupported":true,
                "pricing": {"inputPerMTok": 2.5, "outputPerMTok": 15.0, "cachedInputPerMTok": 0.25, "source": "catalog"}
            },
            {
                "id": alias, "displayName": "GPT-4o", "contextWindow": 128_000,
                "maxOutputTokens": 16_384, "reasoningEfforts": [], "imageInput": true, "catalogMatch": "mapped",
                "contextSource":"catalog","thinkingSupported":false,"thinkingMode":"disabled",
                "pricing": {"inputPerMTok": 2.5, "outputPerMTok": 10.0, "cachedInputPerMTok": 1.25, "source": "catalog"}
            },
            {"id": "unknown-model", "catalogMatch": "none", "contextWindow":128_000,"contextSource":"estimate",
             "warnings":["context_unknown","thinking_unknown","price_missing"]}
        ])
    );
    let sub_path = format!("/admin/v1/models?credentialRef=chatgpt:{name}");
    let subscription = admin(&router, "GET", &sub_path, None).await?;
    assert_eq!(subscription.status, StatusCode::OK, "{}", subscription.json);
    assert_eq!(subscription.json["models"][0], before.json["models"][0]);
    assert_eq!(
        subscription.json["models"][2]["warnings"],
        json!(["context_unknown", "thinking_unknown"])
    );

    for (effective_from, output) in [
        (Utc::now(), "77"),
        (Utc::now() + chrono::Duration::days(1), "99"),
    ] {
        let price = admin(
            &router,
            "POST",
            PRICES,
            Some(prices(alias, &effective_from.to_rfc3339(), output)),
        )
        .await?;
        assert_eq!(price.status, StatusCode::CREATED, "{}", price.json);
        price.id("id");
    }
    let after = admin(&router, "GET", &path, None).await?;
    assert_eq!(after.status, StatusCode::OK, "{}", after.json);
    assert_eq!(
        after.json["models"][1]["pricing"],
        json!({
            "inputPerMTok": 2.0, "outputPerMTok": 77.0, "cachedInputPerMTok": 0.5, "source": "operator"
        })
    );
    Ok(())
}

#[tokio::test]
async fn model_catalog_prefers_the_efforts_the_provider_reported_over_the_bundled_catalog()
-> TestResult {
    let fixture = Fixture::new().await?;
    let router = router_with_admin(
        fixture.pool.clone(),
        Duration::from_millis(500),
        Some(ADMIN_KEY),
    );
    let name = format!("efforts-{}", Uuid::now_v7());
    let models = json!([
        {"id": "gpt-5.4", "displayName": null, "efforts": ["low", "ultra"],
         "capabilities":{"contextWindow":272_000,"maxContextWindow":872_000}},
        {"id": "unknown-model", "displayName": null, "efforts": ["none", "high"],
         "capabilities":{"contextWindow":500_000,"thinkingSupported":true}},
        {"id": "another-unknown", "displayName": null, "efforts": ["ultra"]}
    ]);
    query("INSERT INTO subscription_account (name, provider, models, models_refreshed_at) VALUES ($1, 'chatgpt', $2, '2026-01-01T00:00:00Z')")
        .bind(&name)
        .bind(&models)
        .execute(&fixture.pool)
        .await?;

    let path = format!("/admin/v1/models?credentialRef=chatgpt:{name}");
    let listed = admin(&router, "GET", &format!("{path}&modelId=removed"), None).await?;

    assert_eq!(listed.status, StatusCode::OK, "{}", listed.json);
    assert_eq!(listed.json["modelsRefreshedAt"], "2026-01-01T00:00:00.000Z");
    assert_eq!(listed.json["models"][0]["contextWindow"], 272_000);
    assert_eq!(listed.json["models"][1]["contextSource"], "provider");
    assert_eq!(listed.json["models"][1]["contextWindow"], 500_000);
    assert!(listed.json["models"][1].get("pricing").is_none());
    assert_eq!(
        listed.json["resolvedModel"]["warnings"],
        json!(["context_unknown", "thinking_unknown", "model_not_listed"])
    );
    let efforts: Vec<_> = listed.json["models"]
        .as_array()
        .ok_or("models is not a list")?
        .iter()
        .map(|model| model.get("reasoningEfforts").cloned())
        .collect();
    assert_eq!(
        efforts,
        [Some(json!(["low"])), Some(json!(["none", "high"])), None,]
    );
    Ok(())
}

#[tokio::test]
async fn admin_costs_price_revisions_are_admin_only_and_append_only() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = router(&fixture);
    let model = format!("prices-{}", Uuid::now_v7());
    let first = prices(&model, "2024-01-01T00:00:00Z", "6");
    call(
        &router,
        fixture.request("POST", PRICES),
        Some(first.clone()),
    )
    .await?
    .assert_error(
        StatusCode::UNAUTHORIZED,
        "unauthenticated",
        ADMIN_UNAUTHENTICATED,
    );
    let created = admin(&router, "POST", PRICES, Some(first.clone())).await?;
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.json);
    assert_eq!(created.json["usdPerMillion"], first["usdPerMillion"]);
    let mut invalid = first.clone();
    invalid["usdPerMillion"]["output"] = json!("0.0000000001");
    assert_eq!(
        admin(&router, "POST", PRICES, Some(invalid)).await?.status,
        StatusCode::BAD_REQUEST
    );
    let mut duplicate = first;
    duplicate["usdPerMillion"]["output"] = json!("1");
    assert_eq!(
        admin(&router, "POST", PRICES, Some(duplicate))
            .await?
            .status,
        StatusCode::CONFLICT
    );
    let next = prices(&model, "2025-01-01T00:00:00Z", "10");
    assert_eq!(
        admin(&router, "POST", PRICES, Some(next)).await?.status,
        StatusCode::CREATED
    );
    let listed = admin(
        &router,
        "GET",
        &format!("{PRICES}?model={model}&provider=openai"),
        None,
    )
    .await?;
    assert_eq!(listed.status, StatusCode::OK);
    assert_eq!(
        listed.json["revisions"]
            .as_array()
            .ok_or("expected revisions")?
            .len(),
        2
    );
    assert_eq!(listed.json["revisions"][0]["usdPerMillion"]["output"], "10");
    assert_eq!(listed.json["revisions"][1], created.json);
    Ok(())
}
