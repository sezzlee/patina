use super::*;
use patina_store::retention;

async fn setup(f: &Fixture) -> TestResult<(Uuid, Uuid, String)> {
    let (root, plan) = successful(f).await?;
    query("UPDATE application SET catalog_management=true WHERE id=$1")
        .bind(f.app)
        .execute(&f.pool)
        .await?;
    Ok((
        root,
        plan,
        format!("/v1/executions/{root}/plans/{plan}/publication"),
    ))
}

async fn approved(f: &Fixture, path: &str, mut body: Value) -> TestResult<Value> {
    let result = call(
        &f.router,
        f.request("POST", &format!("{path}/preview")),
        Some(body.clone()),
    )
    .await?;
    assert_eq!(result.json["valid"], true, "{}", result.json["issues"]);
    body["approval"] = json!({"approved":true,"previewToken":result.json["previewToken"]});
    Ok(body)
}

async fn post(f: &Fixture, path: &str, key: &str, body: &Value) -> TestResult<Reply> {
    call(
        &f.router,
        f.request("POST", path).header("idempotency-key", key),
        Some(body.clone()),
    )
    .await
}

async fn check_receipt(f: &Fixture, path: &str, receipt: &Value) -> TestResult {
    let url = format!("{path}s/{}", receipt["id"].as_str().ok_or("receipt id")?);
    let response = call(&f.router, f.request("GET", &url), None).await?;
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(response.json, *receipt);
    assert_eq!(response.headers["cache-control"], "no-store");
    let (_, other) = application(&f.pool).await?;
    for (key, tenant, actor) in [
        (&other, TENANT, ACTOR),
        (&f.key, "other", ACTOR),
        (&f.key, TENANT, "other"),
    ] {
        let result = call(
            &f.router,
            Request::get(&url)
                .header("authorization", format!("Bearer {key}"))
                .header("patina-tenant", tenant)
                .header("patina-actor", actor),
            None,
        )
        .await?;
        assert_eq!(result.status, StatusCode::NOT_FOUND);
    }
    let router = patina_api::router_with_admin(
        f.pool.clone(),
        std::time::Duration::from_millis(500),
        Some("receipt-panel"),
    );
    let admin = format!("/admin/v1/applications/{}{}", f.app, &url[3..]);
    let panel = call(
        &router,
        Request::get(admin).header("authorization", "Bearer receipt-panel"),
        None,
    )
    .await?;
    assert_eq!(panel.json, *receipt);
    for key in [
        "planId",
        "rootId",
        "tenantId",
        "actorId",
        "previewToken",
        "publicationKey",
    ] {
        assert!(panel.json.get(key).is_none());
    }
    Ok(())
}

#[tokio::test]
async fn concurrent_retries_and_lost_response_recover_one_scoped_receipt_after_purge() -> TestResult
{
    let f = Fixture::new().await?;
    fleet::run(f.pool.clone(), f.app, None, replay(f)).await
}

async fn replay(f: Fixture) -> TestResult {
    let (root, plan, path) = setup(&f).await?;
    let body = approved(&f, &path, mapped()).await?;
    let refreshed = approved(&f, &path, mapped()).await?;
    let (a, b) = tokio::try_join!(
        post(&f, &path, "publish", &body),
        post(&f, &path, "publish", &refreshed)
    )?;
    assert_eq!(a.status, StatusCode::OK, "{}", a.json);
    assert_eq!(a.json, b.json);
    let receipt = &a.json["receipt"];
    assert_eq!(receipt["version"], 1);
    assert_eq!(receipt["previousVersion"], Value::Null);
    assert_eq!(
        receipt["approvedDefinitionDigest"],
        a.json["version"]["digest"]
    );
    assert_eq!(receipt["entryId"], a.json["version"]["entryId"]);
    assert_eq!(receipt["approvedBy"], "application");
    assert_eq!(&counts(&f).await?[3..6], &[1, 1, 1]);
    let mut forged = body.clone();
    forged["approval"]["previewToken"] = json!("invalid");
    assert_eq!(
        post(&f, &path, "publish", &forged).await?.json["code"],
        "conflict"
    );
    let mut changed = body.clone();
    changed["templates"][0]["parts"][0]["text"] = json!("Edited");
    assert_eq!(
        post(&f, &path, "publish", &changed).await?.json["code"],
        "idempotency_conflict"
    );
    assert_eq!(
        post(&f, &path, "reader", &body).await?.json["code"],
        "idempotency_conflict"
    );
    query("UPDATE run SET finished_at=now()-interval '100 years' WHERE application_id=$1 AND execution_root_id=$2")
            .bind(f.app).bind(root).execute(&f.pool).await?;
    let app = Some(ApplicationId(f.app));
    assert_eq!(
        retention::purge_expired_run_events(&f.pool, app, 10).await?,
        2
    );
    assert_eq!(retention::delete_expired_runs(&f.pool, app, 10).await?, 2);
    assert_eq!(&counts(&f).await?[3..6], &[1, 1, 0]);
    let foreign = call(
        &f.router,
        Request::post(&path)
            .header("authorization", format!("Bearer {}", f.key))
            .header("patina-tenant", TENANT)
            .header("patina-actor", "other")
            .header("idempotency-key", "publish"),
        Some(body.clone()),
    )
    .await?;
    assert_eq!(foreign.status, StatusCode::NOT_FOUND);
    assert_eq!(post(&f, &path, "publish", &body).await?.json, a.json);
    assert_eq!(
        post(&f, &path, "fresh", &body).await?.status,
        StatusCode::NOT_FOUND
    );
    check_receipt(&f, &path, receipt).await?;
    let wrong = format!("{path}s/{}", receipt["id"].as_str().ok_or("missing id")?)
        .replace(&plan.to_string(), &Uuid::now_v7().to_string());
    assert_eq!(
        call(&f.router, f.request("GET", &wrong), None)
            .await?
            .status,
        StatusCode::NOT_FOUND
    );
    Ok(())
}

#[tokio::test]
async fn changed_schema_requires_acknowledgment_and_different_keys_compete_for_one_head()
-> TestResult {
    let f = Fixture::new().await?;
    fleet::run(f.pool.clone(), f.app, None, compete(f)).await
}

async fn compete(f: Fixture) -> TestResult {
    let (_, _, path) = setup(&f).await?;
    let first = approved(&f, &path, mapped()).await?;
    let v1 = post(&f, &path, "first", &first).await?;
    let mut next = mapped();
    next["destination"] =
        json!({"type":"version","entryId":v1.json["version"]["entryId"],"expectedLatestVersion":1});
    next["templates"][0]["parts"][1]["name"] = json!("new_input");
    let mut second = approved(&f, &path, next).await?;
    assert_eq!(
        post(&f, &path, "a", &second).await?.json["code"],
        "conflict"
    );
    second["approval"]["acknowledgeSchemaChange"] = json!(true);
    let (a, b) = tokio::try_join!(post(&f, &path, "a", &second), post(&f, &path, "b", &second))?;
    let (winner, loser) = if a.status == StatusCode::OK {
        (a, b)
    } else {
        (b, a)
    };
    assert_eq!(winner.json["receipt"]["previousVersion"], 1);
    assert_eq!(winner.json["version"]["version"], 2);
    assert_eq!(loser.json["code"], "catalog_version_conflict");
    assert_eq!(post(&f, &path, "first", &first).await?.json, v1.json);
    assert_eq!(&counts(&f).await?[3..6], &[2, 2, 2]);
    Ok(())
}

#[tokio::test]
async fn publication_refuses_changed_approval_actor_plan_dependency_and_permissions() -> TestResult
{
    let f = Fixture::new().await?;
    fleet::run(f.pool.clone(), f.app, None, reject(f)).await
}

async fn reject(f: Fixture) -> TestResult {
    let (_, _, path) = setup(&f).await?;
    let body = approved(&f, &path, mapped()).await?;
    let (_, _, other) = setup(&f).await?;
    assert_eq!(
        post(&f, &other, "try", &body).await?.json["code"],
        "conflict"
    );
    let before = counts(&f).await?;
    for (pointer, change) in [
        ("/destination/name", json!("elsewhere")),
        ("/templates/0/parts/0/text", json!("Edited")),
        ("/revision", json!(2)),
        ("/approval/approved", json!(false)),
        ("/approval/previewToken", json!("invalid")),
    ] {
        let mut altered = body.clone();
        *altered.pointer_mut(pointer).ok_or("missing field")? = change;
        let result = post(&f, &path, "try", &altered).await?;
        assert_eq!(result.json["code"], "conflict");
    }
    let foreign = call(
        &f.router,
        Request::post(&path)
            .header("authorization", format!("Bearer {}", f.key))
            .header("patina-tenant", TENANT)
            .header("patina-actor", "other")
            .header("idempotency-key", "try"),
        Some(body.clone()),
    )
    .await?;
    assert_eq!(foreign.status, StatusCode::NOT_FOUND);
    query("UPDATE application SET catalog_management=false WHERE id=$1")
        .bind(f.app)
        .execute(&f.pool)
        .await?;
    assert_eq!(
        post(&f, &path, "try", &body).await?.status,
        StatusCode::FORBIDDEN
    );
    query("UPDATE application SET catalog_management=true WHERE id=$1")
        .bind(f.app)
        .execute(&f.pool)
        .await?;
    query("DELETE FROM application_profile WHERE application_id=$1 AND profile_id=$2")
        .bind(f.app)
        .bind(&f.profile)
        .execute(&f.pool)
        .await?;
    assert_eq!(
        post(&f, &path, "try", &body).await?.status,
        StatusCode::NOT_FOUND
    );
    query("INSERT INTO application_profile(application_id,profile_id) VALUES ($1,$2)")
        .bind(f.app)
        .bind(&f.profile)
        .execute(&f.pool)
        .await?;
    query("UPDATE catalog_entry SET archived_at=now(),archived_by='operator' WHERE application_id=$1 AND name='reader'")
            .bind(f.app).execute(&f.pool).await?;
    assert_eq!(
        post(&f, &path, "try", &body).await?.status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(counts(&f).await?, before);
    Ok(())
}

#[tokio::test]
async fn failed_receipt_insert_rolls_back_the_version_and_releases_its_key() -> TestResult {
    let f = Fixture::new().await?;
    fleet::run(f.pool.clone(), f.app, None, rollback(f)).await
}

async fn rollback(f: Fixture) -> TestResult {
    let (root, plan, path) = setup(&f).await?;
    let body = approved(&f, &path, mapped()).await?;
    let before = counts(&f).await?;
    // Only this test connection shadows the receipt table. The real append
    // runs first, then the check fails inside that same transaction.
    let pool=sqlx::postgres::PgPoolOptions::new().max_connections(1)
            .after_connect(|conn,_| Box::pin(async move {
                query("CREATE TEMP TABLE catalog_publication_receipt
                    (LIKE public.catalog_publication_receipt INCLUDING ALL, CONSTRAINT fail_receipt CHECK(false))")
                    .execute(conn).await?;
                Ok(())
            })).connect(patina_store::test_database::url().await?).await?;
    let result = patina_store::catalog::publication::publish(
        &pool,
        scope(&f),
        root,
        plan,
        "retry",
        serde_json::from_value(body.clone())?,
    )
    .await;
    let Err(patina_store::catalog::CatalogError::Store(patina_store::StoreError::Query(error))) =
        result
    else {
        return Err("receipt insertion should fail".into());
    };
    assert_eq!(
        error.as_database_error().and_then(|e| e.constraint()),
        Some("fail_receipt")
    );
    pool.close().await;
    assert_eq!(counts(&f).await?, before);
    assert_eq!(
        post(&f, &path, "retry", &body).await?.json["receipt"]["version"],
        1
    );
    Ok(())
}
