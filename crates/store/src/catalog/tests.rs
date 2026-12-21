use super::*;
use serde_json::json;

#[tokio::test]
async fn caller_can_roll_back_a_prepared_catalog_version_and_its_definition()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    let pool = crate::connect(&std::env::var("TEST_DATABASE_URL")?)
        .await
        .map_err(|_| "test database unavailable")?;
    crate::migrate(&pool).await?;
    let app = ApplicationId(
        query_scalar("INSERT INTO application(name,max_active_runs) VALUES($1,4) RETURNING id")
            .bind(format!("catalog-{}", Uuid::now_v7()))
            .fetch_one(&pool)
            .await?,
    );
    let workflow = |value: i32| {
        json!({"kind":"workflow","definition":{
            "formatVersion":1,"inputSchema":{},"outputSchema":{},
            "root":{"kind":"value","id":"constant","value":{"kind":"literal","value":value}}
        }})
    };
    let create = serde_json::from_value(json!({
        "name":"constant","displayName":"Constant","body":workflow(1)
    }))?;
    let first = publish(
        &pool,
        app,
        "create",
        Publisher::Operator,
        Publication::Create(create),
    )
    .await?;
    let id = first.entry_id;
    let next: PublishCatalogVersion = serde_json::from_value(json!({
        "expectedLatestVersion":1,"body":workflow(2)
    }))?;
    let digest = canonical_digest("publish/v1", &(id, &next))?;
    let mut tx = pool.begin().await?;
    let preview = validate_in(&mut tx, app, serde_json::from_value(workflow(2))?)
        .await?
        .completed
        .ok_or("valid workflow refused")?;
    let count = "SELECT count(*) FROM catalog_definition WHERE application_id=$1";
    assert_eq!(
        query_scalar::<_, i64>(count)
            .bind(app.0)
            .fetch_one(&mut *tx)
            .await?,
        1
    );

    let PublicationStart::Fresh(pending) =
        lock_publication(&mut tx, app, "append", Publisher::Operator, digest).await?
    else {
        return Err("unexpected replay".into());
    };
    let entry = pending
        .lock_entry(id, CatalogKind::Workflow, next.expected_latest_version)
        .await?;
    let prepared = entry.prepare(next.body).await?;
    assert_eq!(
        serde_json::to_value(&prepared.completed().body)?,
        workflow(2)
    );
    assert_eq!(prepared.completed().digest, preview.digest);
    let second = prepared.append().await?;
    assert_eq!(second.version, 2);
    assert_eq!(second.digest, preview.digest);
    tx.rollback().await?;

    assert_eq!(
        entries(&pool, app, Some(id), None).await?[0].latest_version,
        1
    );
    let history = versions(&pool, app, id, None).await?;
    assert_eq!(serde_json::to_value(history)?, json!([first]));
    assert_eq!(
        query_scalar::<_, i64>(count)
            .bind(app.0)
            .fetch_one(&pool)
            .await?,
        1
    );
    Ok(())
}
