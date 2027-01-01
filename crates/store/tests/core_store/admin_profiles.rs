use patina_contracts::{ProfileId, admin::PublishProfileRevisionRequest};
use patina_store::admin::profiles::{
    PublishProfileRevision, list_latest_profile_revisions, publish_profile_revision,
};
use serde_json::json;
use sqlx::{query, query_scalar};

use super::common::{Fixture, TestResult};

#[tokio::test]
async fn latest_profile_revisions_list_only_their_own_granted_applications_by_name() -> TestResult {
    let own = Fixture::new(10, None).await?;
    let other = Fixture::new(10, None).await?;
    let extra: uuid::Uuid = query_scalar(
        "INSERT INTO application (name, max_active_runs, max_queued_runs)
         VALUES ($1::text, 1, 1) RETURNING id",
    )
    .bind(format!("store-0-{}", uuid::Uuid::now_v7()))
    .fetch_one(&own.pool)
    .await?;
    query("INSERT INTO application_profile (application_id, profile_id) VALUES ($1, $2)")
        .bind(extra)
        .bind(&own.profile.0)
        .execute(&own.pool)
        .await?;

    let records = list_latest_profile_revisions(&own.pool).await?;
    let applications = |profile: &str| {
        records
            .iter()
            .find(|record| record.revision.profile_id.0 == profile)
            .map(|record| {
                record
                    .applications
                    .0
                    .iter()
                    .map(|application| application.id.0)
                    .collect::<Vec<_>>()
            })
    };

    assert_eq!(applications(&own.profile.0), Some(vec![extra, own.id.0]));
    assert_eq!(applications(&other.profile.0), Some(vec![other.id.0]));
    Ok(())
}

fn publish_request(
    display_name: &str,
    expected_revision: Option<i32>,
) -> Result<PublishProfileRevisionRequest, serde_json::Error> {
    let mut request = json!({
        "displayName": display_name,
        "adapterKind": "agent",
        "adapter": "patina",
        "capabilities": {
            "textStreaming": true, "tools": false, "approvals": false,
            "structuredOutput": true
        },
        "limits": {"deadlineMs": 1000, "maxOutputTokens": 128},
    });
    if let Some(revision) = expected_revision {
        request["expectedRevision"] = json!(revision);
    }
    serde_json::from_value(request)
}

async fn stored_profile(
    pool: &sqlx::PgPool,
    id: &ProfileId,
) -> Result<(String, Vec<i32>), sqlx::Error> {
    let name = query_scalar("SELECT display_name FROM profile WHERE id = $1")
        .bind(&id.0)
        .fetch_one(pool)
        .await?;
    let revisions = query_scalar(
        "SELECT revision FROM profile_revision WHERE profile_id = $1 ORDER BY revision",
    )
    .bind(&id.0)
    .fetch_all(pool)
    .await?;
    Ok((name, revisions))
}

#[tokio::test]
async fn create_only_publish_leaves_the_first_creators_profile_untouched() -> TestResult {
    let fixture = Fixture::new(10, None).await?;
    let id = ProfileId(format!("store-create-{}", uuid::Uuid::now_v7()));

    let first =
        publish_profile_revision(&fixture.pool, &id, publish_request("First", Some(0))?).await?;
    assert!(matches!(first, PublishProfileRevision::Published(_)));
    let second =
        publish_profile_revision(&fixture.pool, &id, publish_request("Second", Some(0))?).await?;

    assert!(matches!(
        second,
        PublishProfileRevision::RevisionConflict { latest: Some(1) }
    ));
    assert_eq!(
        stored_profile(&fixture.pool, &id).await?,
        ("First".to_owned(), vec![1])
    );
    Ok(())
}

#[tokio::test]
async fn publish_against_a_stale_or_unknown_revision_writes_nothing() -> TestResult {
    let fixture = Fixture::new(10, None).await?;
    let id = ProfileId(format!("store-stale-{}", uuid::Uuid::now_v7()));
    publish_profile_revision(&fixture.pool, &id, publish_request("Original", None)?).await?;
    publish_profile_revision(&fixture.pool, &id, publish_request("Original", Some(1))?).await?;

    let stale =
        publish_profile_revision(&fixture.pool, &id, publish_request("Stale", Some(1))?).await?;
    assert!(matches!(
        stale,
        PublishProfileRevision::RevisionConflict { latest: Some(2) }
    ));
    assert_eq!(
        stored_profile(&fixture.pool, &id).await?,
        ("Original".to_owned(), vec![1, 2])
    );

    let missing = ProfileId(format!("store-missing-{}", uuid::Uuid::now_v7()));
    let unknown =
        publish_profile_revision(&fixture.pool, &missing, publish_request("Ghost", Some(3))?)
            .await?;
    assert!(matches!(
        unknown,
        PublishProfileRevision::RevisionConflict { latest: None }
    ));
    let rows: i64 = query_scalar("SELECT count(*) FROM profile WHERE id = $1")
        .bind(&missing.0)
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(rows, 0);
    Ok(())
}

#[tokio::test]
async fn publish_against_the_latest_revision_adds_the_next_one_and_renames() -> TestResult {
    let fixture = Fixture::new(10, None).await?;
    let id = ProfileId(format!("store-match-{}", uuid::Uuid::now_v7()));
    publish_profile_revision(&fixture.pool, &id, publish_request("Before", Some(0))?).await?;

    let mut request = publish_request("After", Some(1))?;
    request.settings = serde_json::from_value(json!({"delegationResources": true}))?;
    let next = publish_profile_revision(&fixture.pool, &id, request).await?;
    assert!(
        matches!(next, PublishProfileRevision::Published(record) if record.revision.revision == 2
            && record.revision.settings["delegationResources"] == true)
    );
    let previous: bool = query_scalar(
        "SELECT settings ? 'delegationResources' FROM profile_revision
         WHERE profile_id=$1 AND revision=1",
    )
    .bind(&id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(!previous);
    assert_eq!(
        stored_profile(&fixture.pool, &id).await?,
        ("After".to_owned(), vec![1, 2])
    );
    Ok(())
}

#[tokio::test]
async fn concurrent_create_only_publishes_let_exactly_one_win() -> TestResult {
    let fixture = Fixture::new(10, None).await?;
    let id = ProfileId(format!("store-race-{}", uuid::Uuid::now_v7()));

    let (first, second) = tokio::try_join!(
        publish_profile_revision(&fixture.pool, &id, publish_request("A", Some(0))?),
        publish_profile_revision(&fixture.pool, &id, publish_request("B", Some(0))?),
    )?;

    let published = [&first, &second]
        .into_iter()
        .filter(|outcome| matches!(outcome, PublishProfileRevision::Published(_)))
        .count();
    assert_eq!(published, 1);
    let (name, revisions) = stored_profile(&fixture.pool, &id).await?;
    assert_eq!(revisions, vec![1]);
    let winner = if matches!(first, PublishProfileRevision::Published(_)) {
        "A"
    } else {
        "B"
    };
    assert_eq!(name, winner);
    Ok(())
}

#[tokio::test]
async fn publishing_compatible_profile_requires_context_window_until_set_on_key() -> TestResult {
    use std::collections::BTreeMap;

    let fixture = Fixture::new(10, None).await?;
    let key_name = format!("compat-prof-{}", uuid::Uuid::now_v7());
    let patina_store::admin::provider_keys::CreateProviderKey::Created(_) =
        patina_store::admin::provider_keys::create(
            &fixture.pool,
            &key_name,
            "openai_compatible",
            Some("http://127.0.0.1:8080/v1"),
            patina_store::admin::provider_keys::VerifiedSecret {
                sealed: b"sealed".to_vec(),
                key_id: "key-1",
                hint: "1111".into(),
                models: json!([
                    {"id": "gpt-4o", "displayName": null, "efforts": []},
                    {"id": "qwen4@gpu0", "displayName": null, "efforts": [], "capabilities": {"contextWindow": 65_536}}
                ]),
            },
        )
        .await?
    else {
        return Err("expected created key".into());
    };
    let reference = format!("apikey:{key_name}");
    let listed = patina_store::admin::models::list(&fixture.pool, &reference, None)
        .await?
        .ok_or("missing model list")?;
    let gpt4o = listed
        .models
        .iter()
        .find(|m| m.id == "gpt-4o")
        .ok_or("missing gpt-4o")?;
    assert!(gpt4o.pricing.is_none());
    assert_eq!(gpt4o.context_window, None);
    assert_eq!(gpt4o.context_source, None);

    let id = ProfileId(format!("store-compat-{}", uuid::Uuid::now_v7()));
    let mut request = publish_request("Local", Some(0))?;
    request.credential_ref = Some(reference.clone());
    request.settings = serde_json::from_value(json!({"model": "gpt-4o"}))?;

    let refused = publish_profile_revision(&fixture.pool, &id, request).await?;
    assert!(matches!(
        refused,
        PublishProfileRevision::ContextWindowRequired { ref field, ref model }
            if field == "settings.model" && model == "gpt-4o"
    ));

    let mut allowed_request = publish_request("Local", Some(0))?;
    allowed_request.credential_ref = Some(reference.clone());
    allowed_request.settings = serde_json::from_value(json!({"model": "qwen4@gpu0"}))?;
    allowed_request.allowed_models = vec!["gpt-4o".to_owned()];
    let refused_allowed = publish_profile_revision(&fixture.pool, &id, allowed_request).await?;
    assert!(matches!(
        refused_allowed,
        PublishProfileRevision::ContextWindowRequired { ref field, ref model }
            if field == "allowedModels.0" && model == "gpt-4o"
    ));

    let updated = patina_store::admin::provider_keys::set_context_windows(
        &fixture.pool,
        &key_name,
        &BTreeMap::from([("gpt-4o".to_owned(), 32_768)]),
    )
    .await?
    .ok_or("missing updated key")?;
    assert_eq!(updated.context_windows["gpt-4o"], 32_768);

    let mut accepted = publish_request("Local", Some(0))?;
    accepted.credential_ref = Some(reference);
    accepted.settings = serde_json::from_value(json!({"model": "gpt-4o"}))?;
    accepted.allowed_models = vec!["qwen4@gpu0".to_owned()];
    let published = publish_profile_revision(&fixture.pool, &id, accepted).await?;
    assert!(matches!(published, PublishProfileRevision::Published(_)));

    query("INSERT INTO application_profile (application_id, profile_id) VALUES ($1, $2)")
        .bind(fixture.id.0)
        .bind(&id.0)
        .execute(&fixture.pool)
        .await?;
    let patina_store::sessions::CreateSessionOutcome::Created(session) =
        patina_store::sessions::create_session(&fixture.pool, fixture.scope("t"), &id, 1, None)
            .await?
    else {
        return Err("expected created session".into());
    };
    let pinned: serde_json::Value = query_scalar(
        "SELECT model_capabilities FROM session WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.id.0)
    .bind(session.id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(pinned["gpt-4o"]["contextWindow"], 32_768);
    assert_eq!(pinned["qwen4@gpu0"]["contextWindow"], 65_536);
    Ok(())
}
