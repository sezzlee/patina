use patina_tools::skill::MAX_ZIP_BYTES;

use super::*;

// Two ZIPs containing only SKILL.md for http-skill, with distinct descriptions.
const FIRST: &str = "UEsDBBQAAAAAAAAAIQBcaCKWQgAAAEIAAAAIAAAAU0tJTEwubWQtLS0KbmFtZTogaHR0cC1za2lsbApkZXNjcmlwdGlvbjogRmlyc3QgdmVyc2lvbgotLS0KSW5zdHJ1Y3Rpb25zLgpQSwECFAMUAAAAAAAAACEAXGgilkIAAABCAAAACAAAAAAAAAAAAAAAgAEAAAAAU0tJTEwubWRQSwUGAAAAAAEAAQA2AAAAaAAAAAAA";

const SECOND: &str = "UEsDBBQAAAAAAAAAIQDmYFZOQwAAAEMAAAAIAAAAU0tJTEwubWQtLS0KbmFtZTogaHR0cC1za2lsbApkZXNjcmlwdGlvbjogU2Vjb25kIHZlcnNpb24KLS0tCkluc3RydWN0aW9ucy4KUEsBAhQDFAAAAAAAAAAhAOZgVk5DAAAAQwAAAAgAAAAAAAAAAAAAAIABAAAAAFNLSUxMLm1kUEsFBgAAAAABAAEANgAAAGkAAAAAAA==";

#[tokio::test]
async fn skill_upload_is_immutable_and_default_can_be_switched() -> TestResult {
    let (router, pool) = fixture().await?;
    let (_, key) = application(&pool).await?;
    let first = Bytes::from(STANDARD.decode(FIRST)?);
    let created = upload(&router, &key, "/v1/skills?makeDefault=true", first.clone()).await?;
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.json);
    assert_eq!(created.json["created"], true);
    assert_eq!(created.json["version"]["version"], 1);
    assert_eq!(created.json["version"]["fileCount"], 1);
    assert_eq!(created.json["version"]["source"], json!({"kind": "zip"}));
    assert_eq!(created.json["skill"]["defaultVersion"], 1);
    let skill = created.json["skill"]["id"]
        .as_str()
        .ok_or("missing skill ID")?;
    let sync = call(
        &router,
        request(&key, "POST", &format!("/v1/skills/{skill}/sync")),
        Some(json!({})),
    )
    .await?;
    assert_eq!(sync.status, StatusCode::CONFLICT, "{}", sync.json);
    assert_eq!(sync.json["code"], "unsupported_capability");
    let duplicate = upload(&router, &key, "/v1/skills", first).await?;
    assert_eq!(duplicate.status, StatusCode::OK);
    assert_eq!(duplicate.json["created"], false);
    assert_eq!(duplicate.json["skill"]["id"], skill);
    assert_eq!(duplicate.json["version"], created.json["version"]);

    let second = upload(&router, &key, "/v1/skills", STANDARD.decode(SECOND)?.into()).await?;
    assert_eq!(second.status, StatusCode::CREATED);
    assert_eq!(second.json["skill"]["latestVersion"], 2);
    assert_eq!(second.json["skill"]["defaultVersion"], 1);
    let version_path = format!("/v1/skills/{skill}/versions");
    let versions = call(&router, request(&key, "GET", &version_path), None).await?;
    assert_eq!(versions.status, StatusCode::OK);
    assert_eq!(
        versions.json["versions"],
        json!([second.json["version"], created.json["version"]])
    );

    let default = format!("/v1/skills/{skill}/default");
    for version in [json!(2), Value::Null] {
        let saved = call(
            &router,
            request(&key, "PUT", &default),
            Some(json!({"version": version})),
        )
        .await?;
        assert_eq!(saved.status, StatusCode::NO_CONTENT);
        let listed = call(&router, request(&key, "GET", "/v1/skills"), None).await?;
        assert_eq!(listed.json["skills"][0]["defaultVersion"], version);
    }
    let deleted = call(
        &router,
        request(&key, "DELETE", &format!("/v1/skills/{skill}")),
        None,
    )
    .await?;
    assert_eq!(deleted.status, StatusCode::NO_CONTENT);
    Ok(())
}

#[tokio::test]
async fn skill_upload_rejects_invalid_and_over_limit_zip_bodies() -> TestResult {
    let (router, pool) = fixture().await?;
    let (_, key) = application(&pool).await?;
    for (bytes, status) in [
        (Bytes::from_static(b"not a zip"), StatusCode::BAD_REQUEST),
        (
            Bytes::from(vec![0; MAX_ZIP_BYTES + 1]),
            StatusCode::PAYLOAD_TOO_LARGE,
        ),
    ] {
        let rejected = upload(&router, &key, "/v1/skills", bytes).await?;
        assert_eq!(rejected.status, status);
        assert_eq!(rejected.json["code"], "invalid_request");
        if status == StatusCode::BAD_REQUEST {
            assert!(
                rejected.json["message"]
                    .as_str()
                    .is_some_and(|message| message.contains("invalid ZIP archive"))
            );
        }
    }
    let list = call(&router, request(&key, "GET", "/v1/skills"), None).await?;
    assert_eq!(list.json, json!({"skills": []}));
    Ok(())
}

#[tokio::test]
async fn application_skill_routes_exclude_other_owners_and_enabled_shared_skills() -> TestResult {
    let (router, pool) = fixture().await?;
    let (app, key) = application(&pool).await?;
    let (other, _) = application(&pool).await?;
    let other_collection = format!("/admin/v1/applications/{other}/skills");
    let other_skill = upload(
        &router,
        ADMIN,
        &other_collection,
        STANDARD.decode(FIRST)?.into(),
    )
    .await?;
    assert_eq!(other_skill.status, StatusCode::CREATED);
    let shared = upload(
        &router,
        ADMIN,
        "/admin/v1/skills",
        STANDARD.decode(SECOND)?.into(),
    )
    .await?;
    assert!(matches!(
        shared.status,
        StatusCode::OK | StatusCode::CREATED
    ));
    assert!(shared.json["skill"]["defaultVersion"].is_null());
    let other_id = other_skill.json["skill"]["id"]
        .as_str()
        .ok_or("missing skill ID")?;
    let shared_id = shared.json["skill"]["id"]
        .as_str()
        .ok_or("missing shared skill ID")?;
    let collection = format!("/admin/v1/applications/{app}/shared-skills");
    let enabled = format!("{collection}/{shared_id}");
    assert_eq!(
        call(&router, request(ADMIN, "PUT", &enabled), None)
            .await?
            .status,
        StatusCode::NO_CONTENT
    );
    let listed = call(&router, request(ADMIN, "GET", &collection), None).await?;
    assert_eq!(listed.json["skills"][0], shared.json["skill"]);

    for path in [
        format!("{other_collection}/{other_id}/usage"),
        format!("/admin/v1/skills/{shared_id}/usage"),
    ] {
        let response = call(&router, request(ADMIN, "GET", &path), None).await?;
        assert_eq!(response.status, StatusCode::OK);
        let counts = json!({ "pinnedRuns": 0, "loadedRuns": 0, "lastLoadedAt": null });
        assert_eq!(response.json["totals"], counts);
        assert_eq!(response.json["versions"][0]["usage"], counts);
    }
    for path in [
        format!("/admin/v1/applications/{app}/skills/{other_id}/usage"),
        format!("/admin/v1/applications/{app}/skills/{shared_id}/usage"),
        format!("/admin/v1/skills/{other_id}/usage"),
    ] {
        let denied = call(&router, request(ADMIN, "GET", &path), None).await?;
        assert_eq!(denied.status, StatusCode::NOT_FOUND);
        assert_eq!(denied.json["code"], "not_found");
    }

    for id in [other_id, shared_id] {
        let path = format!("/v1/skills/{id}");
        for (method, path, body) in [
            ("GET", format!("{path}/versions"), None),
            (
                "PUT",
                format!("{path}/default"),
                Some(json!({"version": 1})),
            ),
            ("DELETE", path, None),
        ] {
            let denied = call(&router, request(&key, method, &path), body).await?;
            assert_eq!(denied.status, StatusCode::NOT_FOUND);
            assert_eq!(denied.json["code"], "not_found");
        }
    }
    let owned = call(&router, request(&key, "GET", "/v1/skills"), None).await?;
    assert_eq!(owned.json, json!({"skills": []}));
    assert_eq!(
        call(&router, request(ADMIN, "DELETE", &enabled), None)
            .await?
            .status,
        StatusCode::NO_CONTENT
    );
    let listed = call(&router, request(ADMIN, "GET", &collection), None).await?;
    assert_eq!(listed.json, json!({"skills": []}));
    let shared_path = format!("/admin/v1/skills/{shared_id}");
    assert_eq!(
        call(&router, request(ADMIN, "DELETE", &shared_path), None)
            .await?
            .status,
        StatusCode::NO_CONTENT
    );
    Ok(())
}

#[tokio::test]
async fn runs_pin_the_skills_they_select() -> TestResult {
    use patina_contracts::ApplicationId;
    use patina_store::skills::{
        NewSkillFile, NewSkillVersion, SkillOwner, ensure_skill, record_skill_version,
    };
    use uuid::Uuid;

    let fixture = super::Fixture::new().await?;
    let owner = SkillOwner::Application(ApplicationId(fixture.app));
    for name in ["invoice", "excel"] {
        ensure_skill(&fixture.pool, owner, name)
            .await?
            .ok_or("application missing")?;
        let digest = [name.len().to_le_bytes()[0]; 32];
        record_skill_version(
            &fixture.pool,
            owner,
            &NewSkillVersion {
                name,
                description: "fixture",
                manifest: &json!({ "name": name }),
                source: &json!({ "kind": "upload" }),
                sha256: digest,
                files: &[NewSkillFile {
                    path: "SKILL.md",
                    sha256: digest,
                    size_bytes: 1,
                }],
                make_default: true,
            },
        )
        .await?;
    }
    let body = |skills: Value| {
        let mut body = json!({ "input": { "kind": "text", "text": "hi" } });
        if !skills.is_null() {
            body["skills"] = skills;
        }
        body
    };
    let pinned = |run: Uuid| {
        sqlx::query_scalar::<_, String>(
            "SELECT name FROM run_skill WHERE run_id = $1 ORDER BY name",
        )
        .bind(run)
        .fetch_all(&fixture.pool)
    };

    for (key, skills, expected) in [
        ("all", Value::Null, vec!["excel", "invoice"]),
        ("narrowed", json!(["invoice"]), vec!["invoice"]),
        ("off", json!([]), vec![]),
    ] {
        let session = fixture.new_session().await?;
        let accepted = fixture
            .submit(session.id("id"), key, "", body(skills))
            .await?;
        assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
        let run: Uuid = accepted.id("runId").parse()?;
        assert_eq!(pinned(run).await?, expected, "{key}");
    }

    let session = fixture.new_session().await?;
    let session = session.id("id");
    let unknown = fixture
        .submit(session, "unknown", "", body(json!(["nope"])))
        .await?;
    assert_eq!(unknown.status, StatusCode::NOT_FOUND);
    for invalid in [json!(["Bad"]), json!(["invoice", "invoice"])] {
        let refused = fixture
            .submit(session, "invalid", "", body(invalid))
            .await?;
        assert_eq!(refused.status, StatusCode::BAD_REQUEST);
    }
    let runs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM run WHERE application_id = $1")
        .bind(fixture.app)
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(runs, 3, "refused selections leave no run behind");
    Ok(())
}
