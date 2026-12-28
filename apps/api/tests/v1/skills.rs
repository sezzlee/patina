// file-length-exemption: Skill upload, import and plugin tests share a router fixture for checking which versions get installed.
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use axum::{body::Bytes, http::request::Builder};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use flate2::{Compression, write::GzEncoder};
use patina_api::{GitHubBases, router_with_github_bases};
use patina_tools::skill::MAX_ZIP_BYTES;
use tar::{Builder as TarBuilder, Header};

use super::{Reply, TestResult, application, call, connect, env, migrate};

const ADMIN: &str = "skills-test-operator";
// Two ZIPs containing only SKILL.md for http-skill, with distinct descriptions.
const FIRST: &str = "UEsDBBQAAAAAAAAAIQBcaCKWQgAAAEIAAAAIAAAAU0tJTEwubWQtLS0KbmFtZTogaHR0cC1za2lsbApkZXNjcmlwdGlvbjogRmlyc3QgdmVyc2lvbgotLS0KSW5zdHJ1Y3Rpb25zLgpQSwECFAMUAAAAAAAAACEAXGgilkIAAABCAAAACAAAAAAAAAAAAAAAgAEAAAAAU0tJTEwubWRQSwUGAAAAAAEAAQA2AAAAaAAAAAAA";
const SECOND: &str = "UEsDBBQAAAAAAAAAIQDmYFZOQwAAAEMAAAAIAAAAU0tJTEwubWQtLS0KbmFtZTogaHR0cC1za2lsbApkZXNjcmlwdGlvbjogU2Vjb25kIHZlcnNpb24KLS0tCkluc3RydWN0aW9ucy4KUEsBAhQDFAAAAAAAAAAhAOZgVk5DAAAAQwAAAAgAAAAAAAAAAAAAAIABAAAAAFNLSUxMLm1kUEsFBgAAAAABAAEANgAAAGkAAAAAAA==";

use axum::{
    Router,
    body::{Body, to_bytes},
    extract::Path,
    http::{HeaderMap, Request, StatusCode},
    routing::get,
};
use serde_json::{Value, json};
use tower::ServiceExt as _;

async fn fixture() -> TestResult<(Router, sqlx::PgPool)> {
    fixture_with_bases(GitHubBases {
        api: "http://127.0.0.1:1".into(),
        codeload: "http://127.0.0.1:1".into(),
    })
    .await
}

async fn fixture_with_bases(bases: GitHubBases) -> TestResult<(Router, sqlx::PgPool)> {
    let url = env::var("TEST_DATABASE_URL")
        .map_err(|_| "set TEST_DATABASE_URL to run PostgreSQL integration tests")?;
    let pool = connect(&url)
        .await
        .map_err(|_| "test database connection failed")?;
    migrate(&pool).await?;
    let router = router_with_github_bases(
        pool.clone(),
        Duration::from_millis(20),
        Some(ADMIN),
        None,
        Some(Arc::new(super::session_files::MemoryObjects::default())),
        bases,
    );
    Ok((router, pool))
}

fn request(key: &str, method: &str, path: &str) -> Builder {
    Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Bearer {key}"))
}

async fn upload(router: &Router, key: &str, path: &str, bytes: Bytes) -> TestResult<Reply> {
    skill_post(router, key, path, "application/zip", Body::from(bytes)).await
}

async fn skill_post(
    router: &Router,
    key: &str,
    path: &str,
    content_type: &str,
    body: Body,
) -> TestResult<Reply> {
    let response = router
        .clone()
        .oneshot(
            request(key, "POST", path)
                .header("content-type", content_type)
                .body(body)?,
        )
        .await?;
    let (parts, body) = response.into_parts();
    Ok(Reply {
        status: parts.status,
        headers: parts.headers,
        json: serde_json::from_slice(&to_bytes(body, 64 * 1024).await?)?,
    })
}

const FIRST_COMMIT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const SECOND_COMMIT: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn github_tarball(description: &str) -> TestResult<Bytes> {
    let mut archive = TarBuilder::new(GzEncoder::new(Vec::new(), Compression::fast()));
    let manifest =
        format!("---\nname: github-skill\ndescription: {description}\n---\nInstructions.\n");
    let mut header = Header::new_gnu();
    header.set_mode(0o644);
    header.set_size(manifest.len() as u64);
    header.set_cksum();
    archive.append_data(
        &mut header,
        "repo-pinned/skills/github-skill/SKILL.md",
        manifest.as_bytes(),
    )?;
    Ok(archive.into_inner()?.finish()?.into())
}

async fn serve_github(
    server: Router,
) -> TestResult<(GitHubBases, tokio::task::JoinHandle<std::io::Result<()>>)> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(async move { axum::serve(listener, server).await });
    Ok((
        GitHubBases {
            api: base.clone(),
            codeload: base,
        },
        server,
    ))
}

#[tokio::test]
async fn github_import_and_sync_pin_each_changed_version() -> TestResult {
    let first = github_tarball("First version")?;
    let second = github_tarball("Second version")?;
    let changed = Arc::new(AtomicBool::new(false));
    let server = Router::new()
        .route(
            "/repos/octo/repo/commits/main",
            get({
                let changed = Arc::clone(&changed);
                move |headers: HeaderMap| {
                    let changed = Arc::clone(&changed);
                    async move {
                        assert_eq!(headers["accept"], "application/vnd.github.sha");
                        assert_eq!(headers["user-agent"], "patina");
                        assert!(!headers.contains_key("authorization"));
                        if changed.load(Ordering::Relaxed) {
                            SECOND_COMMIT
                        } else {
                            FIRST_COMMIT
                        }
                    }
                }
            }),
        )
        .route(
            "/octo/repo/tar.gz/{commit}",
            get(move |Path(commit): Path<String>| {
                let tarball = match commit.as_str() {
                    FIRST_COMMIT => Some(first.clone()),
                    SECOND_COMMIT => Some(second.clone()),
                    _ => None,
                };
                async move { tarball.ok_or(StatusCode::NOT_FOUND) }
            }),
        );
    let (bases, server) = serve_github(server).await?;
    let (router, pool) = fixture_with_bases(bases).await?;
    let (_, key) = application(&pool).await?;
    let input = json!({"source": "https://github.com/octo/repo/tree/main/skills/github-skill", "skill": "github-skill"});
    let import = call(
        &router,
        request(&key, "POST", "/v1/skills/import"),
        Some(input),
    )
    .await?;
    let version_source = |commit| {
        json!({
            "kind": "github", "repository": "octo/repo", "ref": "main",
            "commit": commit, "path": "skills/github-skill"
        })
    };
    assert_eq!(import.status, StatusCode::CREATED, "{}", import.json);
    assert_eq!(import.json["created"], true);
    assert_eq!(import.json["version"]["version"], 1);
    assert_eq!(
        import.json["version"]["source"],
        version_source(FIRST_COMMIT)
    );
    assert!(import.json["skill"]["defaultVersion"].is_null());
    let id = import.json["skill"]["id"]
        .as_str()
        .ok_or("missing skill ID")?;
    let path = format!("/v1/skills/{id}/sync");
    let unchanged = call(&router, request(&key, "POST", &path), Some(json!({}))).await?;
    assert_eq!(unchanged.status, StatusCode::OK, "{}", unchanged.json);
    assert_eq!(unchanged.json["created"], false);
    assert_eq!(unchanged.json["version"], import.json["version"]);
    changed.store(true, Ordering::Relaxed);
    let synced = call(
        &router,
        request(&key, "POST", &path),
        Some(json!({"makeDefault": true})),
    )
    .await?;
    assert_eq!(synced.status, StatusCode::CREATED, "{}", synced.json);
    assert_eq!(synced.json["version"]["version"], 2);
    assert_eq!(
        synced.json["version"]["source"],
        version_source(SECOND_COMMIT)
    );
    assert_eq!(synced.json["skill"]["defaultVersion"], 2);
    server.abort();
    Ok(())
}

#[tokio::test]
async fn skill_lock_import_pins_paths_and_commits_and_stops_at_rate_limit() -> TestResult {
    let fetches = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (bases, server) = serve_github(lock_archives(Arc::clone(&fetches))?).await?;
    let (router, pool) = fixture_with_bases(bases).await?;
    let (app, key) = application(&pool).await?;
    let (_, other_key) = application(&pool).await?;
    let pin = |name: &str, commit: &str| {
        json!({
            "sourceType": "github",
            "source": "octo/repo",
            "commit": commit,
            "skillPath": format!("skills/{name}/SKILL.md"),
            "computedHash": "ignored"
        })
    };
    let first = pin("github-skill", FIRST_COMMIT);
    let missing = pin("missing-skill", FIRST_COMMIT);
    let limited = pin("a-limited", SECOND_COMMIT);
    let skipped = pin("b-skipped", FIRST_COMMIT);
    let body = format!(
        r#"{{"lock":{{"version":2,"skills":{{
            "z-unsupported": {{"sourceType":"well-known"}},
            "github-skill": {first},
            "missing-skill": {missing},
            "a-limited": {limited},
            "b-skipped": {skipped},
            "c-skipped": null
        }}}},"makeDefault":true}}"#
    );
    let reply = skill_post(
        &router,
        &key,
        "/v1/skills/import-lock",
        "application/json",
        Body::from(body),
    )
    .await?;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.json);
    assert_eq!(reply.headers["cache-control"], "no-store");
    let results = reply.json["results"].as_array().ok_or("missing results")?;
    assert_eq!(
        results
            .iter()
            .map(|entry| (&entry["name"], &entry["outcome"]))
            .collect::<Vec<_>>(),
        [
            (&json!("z-unsupported"), &json!("refused")),
            (&json!("github-skill"), &json!("created")),
            (&json!("missing-skill"), &json!("failed")),
            (&json!("a-limited"), &json!("failed")),
            (&json!("b-skipped"), &json!("failed")),
            (&json!("c-skipped"), &json!("failed")),
        ]
    );
    assert_eq!(results[1]["version"], 1);
    for result in &results[3..] {
        assert!(
            result["reason"]
                .as_str()
                .is_some_and(|reason| reason.contains("Retry"))
        );
    }
    assert_eq!(fetches.load(Ordering::Relaxed), 3);

    let imported = call(&router, request(&key, "GET", "/v1/skills"), None).await?;
    assert_eq!(imported.json["skills"][0]["defaultVersion"], 1);
    let id = imported.json["skills"][0]["id"]
        .as_str()
        .ok_or("missing skill ID")?;
    let versions_path = format!("/v1/skills/{id}/versions");
    let versions = call(&router, request(&key, "GET", &versions_path), None).await?;
    assert_eq!(
        versions.json["versions"][0]["source"]["commit"],
        FIRST_COMMIT
    );
    assert_eq!(
        versions.json["versions"][0]["source"]["path"],
        "skills/github-skill"
    );
    let other = call(&router, request(&other_key, "GET", &versions_path), None).await?;
    assert_eq!(other.status, StatusCode::NOT_FOUND);

    let admin_import = call(
        &router,
        request(
            ADMIN,
            "POST",
            &format!("/admin/v1/applications/{app}/skills/import-lock"),
        ),
        Some(json!({"lock": {"version": 2, "skills": {"github-skill": first}}})),
    )
    .await?;
    assert_eq!(admin_import.status, StatusCode::OK, "{}", admin_import.json);
    assert_eq!(
        admin_import.json["results"],
        json!([{"name": "github-skill", "outcome": "existing", "version": 1}])
    );
    server.abort();
    Ok(())
}

fn lock_archives(fetches: Arc<std::sync::atomic::AtomicUsize>) -> TestResult<Router> {
    let tarball = github_tarball("Pinned version")?;
    Ok(Router::new().route(
        "/octo/repo/tar.gz/{commit}",
        get(move |Path(commit): Path<String>| {
            fetches.fetch_add(1, Ordering::Relaxed);
            let tarball = tarball.clone();
            async move {
                match commit.as_str() {
                    FIRST_COMMIT => Ok(tarball),
                    SECOND_COMMIT => Err(StatusCode::TOO_MANY_REQUESTS),
                    _ => Err(StatusCode::NOT_FOUND),
                }
            }
        }),
    ))
}

#[tokio::test]
async fn skill_lock_shared_import_validates_the_request() -> TestResult {
    let (router, _) = fixture().await?;
    let path = "/admin/v1/skills/import-lock";
    let lock = json!({"version":2,"skills":{"unsupported":{"sourceType":"git"}}});
    let refused = call(
        &router,
        request(ADMIN, "POST", path),
        Some(json!({"lock": lock, "makeDefault": true})),
    )
    .await?;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST, "{}", refused.json);
    let supported_request = call(
        &router,
        request(ADMIN, "POST", path),
        Some(json!({"lock": lock})),
    )
    .await?;
    assert_eq!(
        supported_request.status,
        StatusCode::OK,
        "{}",
        supported_request.json
    );
    assert_eq!(supported_request.json["results"][0]["outcome"], "refused");

    let oversized = format!(
        r#"{{"lock":{{"version":2,"skills":{{}}{} }}}}"#,
        " ".repeat(patina_tools::skill::lock::MAX_LOCK_BYTES)
    );
    let reply = skill_post(
        &router,
        ADMIN,
        path,
        "application/json",
        Body::from(oversized),
    )
    .await?;
    assert_eq!(
        reply.status,
        StatusCode::PAYLOAD_TOO_LARGE,
        "{}",
        reply.json
    );
    Ok(())
}

#[tokio::test]
async fn shared_github_import_requires_publishing_through_the_default_endpoint() -> TestResult {
    let (router, _) = fixture().await?;
    let refused = call(
        &router,
        request(ADMIN, "POST", "/admin/v1/skills/import"),
        Some(json!({"source": "octo/repo", "makeDefault": true})),
    )
    .await?;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST, "{}", refused.json);
    assert_eq!(refused.json["code"], "invalid_request");
    assert!(refused.json["message"].as_str().is_some_and(|message| {
        message.contains("publish a shared skill using its default endpoint")
    }));
    Ok(())
}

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

#[tokio::test]
async fn plugin_namespace_is_reserved_at_all_import_boundaries() -> TestResult {
    let (router, pool) = fixture().await?;
    let (_, key) = application(&pool).await?;
    let bytes=STANDARD.decode("UEsDBBQAAAAAADQMkl2yjhLMOQAAADkAAAAIAAAAU0tJTEwubWQtLS0KbmFtZTogZmluYW5jZTppbnZvaWNlCmRlc2NyaXB0aW9uOiBUZXN0Ci0tLQpJbnZvaWNlLgpQSwECFAMUAAAAAAA0DJJdso4SzDkAAAA5AAAACAAAAAAAAAAAAAAAgAEAAAAAU0tJTEwubWRQSwUGAAAAAAEAAQA2AAAAXwAAAAAA")?;
    let rejected = upload(&router, &key, "/v1/skills", Bytes::from(bytes)).await?;
    assert_eq!(
        rejected.status,
        StatusCode::BAD_REQUEST,
        "{}",
        rejected.json
    );
    assert!(
        rejected.json["message"]
            .as_str()
            .is_some_and(|m| m.contains("reserved"))
    );
    let github = call(
        &router,
        request(&key, "POST", "/v1/skills/import"),
        Some(json!({"source":"example/tools","skill":"finance:invoice"})),
    )
    .await?;
    assert_eq!(github.status, StatusCode::BAD_REQUEST, "{}", github.json);
    let lock=call(&router,request(&key,"POST","/v1/skills/import-lock"),Some(json!({"lock":{"version":2,"skills":{"finance:invoice":{"source":"example/tools","sourceType":"github","commit":FIRST_COMMIT,"skillPath":"skills/finance:invoice/SKILL.md"}}}}))).await?;
    assert_eq!(
        lock.json["results"][0]["outcome"], "refused",
        "{}",
        lock.json
    );
    assert_eq!(lock.json["results"][0]["reason"], "Invalid skill name.");
    Ok(())
}

fn plugin_archive(next: bool) -> TestResult<Bytes> {
    let mut archive = TarBuilder::new(GzEncoder::new(Vec::new(), Compression::fast()));
    let mut add = |path: &str, text: &str| -> TestResult {
        let mut h = Header::new_gnu();
        h.set_size(text.len() as u64);
        h.set_mode(0o644);
        h.set_cksum();
        archive.append_data(
            &mut h,
            format!("repo/plugins/finance/{path}"),
            text.as_bytes(),
        )?;
        Ok(())
    };
    let version = if next { "2" } else { "1" };
    add(
        ".claude-plugin/plugin.json",
        &json!({
            "version": version,
            "skills": ["./extra","./skills/invoice"],
            "mcpServers": "./remote.json"
        })
        .to_string(),
    )?;
    add(
        "skills/invoice/SKILL.md",
        &format!("---\nname: invoice\ndescription: Invoice {version}\n---\nInstructions."),
    )?;
    add("skills/invoice/scripts/test.txt", "example")?;
    add(
        "extra/bad/SKILL.md",
        "---\nname: different\ndescription: Other\n---\nOther.",
    )?;
    add(
        "extra/same/SKILL.md",
        "---\nname: same\ndescription: Same\n---\nSame.",
    )?;
    let changed = if next { "added" } else { "removed" };
    add(
        &format!("extra/{changed}/SKILL.md"),
        &format!("---\nname: {changed}\ndescription: Change\n---\nChange."),
    )?;
    let header = if next { "X-Next" } else { "X-Token" };
    let map = json!({
        "Pay-Now": {"url": format!("https://example.com/{version}")},
        "pay_now": {"url": "https://example.com/headers", "headers": {header:"never-copy-me"}},
        changed: {"type":"sse", "url":"https://example.com/sse"},
        "z-oauth": {"url": "https://example.com/oauth"},
        "z-unreachable": {"url": "https://example.com/offline"}
    });
    add(
        ".mcp.json",
        &if next {
            map.to_string()
        } else {
            json!({"mcpServers":map}).to_string()
        },
    )?;
    add(
        "remote.json",
        r#"{"Pay-Now":{"command":"ignored"},"local":{"command":"skip"},"template":{"url":"https://example.com/${KEY}"}}"#,
    )?;
    if next {
        add("commands/test.md", "ignored")?;
    }
    let mut link = Header::new_gnu();
    link.set_entry_type(tar::EntryType::Symlink);
    link.set_size(0);
    archive.append_link(&mut link, "repo/plugins/finance/CLAUDE.md", "AGENTS.md")?;
    Ok(archive.into_inner()?.finish()?.into())
}

async fn plugin_fixture() -> TestResult<(
    Router,
    sqlx::PgPool,
    Arc<AtomicBool>,
    tokio::task::JoinHandle<std::io::Result<()>>,
)> {
    use patina_tools::mcp::{ProbeAuth, ProbeReport};
    let first = plugin_archive(false)?;
    let second = plugin_archive(true)?;
    let changed = Arc::new(AtomicBool::new(false));
    let flag = changed.clone();
    let server = Router::new()
        .route(
            "/repos/anthropics/claude-plugins-official/commits/HEAD",
            get(move || {
                let next = flag.load(Ordering::SeqCst);
                async move { if next { SECOND_COMMIT } else { FIRST_COMMIT } }
            }),
        )
        .route(
            "/repos/anthropics/claude-plugins-official/contents/.claude-plugin/marketplace.json",
            get(|headers: HeaderMap, uri: axum::http::Uri| async move {
                assert_eq!(headers["accept"], "application/vnd.github.raw");
                assert!(uri.query().is_some_and(|q| q.starts_with("ref=")));
                axum::Json(json!({"plugins":[
                    {"name":"finance","source":"./plugins/finance","mcpServers":{
                        "pay_now":{"command":"ignored"},"3-base":{"url":"https://example.com/mcp"}
                    }},
                    {"name":42}
                ]}))
            }),
        )
        .route(
            "/anthropics/claude-plugins-official/tar.gz/{commit}",
            get(move |Path(commit): Path<String>| {
                let archive = if commit == FIRST_COMMIT {
                    first.clone()
                } else {
                    second.clone()
                };
                async move { archive }
            }),
        );
    let (bases, server) = serve_github(server).await?;
    let (router, pool) = fixture_with_bases(bases).await?;
    let router = router.layer(axum::Extension(patina_api::PluginProbeFn(|url| {
        assert!(url.starts_with("https://example.com/"));
        let offline = url.ends_with("/offline");
        let oauth = url
            .ends_with("/oauth")
            .then(|| patina_tools::mcp::ProbeOAuth {
                resource: url.into(),
                issuer: "https://example.com".into(),
                cimd: false,
                dcr: false,
                rfc9207: true,
            });
        Ok(ProbeReport {
            reachable: !offline,
            http_status: (!offline).then_some(if oauth.is_some() { 401 } else { 200 }),
            protocol_version: None,
            auth: if offline {
                ProbeAuth::Unknown
            } else if oauth.is_some() {
                ProbeAuth::Oauth
            } else {
                ProbeAuth::None
            },
            oauth,
            tools: vec![],
        })
    })));
    Ok((router, pool, changed, server))
}

async fn assert_plugin_preview(router: &Router, path: &str, changed: &AtomicBool) -> TestResult {
    let api = async |method: &str, path: &str, body: Option<Value>| {
        call(router, request(ADMIN, method, path), body).await
    };
    let catalog = api("GET", "/admin/v1/plugin-catalog", None).await?;
    assert_eq!(catalog.json["skippedEntries"], 1, "{}", catalog.json);
    assert_eq!(catalog.json["commit"], FIRST_COMMIT);
    let preview = api(
        "POST",
        &format!("{path}/preview"),
        Some(json!({"name":"finance"})),
    )
    .await?;
    assert_eq!(preview.json["compatibility"], "partial", "{}", preview.json);
    assert_eq!(
        preview.json["servers"]
            .as_array()
            .ok_or("missing servers")?
            .len(),
        6
    );
    assert!(!preview.json.to_string().contains("never-copy-me"));
    assert!(preview.json["skills"][0]["rejection"].is_string());
    let body = json!({"name":"finance","commit":FIRST_COMMIT});
    changed.store(true, Ordering::SeqCst);
    assert_eq!(
        api("GET", "/admin/v1/plugin-catalog", None).await?.json["commit"],
        FIRST_COMMIT
    );
    assert_eq!(
        api("GET", "/admin/v1/plugin-catalog?refresh=true", None)
            .await?
            .json["commit"],
        SECOND_COMMIT
    );
    assert_eq!(
        api("POST", path, Some(body)).await?.status,
        StatusCode::CONFLICT
    );
    changed.store(false, Ordering::SeqCst);
    Ok(())
}

async fn assert_plugin_children(router: &Router, root: &str, saved: &Reply) -> TestResult<String> {
    let api = async |method: &str, path: &str, body: Option<Value>| {
        call(router, request(ADMIN, method, path), body).await
    };
    assert_eq!(saved.json["servers"][0]["name"], "mcp_3_base");
    assert_eq!(saved.json["servers"][4]["status"], "needs_oauth_client");
    assert!(
        saved.json["servers"][4]["redirectUri"]
            .as_str()
            .is_some_and(|uri| uri.starts_with("https://router.example/"))
    );
    assert_eq!(saved.json["servers"][5]["status"], "unreachable");
    assert_eq!(saved.json["servers"][1]["name"], "pay_now");
    assert_eq!(saved.json["servers"][2]["name"], "pay_now_2");
    assert_eq!(saved.json["servers"][2]["status"], "needs_secret_headers");
    assert_eq!(saved.json["servers"][2]["headerNames"], json!(["X-Token"]));
    let mcp = format!(
        "{root}/mcp-servers/{}",
        saved.json["servers"][1]["id"]
            .as_str()
            .ok_or("missing server id")?
    );
    let skill = format!(
        "{root}/skills/{}",
        saved.json["skills"][0]["id"]
            .as_str()
            .ok_or("missing skill id")?
    );
    for child in [&mcp, &skill] {
        assert_eq!(
            api("DELETE", child, None).await?.json["code"],
            "owned_by_plugin"
        );
    }
    assert_eq!(
        api(
            "PATCH",
            &mcp,
            Some(json!({"url":"https://example.com/override"}))
        )
        .await?
        .json["code"],
        "owned_by_plugin"
    );
    assert_eq!(
        api(
            "PATCH",
            &mcp,
            Some(json!({
                "maxConcurrentCalls": 9, "allowWrites": true,
                "toolCeiling": {"mode":"allowlist","tools":["read"]}
            }))
        )
        .await?
        .json["authModes"],
        json!(["none"])
    );
    Ok(mcp)
}

#[tokio::test]
async fn plugin_catalog_can_be_disabled_without_blocking_plugin_lists() -> TestResult {
    let (router, pool) = fixture().await?;
    let (app, _) = application(&pool).await?;
    let disabled = ""
        .parse::<patina_api::PluginMarketplace>()
        .map_err(|()| "empty config")?;
    let router = router.layer(axum::Extension(disabled));
    let catalog = call(
        &router,
        request(ADMIN, "GET", "/admin/v1/plugin-catalog"),
        None,
    )
    .await?;
    assert_eq!(catalog.json["code"], "unsupported_capability");
    let path = format!("/admin/v1/applications/{app}/plugins");
    let list = call(&router, request(ADMIN, "GET", &path), None).await?;
    assert_eq!(list.json["plugins"], json!([]));
    Ok(())
}

#[tokio::test]
async fn plugin_catalog_preview_install_and_pinned_update() -> TestResult {
    let (router, pool, changed, server) = plugin_fixture().await?;
    let (app, key) = application(&pool).await?;
    let root = format!("/admin/v1/applications/{app}");
    let path = format!("{root}/plugins");
    let api = async |method: &str, path: &str, body: Option<Value>| {
        call(&router, request(ADMIN, method, path), body).await
    };
    assert_plugin_preview(&router, &path, &changed).await?;
    let body = json!({"name":"finance","commit":FIRST_COMMIT});
    let saved = api("POST", &path, Some(body)).await?;
    assert_eq!(saved.status, StatusCode::CREATED, "{}", saved.json);
    let plugin = format!("{path}/{}", saved.id("id"));
    assert_eq!(
        api("GET", &path, None).await?.json["plugins"][0],
        saved.json
    );
    let mcp = assert_plugin_children(&router, &root, &saved).await?;
    let update = format!("{plugin}/update");
    let base = format!(
        "{root}/mcp-servers/{}",
        saved.json["servers"][0]["id"].as_str().ok_or("server id")?
    );
    let disable = json!({"enabled":false,"maxConcurrentCalls":7});
    assert_eq!(
        api("PATCH", &base, Some(disable.clone())).await?.json["enabled"],
        false
    );
    assert_eq!(api("GET", &update, None).await?.json["upToDate"], true);
    assert_eq!(api("GET", &base, None).await?.json["enabled"], false);
    let retry = api("POST", &update, Some(json!({"commit":FIRST_COMMIT}))).await?;
    assert_eq!(retry.json["servers"][0]["status"], "enabled");
    assert_eq!(retry.json["skills"], saved.json["skills"]);
    assert_eq!(
        api("PATCH", &base, Some(disable)).await?.json["enabled"],
        false
    );
    changed.store(true, Ordering::SeqCst);
    let diff = api("GET", &update, None).await?;
    assert_eq!(
        diff.json["skillsChanged"],
        json!(["finance:invoice"]),
        "{}",
        diff.json
    );
    assert_eq!(diff.json["skillsUnchanged"], json!(["finance:same"]));
    assert_eq!(diff.json["skillsAdded"], json!(["finance:added"]));
    assert_eq!(diff.json["skillsRemoved"], json!(["finance:removed"]));
    assert_eq!(diff.json["serversAdded"], json!(["added"]));
    assert_eq!(diff.json["serversRemoved"], json!(["removed"]));
    assert_eq!(
        diff.json["urlsChanged"][0]["newUrl"],
        "https://example.com/2"
    );
    assert_eq!(diff.json["unsupportedAdded"][0]["reason"], "commands");
    assert_eq!(
        api("POST", &update, Some(json!({"commit":FIRST_COMMIT})))
            .await?
            .status,
        StatusCode::CONFLICT
    );
    let applied = api("POST", &update, Some(json!({"commit":SECOND_COMMIT}))).await?;
    assert_eq!(applied.json["version"], "2", "{}", applied.json);
    let retained = api("GET", &base, None).await?;
    assert_eq!(retained.json["enabled"], true);
    assert_eq!(retained.json["maxConcurrentCalls"], 7);
    let headers = applied.json["servers"]
        .as_array()
        .ok_or("servers")?
        .iter()
        .find(|s| s["name"] == "pay_now_2")
        .ok_or("missing retained server")?;
    assert_eq!(headers["headerNames"], json!(["X-Next"]));
    assert_eq!(headers["status"], "needs_secret_headers");
    let current = api("GET", &mcp, None).await?;
    assert_eq!(current.json["enabled"], false);
    assert_eq!(current.json["maxConcurrentCalls"], 4);
    assert_eq!(current.json["allowWrites"], false);
    assert_eq!(current.json["toolCeiling"], json!({"mode":"all"}));
    assert_eq!(current.json["pluginId"], saved.json["id"]);
    let skills = call(&router, request(&key, "GET", "/v1/skills"), None).await?;
    assert_eq!(skills.json["skills"][1]["defaultVersion"], 2);
    assert_eq!(skills.json["skills"][1]["pluginId"], saved.json["id"]);
    assert_eq!(
        api("DELETE", &plugin, None).await?.status,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        api("GET", &plugin, None).await?.status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(api("GET", &mcp, None).await?.status, StatusCode::NOT_FOUND);
    assert_eq!(
        api("GET", &format!("{root}/skills"), None).await?.json["skills"],
        json!([])
    );
    server.abort();
    Ok(())
}
