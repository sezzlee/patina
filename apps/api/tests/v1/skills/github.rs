use super::*;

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
