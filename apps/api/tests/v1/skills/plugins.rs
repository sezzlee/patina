use super::*;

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
