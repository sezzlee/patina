use super::*;

#[tokio::test]
async fn user_catalog_refuses_invalid_submissions_and_workflows_before_listing() -> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    let session = f.new_session().await?;
    let mut body = json!({"input":{"kind":"text","text":"read"},"toolGateway":grant()});
    body["toolGateway"]["catalogDigest"] = json!("a".repeat(64));
    let disabled = |reply: Reply| {
        reply.assert_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "gateway_catalog_disabled",
            "Per-user gateway catalogs are disabled.",
        );
    };
    disabled(f.submit(session.id("id"), "key", "", body.clone()).await?);
    rotate_catalog(&f).await?;
    for invalid in [json!("A".repeat(64)), json!("a"), json!(null), json!(4)] {
        body["toolGateway"]["catalogDigest"] = invalid;
        f.submit(session.id("id"), "key", "", body.clone())
            .await?
            .assert_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "gateway_catalog_digest_invalid",
                "toolGateway.catalogDigest must be 64 lowercase hexadecimal digits.",
            );
    }
    body["toolGateway"] = grant();
    f.submit(session.id("id"), "key", "", body)
        .await?
        .assert_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "gateway_catalog_digest_missing",
            "This gateway requires toolGateway.catalogDigest.",
        );
    let mut request = workflow_request(
        &gateway,
        &json!({"kind":"value","id":"ok","value":{"kind":"literal","value":1}}),
    )?;
    request["toolGateway"] = grant();
    assert_eq!(
        submit_workflow(&f, request).await?.status,
        StatusCode::UNPROCESSABLE_ENTITY
    );
    assert!(
        patina_store::gateway::catalog::pending_discovery(&f.pool, ApplicationId(f.app))
            .await?
            .is_none()
    );
    assert_eq!(gateway.script.lock().unwrap().listed, 0);
    Ok(())
}

async fn gateway_session(f: &Fixture, policy: Value) -> TestResult<Reply> {
    call(&f.router, f.request("POST", "/v1/sessions"), Some(json!({
        "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1}}},
        "policy":{"version":1,"tools":{"gateway":policy}}
    }))).await
}

async fn snapshot(f: &Fixture, run: &str) -> TestResult<Reply> {
    call(
        &f.router,
        f.request("GET", &format!("/v1/runs/{run}")),
        None,
    )
    .await
}

#[tokio::test]
async fn user_catalog_reports_only_intersected_names_and_replays_the_admitted_decision()
-> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    query("UPDATE mcp_server_policy SET user_catalog_rules=$2 WHERE application_id=$1")
        .bind(f.app)
        .bind(json!({"read":[{"prefix":"records."}],"write":[{"exact":"records.set"}]}))
        .execute(&f.pool)
        .await?;
    let agent_tools = [
        "records.get",
        "records.set",
        "absent",
        "other.get",
        "agent.only",
    ];
    let session_tools = [
        "other.get",
        "records.set",
        "absent",
        "session.only",
        "absent",
    ];
    let session = call(&f.router, f.request("POST", "/v1/sessions"), Some(json!({
        "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1},
            "tools":{"gateway":agent_tools}}},
        "policy":{"version":1,"approvals":"decline","tools":{"gateway":{"mode":"allowlist",
            "tools":session_tools}}}
    }))).await?;
    let session = session.id("id");
    let body = user_submission(&gateway, OFFER)?;
    let missing = json!([
        {"name":"absent","reason":"not_offered"},
        {"name":"other.get","reason":"not_permitted"},
        {"name":"records.set","reason":"not_permitted"}
    ]);
    let accepted = f.submit(session, "report", "", body.clone()).await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    assert_eq!(accepted.json["unavailableTools"], missing);
    let run = accepted.id("runId");
    let detail = super::admin::run_detail(&f, run).await?;
    let contains_requested_name = |body: &Value| {
        let text = body.to_string();
        agent_tools
            .iter()
            .chain(&session_tools)
            .any(|name| text.contains(*name))
    };
    assert!(contains_requested_name(&accepted.json));
    assert!(!contains_requested_name(&detail));
    assert_eq!(
        detail["unavailableTools"],
        json!({"notOffered":1,"notPermitted":2})
    );
    let rights: Value = query_scalar(
        "SELECT jsonb_path_query_array(effective,'$.permissions.rights[*].user_gateway')
         FROM execution_authority WHERE application_id=$1 AND node_id=$2",
    )
    .bind(f.app)
    .bind(Uuid::parse_str(run)?)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(rights, json!([]));
    query("UPDATE mcp_server_policy SET user_catalog_rules=$2 WHERE application_id=$1")
        .bind(f.app)
        .bind(json!({"read":[{"exact":"other.get"}]}))
        .execute(&f.pool)
        .await?;
    gateway.script.lock().unwrap().down = true;
    let replay = f.submit(session, "report", "", body).await?;
    assert_eq!(replay.id("runId"), run);
    assert_eq!(replay.json["unavailableTools"], missing);
    assert_eq!(snapshot(&f, run).await?.json["unavailableTools"], missing);
    assert_eq!(gateway.script.lock().unwrap().listed, 1);
    let other = Fixture::new().await?;
    snapshot(&other, run).await?.assert_error(
        StatusCode::NOT_FOUND,
        "not_found",
        "The run was not found.",
    );
    Ok(())
}

#[tokio::test]
async fn user_catalog_strict_refusal_leaves_no_run_pin_or_charge_and_key_can_be_reused()
-> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    let session = f
        .agent(json!({"tools":{"gateway":["other.get","records.get","records.extra"]}}))
        .await?;
    let session = session.id("id");
    let mut body = user_submission(&gateway, OFFER)?;
    body["requireGatewayTools"] = json!(true);
    let refused = f.submit(session, "strict", "", body).await?;
    assert_eq!(
        refused.status,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{}",
        refused.json
    );
    assert_eq!(
        refused.json,
        json!({
            "code":"gateway_tools_unavailable",
            "message":"One or more requested gateway tools are unavailable.",
            "requestId": refused.headers["x-request-id"].to_str()?,
            "details":{"unavailableTools":[
                {"name":"other.get","reason":"not_permitted"},
                {"name":"records.extra","reason":"not_offered"}
            ]}
        })
    );
    let counts: (i64, i64, i64, i64) = query_as(
        "SELECT (SELECT count(*) FROM run WHERE application_id=$1),
                (SELECT count(*) FROM run_user_gateway_catalog WHERE application_id=$1),
                (SELECT count(*) FROM execution_root WHERE application_id=$1),
                (SELECT count(*) FROM execution_charge WHERE application_id=$1)",
    )
    .bind(f.app)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(counts, (0, 0, 0, 0));
    query("UPDATE mcp_server_policy SET user_catalog_rules=$2 WHERE application_id=$1")
        .bind(f.app)
        .bind(json!({"read":[{"prefix":"records."},{"exact":"other.get"}]}))
        .execute(&f.pool)
        .await?;
    let mut body = user_submission(&gateway, &["records.get", "other.get", "records.extra"])?;
    body["requireGatewayTools"] = json!(true);
    let accepted = f.submit(session, "strict", "", body.clone()).await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    assert!(accepted.json.get("unavailableTools").is_none());
    let run = snapshot(&f, accepted.id("runId")).await?;
    assert_eq!(run.status, StatusCode::OK);
    assert!(run.json.get("unavailableTools").is_none());
    let detail = super::admin::run_detail(&f, accepted.id("runId")).await?;
    assert!(detail.get("unavailableTools").is_none());
    body["requireGatewayTools"] = json!(false);
    let conflict = f.submit(session, "strict", "", body).await?;
    assert_eq!(conflict.json["code"], "idempotency_conflict");
    Ok(())
}

#[tokio::test]
async fn user_catalog_profile_and_ceiling_limit_grants_without_requesting_names() -> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    query("UPDATE profile_revision SET settings=settings||$2 WHERE profile_id=$1")
        .bind(&f.profile).bind(json!({"toolPolicy":{"gateway":{"mode":"allowlist","tools":["records.get","profile.only"]}}}))
        .execute(&f.pool).await?;
    query("UPDATE mcp_server_policy SET tool_ceiling=$2,user_catalog_rules=$3 WHERE application_id=$1")
        .bind(f.app).bind(json!({"mode":"allowlist","tools":["other.get","ceiling.only"]}))
        .bind(json!({"read":[{"prefix":"records."},{"prefix":"other."}]})).execute(&f.pool).await?;
    let mut body = user_submission(&gateway, OFFER)?;
    body["requireGatewayTools"] = json!(true);
    for (key, session) in [
        ("omitted", f.new_session().await?),
        ("all", gateway_session(&f, json!({"mode":"all"})).await?),
    ] {
        let response = f.submit(session.id("id"), key, "", body.clone()).await?;
        assert_eq!(response.status, StatusCode::ACCEPTED, "{}", response.json);
        assert!(response.json.get("unavailableTools").is_none());
    }
    let session = gateway_session(
        &f,
        json!({"mode":"allowlist","tools":["records.get","other.get"]}),
    )
    .await?;
    let response = f.submit(session.id("id"), "named", "", body).await?;
    assert_eq!(
        response.json["details"],
        json!({"unavailableTools":[
            {"name":"other.get","reason":"not_permitted"},
            {"name":"records.get","reason":"not_permitted"}
        ]})
    );
    Ok(())
}

#[tokio::test]
async fn user_catalog_reports_all_missing_names_from_a_129_name_session_allowlist() -> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    let mut names: Vec<_> = (0..128).map(|n| format!("records.{n:03}")).collect();
    let missing: Vec<_> = names
        .iter()
        .map(|name| json!({"name":name,"reason":"not_offered"}))
        .collect();
    names.push("records.get".into());
    let session = gateway_session(&f, json!({"mode":"allowlist","tools":names})).await?;
    let body = user_submission(&gateway, &["records.get"])?;
    let accepted = f.submit(session.id("id"), "long", "", body).await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    assert_eq!(accepted.json["unavailableTools"], json!(missing));
    let run = snapshot(&f, accepted.id("runId")).await?;
    assert_eq!(run.json["unavailableTools"], json!(missing));
    Ok(())
}

#[tokio::test]
async fn static_gateway_rejects_strict_admission_and_stores_no_report() -> TestResult {
    let f = Fixture::new().await?;
    let _gateway = registered_gateway(&f).await?;
    let session = f
        .agent(json!({"tools":{"gateway":["Read-Record","absent"]}}))
        .await?;
    let body = json!({"input":{"kind":"text","text":"read"},"toolGateway":grant()});
    let mut strict = body.clone();
    strict["requireGatewayTools"] = json!(true);
    f.submit(session.id("id"), "static", "", strict)
        .await?
        .assert_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "The request is not valid: requireGatewayTools.",
        );
    let accepted = f.submit(session.id("id"), "static", "", body).await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    assert!(accepted.json.get("unavailableTools").is_none());
    let id = accepted.id("runId");
    let run = snapshot(&f, id).await?;
    assert_eq!(run.status, StatusCode::OK);
    assert!(run.json.get("unavailableTools").is_none());
    let stored: Option<Value> =
        query_scalar("SELECT unavailable_tools FROM run WHERE application_id=$1 AND id=$2")
            .bind(f.app)
            .bind(Uuid::parse_str(id)?)
            .fetch_one(&f.pool)
            .await?;
    assert_eq!(stored, None);
    assert_eq!(
        authorized_tools(&f, Uuid::parse_str(id)?).await?,
        [("Read-Record".into(), "Read a record".into())]
    );
    Ok(())
}

#[tokio::test]
async fn user_catalog_rechecks_registration_pins_exact_rights_and_replays_without_discovery()
-> TestResult {
    use patina_contracts::{ProfileId, SessionId, v1::SubmitRunRequest};
    use patina_store::runs::{
        AcceptRunOutcome, RequestedTools, RunAdmission, accept_run_with_tools,
    };
    use patina_tools::mcp::user_catalog::{CatalogCache, Refusal};
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    let session = f.new_session().await?;
    let (digest, page) = offer(OFFER)?;
    let mut body = json!({"input":{"kind":"text","text":"read"},"toolGateway":grant()});
    body["toolGateway"]["catalogDigest"] = json!(digest);
    let request: SubmitRunRequest = serde_json::from_value(body.clone())?;
    let receipt = request.digest(&ProfileId(f.profile.clone()), 1)?;
    let grant = request.tool_gateway.as_ref().ok_or("missing grant")?;
    let admission = RunAdmission {
        application_id: ApplicationId(f.app),
        session_id: SessionId(Uuid::parse_str(session.id("id"))?),
        idempotency_key: "key",
        request_digest: &receipt,
        include_receipt: true,
        input: &body["input"],
        instructions: None,
        output_schema: None,
        deadline_ms: None,
        max_output_tokens: 128,
        model: None,
        weight: 1,
        unsupported_limit: None,
        options: patina_store::runs::RunOptions::default(),
    };
    let accept = |listed| {
        accept_run_with_tools(
            &f.pool,
            &admission,
            RequestedTools {
                gateway: Some(grant),
                listed,
                ..Default::default()
            },
        )
    };
    let cache = CatalogCache::default();
    let list = || async {
        let AcceptRunOutcome::CatalogRequired(pending) = accept(None).await.unwrap() else {
            panic!("expected catalog discovery")
        };
        pending.list(&cache, grant).await
    };
    let mut changed = page.clone();
    changed["tools"][0]["description"] = json!("changed");
    gateway.script.lock().unwrap().catalog = Some(changed);
    assert!(matches!(list().await, Err(Refusal::Mismatch)));
    gateway.script.lock().unwrap().catalog = Some(page.clone());
    let before_policy = list().await?;
    query("UPDATE mcp_server_policy SET user_catalog_rules='{}' WHERE application_id=$1")
        .bind(f.app)
        .execute(&f.pool)
        .await?;
    assert!(matches!(
        accept(Some(&before_policy)).await?,
        AcceptRunOutcome::CatalogRefused(Refusal::Mismatch)
    ));
    let _ = list().await?;
    rotate_catalog(&f).await?;
    let stale = list().await?;
    rotate_catalog(&f).await?;
    assert!(matches!(
        accept(Some(&stale)).await?,
        AcceptRunOutcome::CatalogRefused(Refusal::Mismatch)
    ));
    let count: i64 = query_scalar("SELECT count(*) FROM run WHERE application_id=$1")
        .bind(f.app)
        .fetch_one(&f.pool)
        .await?;
    assert_eq!(count, 0);
    let _ = list().await?;
    let mut replaced = page.clone();
    replaced["_meta"]["patina/gateway"]["catalogDigest"] = json!("0".repeat(64));
    gateway.script.lock().unwrap().catalog = Some(replaced);
    assert!(matches!(list().await, Err(Refusal::Mismatch)));
    gateway.script.lock().unwrap().catalog = Some(page);
    let listed = list().await?;
    let AcceptRunOutcome::Accepted(accepted) = accept(Some(&listed)).await? else {
        return Err("catalog admission failed".into());
    };
    let run = accepted.run.id;
    check_user_pin(&f, run).await?;
    gateway.script.lock().unwrap().down = true;
    let replay = f.submit(session.id("id"), "key", "", body.clone()).await?;
    assert_eq!(replay.id("runId"), run.0.to_string());
    body["toolGateway"]["catalogDigest"] = json!("f".repeat(64));
    assert_eq!(
        f.submit(session.id("id"), "key", "", body).await?.status,
        StatusCode::CONFLICT
    );
    Ok(())
}

async fn check_user_pin(f: &Fixture, run: patina_contracts::RunId) -> TestResult {
    use patina_store::{gateway::user_catalog::pinned, sessions::ActorScope};
    let scope = ActorScope {
        application_id: ApplicationId(f.app),
        tenant_id: super::TENANT,
        actor_id: super::ACTOR,
    };
    let encoded = pinned(&f.pool, scope, run).await?.ok_or("missing pin")?;
    assert!(encoded.contains("private fixture"));
    for foreign in [
        ActorScope {
            tenant_id: "other",
            ..scope
        },
        ActorScope {
            actor_id: "other",
            ..scope
        },
        ActorScope {
            application_id: ApplicationId(Uuid::now_v7()),
            ..scope
        },
    ] {
        assert!(pinned(&f.pool, foreign, run).await?.is_none());
    }
    let rights: Vec<(String, bool)> = query_as(
        "SELECT g->>'definition',(g->>'write')::boolean FROM execution_authority a
        JOIN run_user_gateway_catalog c ON (c.application_id,c.run_id)=(a.application_id,a.node_id),
        jsonb_path_query(a.effective,'$.permissions.rights[*].user_gateway') g
        WHERE a.application_id=$1 AND a.node_id=$2 AND c.tenant_id=$3 AND c.actor_id=$4",
    )
    .bind(f.app)
    .bind(run.0)
    .bind(super::TENANT)
    .bind(super::ACTOR)
    .fetch_all(&f.pool)
    .await?;
    let tool = serde_json::from_value(
        json!({"name":"records.get","description":"private fixture",
        "inputSchema":{"type":"object"},"sourceId":"s","connectionId":"c","authorizationRevision":"1","effect":"read"}),
    )?;
    assert_eq!(
        rights,
        [(
            patina_contracts::v1::gateway_catalog_digest(&[tool])?,
            false
        )]
    );
    let authority: String = query_scalar(
        "SELECT effective::text FROM execution_authority WHERE application_id=$1 AND node_id=$2",
    )
    .bind(f.app)
    .bind(run.0)
    .fetch_one(&f.pool)
    .await?;
    assert!(!authority.contains("records.get"));
    let worker = patina_store::execution::WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    worker.heartbeat(&f.pool, 120_000).await?;
    let rejected = query("UPDATE worker_registration SET adapters=adapters #- '{patina,maintenanceUserCatalogVersion}' WHERE instance_id=$1")
        .bind(worker.instance_id).execute(&f.pool).await.err().ok_or("incompatible worker registered")?;
    assert_eq!(
        rejected.as_database_error().and_then(|e| e.constraint()),
        Some("require_user_catalog_worker")
    );

    Ok(())
}
