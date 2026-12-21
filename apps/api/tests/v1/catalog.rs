use super::*;

#[path = "catalog/rollback.rs"]
mod rollback;

async fn publishing_app() -> TestResult<Fixture> {
    let f = Fixture::new().await?;
    sqlx::query("UPDATE application SET catalog_management=true WHERE id=$1")
        .bind(f.app)
        .execute(&f.pool)
        .await?;
    Ok(f)
}

fn definition(f: &Fixture, role: &str) -> Value {
    json!({"kind":"agent","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1},"role":role,"limits":{"maxOutputTokens":32},"tools":{"native":"none"}}})
}
async fn post(f: &Fixture, path: &str, key: &str, body: Value) -> TestResult<Reply> {
    call(
        &f.router,
        f.request("POST", path).header("idempotency-key", key),
        Some(body),
    )
    .await
}

#[tokio::test]
async fn catalog_publications_serialize_and_session_retains_its_agent() -> TestResult {
    let f = publishing_app().await?;
    let body = json!({"name":"editor","displayName":"Editor","body":definition(&f,"original")});
    let first = post(&f, "/v1/catalog", "create", body.clone()).await?;
    assert_eq!(first.status, StatusCode::OK, "{}", first.json);
    assert_eq!(
        first.json,
        post(&f, "/v1/catalog", "create", body).await?.json
    );
    let id = first.id("entryId");
    let selector = json!({"agent":{"type":"catalog","id":id,"version":1}});
    let session = call(
        &f.router,
        f.request("POST", "/v1/sessions"),
        Some(selector.clone()),
    )
    .await?;
    assert_eq!(session.json["agent"]["digest"], first.json["digest"]);
    let path = format!("/v1/catalog/{id}/versions");
    let next = json!({"body":definition(&f,"new")});
    let (a, b) = tokio::try_join!(
        post(&f, &path, "two", next.clone()),
        post(&f, &path, "three", next.clone())
    )?;
    assert_eq!(a.json["digest"], b.json["digest"]);
    assert_ne!(a.json["version"], b.json["version"]);
    assert_eq!(
        post(&f, &path, "create", next).await?.json["code"],
        "idempotency_conflict"
    );
    assert_eq!(
        call(&f.router, f.request("GET", &path), None).await?.json["versions"][2],
        first.json
    );
    let entry = format!("/v1/catalog/{id}");
    assert_eq!(
        call(&f.router, f.request("DELETE", &entry), None)
            .await?
            .status,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        call(&f.router, f.request("POST", "/v1/sessions"), Some(selector))
            .await?
            .status,
        StatusCode::NOT_FOUND
    );
    let mut req = prompt("continue");
    req["limits"] = json!({"maxOutputTokens":100});
    let run = f.submit(session.id("id"), "run", "", req).await?;
    assert!(run.status.is_success(), "{}", run.json);
    let pin:(String,i32)=sqlx::query_as("SELECT instructions->>'system',max_output_tokens FROM run WHERE application_id=$1 AND session_id=$2")
        .bind(f.app).bind(Uuid::parse_str(session.id("id"))?).fetch_one(&f.pool).await?;
    assert_eq!(pin, ("original".into(), 32));
    Ok(())
}

#[tokio::test]
async fn only_one_append_can_advance_the_same_expected_catalog_head() -> TestResult {
    let f = publishing_app().await?;
    let create = json!({"name":"editor","displayName":"Editor","body":definition(&f,"original")});
    let first = post(&f, "/v1/catalog", "create", create.clone()).await?;
    let path = format!("/v1/catalog/{}/versions", first.id("entryId"));
    let append = |role: &str| json!({"expectedLatestVersion":1,"body":definition(&f,role)});
    let (a, b) = tokio::try_join!(
        post(&f, &path, "a", append("a")),
        post(&f, &path, "b", append("b"))
    )?;
    let (winner, loser, key) = if a.status == StatusCode::OK {
        (a, b, "a")
    } else {
        (b, a, "b")
    };
    assert_eq!(winner.status, StatusCode::OK, "{}", winner.json);
    assert_eq!(winner.json["version"], 2);
    assert_eq!(winner.json["body"]["definition"]["role"], key);
    assert_eq!(loser.status, StatusCode::CONFLICT, "{}", loser.json);
    assert_eq!(loser.json["code"], "catalog_version_conflict");
    let third = post(
        &f,
        &path,
        "third",
        json!({"expectedLatestVersion":2,"body":definition(&f,"latest")}),
    )
    .await?;
    assert_eq!(third.json["version"], 3);
    assert_eq!(
        post(&f, "/v1/catalog", "create", create).await?.json,
        first.json
    );
    assert_eq!(post(&f, &path, key, append(key)).await?.json, winner.json);
    let history = call(&f.router, f.request("GET", &path), None).await?;
    assert_eq!(
        history.json["versions"],
        json!([third.json, winner.json, first.json])
    );
    Ok(())
}

#[tokio::test]
async fn catalog_hides_foreign_entries_versions_and_profile_grants() -> TestResult {
    let f = publishing_app().await?;
    let other = publishing_app().await?;
    let body = json!({"name":"editor","displayName":"Editor","body":definition(&f,"original")});
    let entry = post(&f, "/v1/catalog", "create", body.clone()).await?;
    let id = entry.id("entryId");
    let path = format!("/v1/catalog/{id}");
    for (method, suffix) in [("GET", ""), ("GET", "/versions/1"), ("DELETE", "")] {
        assert_eq!(
            call(
                &other.router,
                other.request(method, &format!("{path}{suffix}")),
                None
            )
            .await?
            .status,
            StatusCode::NOT_FOUND
        );
    }
    assert_eq!(
        post(&other, "/v1/catalog", "foreign", body).await?.status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        post(
            &other,
            &format!("{path}/versions"),
            "foreign",
            json!({"body":definition(&other,"wrong")})
        )
        .await?
        .status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        call(
            &other.router,
            other.request("POST", "/v1/sessions"),
            Some(json!({"agent":{"type":"catalog","id":id,"version":1}}))
        )
        .await?
        .status,
        StatusCode::NOT_FOUND
    );
    Ok(())
}

#[tokio::test]
async fn admission_walks_transitive_dependencies_and_pins_nested_workflows() -> TestResult {
    let f = publishing_app().await?;
    let foreign = publishing_app().await?;
    let workflow = json!({"formatVersion":1,"inputSchema":{},"outputSchema":{},"root":{"kind":"value","id":"constant","value":{"kind":"literal","value":42}}});
    let published=post(&foreign,"/v1/catalog","create",json!({"name":"quote","displayName":"Quote","body":{"kind":"workflow","definition":workflow}})).await?;
    let hidden=f.agent(json!({"tools":{"workflows":[{"type":"catalog","id":published.id("entryId"),"version":1}]}})).await?;
    assert_eq!(hidden.status, StatusCode::NOT_FOUND);
    let mut child = definition(&f, "review")["definition"].clone();
    child["tools"]["workflows"] = json!([{"type":"inline","definition":workflow}]);
    let nested = json!({"kind":"agent","id":"agent","prompt":["nested"],"agent":{"type":"inline","definition":child}});
    let mut root = workflow.clone();
    root["root"] = nested;
    let response = f
        .agent(json!({"tools":{"workflows":[{"type":"inline","definition":root}]}}))
        .await?;
    assert_eq!(response.status, StatusCode::CREATED, "{}", response.json);
    let snapshots: i64 =
        query_scalar("SELECT count(*) FROM execution_snapshot WHERE application_id=$1 AND manifest ? 'stepWorkflows'")
            .bind(f.app)
            .fetch_one(&f.pool)
            .await?;
    assert_eq!(snapshots, 1);
    assert_eq!(
        f.agent(json!({"sandboxMode":"always"})).await?.status,
        StatusCode::BAD_REQUEST
    );
    let legacy = call(
        &f.router,
        f.request("POST", "/v1/sessions"),
        Some(json!({"profileId":f.profile})),
    )
    .await?;
    assert_eq!(legacy.status, StatusCode::BAD_REQUEST);
    Ok(())
}

#[tokio::test]
async fn inline_definitions_are_private_and_live_until_the_last_snapshot_is_retired() -> TestResult
{
    let f = Fixture::new().await?;
    let first = f.new_session().await?;
    let second = f.new_session().await?;
    let list = call(&f.router, f.request("GET", "/v1/catalog"), None).await?;
    assert_eq!(list.json["entries"], json!([]));
    for (session, remaining) in [(first, 1_i64), (second, 0)] {
        query("DELETE FROM session WHERE application_id=$1 AND id=$2")
            .bind(f.app)
            .bind(Uuid::parse_str(session.id("id"))?)
            .execute(&f.pool)
            .await?;
        patina_store::workflows::delete_expired_workflows(&f.pool, Some(ApplicationId(f.app)), 10)
            .await?;
        let count: i64 =
            query_scalar("SELECT count(*) FROM catalog_definition WHERE application_id=$1")
                .bind(f.app)
                .fetch_one(&f.pool)
                .await?;
        assert_eq!(count, remaining);
    }
    Ok(())
}

fn workflow(root: &Value) -> Value {
    json!({"kind":"workflow","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},"root":root}})
}
async fn check(f: &Fixture, body: &Value) -> TestResult<Value> {
    let reply = call(
        &f.router,
        f.request("POST", "/v1/catalog/validate"),
        Some(json!({"body":body})),
    )
    .await?;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.json);
    Ok(reply.json)
}

#[tokio::test]
async fn publication_completes_gateway_assertions_and_replays_the_original_version() -> TestResult {
    let f = publishing_app().await?;
    let other = publishing_app().await?;
    query("UPDATE application SET tool_gateway_name='fixture',tool_gateway_url='https://gateway.example/mcp' WHERE id=$1").bind(f.app).execute(&f.pool).await?;
    let schema = json!({"type":"object","additionalProperties":false});
    query("WITH server AS (
              INSERT INTO mcp_server_policy(application_id,registration_generation)
              SELECT id,gateway_registration_generation FROM application WHERE id=$1 RETURNING application_id)
            INSERT INTO mcp_tool_policy(application_id,original_name,definition,enabled)
              SELECT application_id,'Lookup',$2,true FROM server")
      .bind(f.app).bind(json!({"readOnly":true,"inputSchema":schema})).execute(&f.pool).await?;
    let tool = json!({"kind":"tool","id":"lookup","target":{"source":"gateway","name":"Lookup"},
        "arguments":{"kind":"input","path":[]},"outputSchema":{},"timeoutMs":5000,"maxOutputBytes":1024});
    let body = workflow(&tool);
    let preview = check(&f, &body).await?;
    assert_eq!(preview["valid"], true, "{preview}");
    let expected = json!({"source":"gateway","name":"Lookup","effect":"read","inputSchema":schema,
        "schemaDigest":"sha256:00bae11fc3b23679192cc8be201e1dc95b7d07a58aef9d46aa45a8a886e6d361"});
    assert_eq!(
        preview["resolved"]["definition"]["root"]["target"],
        expected
    );
    let count: i64 = query_scalar(
        "SELECT (SELECT count(*) FROM catalog_definition WHERE application_id=$1)
        +(SELECT count(*) FROM catalog_entry WHERE application_id=$1)
        +(SELECT count(*) FROM catalog_version WHERE application_id=$1)
        +(SELECT count(*) FROM execution_snapshot WHERE application_id=$1)",
    )
    .bind(f.app)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(count, 0);
    let create = json!({"name":"lookup","displayName":"Lookup","body":body});
    let first = post(&f, "/v1/catalog", "initial", create.clone()).await?;
    assert_eq!(first.status, StatusCode::OK, "{}", first.json);
    assert_eq!(first.json["body"], preview["resolved"]);
    assert_eq!(
        first.json["digest"],
        "sha256:b30105e1a5225f029d1141222ea7ca8d7832183a12406c4f2fb9d1170e17e7db"
    );
    let versions = format!("/v1/catalog/{}/versions", first.id("entryId"));
    let read = call(&f.router, f.request("GET", &format!("{versions}/1")), None).await?;
    assert_eq!(read.json, first.json);
    let explicit = post(&f, &versions, "explicit", json!({"body":read.json["body"]})).await?;
    assert_eq!(explicit.status, StatusCode::OK, "{}", explicit.json);
    assert_eq!(explicit.json["digest"], first.json["digest"]);
    assert_eq!(explicit.json["body"], read.json["body"]);
    for (field, wrong) in [
        ("effect", json!("write")),
        ("schemaDigest", json!("wrong")),
        ("inputSchema", json!({"type":"string"})),
    ] {
        let mut assertion = body.clone();
        assertion["definition"]["root"]["target"][field] = wrong;
        assert_eq!(
            check(&f, &assertion).await?["issues"][0]["path"],
            format!("/definition/root/target/{field}")
        );
        let error = post(&f, &versions, field, json!({"body":assertion})).await?;
        assert_eq!(error.json["code"], "unsupported_capability");
    }
    assert_eq!(
        post(&other, "/v1/catalog", "foreign", create.clone())
            .await?
            .json["code"],
        "not_found"
    );
    let mut unknown = body.clone();
    unknown["definition"]["root"]["target"]["name"] = json!("Missing");
    assert_eq!(
        post(&f, &versions, "unknown", json!({"body":unknown}))
            .await?
            .json["code"],
        "not_found"
    );
    query("UPDATE mcp_tool_policy SET effect_override='write' WHERE application_id=$1")
        .bind(f.app)
        .execute(&f.pool)
        .await?;
    assert_eq!(
        post(&f, "/v1/catalog", "initial", create).await?.json,
        first.json
    );
    let refused = post(
        &f, &format!("/v1/catalog/{}/rollback", first.id("entryId")), "restore",
        json!({"sourceVersion":1,"expectedLatestVersion":2,"expectedSourceDigest":first.json["digest"]}),
    ).await?;
    assert_eq!(refused.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(refused.json["code"], "unsupported_capability");
    let next = post(&f, &versions, "changed", json!({"body":body})).await?;
    assert_eq!(next.json["version"], 3);
    assert_ne!(next.json["digest"], first.json["digest"]);
    assert_eq!(
        next.json["body"]["definition"]["root"]["target"]["effect"],
        "write"
    );
    Ok(())
}

#[tokio::test]
async fn validation_collects_scoped_expression_limit_and_hidden_dependency_issues() -> TestResult {
    let f = publishing_app().await?;
    let other = publishing_app().await?;
    let make = |fixture: &Fixture| json!({"name":"agent","displayName":"Agent","body":definition(fixture,"helper")});
    let local = post(&f, "/v1/catalog", "local", make(&f)).await?;
    let foreign = post(&other, "/v1/catalog", "foreign", make(&other)).await?;
    let id = local.id("entryId");
    let agent = |name: &str, id: &str, version: u32| json!({"kind":"agent","id":name,"agent":{"type":"catalog","id":id,"version":version},"prompt":["go"]});
    let valid = workflow(&agent("first", id, 1));
    assert_eq!(check(&f, &valid).await?["valid"], true);
    assert_eq!(
        check(&f, &workflow(&agent("first", id, 2))).await?["issues"][0]["code"],
        "not_found"
    );
    call(
        &f.router,
        f.request("DELETE", &format!("/v1/catalog/{id}")),
        None,
    )
    .await?;
    let mut invalid = workflow(&json!({"kind":"parallel","id":"all","branches":[
        agent("archived",id,1),agent("foreign",foreign.id("entryId"),1),
        {"kind":"value","id":"bad","value":{"kind":"object","fields":{"a/b~":{"kind":"item","path":[]},
            "unknown":{"kind":"step","id":"absent","path":[]},"outside":{"kind":"round"}}}},
        {"kind":"agent","id":"ungranted","prompt":["go"],"agent":{"type":"inline","definition":definition(&other,"helper")["definition"]}}
    ]}));
    invalid["definition"]["limits"] = json!({"maxInvocations":1001,"maxParallel":65});
    invalid["definition"]["root"]["branches"][3]["catch"] = json!([{"codes":["invocation_failed"],
        "then":{"id":"recover","kind":"value","value":{"kind":"step","id":"archived","path":[]}}}]);
    let report = check(&f, &invalid).await?;
    assert_eq!(report["valid"], false);
    assert!(report["resolved"].is_null());
    let issues = report["issues"].as_array().ok_or("missing issues")?;
    for id in ["absent", "archived"] {
        let expected = format!("`{id}` must be a completed step in this scope.");
        assert!(
            issues.iter().any(|issue| issue["message"] == expected),
            "{report}"
        );
    }
    for (path, code) in [
        (
            "/definition/root/branches/3/catch/0/then/value",
            "invalid_request",
        ),
        ("/definition/root/branches/0/agent", "not_found"),
        ("/definition/root/branches/1/agent", "not_found"),
        (
            "/definition/root/branches/2/value/fields/a~1b~0",
            "invalid_request",
        ),
        (
            "/definition/root/branches/2/value/fields/unknown",
            "invalid_request",
        ),
        (
            "/definition/root/branches/2/value/fields/outside",
            "invalid_request",
        ),
        (
            "/definition/root/branches/3/agent/definition/profile",
            "not_found",
        ),
        ("/definition/limits/maxParallel", "invalid_request"),
        ("/definition/limits/maxInvocations", "invalid_request"),
    ] {
        assert!(
            issues
                .iter()
                .any(|issue| issue["path"] == path && issue["code"] == code),
            "{path} {report}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn chat_workflow_requires_object_arguments_inline_and_by_reference() -> TestResult {
    let f = publishing_app().await?;
    sqlx::query("UPDATE profile_revision SET capabilities=capabilities || '{\"tools\":true}' WHERE profile_id=$1").bind(&f.profile).execute(&f.pool).await?;
    let mut standalone =
        workflow(&json!({"kind":"value","id":"echo","value":{"kind":"input","path":[]}}));
    standalone["definition"]["inputSchema"] = json!({"type":"string"});
    let entry = post(
        &f,
        "/v1/catalog",
        "scalar",
        json!({"name":"echo","displayName":"Echo","body":standalone}),
    )
    .await?;
    let mut body = definition(&f, "call");
    for (selector, suffix) in [
        (
            json!({"type":"inline","definition":standalone["definition"]}),
            "/definition/inputSchema",
        ),
        (
            json!({"type":"catalog","id":entry.id("entryId"),"version":1}),
            "",
        ),
    ] {
        body["definition"]["tools"]["workflows"] = json!([selector]);
        let result = check(&f, &body).await?;
        assert_eq!(result["valid"], false);
        assert_eq!(
            result["issues"][0]["path"],
            format!("/definition/tools/workflows/0{suffix}")
        );
    }
    Ok(())
}

#[tokio::test]
async fn validation_and_catalog_history_keep_the_exact_agent_selector() -> TestResult {
    let f = publishing_app().await?;
    let agent = post(
        &f,
        "/v1/catalog",
        "agent",
        json!({"name":"editor","displayName":"Editor","body":definition(&f,"original")}),
    )
    .await?;
    let selector = json!({"type":"catalog","id":agent.id("entryId"),"version":1});
    let body = workflow(&json!({"kind":"agent","id":"review","agent":selector,"prompt":["go"]}));
    let preview = check(&f, &body).await?;
    assert_eq!(preview["resolved"]["definition"]["root"]["agent"], selector);
    let published = post(
        &f,
        "/v1/catalog",
        "workflow",
        json!({"name":"review","displayName":"Review","body":body}),
    )
    .await?;
    assert_eq!(published.status, StatusCode::OK, "{}", published.json);
    assert_eq!(published.json["body"], preview["resolved"]);
    let path = format!("/v1/catalog/{}/versions", published.id("entryId"));
    let history = call(&f.router, f.request("GET", &path), None).await?;
    assert_eq!(
        history.json["versions"][0]["body"]["definition"]["root"]["agent"],
        selector
    );
    Ok(())
}

#[tokio::test]
async fn expanded_plan_must_fit_the_execution_limit() -> TestResult {
    let f = publishing_app().await?;
    let mut agent = definition(&f, "writer");
    agent["definition"]["instructions"] = json!({"developer":"x".repeat(8192)});
    let published = post(
        &f,
        "/v1/catalog",
        "agent",
        json!({"body":agent,"name":"writer","displayName":"Writer"}),
    )
    .await?;
    assert_eq!(published.status, StatusCode::OK);
    let id = published.id("entryId");
    let steps:Vec<_>=(0..40).map(|i|json!({"kind":"agent","id":format!("step{i}"),"agent":{"type":"catalog","id":id,"version":1},"prompt":["go"]})).collect();
    let body = workflow(&json!({"kind":"sequence","id":"all","steps":steps}));
    let validation = check(&f, &body).await?;
    let published = post(
        &f,
        "/v1/catalog",
        "workflow",
        json!({"body":body,"name":"writers","displayName":"Writers"}),
    )
    .await?;
    assert_eq!(
        validation["valid"], false,
        "published status {}",
        published.status
    );
    assert_eq!(validation["issues"][0]["path"], "/definition");
    assert!(
        validation["issues"][0]["message"]
            .as_str()
            .is_some_and(|m| m.contains("256 KiB"))
    );
    assert_eq!(published.status, StatusCode::BAD_REQUEST);
    Ok(())
}

#[tokio::test]
async fn team_catalog_member_keeps_the_selected_version_after_publication_and_archive() -> TestResult
{
    let f = publishing_app().await?;
    let first = post(
        &f,
        "/v1/catalog",
        "publish",
        json!({"name":"editor","displayName":"Editor","body":definition(&f,"original")}),
    )
    .await?;
    let id = first.id("entryId");
    let entry = format!("/v1/catalog/{id}");
    let second = post(
        &f,
        &format!("{entry}/versions"),
        "replace",
        json!({"body":definition(&f,"replacement")}),
    )
    .await?;
    assert_eq!(second.json["version"], 2);
    let request = json!({
        "members":[
            {"name":"lead","agent":{"type":"inline","definition":definition(&f,"manager")["definition"]},"send":true,"wake":true,"assign":true},
            {"name":"editor","agent":{"type":"catalog","id":id,"version":1},"send":true,"wake":false,"assign":false}
        ],
        "limits":{"maxMessages":4,"maxParallel":2,"maxTasks":3,"maxTurns":8,"durationMs":10000}
    });
    let create = || {
        call(
            &f.router,
            f.request("POST", "/v1/teams"),
            Some(request.clone()),
        )
    };
    let team = create().await?;
    assert_eq!(team.status, StatusCode::OK);
    assert_eq!(
        call(&f.router, f.request("DELETE", &entry), None)
            .await?
            .status,
        StatusCode::NO_CONTENT
    );
    assert_eq!(create().await?.status, StatusCode::NOT_FOUND);
    let session = team.json["members"][1]["sessionId"]
        .as_str()
        .ok_or("missing editor")?;
    let run = f.submit(session, "return", "", prompt("continue")).await?;
    assert!(run.status.is_success(), "{}", run.json);
    let role: String = query_scalar(
        "SELECT instructions->>'system' FROM run WHERE application_id=$1 AND session_id=$2",
    )
    .bind(f.app)
    .bind(Uuid::parse_str(session)?)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(role, "original");
    Ok(())
}

#[tokio::test]
async fn team_snapshot_allows_answering_a_woken_member() -> TestResult {
    use patina_store::{
        execution::{WorkerRegistration, claim_run},
        mcp_tasks::{Destination, Parked, park_call},
        teams,
    };
    let f = Fixture::new().await?;
    query("UPDATE profile_revision SET settings=settings||'{\"askUser\":true,\"callModels\":[\"fixture\"]}', deadline_ms=60000 WHERE profile_id=$1")
        .bind(&f.profile).execute(&f.pool).await?;
    let member = |name: &str| json!({"name":name,"agent":{"type":"inline","definition":definition(&f,name)["definition"]},"send":true,"wake":true,"assign":name=="lead"});
    let team = call(
        &f.router,
        f.request("POST", "/v1/teams"),
        Some(json!({
            "members":[member("lead"),member("editor")],
            "limits":{"maxMessages":4,"maxParallel":2,"maxTasks":3,"maxTurns":8,"durationMs":60000}
        })),
    )
    .await?;
    let path = format!("/v1/teams/{}", team.id("id"));
    let session = team.json["members"][0]["sessionId"].as_str().unwrap();
    let root = f.submit(session, "start", "", prompt("start")).await?;
    assert_eq!(root.status, StatusCode::ACCEPTED, "{}", root.json);
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 2,
        provider_key_id: Some("team".into()),
        subscriptions_resolved: false,
    };
    worker.heartbeat(&f.pool, 60000).await?;
    let claim = || {
        claim_run(
            &f.pool,
            &worker,
            Some(ApplicationId(f.app)),
            30_000,
            120_000,
        )
    };
    let lead = claim().await?.ok_or("lead")?;
    let sent = teams::command(
        &f.pool,
        lead.fence,
        "wake",
        &json!({"action":"send","member":"editor","text":"review"}),
    )
    .await?;
    assert!(matches!(sent, teams::Reply::Data(_)));
    let child = claim().await?.ok_or("wake")?;
    let wait = patina_tools::InputWait::Questions(vec![patina_contracts::v1::Question::Text {
        header: None,
        question: "Which city?".into(),
    }]);
    assert_eq!(
        park_call(
            &f.pool,
            child.fence,
            Uuid::now_v7(),
            "checkpoint",
            Destination::Input(&wait)
        )
        .await?,
        Parked::Parked
    );
    let teams::Reply::Data(preview) =
        teams::command(&f.pool, lead.fence, "list", &json!({"action":"list"})).await?
    else {
        return Err("expected team preview".into());
    };
    assert!(preview["members"][1].get("activeRun").is_none());
    let snapshot = call(&f.router, f.request("GET", &path), None).await?;
    assert_eq!(snapshot.json["tasks"], json!([]));
    let active = &snapshot.json["members"][1]["activeRun"];
    assert_eq!(active["status"], "waiting", "{}", snapshot.json);
    let id = active["runId"].as_str().unwrap();
    let input = active["pendingInputs"][0]["inputId"].as_str().unwrap();
    let answer = call(
        &f.router,
        f.request("POST", &format!("/v1/runs/{id}/inputs/{input}")),
        Some(json!({"action":"answer","value":"Paris"})),
    )
    .await?;
    assert_eq!(answer.status, StatusCode::OK, "{}", answer.json);
    assert_eq!(
        claim().await?.ok_or("resume")?.fence.run_id.0.to_string(),
        id
    );
    Ok(())
}
