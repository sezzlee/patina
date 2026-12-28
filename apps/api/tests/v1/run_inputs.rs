use super::*;

async fn gateway_caller(fixture: &Fixture) -> TestResult<patina_store::execution::RunFence> {
    query(
        "UPDATE application SET allow_approval_forwarding = true, tool_gateway_name = 'fixture',
           tool_gateway_url = 'http://10.42.0.9/mcp' WHERE id = $1",
    )
    .bind(fixture.app)
    .execute(&fixture.pool)
    .await?;
    query(
        "UPDATE profile_revision SET deadline_ms = 60000, settings = settings || $2
         WHERE profile_id = $1 AND revision = 1",
    )
    .bind(&fixture.profile)
    .bind(json!({"toolPolicy": {"native": "none", "gateway": {"mode": "all"}}}))
    .execute(&fixture.pool)
    .await?;
    discovered_tools(fixture, &[("Cancel".into(), json!({"readOnly":false}))]).await?;
    let session = call(
        &fixture.router,
        fixture.request("POST", "/v1/sessions"),
        Some(json!({"agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile,"revision":1}}}, "policy": {
            "version": 1, "tools": {"native": "none", "gateway": {"mode": "all"}},
            "approvals": "forward", "gatewayApprovalKind": "gateway_tool"
        }})),
    )
    .await?;
    let accepted = fixture
        .submit(
            session.id("id"),
            "approval",
            "",
            json!({"input":{"kind":"text","text":"hello"},
                   "toolGateway":{"mode":"fenced-v1","token":"0123456789abcdef","productFence":2,"grantGeneration":4}}),
        )
        .await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED);
    let run_id = Uuid::parse_str(accepted.id("runId"))?;
    let run = accounting::claim(fixture).await?.fence;
    assert_eq!(run.run_id.0, run_id);
    Ok(run)
}

async fn park_gateway_approval(
    fixture: &Fixture,
    run: patina_store::execution::RunFence,
) -> TestResult<Uuid> {
    use patina_store::mcp_tasks::{Destination, Parked, park_call};
    let run_id = run.run_id.0;
    query(
        "WITH server AS (SELECT application_id,registration_generation FROM mcp_server_policy WHERE application_id=$1),
          tool AS (SELECT original_name,definition FROM mcp_tool_policy WHERE application_id=$1) INSERT INTO run_mcp_catalog (application_id, run_id, registration_generation, catalog)
         SELECT application_id, $2, registration_generation, jsonb_build_array(jsonb_build_object(
            'originalName', original_name, 'effect', 'write', 'definition', definition)) FROM server, tool",
    ).bind(fixture.app).bind(run_id).execute(&fixture.pool).await?;
    let wait = patina_tools::InputWait::Write {
        catalog_arguments: None,
        server: None,
        name: "Cancel".into(),
        arguments: [1; 32],
        summary: "Cancel a test order".into(),
    };
    assert_eq!(
        park_call(
            &fixture.pool,
            run,
            Uuid::now_v7(),
            "{}",
            Destination::Input(&wait)
        )
        .await?,
        Parked::Parked
    );
    Ok(
        sqlx::query_scalar("SELECT id FROM run_input WHERE (application_id,run_id)=($1,$2)")
            .bind(fixture.app)
            .bind(run_id)
            .fetch_one(&fixture.pool)
            .await?,
    )
}

#[tokio::test]
async fn waiting_run_exposes_scoped_input_metadata_and_a_stable_receipt() -> TestResult {
    let fixture = Fixture::new().await?;
    let run = gateway_caller(&fixture).await?;
    let run_id = run.run_id.0;
    let approval = park_gateway_approval(&fixture, run).await?;
    let path = format!("/v1/runs/{run_id}/inputs/{approval}");
    let snapshot = call(
        &fixture.router,
        fixture.request("GET", &format!("/v1/runs/{run_id}")),
        None,
    )
    .await?;
    assert_eq!(snapshot.status, StatusCode::OK);
    assert_eq!(snapshot.json["status"], "waiting");
    assert_eq!(snapshot.json["waitReason"], "input");
    let metadata = &snapshot.json["pendingInputs"][0];
    assert_eq!(metadata["inputId"], approval.to_string());
    assert_eq!(metadata["source"], "gateway");
    assert!(metadata.get("request").is_none());
    let detail = call(&fixture.router, fixture.request("GET", &path), None).await?;
    assert_eq!(detail.status, StatusCode::OK);
    assert_eq!(detail.headers["cache-control"], "no-store");
    assert_eq!(detail.json["request"]["tool"], "Cancel");
    assert!(detail.json.get("catalogApproval").is_none());
    assert!(detail.json.get("applicationOnly").is_none());
    assert_eq!(detail.json["state"], "open");
    let body = json!({"action":"decline"});
    let wrong_actor = Request::builder()
        .method("POST")
        .uri(&path)
        .header("authorization", format!("Bearer {}", fixture.key))
        .header("patina-tenant", TENANT)
        .header("patina-actor", "another-actor");
    assert_eq!(
        call(&fixture.router, wrong_actor, Some(body.clone()))
            .await?
            .status,
        StatusCode::NOT_FOUND
    );
    let malformed = call(
        &fixture.router,
        fixture.request("POST", &path),
        Some(json!({"action":"declined"})),
    )
    .await?;
    assert_eq!(malformed.status, StatusCode::BAD_REQUEST);
    let decided = call(
        &fixture.router,
        fixture.request("POST", &path),
        Some(body.clone()),
    )
    .await?;
    assert_eq!(decided.status, StatusCode::OK);
    assert_eq!(decided.headers["cache-control"], "no-store");
    assert_eq!(decided.json["inputId"], approval.to_string());
    assert_eq!(decided.json["resolution"], "decline");
    assert!(decided.json["resolvedAt"].as_str().is_some());
    let repeated = call(&fixture.router, fixture.request("POST", &path), Some(body)).await?;
    assert_eq!(repeated.status, StatusCode::OK);
    assert_eq!(repeated.json, decided.json);
    let changed = call(
        &fixture.router,
        fixture.request("POST", &path),
        Some(json!({"action":"approve"})),
    )
    .await?;
    assert_eq!(changed.status, StatusCode::CONFLICT);
    Ok(())
}

async fn pending_choices(f: &Fixture) -> TestResult<[String; 4]> {
    use patina_store::mcp_tasks::{Destination, Parked, park_call};

    query("UPDATE profile_revision SET settings=settings||$2 WHERE profile_id=$1")
        .bind(&f.profile)
        .bind(json!({"askUser":true}))
        .execute(&f.pool)
        .await?;
    let session = f.new_session().await?;
    let submitted = f
        .submit(session.id("id"), "questions", "", prompt("ask"))
        .await?;
    let run = accounting::claim(f).await?;
    let choice = |multiple, allow_other| {
        json!({
            "kind":"choice", "question":"Which format?", "header":"Format",
            "options":[{"id":"pdf","label":"PDF","recommended":true,"description":"For printing"},
                       {"id":"md","label":"Markdown"}],
            "multiple":multiple,"allowOther":allow_other
        })
    };
    let questions = patina_tools::ask_user::parse(&json!({"questions":[
        choice(false,false), choice(false,true), choice(true,true), choice(true,false)
    ]}))
    .ok_or("invalid questions")?;
    let wait = patina_tools::InputWait::Questions(questions);
    assert_eq!(
        park_call(
            &f.pool,
            run.fence,
            Uuid::now_v7(),
            "checkpoint",
            Destination::Input(&wait)
        )
        .await?,
        Parked::Parked
    );
    let path = format!("/v1/runs/{}", submitted.id("runId"));
    let snapshot = call(&f.router, f.request("GET", &path), None).await?;
    let inputs: [patina_contracts::v1::PendingInput; 4] =
        serde_json::from_value(snapshot.json["pendingInputs"].clone())?;
    Ok(inputs.map(|input| format!("{path}/inputs/{}", input.input_id)))
}

#[tokio::test]
async fn choice_answers_enforce_selection_and_preserve_the_recorded_source() -> TestResult {
    let f = Fixture::new().await?;
    let other = Fixture::new().await?;
    let urls = pending_choices(&f).await?;
    let post = |i: usize, value: Value| {
        call(
            &f.router,
            f.request("POST", &urls[i]),
            Some(json!({"action":"answer","value":value})),
        )
    };
    let get = |i: usize| call(&f.router, f.request("GET", &urls[i]), None);
    let open = get(1).await?;
    let question = &open.json["request"]["question"];
    assert_eq!(question["allowOther"], true);
    assert_eq!(question["options"][0]["recommended"], true);
    assert!(open.json.get("answerSource").is_none());
    let custom = json!({"source":"custom","text":"pdf"});
    let mixed = json!({"source":"mixed","optionIds":["md"],"text":"ü".repeat(8192)});
    for (i, value) in [
        (0, custom.clone()),
        (0, json!(["md"])),
        (0, json!({"source":"option","optionIds":["pdf","md"]})),
        (1, json!("HTML")),
        (1, mixed.clone()),
        (1, json!({"source":"custom","text":" "})),
        (1, json!({"source":"custom","text":"x\0y"})),
        (1, json!({"source":"custom","text":"ü".repeat(8193)})),
        (
            1,
            json!({"source":"custom","text":"HTML","optionIds":["md"]}),
        ),
        (2, json!("md")),
        (2, json!({"source":"option","optionIds":[]})),
        (2, json!({"source":"option","optionIds":["pdf","pdf"]})),
        (
            2,
            json!({"source":"mixed","optionIds":["unknown"],"text":"HTML"}),
        ),
        (2, json!({"source":"mixed","optionIds":[],"text":"HTML"})),
        (2, json!({"source":"mixed","optionIds":["md"],"text":""})),
        (3, mixed.clone()),
    ] {
        let invalid = post(i, value).await?;
        assert_eq!(invalid.status, StatusCode::BAD_REQUEST);
        assert_eq!(invalid.json["code"], "invalid_request");
    }
    let hidden = call(
        &other.router,
        other.request("POST", &urls[1]),
        Some(json!({"action":"answer","value":custom})),
    )
    .await?;
    assert_eq!(hidden.status, StatusCode::NOT_FOUND);
    assert_eq!(hidden.json["code"], "not_found");
    for (i, value, source) in [
        (0, json!("md"), "option"),
        (1, custom, "custom"),
        (2, mixed, "mixed"),
        (
            3,
            json!({"source":"option","optionIds":["md","pdf"]}),
            "option",
        ),
    ] {
        let recorded = post(i, value.clone()).await?;
        assert_eq!(recorded.status, StatusCode::OK, "{}", recorded.json);
        let detail = get(i).await?;
        assert_eq!(detail.json["answerSource"], source);
        assert_eq!(
            detail.json["answer"],
            json!({"action":"answer","value":value})
        );
        assert_eq!(post(i, value).await?.json, recorded.json);
    }
    let conflict = post(1, json!({"source":"option","optionIds":["pdf"]})).await?;
    assert_eq!(conflict.status, StatusCode::CONFLICT);
    assert_eq!(conflict.json["code"], "conflict");
    Ok(())
}

#[tokio::test]
async fn an_unknown_run_input_is_not_found_and_a_malformed_answer_is_refused() -> TestResult {
    let fixture = Fixture::new().await?;
    let path = format!("/v1/runs/{}/inputs/{}", Uuid::now_v7(), Uuid::now_v7());
    let read = call(&fixture.router, fixture.request("GET", &path), None).await?;
    assert_eq!(read.status, StatusCode::NOT_FOUND);
    assert_eq!(read.headers["cache-control"], "no-store");
    let answered = call(
        &fixture.router,
        fixture.request("POST", &path),
        Some(json!({"action":"decline"})),
    )
    .await?;
    assert_eq!(answered.status, StatusCode::NOT_FOUND);
    for body in [
        json!({"action":"accept"}),
        json!({"action":"accept","content":null}),
    ] {
        let accepted = call(&fixture.router, fixture.request("POST", &path), Some(body)).await?;
        assert_eq!(accepted.status, StatusCode::NOT_FOUND, "{}", accepted.json);
    }
    let malformed = call(
        &fixture.router,
        fixture.request("POST", &path),
        Some(json!({"action":"maybe"})),
    )
    .await?;
    assert_eq!(malformed.status, StatusCode::BAD_REQUEST);
    assert_eq!(malformed.headers["cache-control"], "no-store");
    Ok(())
}
