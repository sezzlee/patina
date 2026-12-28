use super::*;

#[tokio::test]
async fn workflow_catalog_checks_unvisited_leaves_and_replays_without_listing() -> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    let tool = json!({"kind":"tool","id":"lookup","target":{"source":"gateway","sourceId":"s","name":"records.get","effect":"read","inputSchema":{"type":"object"}},
        "arguments":{"kind":"input","path":[]},"outputSchema":{},"timeoutMs":5000,"maxOutputBytes":1024});
    let mut body = workflow_request(
        &gateway,
        &json!({"kind":"if","id":"choose","condition":{"kind":"literal","value":true},
        "whenTrue":{"kind":"value","id":"skip","value":{"kind":"literal","value":true}},"whenFalse":tool}),
    )?;
    let mut caught = body.clone();
    let mut handler = tool.clone();
    handler["id"] = json!("fallback");
    handler["target"]["sourceId"] = json!("other");
    caught["definition"]["definition"]["root"]["whenFalse"]["catch"] =
        json!([{"codes":["invocation_failed"],"then":handler}]);
    assert_eq!(
        submit_workflow(&f, caught).await?.json["code"],
        "authority_exceeded"
    );
    query("UPDATE mcp_server_policy SET user_catalog_rules=$2 WHERE application_id=$1")
        .bind(f.app)
        .bind(json!({"read":[{"prefix":"records."}],"write":[{"exact":"records.set"}]}))
        .execute(&f.pool)
        .await?;
    for (field, value, code) in [
        ("name", json!("records.set"), "unsupported_capability"),
        ("sourceId", json!("other"), "authority_exceeded"),
        ("name", json!("records.absent"), "authority_exceeded"),
        (
            "inputSchema",
            json!({"type":"object","required":["id"]}),
            "unsupported_capability",
        ),
    ] {
        let mut invalid = body.clone();
        invalid["definition"]["definition"]["root"]["whenFalse"]["target"][field] = value;
        let reply = submit_workflow(&f, invalid).await?;
        assert_eq!(reply.json["code"], code, "{}", reply.json);
    }
    assert_eq!(query_scalar::<_,i64>("SELECT (SELECT count(*) FROM workflow WHERE application_id=$1)+(SELECT count(*) FROM execution_root WHERE application_id=$1)+(SELECT count(*) FROM workflow_event WHERE application_id=$1)+(SELECT count(*) FROM workflow_user_gateway_catalog WHERE application_id=$1)").bind(f.app).fetch_one(&f.pool).await?,0);
    let first = submit_workflow(&f, body.clone()).await?;
    assert_eq!(first.status, StatusCode::ACCEPTED, "{}", first.json);
    gateway.script.lock().unwrap().down = true;
    body["toolGateway"]["token"] = json!("replacement-token");
    assert_eq!(submit_workflow(&f, body.clone()).await?.json, first.json);
    body["gatewayScopeId"] = json!(Uuid::now_v7());
    assert_eq!(
        submit_workflow(&f, body).await?.status,
        StatusCode::CONFLICT
    );
    Ok(())
}

#[tokio::test]
async fn workflow_catalog_separates_connections_for_the_same_target_and_scope_id() -> TestResult {
    use patina_store::{
        sessions::ActorScope,
        workflows::{SubmitWorkflowOutcome as Outcome, submit_listed},
    };
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    let cache = patina_tools::mcp::user_catalog::CatalogCache::default();
    let mut body = workflow_request(
        &gateway,
        &json!({"kind":"tool","id":"lookup",
        "target":{"source":"gateway","sourceId":"s","name":"records.get","effect":"read","inputSchema":{"type":"object"}},
        "arguments":{"kind":"literal","value":{}},"outputSchema":{},"timeoutMs":5000,"maxOutputBytes":1024}),
    )?;
    let mut rights = Vec::new();
    for (actor, connection) in [(super::ACTOR, "one"), ("actor.2", "two")] {
        let (digest, page) = connection_offer(&["records.get"], connection)?;
        body["toolGateway"]["catalogDigest"] = json!(digest);
        {
            let mut script = gateway.script.lock().unwrap();
            script.actor = Some(actor.into());
            script.catalog = Some(page);
        }
        let request: patina_contracts::v1::SubmitWorkflowRequest =
            serde_json::from_value(body.clone())?;
        let subject = ActorScope {
            application_id: ApplicationId(f.app),
            tenant_id: super::TENANT,
            actor_id: actor,
        };
        let admit = |listed| {
            submit_listed(
                &f.pool,
                subject,
                "same-key",
                &request,
                chrono::Utc::now(),
                listed,
            )
        };
        let Outcome::CatalogRequired(pending) = admit(None).await? else {
            return Err("listing required".into());
        };
        let listed = pending
            .list(&cache, request.tool_gateway.as_ref().ok_or("grant")?)
            .await?;
        let Outcome::Accepted(workflow) = admit(Some(&listed)).await? else {
            return Err("admission failed".into());
        };
        let (name,right):(String,String)=query_as("SELECT c.catalog::jsonb#>>'{tools,0,connectionId}',
            jsonb_path_query_first(a.effective,'$.permissions.rights[*].user_gateway.definition')#>>'{}'
            FROM workflow_gateway_catalog_pin c JOIN execution_authority a ON (a.application_id,a.root_id,a.node_id)=(c.application_id,c.root_id,c.workflow_id)
            WHERE (c.application_id,c.workflow_id,c.actor_id)=($1,$2,$3)").bind(f.app).bind(workflow.id.0).bind(actor).fetch_one(&f.pool).await?;
        assert_eq!(name, connection);
        assert_eq!(right, digest);
        rights.push(right);
    }
    assert_ne!(rights[0], rights[1]);
    Ok(())
}

#[tokio::test]
async fn workflow_catalog_rechecks_subject_scope_policy_and_registration_after_listing()
-> TestResult {
    use patina_store::{
        sessions::ActorScope,
        workflows::{SubmitWorkflowOutcome as Outcome, submit_listed},
    };
    use patina_tools::mcp::user_catalog::{CatalogCache, Refusal};
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    let body = workflow_request(
        &gateway,
        &json!({"kind":"agent","id":"review","gateway":true,"prompt":["Read"],
        "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1}}}}),
    )?;
    let request: patina_contracts::v1::SubmitWorkflowRequest =
        serde_json::from_value(body.clone())?;
    let subject = ActorScope {
        application_id: ApplicationId(f.app),
        tenant_id: super::TENANT,
        actor_id: super::ACTOR,
    };
    let submit = |scope, req, listed| {
        submit_listed(&f.pool, scope, "scope", req, chrono::Utc::now(), listed)
    };
    let cache = CatalogCache::default();
    let Outcome::CatalogRequired(pending) = submit(subject, &request, None).await? else {
        return Err("no listing".into());
    };
    let listed = pending
        .list(&cache, request.tool_gateway.as_ref().ok_or("grant")?)
        .await?;
    for scope in [
        ActorScope {
            actor_id: "other",
            ..subject
        },
        ActorScope {
            tenant_id: "other",
            ..subject
        },
    ] {
        assert!(matches!(
            submit(scope, &request, Some(&listed)).await?,
            Outcome::CatalogRefused(Refusal::Mismatch)
        ));
    }
    let mut changed = body;
    changed["gatewayScopeId"] = json!(Uuid::now_v7());
    let changed = serde_json::from_value(changed)?;
    assert!(matches!(
        submit(subject, &changed, Some(&listed)).await?,
        Outcome::CatalogRefused(Refusal::Mismatch)
    ));
    query("UPDATE mcp_server_policy SET user_catalog_rules='{}' WHERE application_id=$1")
        .bind(f.app)
        .execute(&f.pool)
        .await?;
    assert!(matches!(
        submit(subject, &request, Some(&listed)).await?,
        Outcome::CatalogRefused(Refusal::Mismatch)
    ));
    rotate_catalog(&f).await?;
    assert!(matches!(
        submit(subject, &request, Some(&listed)).await?,
        Outcome::CatalogRefused(Refusal::Mismatch)
    ));
    assert_eq!(
        query_scalar::<_, i64>("SELECT count(*) FROM execution_root WHERE application_id=$1")
            .bind(f.app)
            .fetch_one(&f.pool)
            .await?,
        0
    );
    Ok(())
}

#[tokio::test]
async fn workflow_gateway_requires_tools_even_for_an_already_published_agent_step() -> TestResult {
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    query("UPDATE application SET catalog_management=true WHERE id=$1")
        .bind(f.app)
        .execute(&f.pool)
        .await?;
    let mut body = workflow_request(
        &gateway,
        &json!({"kind":"agent","id":"review","gateway":true,"prompt":["Read"],
        "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1}}}}),
    )?;
    let definition = json!({"kind":"workflow","definition":body["definition"]["definition"]});
    let publish = |key: &'static str| {
        call(
            &f.router,
            f.request("POST", "/v1/catalog")
                .header("idempotency-key", key),
            Some(json!({"name":key,"displayName":"Review","body":definition})),
        )
    };
    let published = publish("original").await?;
    assert_eq!(published.status, StatusCode::OK, "{}", published.json);
    query("UPDATE profile_revision SET capabilities=capabilities||'{\"tools\":false}' WHERE profile_id=$1")
        .bind(&f.profile).execute(&f.pool).await?;
    let validation = call(
        &f.router,
        f.request("POST", "/v1/catalog/validate"),
        Some(json!({"body":definition})),
    )
    .await?;
    assert_eq!(validation.status, StatusCode::OK);
    assert_eq!(
        validation.json["issues"][0]["code"], "unsupported_capability",
        "{}",
        validation.json
    );
    let new = publish("another").await?;
    let inline = submit_workflow(&f, body.clone()).await?;
    body["definition"] = json!({"type":"catalog","id":published.id("entryId"),"version":1});
    for refused in [new, inline, submit_workflow(&f, body).await?] {
        assert_eq!(
            refused.status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{}",
            refused.json
        );
        assert_eq!(refused.json["code"], "unsupported_capability");
    }
    assert_eq!(gateway.script.lock().unwrap().listed, 0);
    Ok(())
}

#[tokio::test]
async fn workflow_catalog_pins_the_agent_subset_and_missing_names() -> TestResult {
    use patina_store::execution::{FinishState, Finished, finish_run};
    let f = Fixture::new().await?;
    let gateway = registered_gateway(&f).await?;
    rotate_catalog(&f).await?;
    let mut body = workflow_request(
        &gateway,
        &json!({"kind":"agent","id":"review","gateway":true,"prompt":["Read"],
        "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1},"tools":{"gateway":["records.get","records.absent","other.get"]}}}}),
    )?;
    body["limits"]["maxAttempts"] = json!(2);
    let mut review = body["definition"]["definition"]["root"].take();
    review["retry"] =
        json!({"maxAttempts":2,"initialDelayMs":30000,"backoffRate":1,"maxDelayMs":30000});
    let mut pending = review.clone();
    pending["id"] = json!("later");
    pending["agent"]["definition"]["tools"]["gateway"] = json!(["records.other"]);
    body["definition"]["definition"]["root"] =
        json!({"kind":"parallel","id":"both","branches":[review,pending]});
    let accepted = submit_workflow(&f, body.clone()).await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    query("UPDATE mcp_server_policy SET user_catalog_rules='{}' WHERE application_id=$1")
        .bind(f.app)
        .execute(&f.pool)
        .await?;
    let workflow = Uuid::parse_str(accepted.id("id"))?;
    let advance = |seconds| {
        patina_store::workflows::advance_due_workflows(
            &f.pool,
            Some(ApplicationId(f.app)),
            chrono::Utc::now() + chrono::TimeDelta::seconds(seconds),
            1,
            Duration::from_secs(1),
        )
    };
    let path = format!("/v1/workflows/{workflow}/invocations");
    let invocations = || call(&f.router, f.request("GET", &path), None);
    assert_eq!(advance(1).await?, 1);
    let claim = super::accounting::claim(&f).await?;
    let step = claim.fence.run_id.0;
    let (scope,missing,count):(Uuid,Value,i64)=query_as(
        "SELECT c.gateway_scope_id,r.unavailable_tools,(SELECT count(*) FROM run_user_gateway_catalog WHERE application_id=$1)
        FROM run r JOIN run_gateway_catalog_pin c ON (c.application_id,c.run_id)=(r.application_id,r.id)
        WHERE (r.application_id,r.id)=($1,$2)").bind(f.app).bind(step).fetch_one(&f.pool).await?;
    let page = invocations().await?;
    assert_eq!(page.json["invocations"][0]["runId"], json!(step));
    assert_eq!(page.json["invocations"][0]["unavailableTools"], missing);
    let pending = &page.json["invocations"][1];
    assert_eq!(pending["attempts"], 0);
    assert_eq!(
        pending["unavailableTools"],
        json!([{"name":"records.other","reason":"not_offered"}])
    );
    assert_eq!(
        finish_run(&f.pool, claim.fence, Finished::Cancelled).await?,
        FinishState::Finished
    );
    assert_eq!(advance(3).await?, 1);
    let page = invocations().await?;
    let retry = &page.json["invocations"][0];
    assert_eq!(retry["attempts"], 1);
    assert!(retry["runId"].is_null());
    assert_eq!(retry["unavailableTools"], missing);
    let detail = super::admin::run_detail(&f, &step.to_string()).await?;
    assert_eq!(
        detail["unavailableTools"],
        json!({"notPermitted":1,"notOffered":1})
    );
    assert!(!detail.to_string().contains("records."));
    assert_eq!(json!(scope), body["gatewayScopeId"]);
    assert_eq!(count, 0);
    assert_eq!(
        missing,
        json!([{"name":"other.get","reason":"not_permitted"},{"name":"records.absent","reason":"not_offered"}])
    );
    Ok(())
}
