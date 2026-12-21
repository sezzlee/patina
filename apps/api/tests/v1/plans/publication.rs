use super::*;
use patina_contracts::v1::RunResult;

async fn successful(f: &Fixture) -> TestResult<(Uuid, Uuid)> {
    let owner = create_tree(f).await?;
    let root = owner.run_id.0;
    let plan = amend(f, owner, 0, "private source task").await?;
    let mut tx = f.pool.begin().await?;
    assert!(matches!(
        plans::start(&mut tx, scope(f), owner, 1, "research").await?,
        ledger::Outcome::Applied(_)
    ));
    tx.commit().await?;
    let child = claim(f).await?;
    for (run, text) in [
        (child, "private child answer"),
        (owner, "private owner answer"),
    ] {
        let answer = RunResult::Text {
            text: text.into(),
            citations: vec![],
        };
        assert_eq!(
            execution::finish_run(&f.pool, run, Finished::Succeeded(answer)).await?,
            execution::FinishState::Finished
        );
        if run.run_id == child.run_id {
            ledger::drain(&f.pool, scope(f), root).await?;
        }
    }
    let mut tx = f.pool.begin().await?;
    ledger::close_root(&mut tx, scope(f), root).await?;
    tx.commit().await?;
    Ok((root, plan))
}

fn mapped() -> Value {
    json!({"revision":1,"destination":{"type":"create","name":"review","displayName":"Review"},
        "templates":[{"slot":"task_1_1","parts":[{"type":"text","text":"Review ","applicationAuthored":true},{"type":"input","name":"document"}]}]})
}

async fn counts(f: &Fixture) -> TestResult<Vec<i64>> {
    Ok(query_scalar(
        "SELECT ARRAY[
        (SELECT count(*) FROM catalog_entry WHERE application_id=$1),
        (SELECT count(*) FROM catalog_version WHERE application_id=$1),
        (SELECT count(*) FROM catalog_definition WHERE application_id=$1),
        (SELECT count(*) FROM catalog_publication_receipt WHERE application_id=$1),
        (SELECT count(*) FROM catalog_plan_receipt_access WHERE application_id=$1),
        (SELECT count(*) FROM catalog_publication_source WHERE application_id=$1),
        (SELECT count(*) FROM execution_snapshot WHERE application_id=$1),
        (SELECT count(*) FROM execution_node WHERE application_id=$1),
        (SELECT count(*) FROM run WHERE application_id=$1),
        (SELECT count(*) FROM run_event WHERE application_id=$1)
    ]",
    )
    .bind(f.app)
    .fetch_one(&f.pool)
    .await?)
}

async fn check_access(f: &Fixture, path: &str) -> TestResult {
    let (_, foreign) = application(&f.pool).await?;
    for (key, tenant, actor) in [
        (&foreign, TENANT, ACTOR),
        (&f.key, "other", ACTOR),
        (&f.key, TENANT, "other"),
    ] {
        let response = call(
            &f.router,
            Request::post(path)
                .header("authorization", format!("Bearer {key}"))
                .header("patina-tenant", tenant)
                .header("patina-actor", actor),
            Some(json!({"revision":1})),
        )
        .await?;
        assert_eq!(response.status, StatusCode::NOT_FOUND);
        assert_eq!(response.json["code"], "not_found");
    }
    let stale = call(
        &f.router,
        f.request("POST", path),
        Some(json!({"revision":2})),
    )
    .await?;
    assert_eq!(stale.status, StatusCode::CONFLICT);
    assert_eq!(stale.json["code"], "conflict");
    let arbitrary = call(
        &f.router,
        f.request("POST", path),
        Some(json!({"revision":1,"resolved":{"private":"body"}})),
    )
    .await?;
    assert_eq!(arbitrary.status, StatusCode::BAD_REQUEST);
    assert!(!arbitrary.json.to_string().contains("private"));
    Ok(())
}

async fn diagnostics(f: &Fixture, path: &str) -> TestResult {
    let mut literal = mapped();
    literal["templates"][0]["parts"][0] = json!({"type":"text","text":"private literal"});
    let mut unknown = mapped();
    unknown["templates"][0]["slot"] = json!("private unknown slot".repeat(1024));
    let mut incomplete = mapped();
    incomplete["templates"] = json!([]);
    for (body, expected) in [
        (literal, json!({"code":"historical_text","slot":"task_1_1"})),
        (unknown, json!({"code":"unknown_slot"})),
        (
            incomplete,
            json!({"code":"unmapped_prompt","slot":"task_1_1"}),
        ),
    ] {
        let reply = call(&f.router, f.request("POST", path), Some(body)).await?;
        assert_eq!(reply.status, StatusCode::OK);
        assert_eq!(reply.json["valid"], false);
        assert_eq!(reply.json["issues"], json!([expected]));
        assert!(!reply.json.to_string().contains("private"));
        for field in ["previewToken", "resolved", "definitionDigest"] {
            assert!(reply.json.get(field).is_none());
        }
    }
    Ok(())
}

async fn check_version(f: &Fixture, path: &str, candidate: &Value) -> TestResult {
    let entry = publish(
        &f.pool,
        ApplicationId(f.app),
        "baseline",
        Publisher::Operator,
        Publication::Create(serde_json::from_value(json!({
            "name":"baseline","displayName":"Baseline","body":candidate["resolved"]
        }))?),
    )
    .await?;
    assert_eq!(candidate["definitionDigest"], entry.digest);
    let mut request = mapped();
    request["destination"] =
        json!({"type":"version","entryId":entry.entry_id,"expectedLatestVersion":1});
    let review = async |body| call(&f.router, f.request("POST", path), Some(body)).await;
    let unchanged = review(request.clone()).await?;
    assert_eq!(
        unchanged.json["schemaChange"]["acknowledgmentRequired"],
        false
    );
    request["templates"][0]["parts"][1]["name"] = json!("renamed");
    let changed = review(request.clone()).await?;
    assert_eq!(
        changed.json["schemaChange"],
        json!({"inputChanged":true,"outputChanged":false,"acknowledgmentRequired":true})
    );
    assert_ne!(changed.json["definitionDigest"], entry.digest);
    request["destination"]["expectedLatestVersion"] = json!(2);
    let stale = review(request).await?;
    assert_eq!(stale.status, StatusCode::CONFLICT);
    assert_eq!(stale.json["code"], "catalog_version_conflict");
    Ok(())
}

#[tokio::test]
async fn scoped_preview_is_read_only_and_returns_only_the_unexpanded_candidate() -> TestResult {
    let f = Fixture::new().await?;
    fleet::run(f.pool.clone(), f.app, None, async move {
        let (root, plan) = successful(&f).await?;
        let suffix = format!("/executions/{root}/plans/{plan}/publication/preview");
        let path = format!("/v1{suffix}");
        let before = counts(&f).await?;
        check_access(&f, &path).await?;
        diagnostics(&f, &path).await?;
        let discovery = call(
            &f.router,
            f.request("POST", &path),
            Some(json!({"revision":1})),
        )
        .await?;
        assert_eq!(discovery.status, StatusCode::OK);
        assert_eq!(discovery.json["slots"][0]["slot"], "task_1_1");
        assert_eq!(
            discovery.json["outputSchema"],
            json!({"type":"array","minItems":1,"maxItems":1,"items":{}})
        );
        assert!(discovery.json.get("previewToken").is_none());
        let preview = call(&f.router, f.request("POST", &path), Some(mapped())).await?;
        assert_eq!(preview.status, StatusCode::OK);
        assert_eq!(preview.json["valid"], true, "{}", preview.json["issues"]);
        assert!(
            preview.json["previewToken"]
                .as_str()
                .is_some_and(|t| !t.is_empty())
        );
        let selector =
            &preview.json["resolved"]["definition"]["root"]["steps"][0]["branches"][0]["agent"];
        assert_eq!(
            *selector,
            json!({"type":"catalog","id":discovery.json["slots"][0]["agent"]["id"],"version":1})
        );
        let router = patina_api::router_with_admin(
            f.pool.clone(),
            std::time::Duration::from_millis(500),
            Some("plan-admin-test-key"),
        );
        let admin = call(
            &router,
            Request::post(format!("/admin/v1/applications/{}{suffix}", f.app))
                .header("authorization", "Bearer plan-admin-test-key"),
            Some(mapped()),
        )
        .await?;
        assert_eq!(admin.status, StatusCode::OK);
        assert!(admin.json.get("previewToken").is_none());
        assert_eq!(admin.json["resolved"], preview.json["resolved"]);
        for result in [&discovery, &preview, &admin] {
            assert_eq!(result.headers["cache-control"], "no-store");
            for private in [
                "private",
                "research",
                "reader",
                "fixture",
                "profile",
                "stepWorkflows",
                "callTargets",
            ] {
                assert!(!result.json.to_string().contains(private), "{private}");
            }
        }
        assert_eq!(before, counts(&f).await?);
        check_version(&f, &path, &preview.json).await
    })
    .await
}

#[tokio::test]
async fn preview_token_requires_the_exact_mapping_scope_destination_and_unexpired_candidate()
-> TestResult {
    use patina_store::{
        catalog::{
            plan_source::{self, SourceAccess},
            publication::PreviewBinding,
        },
        evidence::Access,
    };

    let f = Fixture::new().await?;
    fleet::run(f.pool.clone(), f.app, None, async move {
        let (root, plan) = successful(&f).await?;
        let path = format!("/v1/executions/{root}/plans/{plan}/publication/preview");
        let review = call(&f.router, f.request("POST", &path), Some(mapped())).await?;
        let token = review.json["previewToken"]
            .as_str()
            .ok_or("missing token")?;
        let mut tx = f.pool.begin().await?;
        query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await?;
        let source = plan_source::read(
            &mut tx,
            SourceAccess::Preview(Access::Actor(scope(&f))),
            root,
            plan,
            1,
        )
        .await?;
        tx.commit().await?;
        let request = serde_json::from_value(mapped())?;
        let digest = review.json["definitionDigest"]
            .as_str()
            .ok_or("missing digest")?;
        let mut binding = PreviewBinding {
            scope: scope(&f),
            root,
            plan,
            source: &source,
            request: &request,
            definition_digest: digest,
            schema_change: &serde_json::from_value(review.json["schemaChange"].clone())?,
        };
        let now = chrono::Utc::now().timestamp();
        assert!(binding.verify(token, now)?);
        assert!(!binding.verify(token, now + 900)?);
        assert!(!binding.verify(&format!("{token}0"), now)?);

        // Keep the original digest to prove that the mapping is independently bound.
        let mut body = mapped();
        body["templates"][0]["parts"][0]["text"] = json!("Edited ");
        let edited = serde_json::from_value(body)?;
        binding.request = &edited;
        assert!(!binding.verify(token, now)?);
        let mut body = mapped();
        body["destination"]["name"] = json!("other");
        let other = serde_json::from_value(body)?;
        binding.request = &other;
        assert!(!binding.verify(token, now)?);
        binding.request = &request;
        binding.definition_digest = "changed";
        assert!(!binding.verify(token, now)?);
        binding.definition_digest = digest;
        binding.scope.actor_id = "other";
        assert!(!binding.verify(token, now)?);
        binding.scope = scope(&f);
        binding.plan = Uuid::now_v7();
        assert!(!binding.verify(token, now)?);
        Ok(())
    })
    .await
}

#[path = "publication/publish.rs"]
mod publish;
