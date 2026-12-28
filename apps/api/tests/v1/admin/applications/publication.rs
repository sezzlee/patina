use super::*;

#[tokio::test]
async fn operator_can_publish_when_application_management_is_disabled() -> TestResult {
    let f = Fixture::new().await?;
    let body = json!({"name":"notes","displayName":"Notes","body":{"kind":"agent","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1}}}});
    let forbidden = call(
        &f.router,
        f.request("POST", "/v1/catalog")
            .header("idempotency-key", "new"),
        Some(body.clone()),
    )
    .await?;
    assert_eq!(forbidden.status, StatusCode::FORBIDDEN);
    let path = format!("{ADMIN_PATH}/{}/catalog", f.app);
    let check = json!({"body":body["body"]});
    let result = call(
        &admin(&f),
        request("POST", &format!("{path}/validate")),
        Some(check.clone()),
    )
    .await?;
    assert_eq!(result.status, StatusCode::OK);
    assert_eq!(result.json["valid"], true);
    assert_eq!(
        call(
            &f.router,
            f.request("POST", "/v1/catalog/validate"),
            Some(check)
        )
        .await?
        .json,
        result.json
    );
    let response = call(
        &admin(&f),
        request("POST", &path).header("idempotency-key", "new"),
        Some(body),
    )
    .await?;
    assert_eq!(
        response.json["publishedBy"], "operator",
        "{}",
        response.json
    );
    let id = response.id("entryId");
    let version = call(
        &f.router,
        f.request("GET", &format!("/v1/catalog/{id}/versions/1")),
        None,
    )
    .await?;
    assert_eq!(version.json, response.json);
    let archived = call(&admin(&f), request("DELETE", &format!("{path}/{id}")), None).await?;
    assert_eq!(archived.status, StatusCode::NO_CONTENT);
    Ok(())
}

#[tokio::test]
async fn only_the_panel_can_roll_back_when_application_publishing_is_disabled() -> TestResult {
    let f = Fixture::new().await?;
    let router = admin(&f);
    let base = format!("{ADMIN_PATH}/{}/catalog", f.app);
    let body = |value: i32| {
        json!({"kind":"workflow","definition":{
            "formatVersion":1,"inputSchema":{},"outputSchema":{},
            "root":{"kind":"value","id":"answer","value":{"kind":"literal","value":value}}
        }})
    };
    let first = call(
        &router,
        request("POST", &base).header("idempotency-key", "one"),
        Some(json!({"name":"quote","displayName":"Quote","body":body(1)})),
    )
    .await?;
    let id = first.id("entryId");
    let second = call(
        &router,
        request("POST", &format!("{base}/{id}/versions")).header("idempotency-key", "two"),
        Some(json!({"body":body(2)})),
    )
    .await?;
    assert_eq!(second.status, StatusCode::OK);
    let restore = json!({"sourceVersion":1,"expectedLatestVersion":2,"expectedSourceDigest":first.json["digest"]});
    let denied = call(
        &router,
        f.request("POST", &format!("/v1/catalog/{id}/rollback"))
            .header("idempotency-key", "restore"),
        Some(restore.clone()),
    )
    .await?;
    assert_eq!(denied.status, StatusCode::FORBIDDEN);
    assert_eq!(denied.json["code"], "forbidden");
    let result = call(
        &router,
        request("POST", &format!("{base}/{id}/rollback")).header("idempotency-key", "restore"),
        Some(restore),
    )
    .await?;
    assert_eq!(result.status, StatusCode::OK, "{}", result.json);
    assert_eq!(result.json["version"]["publishedBy"], "operator");
    assert_eq!(result.json["version"]["body"], body(1));
    assert_eq!(result.json["version"]["version"], 3);
    assert_eq!(result.json["receipt"]["previousVersion"], 2);
    Ok(())
}

#[tokio::test]
async fn catalog_refuses_unenforceable_token_minimum() -> TestResult {
    unsupported_definition("apikey:test", Some(1)).await
}

#[tokio::test]
async fn catalog_refuses_subscription_token_cap() -> TestResult {
    unsupported_definition("chatgpt:test", Some(32)).await
}

#[tokio::test]
async fn catalog_refuses_unsupported_step_schema() -> TestResult {
    unsupported_definition("apikey:test", None).await
}

async fn unsupported_definition(credential: &str, tokens: Option<u32>) -> TestResult {
    let f = Fixture::new().await?;
    sqlx::query("UPDATE application SET catalog_management=true WHERE id=$1")
        .bind(f.app)
        .execute(&f.pool)
        .await?;
    sqlx::query("UPDATE profile_revision SET credential_ref=$2, capabilities=jsonb_set(capabilities,'{structuredOutput}','false') WHERE profile_id=$1 AND revision=1")
        .bind(&f.profile).bind(credential).execute(&f.pool).await?;
    let mut agent = json!({"formatVersion":1,"profile":{"id":f.profile,"revision":1}});
    let (body, pointer) = if let Some(n) = tokens {
        agent["limits"] = json!({"maxOutputTokens":n});
        (
            json!({"kind":"agent","definition":agent}),
            "/definition/limits/maxOutputTokens",
        )
    } else {
        (
            json!({"kind":"workflow","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},"root":{"kind":"agent","id":"a","prompt":["go"],"agent":{"type":"inline","definition":agent},"outputSchema":{"type":"object"}}}}),
            "/definition/root/outputSchema",
        )
    };
    let path = format!("{ADMIN_PATH}/{}/catalog", f.app);
    let check = json!({"body":body});
    let app = call(
        &f.router,
        f.request("POST", "/v1/catalog/validate"),
        Some(check.clone()),
    )
    .await?;
    let operator = call(
        &admin(&f),
        request("POST", &format!("{path}/validate")),
        Some(check),
    )
    .await?;
    assert_eq!(app.json, operator.json);
    assert_eq!(app.json["valid"], false);
    assert_eq!(app.json["issues"][0]["path"], pointer);
    let publish = json!({"body":body,"name":"draft","displayName":"Draft"});
    for response in [
        call(
            &admin(&f),
            request("POST", &path).header("idempotency-key", "admin"),
            Some(publish.clone()),
        )
        .await?,
        call(
            &f.router,
            f.request("POST", "/v1/catalog")
                .header("idempotency-key", "app"),
            Some(publish),
        )
        .await?,
        if tokens.is_some() {
            f.agent(agent).await?
        } else {
            let deadline = (chrono::Utc::now() + chrono::TimeDelta::hours(1))
                .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
            call(&f.router,f.request("POST","/v1/workflows").header("idempotency-key","inline"),
            Some(json!({"definition":{"type":"inline","definition":body["definition"]},"limits":{"maxInvocations":1,"maxParallel":1},"deadlineAt":deadline}))).await?
        },
    ] {
        assert_eq!(
            response.json["code"], "unsupported_capability",
            "{}",
            response.json
        );
    }
    Ok(())
}

#[tokio::test]
async fn invalid_catalog_and_team_parameters_return_protocol_errors() -> TestResult {
    let f = Fixture::new().await?;
    let router = admin(&f);
    for suffix in [
        "/quote",
        "?kind=bad",
        "/bad/versions/1",
        &format!("/{}/versions/oops", Uuid::now_v7()),
    ] {
        for req in [
            request("GET", &format!("{ADMIN_PATH}/{}/catalog{suffix}", f.app)),
            f.request("GET", &format!("/v1/catalog{suffix}")),
        ] {
            let reply = call(&router, req, None).await?;
            assert_eq!(reply.status, StatusCode::BAD_REQUEST);
            assert_eq!(reply.json["code"], "invalid_request");
            assert_eq!(
                reply.json["requestId"],
                reply.headers["x-request-id"].to_str()?
            );
        }
    }
    for (method, route) in [("GET", "files"), ("DELETE", "members"), ("GET", "shares")] {
        let reply = call(
            &router,
            f.request(method, &format!("/v1/teams/{}/{route}/bad", Uuid::now_v7())),
            None,
        )
        .await?;
        assert_eq!(reply.status, StatusCode::BAD_REQUEST);
        assert_eq!(reply.json["code"], "invalid_request");
        assert_eq!(
            reply.json["requestId"],
            reply.headers["x-request-id"].to_str()?
        );
    }
    Ok(())
}

#[tokio::test]
async fn contract_errors_for_oversized_publications_match_both_routers() -> TestResult {
    let f = Fixture::new().await?;
    let router = admin(&f);
    let large = json!({"data":"x".repeat(1024*1024)});
    for (spec, base, route) in [
        (
            include_str!("../../../../../../openapi.json"),
            "/v1/catalog".to_owned(),
            "/v1/catalog",
        ),
        (
            include_str!("../../../../../../openapi.admin.json"),
            format!("{ADMIN_PATH}/{}/catalog", f.app),
            "/admin/v1/applications/{application_id}/catalog",
        ),
    ] {
        let doc: Value = serde_json::from_str(spec)?;
        for suffix in ["", "/{id}/versions", "/{id}/rollback"] {
            let path = format!(
                "{base}{}",
                suffix.replace("{id}", &Uuid::now_v7().to_string())
            );
            let req = if base.starts_with("/v1/") {
                f.request("POST", &path)
            } else {
                request("POST", &path)
            };
            let reply = call(
                &router,
                req.header("idempotency-key", "large"),
                Some(large.clone()),
            )
            .await?;
            assert_eq!(reply.status, StatusCode::PAYLOAD_TOO_LARGE);
            assert_eq!(reply.json["code"], "invalid_request");
            let item = &doc["paths"][format!("{route}{suffix}")];
            crate::assert_error_schema(&item["post"], reply.status);
            assert!(item["get"]["responses"].get("409").is_none());
        }
        let entry = &doc["paths"][format!("{route}/{{id}}")]["get"];
        let id = entry["parameters"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["name"] == "id")
            .unwrap();
        assert_eq!(id["schema"]["format"], "uuid");
        assert!(entry["responses"].get("409").is_none());
    }
    Ok(())
}
