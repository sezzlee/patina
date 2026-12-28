use super::*;

#[tokio::test]
async fn private_pages_redact_request_and_stream_failure_details() -> TestResult {
    for (search, stream_errors) in [(true, false), (true, true), (false, false)] {
        let case = Case::new(false).await?;
        let gateway = case.prepare(&case.claim).await?;
        let error = ProviderError::Http {
            status: StatusCode::BAD_REQUEST,
            error_type: Some("private-type".into()),
            error_code: Some("private-code".into()),
            message: Some("read-sentinel".into()),
            source: Box::new(ProviderError::RequestFailed("read-sentinel".into())),
        };
        let mut provider = ProviderScript::new(
            &Catalog::default().with_discovery(true)?,
            search
                .then(|| Ok(turn(&[("find", "search_tools", json!({}))])))
                .into_iter()
                .chain([Err(error)]),
        );
        provider.stream_errors = stream_errors;
        case.run(&case.claim, &gateway, &provider).await?;
        let detail: Value =
            query_scalar("SELECT provider_detail FROM run WHERE application_id=$1 AND id=$2")
                .bind(case.f.app.0)
                .bind(case.claim.fence.run_id.0)
                .fetch_one(&case.f.pool)
                .await?;
        assert_eq!(detail["httpStatus"], 400);
        for key in ["message", "errorCode", "errorType"] {
            assert_eq!(detail.get(key).is_none(), search);
        }
    }
    Ok(())
}

#[tokio::test]
async fn two_users_cannot_exchange_references_or_cursors_and_send_identical_declarations()
-> TestResult {
    let case = Case::new(false).await?;
    let f = &case.f;
    let scope = ActorScope {
        actor_id: "other",
        ..f.scope()
    };
    let CreateSessionOutcome::Created(session) =
        create_session(&f.pool, scope, &f.profile, 1, None).await?
    else {
        return Err("second session".into());
    };
    Case::admit(f, session.id, "other", OTHER).await?;
    let other = f.claim().await?;
    let first = case.prepare(&case.claim).await?;
    let second = case.prepare(&other).await?;
    let page = |gateway: &GatewayTools<'_>| -> TestResult<Value> {
        let catalog = gateway.catalog().map_err(|_| "catalog")?;
        let page = patina_tools::mcp::discovery::search(
            catalog.deferred(),
            &json!({"limit":1}),
            4096,
            &std::collections::BTreeMap::new(),
        )?;
        Ok(serde_json::from_str(&page)?)
    };
    let a = page(&first)?;
    let b = page(&second)?;
    for result in [&a, &b] {
        assert_eq!(result["tools"][0]["name"], "records.get");
        assert!(result["next_cursor"].is_string());
    }
    assert_ne!(a["tools"][0]["description"], b["tools"][0]["description"]);
    let mut declarations = Vec::new();
    for (claim, gateway, own, foreign) in [(&case.claim, &first, &a, &b), (&other, &second, &b, &a)]
    {
        let provider = ProviderScript::new(
            &Catalog::default().with_discovery(true)?,
            [
                Ok(turn(&[("browse", "search_tools", json!({"limit":1}))])),
                Ok(turn(&[(
                    "next",
                    "search_tools",
                    json!({"cursor":foreign["next_cursor"]}),
                )])),
                Ok(turn(&[(
                    "call",
                    "call_tool",
                    json!({"ref":foreign["tools"][0]["ref"],"arguments_json":"{}"}),
                )])),
                Ok(Message::assistant().with_text("done")),
            ],
        );
        case.run(claim, gateway, &provider).await?;
        let replies = provider.responses.lock().unwrap();
        assert_eq!(serde_json::from_str::<Value>(&replies[0][0].2)?, *own);
        assert!(replies[1][0].2.contains("Invalid or stale cursor"));
        assert!(replies[2][0].2.contains("Tool unavailable"));
        for prompt in provider.prompts.lock().unwrap().iter() {
            let mut wire = serde_json::Deserializer::from_slice(&prompt.wire).into_iter::<Value>();
            let tools = wire.next().ok_or("missing declarations")??;
            assert!(tools.as_array().is_some_and(|t| !t.is_empty()));
            declarations.push(prompt.wire[..wire.byte_offset()].to_vec());
        }
    }
    assert!(declarations.windows(2).all(|pair| pair[0] == pair[1]));
    assert!(case.script.lock().unwrap().calls.is_empty());
    Ok(())
}
