use super::*;

#[tokio::test]
async fn forwarded_write_reopens_the_same_pin_on_a_new_worker_and_sends_once() -> TestResult {
    let case = Case::new(true).await?;
    let provider = case.call(true).await?;
    let id = case.claim.fence.run_id;
    assert!(case.script.lock().unwrap().calls.is_empty());
    let op:String=query_scalar("SELECT tool_name FROM gateway_operation WHERE application_id=$1 AND run_id=$2 AND state='pending'").bind(case.f.app.0).bind(id.0).fetch_one(&case.f.pool).await?;
    assert_eq!(op, case.reference(true));
    case.script.lock().unwrap().offer = Some(WRITE);
    let input = private_approval(&case).await?;
    answer_write(&case.f, id, AnswerRunInputRequest::Approve).await?;
    let retained:bool=query_scalar("SELECT EXISTS(SELECT FROM gateway_approval_arguments WHERE (application_id,run_id,input_id)=($1,$2,$3))")
        .bind(case.f.app.0).bind(id.0).bind(input).fetch_one(&case.f.pool).await?;
    assert!(!retained);
    assert_private_projections(&case, input).await?;
    let resumed = case.f.claim().await?;
    assert!(resumed.resumed && resumed.fence.fence > case.claim.fence.fence);
    let gateway = case.prepare(&resumed).await?;
    case.run(&resumed, &gateway, &provider).await?;
    // Admission, detail, approval, preparation/dispatch and the separate provider worker.
    case.check_current_call(true, WRITE, 5);
    assert_eq!(case.f.snapshot(id).await?.status, "succeeded");
    Ok(())
}

#[tokio::test]
async fn waiting_grant_rotation_revokes_pending_consent_and_rejects_stale_cas() -> TestResult {
    let case = Case::new(true).await?;
    case.call(true).await?;
    let f = &case.f;
    let run = case.claim.fence.run_id;
    let version = gateway::grant_authority(&f.pool, f.scope(), run)
        .await?
        .ok_or("missing waiting grant")?
        .version();
    let update = RotateGatewayGrant {
        expected: version,
        product_fence: 2,
        token: Uuid::now_v7().to_string(),
    };
    assert!(matches!(
        gateway::rotate_grant(&f.pool, f.scope(), run, &update).await?,
        gateway::RotateOutcome::Rotated(_)
    ));
    assert!(matches!(
        gateway::rotate_grant(&f.pool, f.scope(), run, &update).await?,
        gateway::RotateOutcome::Conflict
    ));
    let input = query_scalar(
        "SELECT id FROM run_input WHERE application_id=$1 AND run_id=$2 AND state='closed' AND resolution='revoked'",
    )
    .bind(f.app.0)
    .bind(run.0)
    .fetch_one(&f.pool)
    .await?;
    assert!(matches!(
        patina_store::run_inputs::answer(
            &f.pool,
            f.scope(),
            run,
            input,
            &AnswerRunInputRequest::Approve
        )
        .await?,
        patina_store::run_inputs::Decided::Closed
    ));
    assert!(case.script.lock().unwrap().calls.is_empty());
    Ok(())
}

#[tokio::test]
async fn gateway_owned_ambiguous_write_never_requeues_or_resends() -> TestResult {
    let case = Case::new(false).await?;
    case.script.lock().unwrap().ambiguous = true;
    case.call(true).await?;
    let f = &case.f;
    assert_eq!(
        f.snapshot(case.claim.fence.run_id).await?.status,
        "needs_attention"
    );
    assert_eq!(recover_expired_runs(&f.pool, Some(f.app)).await?, 0);
    case.check_call(true);
    Ok(())
}

#[tokio::test]
async fn adding_a_write_on_followup_preserves_read_reference_internal_name_and_provider_prefix()
-> TestResult {
    let case = Case::with_offer(false, Some(READ)).await?;
    let reference = case.reference(false);
    let name = format!("mcp_user_{}", &reference[..54]);
    let before = case.call(false).await?;
    let events = case.f.events(case.claim.fence.run_id).await?;
    assert!(
        events
            .iter()
            .any(|(_, kind, v)| kind == "tool.requested" && v["name"] == name)
    );
    case.script.lock().unwrap().offer = None;
    Case::admit(&case.f, case.claim.session_id, "followup", OFFER).await?;
    let next = case.f.claim().await?;
    let gateway = case.prepare(&next).await?;
    let catalog = gateway.catalog().map_err(|_| "catalog")?;
    assert_eq!(
        catalog.get(&name).unwrap().remote().unwrap().reference,
        reference
    );
    assert!(
        catalog
            .deferred()
            .any(|(_, t)| t.reference == case.reference(true))
    );
    let after = ProviderScript::new(
        &Catalog::default().with_discovery(true)?,
        [Ok(Message::assistant().with_text("done"))],
    );
    case.run(&next, &gateway, &after).await?;
    let before = before.prompts.lock().unwrap();
    let after = after.prompts.lock().unwrap();
    assert_eq!(before.len(), 3);
    assert!(after[0].wire.starts_with(&before[2].wire));
    assert!(!String::from_utf8_lossy(&after[0].wire).contains("write-sentinel"));
    Ok(())
}

async fn private_approval(case: &Case) -> TestResult<Uuid> {
    use patina_store::run_inputs::application_detail;
    let f = &case.f;
    let run = case.claim.fence.run_id;
    let id = query_scalar(
        "SELECT id FROM run_input WHERE application_id=$1 AND run_id=$2 AND state='open'",
    )
    .bind(f.app.0)
    .bind(run.0)
    .fetch_one(&f.pool)
    .await?;
    let scope = f.scope();
    for foreign in [
        patina_store::sessions::ActorScope {
            actor_id: "other",
            ..scope
        },
        patina_store::sessions::ActorScope {
            tenant_id: "other",
            ..scope
        },
        patina_store::sessions::ActorScope {
            application_id: patina_contracts::ApplicationId(Uuid::now_v7()),
            ..scope
        },
    ] {
        assert!(
            application_detail(&f.pool, foreign, run, id)
                .await?
                .is_none()
        );
    }
    let detail = application_detail(&f.pool, scope, run, id)
        .await?
        .ok_or("application input")?;
    assert_eq!(detail.application_only, Some(true));
    assert_eq!(
        serde_json::to_value(detail.catalog_approval)?,
        json!({
            "tool":"records.set-private-731","sourceId":"records","connectionId":"one",
            "authorizationRevision":"v1","definitionDigest":WRITE,"arguments":{"note":"argument-sentinel-731"}
        })
    );
    let gateway::user_catalog::CatalogOutcome::Found(settings) =
        gateway::user_catalog::settings(&f.pool, f.app, None).await?
    else {
        return Err("missing settings".into());
    };
    assert_eq!((settings.recent_runs, settings.recent_waiting), (1, 1));
    assert_private_projections(case, id).await?;
    Ok(id)
}

async fn assert_private_projections(case: &Case, id: Uuid) -> TestResult {
    use patina_store::{
        admin::live,
        events::{EventAccess, list_run_events_with_access},
        evidence::{Access, tree},
        run_inputs,
    };
    let f = &case.f;
    let run = case.claim.fence.run_id;
    let detail = run_inputs::detail(&f.pool, f.scope(), run, id)
        .await?
        .ok_or("operator input")?;
    assert!(detail.catalog_approval.is_none());
    let mut views = vec![serde_json::to_string(&detail)?];
    for access in [EventAccess::Operator, EventAccess::Application] {
        let events = list_run_events_with_access(&f.pool, f.app, access, run, 0, 1000).await?;
        assert!(events.iter().any(|e| e.r#type == "input.requested"));
        views.push(format!("{events:?}"));
    }
    for access in [Access::Actor(f.scope()), Access::Operator(f.app)] {
        views.push(serde_json::to_string(
            &tree(&f.pool, access, run.0)
                .await?
                .ok_or("execution tree")?,
        )?);
    }
    let records:Vec<String>=query_scalar("SELECT to_jsonb(i)::text FROM run_input i WHERE application_id=$1 AND run_id=$2
        UNION ALL SELECT to_jsonb(o)::text FROM gateway_operation o WHERE application_id=$1 AND run_id=$2
        UNION ALL SELECT to_jsonb(a)::text FROM gateway_approval_arguments a WHERE application_id=$1 AND run_id=$2
        UNION ALL SELECT to_jsonb(t)::text FROM run_tool_evidence t WHERE application_id=$1 AND run_id=$2")
        .bind(f.app.0).bind(run.0).fetch_all(&f.pool).await?;
    views.extend(records);
    let board = live::board(&f.pool).await?;
    let row = board.runs.iter().find(|r| r.run_id == run);
    assert!(row.is_some() || board.truncated);
    views.push(serde_json::to_string(&row)?);
    for view in views {
        assert!(!view.contains("records.") && !view.contains("-sentinel"));
    }
    Ok(())
}

#[tokio::test]
async fn standalone_confirmation_shares_retry_after_with_the_next_search() -> TestResult {
    let case = Case::new(false).await?;
    let gateway = case.prepare(&case.claim).await?;
    case.script.lock().unwrap().rate_limited = 1;
    let provider = ProviderScript::new(
        &Catalog::default().with_discovery(true)?,
        [
            Ok(turn(&[("first", "search_tools", json!({}))])),
            Ok(turn(&[(
                "again",
                "search_tools",
                json!({"query":"records.get"}),
            )])),
            Ok(Message::assistant().with_text("done")),
        ],
    );
    case.run(&case.claim, &gateway, &provider).await?;
    let replies = provider.responses.lock().unwrap();
    assert_eq!(replies.len(), 2);
    for reply in replies.iter() {
        assert!(reply[0].2.contains("Tool discovery unavailable"));
    }
    Ok(())
}

#[tokio::test]
async fn forwarded_write_rejects_unsafe_integers_before_parking() -> TestResult {
    let case = Case::new(true).await?;
    let gateway = case.prepare(&case.claim).await?;
    let catalog = gateway.catalog().map_err(|_| "catalog")?;
    let tools = RunTools {
        gateway: Some(&gateway),
        reporting: None,
        workspace: None,
        external: None,
        platform: None,
        skills: None,
        delivery: None,
    };
    let cancel = CancellationToken::new();
    let (definition, _) = catalog
        .deferred()
        .find(|(d, _)| d.mutates())
        .ok_or("write")?;
    for (number, safe) in [
        (9_007_199_254_740_992_i64, false),
        (-9_007_199_254_740_992, false),
        (9_007_199_254_740_991, true),
    ] {
        let context = DispatchContext::new(&cancel).with_tool_call_id(Uuid::now_v7());
        let arguments = json!({"values":[number]});
        assert!(definition.accepts(&arguments));
        let result = tools
            .dispatch(definition.name(), &arguments, &context)
            .await;
        if safe {
            assert!(matches!(result, DispatchOutcome::Parked(_)));
        } else {
            assert!(
                matches!(result,DispatchOutcome::RejectedWithMessage(message) if message=="Invalid tool input.")
            );
        }
    }
    Ok(())
}
