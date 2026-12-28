use super::*;

#[tokio::test]
async fn gateway_catalog_pins_and_rechecks_live_policy_lease_and_registration() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    register(&fixture).await?;
    let definition = json!({"description":"Read fixture records","inputSchema":{"type":"object"},"outputSchema":null,"readOnly":true});
    discover(&fixture, &[("List-Records".into(), definition)]).await?;
    let input = json!({});
    let admission = fixture.admission(
        fixture.session("tenant").await?,
        "catalog",
        &[5; 32],
        &input,
    );
    let accepted =
        accept_run_with_tools(&fixture.pool, &admission, with_gateway(&grant()?)).await?;
    assert!(
        matches!(accepted, AcceptRunOutcome::Accepted(_)),
        "set the test GATEWAY_GRANT_KEY_HEX"
    );
    let run = claim(&fixture).await?.fence;
    let live = gateway::live_gateway(&fixture.pool, run)
        .await?
        .ok_or("missing grant")?;
    let tools = catalog::list_tools(&fixture.pool, fixture.id)
        .await?
        .ok_or("missing list")?;
    let tool = &tools[0];
    assert!(tool.enabled);
    let names = [("List-Records".into(), "mcp_fixture_list_records".into())]
        .into_iter()
        .collect::<std::collections::HashMap<_, _>>();
    let pinned = pin(&fixture, run, live.registration, &names).await?;
    assert_eq!(pinned.len(), 1);
    assert!(
        gateway::authorize_read(&fixture.pool, run, "List-Records", Uuid::new_v4(), &live)
            .await?
            .is_some()
    );
    let patch = catalog::PatchTool {
        enabled: Some(false),
        effect_override: catalog::EffectPatch::Unchanged,
    };
    catalog::patch_tool(&fixture.pool, fixture.id, tool.id, patch).await?;
    assert_eq!(
        pin(&fixture, run, live.registration, &names).await?.len(),
        1
    );
    assert!(
        gateway::authorize_read(&fixture.pool, run, "List-Records", Uuid::new_v4(), &live)
            .await?
            .is_none()
    );
    query(
        "UPDATE run SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .execute(&fixture.pool)
    .await?;
    assert!(gateway::live_gateway(&fixture.pool, run).await?.is_none());
    query("UPDATE application SET tool_gateway_url = 'http://10.42.0.10/mcp' WHERE id = $1")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;
    let rejected: Option<String> =
        query_scalar("SELECT gateway_fenced_token FROM run WHERE application_id = $1 AND id = $2")
            .bind(fixture.id.0)
            .bind(run.run_id.0)
            .fetch_one(&fixture.pool)
            .await?;
    assert!(rejected.is_none());
    Ok(())
}

#[tokio::test]
async fn operator_effect_override_decides_the_pinned_and_live_effect() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    register(&fixture).await?;
    let definition = json!({"description":"Look up an order","inputSchema":{"type":"object"},"outputSchema":null,"readOnly":false});
    discover(&fixture, &[("Get-Order".into(), definition)]).await?;
    let tools = catalog::list_tools(&fixture.pool, fixture.id)
        .await?
        .ok_or("missing list")?;
    let patch = catalog::PatchTool {
        enabled: Some(true),
        effect_override: catalog::EffectPatch::Set(Some(catalog::Effect::Read)),
    };
    catalog::patch_tool(&fixture.pool, fixture.id, tools[0].id, patch).await?;
    let input = json!({});
    let admission = fixture.admission(
        fixture.session("tenant").await?,
        "override",
        &[6; 32],
        &input,
    );
    let accepted =
        accept_run_with_tools(&fixture.pool, &admission, with_gateway(&grant()?)).await?;
    assert!(matches!(accepted, AcceptRunOutcome::Accepted(_)));
    let run = claim(&fixture).await?.fence;
    let live = gateway::live_gateway(&fixture.pool, run)
        .await?
        .ok_or("missing grant")?;
    let names = [("Get-Order".into(), "mcp_fixture_get_order".into())]
        .into_iter()
        .collect::<std::collections::HashMap<_, _>>();
    let pinned = pin(&fixture, run, live.registration, &names).await?;
    assert!(pinned.len() == 1 && pinned[0].effect == catalog::Effect::Read);
    assert!(
        gateway::authorize_read(&fixture.pool, run, "Get-Order", Uuid::new_v4(), &live)
            .await?
            .is_some()
    );
    Ok(())
}

#[tokio::test]
async fn gateway_write_right_pins_only_the_permitted_effects() -> TestResult {
    for (policy, owned, expected_reads, expected_writes) in [
        (None, true, 10, 20),
        (None, false, 10, 0),
        (
            Some(json!({"version":1,"tools":{"native":"none"}})),
            true,
            10,
            20,
        ),
        (
            Some(json!({"version":1,"approvals":"decline"})),
            true,
            10,
            0,
        ),
        (
            Some(json!({"version":1,"approvals":"gateway"})),
            true,
            10,
            20,
        ),
        (
            Some(json!({"version":1,"tools":{"gateway":{"mode":"allowlist","tools":[]}}})),
            true,
            0,
            0,
        ),
    ] {
        check_gateway_pins(policy.as_ref(), owned, expected_reads, expected_writes).await?;
    }
    Ok(())
}

async fn check_gateway_pins(
    policy: Option<&serde_json::Value>,
    owned: bool,
    expected_reads: usize,
    expected_writes: usize,
) -> TestResult {
    use patina_runtime::authority::{Authority, Right};
    use patina_store::sessions::{CreateSessionOutcome, create_session};

    let f = setup_gateway_catalog(owned).await?;
    let mut tools = Vec::new();
    let mut names = std::collections::HashMap::new();
    for i in 0..30 {
        let name = format!("operation_{i}");
        names.insert(name.clone(), format!("mcp_fixture_{name}"));
        let definition = json!({"inputSchema":{"type":"object"},"readOnly":i<10});
        tools.push((name, definition));
    }
    discover(&f, &tools).await?;
    let CreateSessionOutcome::Created(session) =
        create_session(&f.pool, f.scope("mine"), &f.profile, 1, policy).await?
    else {
        return Err("session refused".into());
    };
    let input = json!({});
    let mut admission = f.admission(session.id, "catalog", &[5; 32], &input);
    admission.deadline_ms = Some(60_000);
    assert!(matches!(
        accept_run_with_tools(&f.pool, &admission, with_gateway(&grant()?)).await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let run = claim(&f).await?.fence;
    let sqlx::types::Json(authority): sqlx::types::Json<Authority> = query_scalar(
            "SELECT effective FROM execution_authority WHERE (application_id,root_id,node_id)=($1,$2,$2)")
            .bind(f.id.0).bind(run.run_id.0).fetch_one(&f.pool).await?;
    assert_eq!(
        authority.permissions.rights.contains(&Right::GatewayWrites),
        owned && policy.is_none_or(|p| p["approvals"] != "decline")
    );
    assert!(
        !authority
            .permissions
            .rights
            .contains(&Right::ForwardApproval)
    );
    assert_eq!(
        catalog::inputs(&f.pool, run).await?.permits_gateway(),
        expected_reads != 0
    );
    let live = gateway::live_gateway(&f.pool, run)
        .await?
        .ok_or("missing grant")?;
    tools.push((
        "late".into(),
        json!({"inputSchema":{"type":"object"},"readOnly":true}),
    ));
    names.insert("late".into(), "mcp_fixture_late".into());
    discover(&f, &tools).await?;
    let pinned = pin(&f, run, live.registration, &names).await?;
    assert_eq!(
        pinned
            .iter()
            .filter(|t| t.effect == catalog::Effect::Read)
            .count(),
        expected_reads
    );
    assert_eq!(
        pinned
            .iter()
            .filter(|t| t.effect == catalog::Effect::Write)
            .count(),
        expected_writes
    );
    assert_eq!(
        catalog::eligible(&f.pool, run, live.registration)
            .await?
            .len(),
        expected_reads + expected_writes
    );
    Ok(())
}

async fn setup_gateway_catalog(owned: bool) -> TestResult<Fixture> {
    let f = Fixture::new(4, None).await?;
    register(&f).await?;
    query("UPDATE profile_revision SET settings=settings-'toolPolicy' WHERE profile_id=$1")
        .bind(&f.profile.0)
        .execute(&f.pool)
        .await?;
    if !owned {
        query("UPDATE application SET gateway_owns_writes=false WHERE id=$1")
            .bind(f.id.0)
            .execute(&f.pool)
            .await?;
    }
    Ok(f)
}

#[tokio::test]
async fn only_runs_that_may_use_the_gateway_wait_for_discovery() -> TestResult {
    use patina_store::sessions::{CreateSessionOutcome, create_session};
    let denied = json!({"version":1,"tools":{"gateway":{"mode":"allowlist","tools":[]}}});
    for (policy, enabled, waits) in [
        (None, true, true),
        (Some(&denied), true, false),
        (None, false, false),
    ] {
        let f = Fixture::new(4, None).await?;
        register(&f).await?;
        let patch = catalog::PatchServer {
            enabled: Some(enabled),
            ..Default::default()
        };
        catalog::server(&f.pool, f.id, patch, true).await?;
        let CreateSessionOutcome::Created(session) =
            create_session(&f.pool, f.scope("tenant"), &f.profile, 1, policy).await?
        else {
            return Err("session refused".into());
        };
        let input = json!({});
        let admission = f.admission(session.id, "pending", &[8; 32], &input);
        let outcome = accept_run_with_tools(&f.pool, &admission, with_gateway(&grant()?)).await?;
        let runs: i64 = query_scalar("SELECT count(*) FROM run WHERE application_id = $1")
            .bind(f.id.0)
            .fetch_one(&f.pool)
            .await?;
        if waits {
            assert!(matches!(
                outcome,
                AcceptRunOutcome::GatewayDiscoveryRequired
            ));
        } else {
            assert!(matches!(outcome, AcceptRunOutcome::Accepted(_)));
        }
        assert_eq!(runs, i64::from(!waits));
    }
    Ok(())
}

#[tokio::test]
async fn discovery_started_before_a_newer_request_is_discarded() -> TestResult {
    let f = Fixture::new(4, None).await?;
    register(&f).await?;
    let request = || catalog::server(&f.pool, f.id, catalog::PatchServer::default(), true);
    request().await?;
    let stale = catalog::pending_discovery(&f.pool, f.id)
        .await?
        .ok_or("discovery was not requested")?;
    request().await?;
    let tools = [("Stale".into(), json!({"readOnly":true}))];
    assert!(
        !catalog::record_discovery(
            &f.pool,
            f.id,
            stale.registration,
            stale.revision,
            Some(&tools)
        )
        .await?
    );
    let listed = catalog::list_tools(&f.pool, f.id)
        .await?
        .ok_or("missing gateway registration")?;
    assert!(listed.is_empty());
    assert!(catalog::pending_discovery(&f.pool, f.id).await?.is_some());
    Ok(())
}

#[tokio::test]
async fn queued_static_grant_blocks_catalog_switch_until_its_root_closes() -> TestResult {
    use gateway::user_catalog::{CatalogOutcome, CatalogPolicy, UpdateCatalogPolicy, settings};
    let f = setup_gateway_catalog(true).await?;
    discover(
        &f,
        &[(
            "lookup".into(),
            json!({"readOnly":true,"inputSchema":{"type":"object"}}),
        )],
    )
    .await?;
    let session = f.session("tenant").await?;
    let input = json!({"kind":"text","text":"hello"});
    let admission = f.admission(session, "queued", &[4; 32], &input);
    let AcceptRunOutcome::Accepted(accepted) =
        accept_run_with_tools(&f.pool, &admission, with_gateway(&grant()?)).await?
    else {
        return Err("expected queued gateway run".into());
    };
    let CatalogOutcome::Found(current) = settings(&f.pool, f.id, None).await? else {
        return Err("missing settings".into());
    };
    let switch = || {
        settings(
            &f.pool,
            f.id,
            Some(UpdateCatalogPolicy {
                expected_revision: current.revision.clone(),
                policy: CatalogPolicy::PerUser {
                    rules: gateway::user_catalog::CatalogRules::default(),
                },
            }),
        )
    };
    assert!(matches!(switch().await?, CatalogOutcome::DrainRequired));
    request_run_cancel(&f.pool, f.scope("tenant"), accepted.run.id).await?;
    assert!(matches!(switch().await?, CatalogOutcome::Found(_)));
    Ok(())
}

#[tokio::test]
async fn user_catalog_requires_execution_and_recovery_support_even_on_draining_workers()
-> TestResult {
    use patina_tools::mcp::user_catalog::Refusal;
    let f = Fixture::new(4, None).await?;
    register(&f).await?;
    let generation: i64 = query_scalar(
        "UPDATE application SET gateway_registration_generation=gateway_registration_generation+1
         WHERE id=$1 RETURNING gateway_registration_generation",
    )
    .bind(f.id.0)
    .fetch_one(&f.pool)
    .await?;
    query("UPDATE mcp_server_policy SET registration_generation=$2,user_catalog_rules='{}' WHERE application_id=$1")
        .bind(f.id.0).bind(generation).execute(&f.pool).await?;
    let session = f.session("tenant").await?;
    let input = json!({"kind":"text","text":"hello"});
    let admission = f.admission(session, "catalog", &[4; 32], &input);
    let grant: FencedGrant = serde_json::from_value(json!({
        "mode":"fenced-v1","token":TOKEN,"productFence":2,"grantGeneration":4,
        "catalogDigest":"a".repeat(64)
    }))?;
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    for missing in [
        "executionUserCatalogVersion",
        "maintenanceUserCatalogVersion",
    ] {
        worker.heartbeat(&f.pool, 120_000).await?;
        let mut tx = f.pool.begin().await?;
        query("UPDATE worker_registration SET draining=true, adapters=adapters #- ARRAY['patina',$2::text] WHERE instance_id=$1")
            .bind(worker.instance_id).bind(missing).execute(&mut *tx).await?;
        tx.commit().await?;
        let outcome = accept_run_with_tools(&f.pool, &admission, with_gateway(&grant)).await?;
        worker.heartbeat(&f.pool, 120_000).await?;
        assert!(matches!(
            outcome,
            AcceptRunOutcome::CatalogRefused(Refusal::Disabled)
        ));
    }
    assert!(matches!(
        accept_run_with_tools(&f.pool, &admission, with_gateway(&grant)).await?,
        AcceptRunOutcome::CatalogRequired(_)
    ));
    Ok(())
}
