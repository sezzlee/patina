use super::*;

#[tokio::test]
async fn gateway_discovery_requires_the_same_application_registration_and_approval_path()
-> TestResult {
    let (fixture, run, live) = write_gateway_fixture("tenant", false).await?;
    let other = Fixture::new(4, None).await?;
    let wrong_app = patina_store::execution::RunFence {
        application_id: other.id,
        ..run
    };
    let eligible = || catalog::eligible(&fixture.pool, run, live.registration);
    assert!(eligible().await?.contains("Cancel"));
    assert!(
        catalog::eligible(&fixture.pool, wrong_app, live.registration)
            .await?
            .is_empty()
    );
    assert!(
        catalog::eligible(&fixture.pool, run, live.registration + 1)
            .await?
            .is_empty()
    );
    query("UPDATE application SET allow_approval_forwarding=false WHERE id=$1")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;
    assert!(eligible().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn gateway_discovery_intersects_live_profile_session_and_server_selections() -> TestResult {
    let (fixture, run, live) = write_gateway_fixture("tenant", false).await?;
    let eligible = || catalog::eligible(&fixture.pool, run, live.registration);
    let excluded = json!({"mode":"allowlist","tools":["Other"]});
    let all = json!({"mode":"all"});
    for (profile, session, ceiling, visible) in [
        (&excluded, &all, &all, false),
        (&all, &excluded, &all, false),
        (&all, &all, &excluded, false),
        (&all, &all, &all, true),
    ] {
        query(
            "UPDATE profile_revision SET settings=jsonb_set(settings,'{toolPolicy,gateway}',$2)
               WHERE profile_id=$1 AND revision=1",
        )
        .bind(&fixture.profile.0)
        .bind(profile)
        .execute(&fixture.pool)
        .await?;
        query("UPDATE session SET execution_policy=jsonb_set(execution_policy,'{tools,gateway}',$3)
               WHERE application_id=$1 AND id=(SELECT session_id FROM run WHERE application_id=$1 AND id=$2)")
            .bind(fixture.id.0).bind(run.run_id.0).bind(session).execute(&fixture.pool).await?;
        query("UPDATE mcp_server_policy SET tool_ceiling=$2 WHERE application_id=$1")
            .bind(fixture.id.0)
            .bind(ceiling)
            .execute(&fixture.pool)
            .await?;
        assert_eq!(eligible().await?.contains("Cancel"), visible);
    }
    Ok(())
}

#[tokio::test]
async fn revocation_hides_a_discovered_write_and_invalidates_pending_approval() -> TestResult {
    use patina_store::gateway::writes::WriteRequest;
    let (fixture, run, live) = write_gateway_fixture("tenant", false).await?;
    let eligible = || catalog::eligible(&fixture.pool, run, live.registration);
    assert!(eligible().await?.contains("Cancel"));
    let request = WriteRequest {
        tool_call_id: Uuid::now_v7(),
        tool_name: "Cancel",
        arguments_sha256: [1; 32],
    };
    let pending = park_write(&fixture, run, request).await?;
    query("UPDATE mcp_tool_policy SET enabled=false WHERE application_id=$1 AND original_name='Cancel'")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;

    patina_store::run_inputs::answer(
        &fixture.pool,
        fixture.scope("tenant"),
        run.run_id,
        pending.input_id.unwrap(),
        &AnswerRunInputRequest::Approve,
    )
    .await?;
    assert!(
        gateway::writes::authorize_write(&fixture.pool, run, request, pending, &live)
            .await?
            .is_none()
    );
    Ok(())
}
