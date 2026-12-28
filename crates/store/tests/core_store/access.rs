use super::*;
use patina_store::{
    EnvelopeViolation, PolicyRefusal,
    applications::find_application_id_by_api_key,
    events::{RunProgressOutcome, find_run_progress, list_run_events},
    profiles::list_allowed_profiles,
    runs::{RunAdmission, find_run_by_idempotency_key},
    sessions::{CreateSessionOutcome, create_session, find_session},
};

#[tokio::test]
async fn api_keys_use_the_utf8_digest_and_ignore_revoked_keys() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let key = fixture.key().await?;
    assert_eq!(
        find_application_id_by_api_key(&fixture.pool, &key).await?,
        Some(fixture.id)
    );
    assert_eq!(
        find_application_id_by_api_key(&fixture.pool, "wrong").await?,
        None
    );
    query("UPDATE api_key SET revoked_at = now() WHERE application_id = $1::uuid")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;
    assert_eq!(
        find_application_id_by_api_key(&fixture.pool, &key).await?,
        None
    );
    Ok(())
}

#[tokio::test]
async fn profiles_sessions_runs_and_events_are_isolated_by_application() -> TestResult {
    let owner = Fixture::new(4, None).await?;
    let other = Fixture::new(4, None).await?;
    let tenant = "tenant";
    let scope = other.scope(tenant);
    let profiles = list_allowed_profiles(&owner.pool, owner.id).await?;
    assert_eq!(profiles.len(), 1);
    assert_eq!(profiles[0].revision.profile_id, owner.profile);
    assert!(matches!(
        create_session(&owner.pool, scope, &owner.profile, 1, None).await?,
        CreateSessionOutcome::ProfileNotAllowed
    ));
    let session = owner.session(tenant).await?;
    assert!(find_session(&owner.pool, scope, session).await?.is_none());
    assert!(
        find_session(&owner.pool, owner.scope(tenant), session)
            .await?
            .is_some()
    );
    let input = json!({});
    let request = owner.admission(session, "key", &[1; 32], &input);
    let wrong = RunAdmission {
        application_id: other.id,
        ..request
    };
    assert!(matches!(
        accept_run(&owner.pool, &wrong).await?,
        AcceptRunOutcome::NotFound
    ));
    let AcceptRunOutcome::Accepted(accepted) = accept_run(&owner.pool, &request).await? else {
        return Err("expected acceptance".into());
    };
    let run = accepted.run.id;
    assert!(find_run(&owner.pool, scope, run).await?.is_none());
    assert!(
        find_run_by_idempotency_key(&owner.pool, scope, session, "key")
            .await?
            .is_none()
    );
    assert!(request_run_cancel(&owner.pool, scope, run).await?.is_none());
    assert!(
        list_run_events(&owner.pool, other.id, run, 0, 10)
            .await?
            .is_empty()
    );
    assert!(matches!(
        find_run_progress(&owner.pool, other.id, run).await?,
        RunProgressOutcome::Missing
    ));
    Ok(())
}

#[tokio::test]
async fn session_policy_checks_the_envelope_before_admitting_a_run() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let scope = fixture.scope("tenant");
    query("UPDATE application SET max_native_tools='none',gateway_owns_writes=false WHERE id=$1")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;
    let policy = json!({"version":1,"tools":{"native":"full","gateway":{"mode":"all"}}});
    let refusal = create_session(&fixture.pool, scope, &fixture.profile, 1, Some(&policy)).await?;
    assert!(matches!(refusal, CreateSessionOutcome::PolicyRefused(
        PolicyRefusal::PolicyOutsideEnvelope { violations }) if violations == [EnvelopeViolation::NativeTools]));
    let policy = json!({"version":1,"tools":{"native":"none","gateway":{"mode":"all"}},"approvals":"gateway"});
    let refusal = create_session(&fixture.pool, scope, &fixture.profile, 1, Some(&policy)).await?;
    assert!(matches!(refusal, CreateSessionOutcome::PolicyRefused(
        PolicyRefusal::PolicyOutsideEnvelope { violations }) if violations == [EnvelopeViolation::GatewayOwnedWrites]));
    let sessions: i64 =
        query_scalar("SELECT count(*) FROM session WHERE application_id = $1::uuid")
            .bind(fixture.id.0)
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(sessions, 0);
    Ok(())
}
