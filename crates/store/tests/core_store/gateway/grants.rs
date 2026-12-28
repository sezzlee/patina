use super::*;

#[tokio::test]
async fn gateway_grant_is_idempotent_scoped_and_rotates_once() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    register(&fixture).await?;
    let input = json!({"kind":"text","text":"hello"});
    let session = fixture.session("tenant").await?;
    let admission = fixture.admission(session, "gateway", &[4; 32], &input);
    let grant = grant()?;
    let AcceptRunOutcome::Accepted(accepted) =
        accept_run_with_tools(&fixture.pool, &admission, with_gateway(&grant)).await?
    else {
        return Err(
            "gateway acceptance requires GATEWAY_GRANT_KEY_HEX with a 32-byte hex test key".into(),
        );
    };
    let AcceptRunOutcome::Replayed(replayed) =
        accept_run_with_tools(&fixture.pool, &admission, with_gateway(&grant)).await?
    else {
        return Err("expected receipt replay".into());
    };
    assert_eq!(accepted.run.id, replayed.run.id);
    let envelope: String =
        query_scalar("SELECT gateway_fenced_token FROM run WHERE application_id = $1 AND id = $2")
            .bind(fixture.id.0)
            .bind(accepted.run.id.0)
            .fetch_one(&fixture.pool)
            .await?;
    assert!(envelope.starts_with("v1.") && !envelope.contains(TOKEN));
    let scope = fixture.scope("tenant");
    assert!(
        gateway::grant_authority(&fixture.pool, scope, accepted.run.id)
            .await?
            .is_none()
    );
    let run = claim(&fixture).await?;
    let live = gateway::grant_authority(&fixture.pool, scope, run.fence.run_id)
        .await?
        .ok_or("missing grant")?;
    assert_eq!(live.grant_generation, 4);
    assert!(live.workflow_id.is_none());
    assert!(
        gateway::grant_authority(&fixture.pool, fixture.scope("other"), run.fence.run_id)
            .await?
            .is_none()
    );
    let other_actor = patina_store::sessions::ActorScope {
        actor_id: "other-actor",
        ..scope
    };
    assert!(
        gateway::grant_authority(&fixture.pool, other_actor, run.fence.run_id)
            .await?
            .is_none()
    );
    let same = RotateGatewayGrant {
        expected: live.version(),
        product_fence: 3,
        token: TOKEN.into(),
    };
    assert!(matches!(
        gateway::rotate_grant(&fixture.pool, scope, run.fence.run_id, &same).await?,
        RotateOutcome::Conflict
    ));
    let first = RotateGatewayGrant {
        token: "new-gateway-grant-one".into(),
        ..same
    };
    let second = RotateGatewayGrant {
        token: "new-gateway-grant-two".into(),
        ..first
    };
    let (a, b) = tokio::join!(
        gateway::rotate_grant(&fixture.pool, scope, run.fence.run_id, &first),
        gateway::rotate_grant(&fixture.pool, scope, run.fence.run_id, &second),
    );
    assert!(matches!(
        (a?, b?),
        (RotateOutcome::Rotated(_), RotateOutcome::Conflict)
            | (RotateOutcome::Conflict, RotateOutcome::Rotated(_))
    ));
    request_run_cancel(&fixture.pool, scope, run.fence.run_id).await?;
    assert!(
        gateway::grant_authority(&fixture.pool, scope, run.fence.run_id)
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn rotated_gateway_recovers_expired_attempt_even_after_a_send() -> TestResult {
    use patina_store::execution::{recover_expired_runs, release_for_recovery};
    for sent in [false, true] {
        let (f, mut run, live) = write_gateway_fixture("tenant", false).await?;
        if sent {
            let request = gateway::writes::WriteRequest {
                tool_call_id: Uuid::now_v7(),
                tool_name: "Cancel",
                arguments_sha256: [1; 32],
            };
            let pending = park_write(&f, run, request).await?;
            patina_store::run_inputs::answer(
                &f.pool,
                f.scope("tenant"),
                run.run_id,
                pending.input_id.ok_or("missing approval input")?,
                &AnswerRunInputRequest::Approve,
            )
            .await?;
            run = claim(&f).await?.fence;
            assert!(
                gateway::writes::authorize_write(&f.pool, run, request, pending, &live)
                    .await?
                    .is_some()
            );
        }
        assert!(query_scalar::<_,bool>("SELECT EXISTS(SELECT FROM provider_run_permit WHERE application_id=$1 AND run_id=$2 AND fence=$3)")
            .bind(f.id.0).bind(run.run_id.0).bind(run.fence).fetch_one(&f.pool).await?);
        query("UPDATE application SET tool_gateway_url='http://10.42.0.10/mcp' WHERE id=$1")
            .bind(f.id.0)
            .execute(&f.pool)
            .await?;
        release_for_recovery(&f.pool, run).await?;
        assert_eq!(recover_expired_runs(&f.pool, Some(f.id)).await?, 1);
        assert_eq!(recover_expired_runs(&f.pool, Some(f.id)).await?, 0);
        let (status, failure, closed): (String, Option<String>, bool) = sqlx::query_as(
            "SELECT status::text,failure_code,a.ended_at IS NOT NULL AND NOT EXISTS
             (SELECT FROM provider_run_permit WHERE application_id=$1 AND run_id=$2)
             FROM run r JOIN attempt a ON a.run_id=r.id AND a.fence=$3 WHERE (r.application_id,r.id)=($1,$2)")
            .bind(f.id.0).bind(run.run_id.0).bind(run.fence).fetch_one(&f.pool).await?;
        assert!(closed);
        assert_eq!(
            (status.as_str(), failure.as_deref()),
            if sent {
                ("needs_attention", None)
            } else {
                ("failed", Some("tool_gateway_unavailable"))
            }
        );
    }
    Ok(())
}
