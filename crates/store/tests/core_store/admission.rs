use super::*;
use patina_store::{
    runs::{CapacityLimit, RunAdmission, accept_run_in_transaction, find_run_by_idempotency_key},
    sessions::{AdmissionLock, lock_application_for_admission},
    submissions::{ReconcileSubmissionOutcome, SubmissionDigest, reconcile_submission},
};
use sqlx::{PgPool, query_as};

#[tokio::test]
async fn acceptance_replays_the_digest_and_records_a_receipt() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let session = fixture.session("tenant").await?;
    let input = json!({});
    let request = fixture.admission(session, "key", &[1; 32], &input);
    let scope = fixture.scope("tenant");
    let digest = || SubmissionDigest {
        version: "limit-aware-v1",
        value: &[1; 32],
    };
    assert!(matches!(
        reconcile_submission(&fixture.pool, scope, session, "key", digest()).await?,
        ReconcileSubmissionOutcome::Absent
    ));
    let AcceptRunOutcome::Accepted(accepted) = accept_run(&fixture.pool, &request).await? else {
        return Err("expected acceptance".into());
    };
    let receipt = accepted.receipt.ok_or("missing acceptance receipt")?;
    assert_eq!(receipt.run_id, accepted.run.id);
    assert_eq!(receipt.digest, [1; 32]);
    let AcceptRunOutcome::Replayed(replayed) = accept_run(&fixture.pool, &request).await? else {
        return Err("expected replay".into());
    };
    assert_eq!(accepted.run.id, replayed.run.id);
    let conflicting = RunAdmission {
        request_digest: &[2; 32],
        ..request
    };
    assert!(matches!(
        accept_run(&fixture.pool, &conflicting).await?,
        AcceptRunOutcome::IdempotencyConflict
    ));
    let other_key = RunAdmission {
        idempotency_key: "another",
        ..request
    };
    assert!(matches!(
        accept_run(&fixture.pool, &other_key).await?,
        AcceptRunOutcome::SessionBusy(id) if id == accepted.run.id
    ));
    let ReconcileSubmissionOutcome::Accepted(reconciled) =
        reconcile_submission(&fixture.pool, scope, session, "key", digest()).await?
    else {
        return Err("expected a reconciled acceptance".into());
    };
    assert_eq!(reconciled.run.map(|run| run.run.id), Some(accepted.run.id));
    assert!(matches!(
        reconcile_submission(
            &fixture.pool,
            scope,
            session,
            "key",
            SubmissionDigest {
                version: "limit-aware-v1",
                value: &[2; 32]
            }
        )
        .await?,
        ReconcileSubmissionOutcome::Conflict
    ));
    assert_eq!(
        find_run_by_idempotency_key(&fixture.pool, scope, session, "key")
            .await?
            .map(|r| r.run.id),
        Some(accepted.run.id)
    );
    Ok(())
}

async fn race(
    pool: &PgPool,
    left: &RunAdmission<'_>,
    right: &RunAdmission<'_>,
) -> TestResult<(AcceptRunOutcome, AcceptRunOutcome)> {
    let mut barrier = pool.begin().await?;
    lock_application_for_admission(&mut barrier, left.application_id, AdmissionLock::Exclusive)
        .await?;
    let (left, right, ()) = tokio::try_join!(
        async { Ok::<_, Box<dyn std::error::Error>>(accept_run(pool, left).await?) },
        async { Ok(accept_run(pool, right).await?) },
        async {
            wait_for_row_waiters(&mut barrier, 2).await?;
            barrier.commit().await?;
            Ok(())
        }
    )?;
    Ok((left, right))
}

async fn assert_last_slot(
    application_limit: i32,
    tenant_limit: Option<i32>,
    limit: CapacityLimit,
) -> TestResult {
    let fixture = Fixture::new(application_limit, tenant_limit).await?;
    let left = fixture.session("tenant").await?;
    let right_tenant = if tenant_limit.is_some() {
        "tenant"
    } else {
        "other-tenant"
    };
    let right = fixture.session(right_tenant).await?;
    let input = json!({});
    let left = fixture.admission(left, "left", &[1; 32], &input);
    let right = fixture.admission(right, "right", &[2; 32], &input);
    let outcomes = race(&fixture.pool, &left, &right).await?;
    match outcomes {
        (AcceptRunOutcome::Accepted(_), AcceptRunOutcome::CapacityExceeded(actual))
        | (AcceptRunOutcome::CapacityExceeded(actual), AcceptRunOutcome::Accepted(_)) => {
            assert_eq!(actual, limit);
        }
        outcomes => {
            return Err(format!(
                "expected one acceptance and one capacity refusal, got {outcomes:?}"
            )
            .into());
        }
    }
    Ok(())
}

#[tokio::test]
async fn concurrent_accepts_cannot_exceed_the_application_limit() -> TestResult {
    assert_last_slot(1, None, CapacityLimit::Application).await
}

#[tokio::test]
async fn concurrent_accepts_cannot_exceed_the_tenant_limit() -> TestResult {
    assert_last_slot(4, Some(1), CapacityLimit::Tenant).await
}

#[tokio::test]
async fn run_event_outbox_and_receipt_commit_together() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let session = fixture.session("tenant").await?;
    let input = json!({});
    let request = fixture.admission(session, "key", &[1; 32], &input);
    let mut tx = fixture.pool.begin().await?;
    lock_application_for_admission(&mut tx, fixture.id, AdmissionLock::Exclusive).await?;
    let AcceptRunOutcome::Accepted(rolled_back) =
        accept_run_in_transaction(&mut tx, &request).await?
    else {
        return Err("expected acceptance in the transaction".into());
    };
    tx.rollback().await?;
    let scope = fixture.scope("tenant");
    assert!(
        find_run(&fixture.pool, scope, rolled_back.run.id)
            .await?
            .is_none()
    );
    let digest = SubmissionDigest {
        version: "limit-aware-v1",
        value: &[1; 32],
    };
    assert!(matches!(
        reconcile_submission(&fixture.pool, scope, session, "key", digest).await?,
        ReconcileSubmissionOutcome::Absent
    ));
    let AcceptRunOutcome::Accepted(accepted) = accept_run(&fixture.pool, &request).await? else {
        return Err("expected acceptance after rollback".into());
    };
    let (status, seq, event_type, payload, topic) =
        query_as::<_, (String, i32, String, serde_json::Value, String)>(
            "SELECT r.status::text, e.seq, e.type, e.payload, o.topic
         FROM run r JOIN run_event e ON (r.application_id, r.id) = (e.application_id, e.run_id)
         JOIN outbox o ON r.id = o.run_id WHERE r.application_id = $1::uuid AND r.id = $2::uuid",
        )
        .bind(fixture.id.0)
        .bind(accepted.run.id.0)
        .fetch_one(&fixture.pool)
        .await?;
    assert_eq!(
        (status.as_str(), seq, event_type.as_str(), topic.as_str()),
        ("queued", 1, "status.changed", "run.dispatch")
    );
    assert_eq!(payload, json!({"status":"queued"}));
    Ok(())
}
