use sha2::{Digest as _, Sha256};

use super::*;

#[tokio::test]
async fn run_lookup_reconcile_and_cancel_goldens() -> TestResult {
    let fixture = Fixture::new().await?;
    let session = fixture.new_session().await?;
    let session = session.id("id");
    let reply = fixture
        .submit(session, "first", "?includeReceipt=true", prompt("hello"))
        .await?;
    assert_eq!(reply.status, StatusCode::ACCEPTED, "{}", reply.json);
    let run_id = reply.id("runId");
    let run_path = format!("/v1/runs/{run_id}");
    let receipt = &reply.json["receipt"];
    let profile = &fixture.profile;
    let digest = json!({
        "version": "limit-aware-v1",
        "value": format!("{:x}", axum::body::Bytes::copy_from_slice(&Sha256::digest(format!(
            r#"{{"input":{{"kind":"text","text":"hello"}},"instructions":null,"profileId":"{profile}","profileRevision":1,"toolGateway":false}}"#
        )))),
    });
    let expected_receipt = json!({
        "sessionId": session, "runId": run_id, "idempotencyKey": "first",
        "profileId": profile, "profileRevision": 1, "digest": digest,
        "acceptedAt": wire_time(receipt, "acceptedAt"),
    });
    assert_eq!(
        stable_run(&reply.json),
        json!({
            "runId": run_id, "sessionId": session, "profileId": profile,
            "profileRevision": 1, "executionPolicyVersion":"root-ledger-v2", "status": "queued", "receipt": expected_receipt
        })
    );

    let reply = call(&fixture.router, fixture.request("GET", &run_path), None).await?;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.json);
    let expected_run = json!({
        "executionPolicyVersion":"root-ledger-v2",
        "id": run_id, "sessionId": session, "profileId": profile, "profileRevision": 1, "status": "queued",
        "usage": { "inputTokens": null, "outputTokens": null }, "anomalies": [],
        "createdAt": wire_time(&reply.json, "createdAt"), "updatedAt": wire_time(&reply.json, "updatedAt"),
    });
    assert_eq!(stable_run(&reply.json), expected_run);

    let lookup = format!("/v1/sessions/{session}/runs/by-idempotency-key");
    let reply = call(
        &fixture.router,
        fixture
            .request("GET", &lookup)
            .header("idempotency-key", "first"),
        None,
    )
    .await?;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(stable_run(&reply.json), expected_run);

    let reconcile = format!("/v1/sessions/{session}/runs/reconcile");
    let reply = call(
        &fixture.router,
        fixture
            .request("POST", &reconcile)
            .header("idempotency-key", "first"),
        Some(json!({ "digest": digest })),
    )
    .await?;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.headers["cache-control"], "no-store");
    let mut snapshot = reply.json;
    snapshot["snapshot"]["run"] = stable_run(&snapshot["snapshot"]["run"]);
    assert_eq!(
        snapshot,
        json!({
            "type": "accepted", "receipt": expected_receipt,
            "snapshot": { "run": expected_run, "events": { "lastEventSeq": 1, "available": true } }
        })
    );
    for (key, expected) in [("first", "conflict"), ("other", "absent")] {
        let reply = call(
            &fixture.router,
            fixture
                .request("POST", &reconcile)
                .header("idempotency-key", key),
            Some(json!({ "digest": { "version": "limit-aware-v1", "value": "0".repeat(64) } })),
        )
        .await?;
        assert_eq!(reply.status, StatusCode::OK);
        assert_eq!(reply.json, json!({ "type": expected }));
    }

    let reply = call(
        &fixture.router,
        fixture.request("POST", &format!("{run_path}/cancel")),
        None,
    )
    .await?;
    assert_eq!(reply.status, StatusCode::ACCEPTED);
    let mut expected = expected_run;
    expected["status"] = json!("cancelled");
    expected["updatedAt"] = json!(wire_time(&reply.json, "updatedAt"));
    expected["usage"] = json!({
        "inputTokens": null,
        "cachedInputTokens": null,
        "outputTokens": null,
        "reasoningTokens": null,
        "costUsd": null,
    });
    assert_eq!(stable_run(&reply.json), expected);
    Ok(())
}

#[tokio::test]
async fn cancel_wait_timeout_leaves_the_blocker_visible() -> TestResult {
    let f = Fixture::new().await?;
    let session = f.new_session().await?;
    let id = session.id("id");
    let submitted = f.submit(id, "first", "", prompt("hello")).await?;
    let run = accounting::claim(&f).await?;
    let path = format!("/v1/runs/{}/cancel?wait=1", submitted.id("runId"));
    let pending = call(&f.router, f.request("POST", &path), None).await?;
    assert_eq!(pending.status, StatusCode::ACCEPTED);
    assert_eq!(pending.json["status"], "running");
    f.submit(id, "next", "", prompt("continue"))
        .await?
        .assert_session_busy(submitted.id("runId"));
    patina_store::execution::finish_run(
        &f.pool,
        run.fence,
        patina_store::execution::Finished::Cancelled,
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn cancel_wait_checks_bounds_before_cancelling_and_releases_the_session() -> TestResult {
    use patina_store::execution::{Finished, finish_run, run_has_cancel_request};
    let f = Fixture::new().await?;
    let session = f.new_session().await?;
    let id = session.id("id");
    let submitted = f.submit(id, "first", "", prompt("hello")).await?;
    let path = format!("/v1/runs/{}/cancel", submitted.id("runId"));
    let run = accounting::claim(&f).await?;
    for query in ["wait=0", "wait=61", "wait=1&wait=2"] {
        let invalid = call(
            &f.router,
            f.request("POST", &format!("{path}?{query}")),
            None,
        )
        .await?;
        assert_eq!(invalid.status, StatusCode::BAD_REQUEST);
    }
    assert!(!run_has_cancel_request(&f.pool, run.fence).await?);
    let worker = async {
        while !run_has_cancel_request(&f.pool, run.fence).await? {
            tokio::task::yield_now().await;
        }
        finish_run(&f.pool, run.fence, Finished::Cancelled).await?;
        Ok::<_, Box<dyn Error>>(())
    };
    let (reply, ()) = tokio::time::timeout(DB_TIMEOUT, async {
        tokio::try_join!(
            call(
                &f.router,
                f.request("POST", &format!("{path}?wait=10")),
                None
            ),
            worker
        )
    })
    .await??;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.json["status"], "cancelled");
    assert_eq!(
        f.submit(id, "next", "", prompt("continue")).await?.status,
        StatusCode::ACCEPTED
    );
    Ok(())
}

#[tokio::test]
async fn box_wait_is_application_scoped_and_requires_no_input() -> TestResult {
    use patina_store::{
        execution::WorkerRegistration,
        mcp_tasks::{Destination, Parked, park_call},
        test_support::claim_run,
    };
    let fixture = Fixture::new().await?;
    query("UPDATE profile_revision SET credential_ref=NULL,deadline_ms=60000 WHERE profile_id=$1")
        .bind(&fixture.profile)
        .execute(&fixture.pool)
        .await?;
    let session = fixture.new_session().await?;
    let accepted = fixture
        .submit(
            session.id("id"),
            "box-wait",
            "",
            json!({"input":{"kind":"text","text":"hello"}}),
        )
        .await?;
    let id = Uuid::parse_str(accepted.id("runId"))?;
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 60_000).await?;
    let run = claim_run(
        &fixture.pool,
        &worker,
        Some(ApplicationId(fixture.app)),
        60_000,
        60_000,
    )
    .await?
    .ok_or("missing run")?
    .fence;
    assert_eq!(run.run_id.0, id);
    let call_id = Uuid::now_v7();
    let event = json!({"toolCallId":call_id,"name":"read","input":"[masked]"});
    assert_eq!(
        park_call(&fixture.pool, run, call_id, "{}", Destination::Box(&event)).await?,
        Parked::Parked
    );
    let path = format!("/v1/runs/{id}");
    let reply = call(&fixture.router, fixture.request("GET", &path), None).await?;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.json["status"], "waiting");
    assert_eq!(reply.json["waitReason"], "box");
    assert_eq!(reply.json["pendingInputs"], json!([]));
    let foreign = Fixture::new().await?;
    let reply = call(&foreign.router, foreign.request("GET", &path), None).await?;
    assert_eq!(reply.status, StatusCode::NOT_FOUND);
    Ok(())
}
