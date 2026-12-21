use std::time::Duration;

use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use http_body_util::BodyExt as _;
use patina_api::{LiveBoardHub, router_with_admin, router_with_live_board};
use patina_contracts::{ApplicationId, v1::RunResult};
use patina_store::{
    execution::{
        FinishState, Finished, RunFence, WorkerBoxCapacity, WorkerRegistration, append_run_event,
        claim_run, finish_run,
    },
    notifications::RunWakeups,
};
use serde_json::{Value, json};
use sqlx::{query, query_scalar};
use tokio::time::timeout;
use tower::ServiceExt as _;
use uuid::Uuid;

use super::{ADMIN_KEY, ADMIN_UNAUTHENTICATED, Fixture, TestResult, call};
use crate::prompt;

const LIVE: &str = "/admin/v1/live";
const PRIVATE_PROMPT: &str = "live board private prompt marker";
const PRIVATE_KEY_HINT: &str = "9xLhint";

async fn submit(fixture: &Fixture) -> TestResult<Uuid> {
    let session = fixture.new_session().await?;
    assert_eq!(session.status, StatusCode::CREATED, "{}", session.json);
    let reply = fixture
        .submit(session.id("id"), "live", "", prompt(PRIVATE_PROMPT))
        .await?;
    assert_eq!(reply.status, StatusCode::ACCEPTED, "{}", reply.json);
    Ok(reply.id("runId").parse()?)
}

fn row<'a>(section: &'a Value, field: &str, id: Uuid) -> &'a Value {
    let id = json!(id);
    section
        .as_array()
        .and_then(|rows| rows.iter().find(|row| row[field] == id))
        .unwrap_or_else(|| panic!("missing {field} {id}: {section}"))
}

#[tokio::test]
async fn admin_live_requires_operator_key_and_disables_caching() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = router_with_admin(
        fixture.pool.clone(),
        Duration::from_millis(500),
        Some(ADMIN_KEY),
    );
    for request in [Request::get(LIVE), fixture.request("GET", LIVE)] {
        call(&router, request, None).await?.assert_error(
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            ADMIN_UNAUTHENTICATED,
        );
    }
    let reply = call(
        &router,
        Request::get(LIVE).header("authorization", format!("Bearer {ADMIN_KEY}")),
        None,
    )
    .await?;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.json);
    assert_eq!(reply.headers["cache-control"], "no-store");

    let invalid_filter = call(
        &router,
        Request::get(format!("{LIVE}?reason=unknown"))
            .header("authorization", format!("Bearer {ADMIN_KEY}")),
        None,
    )
    .await?;
    assert_eq!(invalid_filter.status, StatusCode::BAD_REQUEST);
    Ok(())
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "One live fixture verifies transitions and provider permit accounting through HTTP"
)]
async fn admin_live_reports_recorded_holds_counts_and_operator_safe_fields() -> TestResult {
    let fixture = Fixture::new().await?;
    let other = Fixture::new().await?;
    let router = router_with_admin(
        fixture.pool.clone(),
        Duration::from_millis(500),
        Some(ADMIN_KEY),
    );
    let name = format!("live-{}", Uuid::now_v7());
    // A sealing key id of its own keeps other tests' live workers incompatible with these runs.
    let key_id = Uuid::now_v7().to_string();
    let key: Uuid = query_scalar(
        "INSERT INTO provider_key (name, provider, sealed_secret, key_id, hint, updated_at)
         VALUES ($1, 'openai', decode('123456789abcdef0', 'hex'), $3, $2, now()) RETURNING id",
    )
    .bind(&name)
    .bind(PRIVATE_KEY_HINT)
    .bind(&key_id)
    .fetch_one(&fixture.pool)
    .await?;
    let other_name = format!("live-other-{}", Uuid::now_v7());
    query(
        "INSERT INTO provider_key (name, provider, sealed_secret, key_id, hint, updated_at)
         VALUES ($1, 'openai', decode('123456789abcdef0', 'hex'), $2, 'other', now())",
    )
    .bind(&other_name)
    .bind(&key_id)
    .execute(&fixture.pool)
    .await?;
    query("UPDATE profile_revision SET credential_ref = $2 WHERE profile_id = $1")
        .bind(&other.profile)
        .bind(format!("apikey:{other_name}"))
        .execute(&fixture.pool)
        .await?;
    let scope: Uuid =
        query_scalar("INSERT INTO provider_limit_scope (max_concurrent) VALUES (1) RETURNING id")
            .fetch_one(&fixture.pool)
            .await?;
    query("INSERT INTO provider_credential_limit (scope_id, provider_key_id) VALUES ($1, $2)")
        .bind(scope)
        .bind(key)
        .execute(&fixture.pool)
        .await?;
    query("UPDATE profile_revision SET credential_ref = $2 WHERE profile_id = $1")
        .bind(&fixture.profile)
        .bind(format!("apikey:{name}"))
        .execute(&fixture.pool)
        .await?;
    let running = submit(&fixture).await?;
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 2,
        provider_key_id: Some(key_id.clone()),
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 60_000).await?;
    worker
        .publish_box_capacity(
            &fixture.pool,
            WorkerBoxCapacity {
                sample: None,
                max_run_ms: None,
                named_network: false,
                available: Some(false),
            },
            60_000,
        )
        .await?;
    let claimed = claim_run(
        &fixture.pool,
        &worker,
        Some(ApplicationId(fixture.app)),
        60_000,
        30_000,
    )
    .await?
    .expect("a permit is available for the first run");
    assert_eq!(claimed.fence.run_id.0, running);
    let full = submit(&fixture).await?;
    let ready = submit(&other).await?;
    for (app, run) in [(fixture.app, full), (other.app, ready)] {
        query("UPDATE run SET created_at = '2000-01-01', execution_deadline_at = now() + interval '1 hour'
               WHERE application_id = $1 AND id = $2")
            .bind(app)
            .bind(run)
            .execute(&fixture.pool)
            .await?;
    }
    query(
        "UPDATE attempt a SET started_at = '2000-01-01' FROM run r
           WHERE r.application_id = $1 AND r.id = $2 AND (a.run_id, a.fence) = (r.id, r.fence)",
    )
    .bind(fixture.app)
    .bind(running)
    .execute(&fixture.pool)
    .await?;
    query("UPDATE application SET max_active_runs = 1, max_queued_runs = 1 WHERE id = $1")
        .bind(other.app)
        .execute(&fixture.pool)
        .await?;

    let snapshot = || async {
        let reply = call(
            &router,
            Request::get(LIVE).header("authorization", format!("Bearer {ADMIN_KEY}")),
            None,
        )
        .await?;
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.json);
        let wire = reply.json.to_string();
        for private in [
            PRIVATE_PROMPT,
            PRIVATE_KEY_HINT,
            fixture.key.as_str(),
            "sealedSecret",
            "payload",
            "input",
        ] {
            assert!(
                !wire.contains(private),
                "{private} appeared on the live board"
            );
        }
        Ok::<_, Box<dyn std::error::Error>>(reply.json)
    };

    let live = snapshot().await?;
    let app = row(&live["applications"], "applicationId", fixture.app);
    assert_eq!(
        (app["running"].as_i64(), app["held"].as_i64()),
        (Some(1), Some(1))
    );
    assert_eq!(app["queued"], 0);
    assert_eq!(app["activeRuns"], 1);
    assert_eq!(
        app["heldReasons"],
        json!([{"reason":"provider_scope_full","count":1,"latestUntil":null}])
    );
    let other_app = row(&live["applications"], "applicationId", other.app);
    assert_eq!(other_app["queued"], 1);
    assert_eq!(other_app["held"], 0);
    assert_eq!(other_app["atActiveRunLimit"], false);
    assert!(other_app["oldestQueuedAgeSeconds"].is_number());
    assert_eq!(
        (
            &other_app["waitingRuns"],
            &other_app["maxQueuedRuns"],
            &other_app["atQueueLimit"]
        ),
        (&json!(1), &json!(1), &json!(true))
    );
    assert_eq!(
        other_app["queueWait"],
        json!({"startedRuns": 0, "p50Seconds": null, "p95Seconds": null})
    );
    assert_eq!(app["queueWait"]["startedRuns"], 1);
    let wait = |field: &str| app["queueWait"][field].as_f64().ok_or("missing wait");
    assert!(0.0 <= wait("p50Seconds")? && wait("p50Seconds")? <= wait("p95Seconds")?);

    let provider = row(&live["providerLimitScopes"], "id", scope);
    assert_eq!(
        provider["credentials"],
        json!([{"kind":"apikey","name":name}])
    );
    assert_eq!(provider["permitsInUse"], 1);
    assert_eq!(provider["maxConcurrent"], 1);
    let worker_row = row(&live["workers"], "instanceId", worker.instance_id);
    assert_eq!(worker_row["runsHeld"], 1);
    assert_eq!(worker_row["publishedSlots"], 2);
    assert_eq!(worker_row["admissionMode"], "fixed");
    assert!(worker_row["lastHeartbeatAgeSeconds"].is_number());
    assert_eq!(
        row(&live["oldestQueuedRuns"], "runId", full)["heldReason"],
        "provider_scope_full"
    );
    assert!(row(&live["oldestQueuedRuns"], "runId", ready)["heldReason"].is_null());

    let filtered = call(
        &router,
        Request::get(format!(
            "{LIVE}?applicationId={}&reason=provider_scope_full",
            fixture.app
        ))
        .header("authorization", format!("Bearer {ADMIN_KEY}")),
        None,
    )
    .await?;
    assert_eq!(filtered.status, StatusCode::OK);
    assert_eq!(filtered.json["longestRunningRuns"], json!([]));
    assert_eq!(
        row(&filtered.json["oldestQueuedRuns"], "runId", full)["heldReason"],
        "provider_scope_full"
    );
    assert_eq!(
        row(&live["longestRunningRuns"], "runId", running)["status"],
        "running"
    );

    query("UPDATE provider_limit_scope SET cooldown_until = now() + interval '1 minute' WHERE id = $1")
        .bind(scope)
        .execute(&fixture.pool)
        .await?;
    let cool = snapshot().await?;
    let queued = row(&cool["oldestQueuedRuns"], "runId", full);
    assert_eq!(queued["heldReason"], "provider_scope_cooling_down");
    assert!(queued["heldUntil"].is_string());
    assert_eq!(
        queued["heldUntil"],
        row(&cool["providerLimitScopes"], "id", scope)["cooldownUntil"]
    );
    assert_eq!(
        row(&cool["applications"], "applicationId", fixture.app)["heldReasons"][0]["latestUntil"],
        queued["heldUntil"]
    );

    query(
        "UPDATE profile_revision SET settings = settings || '{\"sandboxMode\":\"always\"}'
           WHERE profile_id = $1",
    )
    .bind(&other.profile)
    .execute(&fixture.pool)
    .await?;
    let boxed = snapshot().await?;
    assert_eq!(
        row(&boxed["oldestQueuedRuns"], "runId", ready)["heldReason"],
        "box_capacity_unavailable"
    );

    query("UPDATE run SET box_start_failures = 1 WHERE application_id = $1 AND id = $2")
        .bind(other.app)
        .bind(ready)
        .execute(&fixture.pool)
        .await?;
    query("UPDATE outbox SET eligible_at = now() + interval '1 minute' WHERE run_id = $1 AND topic = 'run.dispatch'")
        .bind(ready)
        .execute(&fixture.pool)
        .await?;
    let retry = snapshot().await?;
    let queued = row(&retry["oldestQueuedRuns"], "runId", ready);
    assert_eq!(queued["heldReason"], "box_preparation_retry");
    assert!(queued["heldUntil"].is_string());
    Ok(())
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "Follow the same live host through duplicate reports, expiry and recovery"
)]
async fn admin_live_distinguishes_worker_compatibility_and_box_availability() -> TestResult {
    let fixture = Fixture::new().await?;
    let router = router_with_admin(
        fixture.pool.clone(),
        Duration::from_millis(500),
        Some(ADMIN_KEY),
    );
    let key_id = Uuid::now_v7().to_string();
    query(
        "INSERT INTO provider_key (name, provider, sealed_secret, key_id, hint, updated_at)
         VALUES ($1, 'openai', decode('123456789abcdef0', 'hex'), $1, 'test', now())",
    )
    .bind(&key_id)
    .execute(&fixture.pool)
    .await?;
    query("UPDATE profile_revision SET credential_ref = $2 WHERE profile_id = $1")
        .bind(&fixture.profile)
        .bind(format!("apikey:{key_id}"))
        .execute(&fixture.pool)
        .await?;
    let run = submit(&fixture).await?;
    query("UPDATE run SET execution_deadline_at = now() + interval '1 hour' WHERE application_id = $1 AND id = $2")
        .bind(fixture.app)
        .bind(run)
        .execute(&fixture.pool)
        .await?;
    let assert_reason = async |reason: Value| {
        let reply = call(
            &router,
            Request::get(format!("{LIVE}?applicationId={}", fixture.app))
                .header("authorization", format!("Bearer {ADMIN_KEY}")),
            None,
        )
        .await?;
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.json);
        assert_eq!(
            row(&reply.json["oldestQueuedRuns"], "runId", run)["heldReason"],
            reason
        );
        Ok::<_, Box<dyn std::error::Error>>(())
    };

    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: Some(Uuid::now_v7().to_string()),
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 60_000).await?;
    assert_reason(json!("no_compatible_worker")).await?;
    let worker = WorkerRegistration {
        provider_key_id: Some(key_id),
        ..worker
    };
    worker.heartbeat(&fixture.pool, 60_000).await?;
    assert_reason(Value::Null).await?;

    query("UPDATE profile_revision SET settings = settings || '{\"sandboxMode\":\"always\"}' WHERE profile_id = $1")
        .bind(&fixture.profile)
        .execute(&fixture.pool)
        .await?;
    assert_reason(json!("box_capacity_unknown")).await?;
    let host = Uuid::now_v7().to_string();
    let mut capacity = WorkerBoxCapacity {
        sample: Some(patina_contracts::admin::BoxHostSample {
            host: host.clone(),
            incarnation: Uuid::now_v7(),
            max_slots: 4,
            reserved_slots: 4,
            active: 2,
            warm_ready: 1,
            quarantined: 1,
            ..Default::default()
        }),
        max_run_ms: Some(10_000),
        named_network: false,
        available: Some(false),
    };
    worker
        .publish_box_capacity(&fixture.pool, capacity.clone(), 60_000)
        .await?;
    // This queued resume has an hour remaining, irrespective of the profile default.
    assert_reason(json!("box_capacity_unavailable")).await?;
    capacity.max_run_ms = Some(3_600_000);
    worker
        .publish_box_capacity(&fixture.pool, capacity.clone(), 60_000)
        .await?;
    assert_reason(json!("box_capacity_full")).await?;
    let duplicate = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    duplicate.heartbeat(&fixture.pool, 60_000).await?;
    duplicate
        .publish_box_capacity(&fixture.pool, capacity.clone(), 60_000)
        .await?;
    let samples = async || {
        let reply = call(
            &router,
            Request::get(format!("{LIVE}?applicationId={}", fixture.app))
                .header("authorization", format!("Bearer {ADMIN_KEY}")),
            None,
        )
        .await?;
        let hosts = reply.json["boxHosts"]
            .as_array()
            .ok_or("missing hosts")?
            .iter()
            .filter(|entry| entry["sample"]["host"] == host)
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(hosts.len(), 1);
        Ok::<_, Box<dyn std::error::Error>>(hosts[0].clone())
    };
    let sample = samples().await?;
    assert_eq!(sample["stale"], false);
    assert_eq!(sample["sample"]["quarantined"], 1);
    assert_eq!(sample["sample"]["reservedSlots"], 4);
    assert_eq!(sample["compatibleWaiters"], 0);
    duplicate.expire(&fixture.pool).await?;
    assert_eq!(samples().await?["stale"], false);
    query("UPDATE worker_registration SET box_capacity_expires_at = now() WHERE instance_id = $1")
        .bind(worker.instance_id)
        .execute(&fixture.pool)
        .await?;
    assert_reason(json!("box_capacity_unknown")).await?;

    assert_eq!(samples().await?["stale"], true);
    capacity.available = Some(true);
    worker
        .publish_box_capacity(&fixture.pool, capacity.clone(), 60_000)
        .await?;
    assert_reason(Value::Null).await?;
    worker.drain(&fixture.pool).await?;
    assert_reason(json!("no_compatible_worker")).await?;
    Ok(())
}

#[tokio::test]
async fn admin_live_filters_run_tables_before_sampling() -> TestResult {
    let older = Fixture::new().await?;
    let selected = Fixture::new().await?;
    let router = router_with_admin(
        older.pool.clone(),
        Duration::from_millis(500),
        Some(ADMIN_KEY),
    );
    query("UPDATE application SET max_active_runs = 20 WHERE id = $1")
        .bind(older.app)
        .execute(&older.pool)
        .await?;
    for _ in 0..20 {
        submit(&older).await?;
    }
    query("UPDATE run SET created_at = '2001-01-01', execution_deadline_at = now() + interval '1 hour'
           WHERE application_id = $1")
        .bind(older.app)
        .execute(&older.pool)
        .await?;
    let run = submit(&selected).await?;
    query("UPDATE run SET execution_deadline_at = now() + interval '1 hour' WHERE application_id = $1 AND id = $2")
        .bind(selected.app)
        .bind(run)
        .execute(&selected.pool)
        .await?;
    query("UPDATE outbox SET eligible_at = now() + interval '1 hour' WHERE run_id = $1 AND topic = 'run.dispatch'")
        .bind(run)
        .execute(&selected.pool)
        .await?;

    let snapshot = async |path: String| {
        let reply = call(
            &router,
            Request::get(path).header("authorization", format!("Bearer {ADMIN_KEY}")),
            None,
        )
        .await?;
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.json);
        Ok::<_, Box<dyn std::error::Error>>(reply.json)
    };
    let global = snapshot(LIVE.into()).await?;
    let sample = global["oldestQueuedRuns"].as_array().unwrap();
    assert_eq!(sample.len(), 20);
    assert!(
        sample
            .iter()
            .all(|row| row["applicationId"] != json!(selected.app))
    );
    for query in [
        format!("applicationId={}", selected.app),
        "reason=dispatch_deferred".to_owned(),
        format!("applicationId={}&reason=dispatch_deferred", selected.app),
    ] {
        let filtered = snapshot(format!("{LIVE}?{query}")).await?;
        let older_row = row(&filtered["applications"], "applicationId", older.app);
        assert_eq!(
            older_row["queued"].as_i64().unwrap() + older_row["held"].as_i64().unwrap(),
            20
        );
        assert_eq!(
            row(&filtered["oldestQueuedRuns"], "runId", run)["heldReason"],
            "dispatch_deferred"
        );
    }
    Ok(())
}

const BOARD: &str = "/admin/v1/live/board";
const STREAM: &str = "/admin/v1/live/stream";
const PRIVATE_TOOL_INPUT: &str = "live board private tool input";

fn admin_get(path: &str) -> axum::http::request::Builder {
    Request::get(path).header("authorization", format!("Bearer {ADMIN_KEY}"))
}

async fn claim(fixture: &Fixture, worker: &WorkerRegistration) -> TestResult<RunFence> {
    let claimed = claim_run(
        &fixture.pool,
        worker,
        Some(ApplicationId(fixture.app)),
        60_000,
        30_000,
    )
    .await?;
    Ok(claimed.ok_or("run was not claimed")?.fence)
}

fn board_worker() -> WorkerRegistration {
    WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 3,
        provider_key_id: Some("test".into()),
        subscriptions_resolved: false,
    }
}

#[tokio::test]
async fn admin_live_board_requires_operator_key_and_maps_run_states_without_payloads() -> TestResult
{
    let fixture = Fixture::new().await?;
    let router = router_with_admin(
        fixture.pool.clone(),
        Duration::from_millis(500),
        Some(ADMIN_KEY),
    );
    for path in [BOARD, STREAM] {
        for request in [Request::get(path), fixture.request("GET", path)] {
            call(&router, request, None).await?.assert_error(
                StatusCode::UNAUTHORIZED,
                "unauthenticated",
                ADMIN_UNAUTHENTICATED,
            );
        }
    }

    let worker = board_worker();
    worker.heartbeat(&fixture.pool, 60_000).await?;
    let running = submit(&fixture).await?;
    let running_fence = claim(&fixture, &worker).await?;
    assert_eq!(running_fence.run_id.0, running);
    append_run_event(
        &fixture.pool,
        running_fence,
        "tool.requested",
        &json!({"toolCallId": Uuid::now_v7(), "name": "web_search", "input": PRIVATE_TOOL_INPUT}),
    )
    .await?;
    let finished = submit(&fixture).await?;
    let finished_fence = claim(&fixture, &worker).await?;
    assert_eq!(finished_fence.run_id.0, finished);
    let result = RunResult::Text {
        text: "done".into(),
        citations: Vec::new(),
    };
    assert_eq!(
        finish_run(&fixture.pool, finished_fence, Finished::Succeeded(result)).await?,
        FinishState::Finished
    );
    let queued = submit(&fixture).await?;
    let held = submit(&fixture).await?;
    query("UPDATE outbox SET eligible_at = now() + interval '1 hour' WHERE run_id = $1 AND topic = 'run.dispatch'")
        .bind(held)
        .execute(&fixture.pool)
        .await?;

    let reply = call(&router, admin_get(BOARD), None).await?;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.json);
    assert_eq!(reply.headers["cache-control"], "no-store");
    let wire = reply.json.to_string();
    for private in [
        PRIVATE_PROMPT,
        PRIVATE_TOOL_INPUT,
        "sealedSecret",
        "payload",
    ] {
        assert!(!wire.contains(private), "{private} appeared on the board");
    }
    let board = reply.json;
    assert_eq!(board["truncated"], false);
    assert!(board["snapshotAt"].is_string());

    let running_row = row(&board["runs"], "runId", running);
    assert_eq!(running_row["state"], "running");
    assert_eq!(running_row["workerId"], worker.instance_id.to_string());
    assert_eq!(
        running_row["activity"],
        json!({"kind": "tool", "name": "web_search"})
    );
    assert!(running_row["startedAt"].is_string());
    assert!(running_row["finishedAt"].is_null());
    assert_eq!(running_row["applicationId"], fixture.app.to_string());

    let queued_row = row(&board["runs"], "runId", queued);
    assert_eq!(queued_row["state"], "queued");
    assert!(queued_row["heldReason"].is_null());
    assert!(queued_row["workerId"].is_null());
    assert!(queued_row["activity"].is_null());

    let held_row = row(&board["runs"], "runId", held);
    assert_eq!(held_row["state"], "held");
    assert_eq!(held_row["heldReason"], "dispatch_deferred");
    assert!(held_row["heldUntil"].is_string());

    let finished_row = row(&board["runs"], "runId", finished);
    assert_eq!(finished_row["state"], "finished");
    assert_eq!(finished_row["outcome"], "succeeded");
    assert!(finished_row["finishedAt"].is_string());
    assert!(finished_row["workerId"].is_null());

    let worker_row = row(&board["workers"], "instanceId", worker.instance_id);
    assert_eq!(worker_row["runsHeld"], 1);
    worker.expire(&fixture.pool).await?;
    Ok(())
}

const STREAM_WAIT: Duration = Duration::from_secs(20);

async fn next_stream_frames(body: &mut Body) -> TestResult<Vec<Value>> {
    loop {
        let chunk = timeout(STREAM_WAIT, body.frame())
            .await?
            .ok_or("the live stream ended")??
            .into_data()
            .map_err(|_| "expected a data frame")?;
        let text = std::str::from_utf8(&chunk)?;
        let mut events = Vec::new();
        for frame in text.split("\n\n").filter(|frame| !frame.is_empty()) {
            if frame.starts_with(':') {
                continue;
            }
            let (name, data) = frame
                .strip_prefix("event: ")
                .and_then(|rest| rest.split_once("\ndata: "))
                .ok_or("a frame has no event and data")?;
            let data: Value = serde_json::from_str(data)?;
            assert_eq!(data["type"], name);
            events.push(data);
        }
        if !events.is_empty() {
            return Ok(events);
        }
    }
}

#[tokio::test]
async fn admin_live_stream_opens_with_the_board_then_sends_deltas_for_changed_runs() -> TestResult {
    let fixture = Fixture::new().await?;
    let hub = LiveBoardHub::with_timing(Duration::from_millis(20), Duration::from_secs(60));
    let router = router_with_live_board(
        fixture.pool.clone(),
        Duration::from_millis(500),
        Some(patina_api::AdminKeys::panel(ADMIN_KEY)),
        None,
        None,
        RunWakeups::default(),
        hub.clone(),
    );
    let response = timeout(
        STREAM_WAIT,
        router
            .clone()
            .oneshot(admin_get(STREAM).body(Body::empty())?),
    )
    .await??;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-type"],
        "text/event-stream; charset=utf-8"
    );
    assert_eq!(
        response.headers()["cache-control"],
        "no-store, no-transform"
    );
    let mut body = response.into_body();

    let opening = next_stream_frames(&mut body).await?;
    assert_eq!(opening[0]["type"], "board");
    assert!(opening[0]["runs"].is_array());
    assert!(opening[0]["workers"].is_array());

    let run = submit(&fixture).await?;
    hub.notify();
    let appeared = loop {
        let frames = next_stream_frames(&mut body).await?;
        let found = frames
            .iter()
            .filter(|frame| frame["type"] == "runs")
            .find_map(|frame| {
                frame["upserted"]
                    .as_array()?
                    .iter()
                    .find(|r| r["runId"] == run.to_string())
                    .cloned()
            });
        if let Some(found) = found {
            break found;
        }
    };
    assert!(matches!(
        appeared["state"].as_str(),
        Some("queued" | "held")
    ));
    assert!(!appeared.to_string().contains(PRIVATE_PROMPT));

    let worker = board_worker();
    worker.heartbeat(&fixture.pool, 60_000).await?;
    let fence = claim(&fixture, &worker).await?;
    assert_eq!(fence.run_id.0, run);
    hub.notify();
    loop {
        let frames = next_stream_frames(&mut body).await?;
        let running = frames
            .iter()
            .filter(|frame| frame["type"] == "runs")
            .find_map(|frame| {
                frame["upserted"]
                    .as_array()?
                    .iter()
                    .find(|r| r["runId"] == run.to_string())
                    .cloned()
            });
        if let Some(running) = running.filter(|r| r["state"] == "running") {
            assert_eq!(running["workerId"], worker.instance_id.to_string());
            break;
        }
    }
    hub.notify_capacity();
    let frames = next_stream_frames(&mut body).await?;
    assert!(frames.iter().any(|event| event["type"] == "capacity"));
    worker.expire(&fixture.pool).await?;
    hub.shutdown();
    loop {
        match timeout(STREAM_WAIT, body.frame()).await? {
            None => break,
            Some(frame) => {
                frame?;
            }
        }
    }
    Ok(())
}
