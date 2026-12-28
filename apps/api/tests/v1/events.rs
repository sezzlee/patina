mod ui_stream;

use std::time::Duration;

use axum::{
    body::{Body, Bytes, to_bytes},
    http::{Request, StatusCode, request::Builder},
    response::Response,
};
use http_body_util::BodyExt as _;
use patina_contracts::{ApplicationId, RunId, v1::RunResult};
use patina_store::{
    execution::{
        FinishState, Finished, LeaseState, RunFence, WorkerRegistration, append_run_event,
        finish_run, recover_expired_runs,
    },
    test_support::claim_run,
};
use serde_json::{Value, json};
use sqlx::query;
use tokio::time::timeout;
use tower::ServiceExt as _;
use uuid::Uuid;

use super::{ACTOR, DB_TIMEOUT as TIMEOUT, Fixture, TENANT, TestResult, application, call, prompt};

pub(super) async fn queued_run(fixture: &Fixture) -> TestResult<RunId> {
    let session = fixture.new_session().await?;
    let reply = fixture
        .submit(session.id("id"), "events", "", prompt("hello"))
        .await?;
    assert_eq!(reply.status, StatusCode::ACCEPTED, "{}", reply.json);
    Ok(RunId(Uuid::parse_str(reply.id("runId"))?))
}

async fn running_run(fixture: &Fixture) -> TestResult<RunFence> {
    let run_id = queued_run(fixture).await?;
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: Some("test".into()),
        subscriptions_resolved: false,
    };
    worker.heartbeat(&fixture.pool, 30_000).await?;
    let claimed = claim_run(
        &fixture.pool,
        &worker,
        Some(ApplicationId(fixture.app)),
        60_000,
        30_000,
    )
    .await?;
    worker.expire(&fixture.pool).await?;
    let fence = claimed.ok_or("run was not claimed")?.fence;
    assert_eq!(fence.run_id, run_id);
    Ok(fence)
}

async fn finish(fixture: &Fixture, fence: RunFence) -> TestResult {
    let result = RunResult::Text {
        text: "hello".into(),
        citations: Vec::new(),
    };
    assert_eq!(
        finish_run(&fixture.pool, fence, Finished::Succeeded(result)).await?,
        FinishState::Finished
    );
    Ok(())
}

fn request(fixture: &Fixture, run: RunId, query: &str) -> Builder {
    fixture.request("GET", &format!("/v1/runs/{}/events{query}", run.0))
}

async fn open(fixture: &Fixture, builder: Builder) -> TestResult<Response> {
    let response = timeout(
        TIMEOUT,
        fixture.router.clone().oneshot(builder.body(Body::empty())?),
    )
    .await??;
    assert_eq!(response.status(), StatusCode::OK);
    Ok(response)
}

async fn collect(response: Response) -> TestResult<Bytes> {
    Ok(timeout(TIMEOUT, to_bytes(response.into_body(), 64 * 1024)).await??)
}

fn ids(bytes: &[u8]) -> TestResult<Vec<i32>> {
    Ok(std::str::from_utf8(bytes)?
        .lines()
        .filter_map(|line| line.strip_prefix("id: "))
        .map(str::parse)
        .collect::<Result<_, _>>()?)
}

async fn next_event(body: &mut Body) -> TestResult<Bytes> {
    timeout(TIMEOUT, body.frame())
        .await?
        .ok_or("stream ended before the next event")??
        .into_data()
        .map_err(|_| "expected an event data frame".into())
}

#[tokio::test]
async fn instruction_events_replay_without_text_after_inbox_cleanup() -> TestResult {
    use patina_store::{run_messages, run_steps::StepKind};

    let fixture = Fixture::new().await?;
    let fence = running_run(&fixture).await?;
    let receipt = call(
        &fixture.router,
        fixture
            .request("POST", &format!("/v1/runs/{}/messages", fence.run_id.0))
            .header("idempotency-key", "extra"),
        Some(json!({"text":"private instruction"})),
    )
    .await?;
    assert_eq!(receipt.status, StatusCode::ACCEPTED);
    let batch = run_messages::pending(&fixture.pool, fence).await?;
    run_messages::commit_request(
        &fixture.pool,
        fence,
        StepKind::ModelRequest,
        &json!({"step":4, "messages":["private instruction"]}),
        4,
        &batch,
    )
    .await?;
    finish(&fixture, fence).await?;
    let response = open(&fixture, request(&fixture, fence.run_id, "?after=2")).await?;
    let bytes = collect(response).await?;
    let body = std::str::from_utf8(&bytes)?;
    assert!(!body.contains("private instruction"));
    let events = body
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .map(serde_json::from_str::<Value>)
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(events.len(), 3);
    assert_eq!(events[0]["type"], "message.queued");
    assert_eq!(events[1]["type"], "message.applied");
    for event in &events[..2] {
        assert_eq!(event["messageId"], receipt.json["messageId"]);
        assert_eq!(event["sequence"], 1);
    }
    assert_eq!(events[1]["step"], 4);
    assert_eq!(events[2]["type"], "run.succeeded");
    Ok(())
}

#[tokio::test]
async fn finished_run_replay_frames_ordered_events_with_their_ids() -> TestResult {
    let fixture = Fixture::new().await?;
    let fence = running_run(&fixture).await?;
    finish(&fixture, fence).await?;
    query("UPDATE run_event SET created_at = '2026-01-02 03:04:05.006+00' WHERE application_id = $1 AND run_id = $2")
        .bind(fixture.app).bind(fence.run_id.0).execute(&fixture.pool).await?;

    let response = open(&fixture, request(&fixture, fence.run_id, "")).await?;
    let headers = response.headers();
    assert_eq!(headers["content-type"], "text/event-stream; charset=utf-8");
    assert_eq!(headers["cache-control"], "no-cache, no-transform");
    assert_eq!(headers["connection"], "keep-alive");
    assert_eq!(headers["x-accel-buffering"], "no");

    let body = collect(response).await?;
    let events = std::str::from_utf8(&body)?
        .strip_suffix("\n\n")
        .ok_or("missing frame delimiter")?
        .split("\n\n")
        .collect::<Vec<_>>();
    assert_eq!(events.len(), 3);
    let stored:serde_json::Value=sqlx::query_scalar("SELECT s.agent_identity FROM session s JOIN run r ON (r.application_id,r.session_id)=(s.application_id,s.id) WHERE r.application_id=$1 AND r.id=$2").bind(fixture.app).bind(fence.run_id.0).fetch_one(&fixture.pool).await?;
    for (frame, (seq, kind, fields)) in events.into_iter().zip([
        (1, "status.changed", json!({"status":"queued"})),
        (
            2,
            "run.started",
            json!({"profileId":fixture.profile,"profileRevision":1,"agent":stored}),
        ),
        (
            3,
            "run.succeeded",
            json!({"result":{"kind":"text","text":"hello"}}),
        ),
    ]) {
        let data = frame
            .strip_prefix(&format!("id: {seq}\nevent: {kind}\ndata: "))
            .ok_or("incorrect event framing")?;
        let mut expected = json!({"v":1,"runId":fence.run_id,"seq":seq,"at":"2026-01-02T03:04:05.006Z","type":kind});
        expected
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        assert_eq!(serde_json::from_str::<serde_json::Value>(data)?, expected);
    }
    Ok(())
}

#[tokio::test]
async fn cursors_replay_exclusively_and_after_takes_precedence() -> TestResult {
    let fixture = Fixture::new().await?;
    let fence = running_run(&fixture).await?;
    finish(&fixture, fence).await?;
    for (query, header, expected) in [
        ("?after=2", None, vec![3]),
        ("", Some("01"), vec![2, 3]),
        ("?after=0", Some("2"), vec![1, 2, 3]),
        ("?after=%32", Some("invalid"), vec![3]),
        ("?after=3", None, vec![]),
    ] {
        let mut builder = request(&fixture, fence.run_id, query);
        if let Some(header) = header {
            builder = builder.header("last-event-id", header);
        }
        let bytes = collect(open(&fixture, builder).await?).await?;
        assert_eq!(ids(&bytes)?, expected);
    }

    for invalid in [
        "?after=",
        "?after=-1",
        "?after=1234567890",
        "?after=1&after=2",
    ] {
        call(
            &fixture.router,
            request(&fixture, fence.run_id, invalid).header("last-event-id", "2"),
            None,
        )
        .await?
        .assert_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "The request is not valid: request.",
        );
    }
    Ok(())
}

#[tokio::test]
async fn running_stream_follows_fenced_events_until_terminal() -> TestResult {
    let fixture = Fixture::new().await?;
    let fence = running_run(&fixture).await?;
    let mut body = open(&fixture, request(&fixture, fence.run_id, ""))
        .await?
        .into_body();
    assert_eq!(ids(&next_event(&mut body).await?)?, [1]);
    assert_eq!(ids(&next_event(&mut body).await?)?, [2]);
    assert!(
        timeout(Duration::from_millis(100), body.frame())
            .await
            .is_err()
    );

    let payload = json!({"partId": "text-1", "delta": "hi\nthere", "seq": 999, "type": "run.cancelled", "extra": "ignored"});
    assert_eq!(
        append_run_event(&fixture.pool, fence, "text.delta", &payload).await?,
        LeaseState::Active
    );
    let chunk = next_event(&mut body).await?;
    let chunk = std::str::from_utf8(&chunk)?;
    assert!(chunk.starts_with("id: 3\nevent: text.delta\ndata: "));
    assert!(
        chunk.ends_with(
            "\"type\":\"text.delta\",\"partId\":\"text-1\",\"delta\":\"hi\\nthere\"}\n\n"
        )
    );
    finish(&fixture, fence).await?;
    assert_eq!(ids(&next_event(&mut body).await?)?, [4]);
    assert!(timeout(TIMEOUT, body.frame()).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn postgres_notifications_wake_sse_during_replay() -> TestResult {
    use patina_store::notifications::RunWakeups;

    let mut fixture = Fixture::new().await?;
    let fence = running_run(&fixture).await?;
    let wakeups = RunWakeups::default();
    fixture.router = patina_api::router_with_run_event_wakeups(
        fixture.pool.clone(),
        Duration::from_secs(3_600),
        None,
        None,
        None,
        wakeups.clone(),
    );
    let mut body = open(&fixture, request(&fixture, fence.run_id, ""))
        .await?
        .into_body();
    assert_eq!(ids(&next_event(&mut body).await?)?, [1]);
    assert_eq!(ids(&next_event(&mut body).await?)?, [2]);

    // Allow the empty ledger read to finish before writing the next event.
    assert!(
        timeout(Duration::from_millis(100), body.frame())
            .await
            .is_err()
    );
    finish(&fixture, fence).await?;
    wakeups.wake(fence.run_id);
    assert_eq!(ids(&next_event(&mut body).await?)?, [3]);
    assert!(timeout(TIMEOUT, body.frame()).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn parked_run_drains_then_ends_without_a_terminal_event() -> TestResult {
    let fixture = Fixture::new().await?;
    let fence = running_run(&fixture).await?;
    // A started run without a pending mutation is requeued, so leave one pending to park it.
    query(
        "UPDATE run SET lease_expires_at = clock_timestamp() - interval '1 second', step_mutation_pending = true
         WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.app)
    .bind(fence.run_id.0)
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        recover_expired_runs(&fixture.pool, Some(ApplicationId(fixture.app))).await?,
        1
    );
    let response = open(&fixture, request(&fixture, fence.run_id, "")).await?;
    let bytes = collect(response).await?;
    assert_eq!(ids(&bytes)?, [1, 2, 3]);
    assert!(
        std::str::from_utf8(&bytes)?
            .ends_with("\"type\":\"status.changed\",\"status\":\"needs_attention\"}\n\n")
    );
    Ok(())
}

#[tokio::test]
async fn purged_ledger_expires_only_a_cursor_behind_the_run() -> TestResult {
    use patina_store::run_control::{ControlKind, ControlWrite, record};
    let fixture = Fixture::new().await?;
    let fence = running_run(&fixture).await?;
    for expected in [true, false] {
        let decision = record(
            &fixture.pool,
            fence,
            ControlKind::LoopWarned,
            4,
            &json!({"private":"evidence"}),
        )
        .await?;
        assert_eq!(matches!(decision, ControlWrite::Recorded), expected);
    }
    finish(&fixture, fence).await?;
    let stream =
        collect(open(&fixture, request(&fixture, fence.run_id, "?after=2")).await?).await?;
    assert_eq!(ids(&stream)?, [3, 4]);
    let wire = std::str::from_utf8(&stream)?;
    assert!(wire.contains("event: anomaly.detected"));
    assert!(!wire.contains("evidence"));
    assert!(wire.contains("event: run.succeeded"));
    let mut tx = fixture.pool.begin().await?;
    query("DELETE FROM run_event WHERE application_id = $1 AND run_id = $2")
        .bind(fixture.app)
        .bind(fence.run_id.0)
        .execute(&mut *tx)
        .await?;
    query(
        "UPDATE run SET events_purged_at = clock_timestamp() WHERE application_id = $1 AND id = $2",
    )
    .bind(fixture.app)
    .bind(fence.run_id.0)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    let detail = call(
        &fixture.router,
        fixture.request("GET", &format!("/v1/runs/{}", fence.run_id.0)),
        None,
    )
    .await?;
    assert_eq!(
        detail.json["anomalies"],
        json!([{
            "firstSeq":3, "kind":"unchanged_round", "action":"warn", "lastStep":3, "count":1
        }])
    );

    call(
        &fixture.router,
        request(&fixture, fence.run_id, "?after=2"),
        None,
    )
    .await?
    .assert_error(
        StatusCode::GONE,
        "cursor_expired",
        "The events of this run are no longer stored; read the run for its outcome.",
    );
    assert!(
        collect(open(&fixture, request(&fixture, fence.run_id, "?after=4")).await?)
            .await?
            .is_empty()
    );
    Ok(())
}

#[tokio::test]
async fn stream_hides_runs_in_another_application_tenant_or_actor() -> TestResult {
    let fixture = Fixture::new().await?;
    let run = queued_run(&fixture).await?;
    let (_, other_key) = application(&fixture.pool).await?;
    for (key, tenant, actor) in [
        (&other_key, TENANT, ACTOR),
        (&fixture.key, "other-tenant", ACTOR),
        (&fixture.key, TENANT, "other-actor"),
    ] {
        let builder = Request::get(format!("/v1/runs/{}/events", run.0))
            .header("authorization", format!("Bearer {key}"))
            .header("patina-tenant", tenant)
            .header("patina-actor", actor);
        call(&fixture.router, builder, None).await?.assert_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "The run was not found.",
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_gap_errors_the_response_body() -> TestResult {
    let fixture = Fixture::new().await?;
    let fence = running_run(&fixture).await?;
    finish(&fixture, fence).await?;
    query("DELETE FROM run_event WHERE application_id = $1 AND run_id = $2 AND seq = 2")
        .bind(fixture.app)
        .bind(fence.run_id.0)
        .execute(&fixture.pool)
        .await?;
    let mut body = open(&fixture, request(&fixture, fence.run_id, ""))
        .await?
        .into_body();
    assert_eq!(ids(&next_event(&mut body).await?)?, [1]);
    assert!(matches!(
        timeout(TIMEOUT, body.frame()).await?,
        Some(Err(_))
    ));
    Ok(())
}

#[tokio::test]
async fn a_store_failure_after_the_first_page_errors_the_response_body() -> TestResult {
    let fixture = Fixture::new().await?;
    let fence = running_run(&fixture).await?;
    let mut body = open(&fixture, request(&fixture, fence.run_id, ""))
        .await?
        .into_body();
    assert_eq!(ids(&next_event(&mut body).await?)?, [1]);
    assert_eq!(ids(&next_event(&mut body).await?)?, [2]);
    finish(&fixture, fence).await?;
    fixture.pool.close().await;
    assert!(matches!(
        timeout(TIMEOUT, body.frame()).await?,
        Some(Err(_))
    ));
    Ok(())
}

#[tokio::test]
async fn limit_resume_is_scoped_and_applies_a_delta_only_once() -> TestResult {
    use patina_contracts::v1::LimitReason;
    use patina_store::{limit_waits, mcp_tasks::Parked};
    let f = Fixture::new().await?;
    let other = Fixture::new().await?;
    let fence = running_run(&f).await?;
    let path = format!("/v1/runs/{}", fence.run_id.0);
    let resume = format!("{path}/resume");
    let send = |fixture: &Fixture| {
        fixture
            .request("POST", &resume)
            .header("idempotency-key", "extend")
    };
    let delta = json!({"extraModelCalls":2});
    assert_eq!(
        call(&f.router, send(&f), Some(delta.clone())).await?.status,
        StatusCode::CONFLICT
    );
    assert_eq!(
        limit_waits::park(&f.pool, fence, LimitReason::ModelCalls, None).await?,
        Parked::Parked
    );
    let snapshot = call(&f.router, f.request("GET", &path), None).await?.json;
    assert_eq!(snapshot["status"], "waiting");
    assert_eq!(snapshot["waitReason"], "limit");
    assert_eq!(snapshot["limit"], json!({"reason":"model_calls"}));
    assert_eq!(
        call(&other.router, send(&other), Some(delta.clone()))
            .await?
            .status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        call(&f.router, send(&f), Some(json!({}))).await?.status,
        StatusCode::UNPROCESSABLE_ENTITY
    );
    for expected in [StatusCode::ACCEPTED, StatusCode::OK] {
        let reply = call(&f.router, send(&f), Some(delta.clone())).await?;
        assert_eq!(reply.status, expected, "{}", reply.json);
        assert_eq!(reply.json, json!({"runId":fence.run_id}));
    }
    let conflict = call(&f.router, send(&f), Some(json!({"extraModelCalls":3}))).await?;
    assert_eq!(conflict.status, StatusCode::CONFLICT);
    let calls: i64 = sqlx::query_scalar(
        "SELECT extra_model_calls FROM run WHERE application_id=$1 AND id=$2 AND status='queued'",
    )
    .bind(f.app)
    .bind(fence.run_id.0)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(calls, 2);
    Ok(())
}

#[tokio::test]
async fn limit_resume_rejects_provider_waits_without_changing_run_or_scope() -> TestResult {
    use patina_contracts::v1::LimitReason;
    use patina_store::{
        limit_waits,
        mcp_tasks::Parked,
        provider_capacity::{self, CooldownReason, CreditSignal},
    };
    for reason in [
        LimitReason::RateLimit,
        LimitReason::SubscriptionWindow,
        LimitReason::ProviderCredit,
    ] {
        let f = Fixture::new().await?;
        query(
            "WITH credential AS (
            INSERT INTO provider_key (name,provider,hint,key_id,sealed_secret,updated_at)
            VALUES ($1,'openai','test','test','fixture',now()) RETURNING name)
            UPDATE profile_revision SET credential_ref='apikey:' || credential.name
            FROM credential WHERE profile_id=$1",
        )
        .bind(&f.profile)
        .execute(&f.pool)
        .await?;
        let run = running_run(&f).await?;
        let until = chrono::Utc::now() + chrono::Duration::hours(1);
        if reason == LimitReason::ProviderCredit {
            provider_capacity::observe_credit(&f.pool, run, CreditSignal::StructuredRefusal)
                .await?;
        } else {
            let cooldown = if reason == LimitReason::RateLimit {
                CooldownReason::RateLimited
            } else {
                CooldownReason::SubscriptionWindow
            };
            provider_capacity::record_run_cooldown(&f.pool, run, until, cooldown)
                .await?
                .ok_or("lost lease")?;
        }
        assert_eq!(
            limit_waits::park(&f.pool, run, reason, Some(until)).await?,
            Parked::Parked
        );
        let read = || {
            sqlx::query_scalar::<_,Value>(
            "SELECT jsonb_build_array(to_jsonb(r),to_jsonb(l),
              (SELECT count(*) FROM run_resume WHERE application_id=r.application_id AND run_id=r.id))
            FROM run r CROSS JOIN provider_limit_scope l JOIN provider_credential_limit c ON c.scope_id=l.id
            JOIN provider_key k ON k.id=c.provider_key_id
            WHERE (r.application_id,r.id,k.name)=($1,$2,$3)")
            .bind(f.app).bind(run.run_id.0).bind(&f.profile).fetch_one(&f.pool)
        };
        let before = read().await?;
        assert_eq!(before[0]["status"], "waiting_mcp_task");
        for body in [json!({}), json!({"extraModelCalls":1})] {
            let body_is_grant = body.get("extraModelCalls").is_some();
            let response = call(
                &f.router,
                f.request("POST", &format!("/v1/runs/{}/resume", run.run_id.0))
                    .header("idempotency-key", "retry"),
                Some(body),
            )
            .await?;
            let message = if body_is_grant {
                "The run is not waiting on a resumable limit."
            } else {
                "Only an operator can resume a provider limit. Applications can raise the USD ceiling or add model calls."
            };
            response.assert_error(StatusCode::CONFLICT, "conflict", message);
            assert_eq!(read().await?, before);
        }
    }
    Ok(())
}

#[tokio::test]
async fn usd_resume_requires_an_increase() -> TestResult {
    use patina_contracts::v1::LimitReason;
    use patina_store::{limit_waits, mcp_tasks::Parked};
    let f = Fixture::new().await?;
    let run = running_run(&f).await?;
    assert_eq!(
        limit_waits::park(&f.pool, run, LimitReason::Usd, None).await?,
        Parked::Parked
    );
    let reply = call(
        &f.router,
        f.request("POST", &format!("/v1/runs/{}/resume", run.run_id.0))
            .header("idempotency-key", "restored"),
        Some(json!({})),
    )
    .await?;
    assert_eq!(reply.status, StatusCode::CONFLICT);
    Ok(())
}

#[tokio::test]
async fn limit_wait_expires_once_and_releases_the_run() -> TestResult {
    use patina_contracts::v1::LimitReason;
    use patina_store::{limit_waits, mcp_tasks::Parked};
    let f = Fixture::new().await?;
    let fence = running_run(&f).await?;
    let reset = chrono::Utc::now() + chrono::Duration::hours(1);
    assert!(
        patina_store::provider_capacity::defer_provider_credit(&f.pool, fence, Some(reset)).await?
    );
    let patina_store::provider_capacity::ModelAdmission::Credit(Some(until)) =
        patina_store::provider_capacity::model_admission(&f.pool, fence).await?
    else {
        return Err("lost provider refusal".into());
    };
    assert_eq!(until.timestamp_micros(), reset.timestamp_micros());
    assert_eq!(
        limit_waits::park(&f.pool, fence, LimitReason::ProviderCredit, Some(until)).await?,
        Parked::Parked
    );
    let reap = || limit_waits::maintain(&f.pool, Some(ApplicationId(f.app)), 10);
    assert_eq!(reap().await?, 0);
    query("UPDATE run r SET limit_wait_at=now()-make_interval(hours=>a.attention_timeout_hours+1) FROM application a WHERE a.id=r.application_id AND (r.application_id,r.id)=($1,$2)")
        .bind(f.app).bind(fence.run_id.0).execute(&f.pool).await?;
    assert_eq!(reap().await?, 1);
    assert_eq!(reap().await?, 0);
    let path = format!("/v1/runs/{}", fence.run_id.0);
    let result = call(&f.router, f.request("GET", &path), None).await?.json;
    assert_eq!(result["failure"]["code"], "limit_wait_expired", "{result}");
    assert!(result.get("limit").is_none());
    let next = running_run(&f).await?;
    finish(&f, next).await
}

async fn asking_child() -> TestResult<(Fixture, RunFence, RunFence, Uuid)> {
    use patina_store::{
        catalog::{Publication, Publisher, publish},
        ledger::{
            Outcome,
            splits::{SplitTask, split},
        },
        mcp_tasks::{Destination, Parked, park_call},
    };

    let f = Fixture::with_profile("patina", "agent", Some(120_000)).await?;
    let agent = publish(
        &f.pool,
        ApplicationId(f.app),
        "reviewer",
        Publisher::Operator,
        Publication::Create(serde_json::from_value(json!({
            "name":"reviewer","displayName":"Review","body":{"kind":"agent","definition":{
                "formatVersion":1,"profile":{"id":f.profile,"revision":1},"role":"Reviewer"
            }}
        }))?),
    )
    .await?;
    query("UPDATE profile_revision p SET settings=settings||$3 FROM application_profile a
           WHERE (a.application_id,a.profile_id)=($1,$2) AND p.profile_id=a.profile_id AND p.revision=1")
        .bind(f.app).bind(&f.profile).bind(json!({"askUser":true,"split":true,"callTargets":[agent.digest],"callModels":["fixture"]})).execute(&f.pool).await?;
    let session=f.agent(json!({"tools":{"children":[{"name":"reviewer","purpose":"Review","id":agent.entry_id,"version":1}]}})).await?;
    let accepted = f
        .submit(session.id("id"), "questions", "", prompt("review"))
        .await?;
    assert_eq!(accepted.status, StatusCode::ACCEPTED, "{}", accepted.json);
    let owner = super::accounting::claim(&f).await?.fence;
    let selector =
        serde_json::from_value(json!({"type":"catalog","id":agent.entry_id,"version":1}))?;
    let Outcome::Applied(group) = split(
        &f.pool,
        owner,
        "work",
        &[SplitTask {
            agent: "reviewer",
            selector: &selector,
            input: "private task",
        }],
    )
    .await?
    else {
        return Err("missing split".into());
    };
    let child = super::accounting::claim(&f).await?.fence;
    let questions = patina_tools::ask_user::parse(
        &json!({"questions":[{"kind":"text","question":"private question"}]}),
    )
    .ok_or("invalid question")?;
    assert_eq!(
        park_call(
            &f.pool,
            child,
            Uuid::now_v7(),
            "checkpoint",
            Destination::Input(&patina_tools::InputWait::Questions(questions))
        )
        .await?,
        Parked::Parked
    );

    Ok((f, owner, child, group.id))
}

#[tokio::test]
async fn split_question_is_visible_on_running_and_waiting_owner_and_its_stream() -> TestResult {
    use patina_store::{
        ledger::splits::JoinMode,
        mcp_tasks::{Destination, Parked, park_call},
    };
    let (f, owner, child, group_id) = asking_child().await?;
    let path = format!("/v1/runs/{}", owner.run_id.0);
    let get = || call(&f.router, f.request("GET", &path), None);
    let running = get().await?;
    assert_eq!(running.json["status"], "running");
    let pending = &running.json["pendingInputs"][0];
    assert_eq!(pending["origin"], json!({"agent":"reviewer","taskIndex":0}));
    let input = pending["inputId"].as_str().ok_or("missing input")?;
    let mut body = open(&f, request(&f, owner.run_id, "?after=2"))
        .await?
        .into_body();
    let bytes = next_event(&mut body).await?;
    let event = std::str::from_utf8(&bytes)?;
    assert!(event.contains("input.requested") && event.contains(input));
    assert!(!event.contains("private") && !event.contains(&child.run_id.0.to_string()));
    assert_eq!(
        park_call(
            &f.pool,
            owner,
            Uuid::now_v7(),
            "join",
            Destination::Children {
                group_id,
                mode: JoinMode::All
            }
        )
        .await?,
        Parked::Parked
    );
    let waiting = get().await?;
    assert_eq!(waiting.json["waitReason"], "children");
    assert_eq!(waiting.json["pendingInputs"][0], *pending);
    let operator = patina_api::router_with_admin(f.pool.clone(), TIMEOUT, Some("panel"));
    let admin = call(
        &operator,
        Request::get(format!("/admin{path}")).header("authorization", "Bearer panel"),
        None,
    )
    .await?;
    assert_eq!(admin.json["pendingInputs"][0], *pending);
    let url = format!("{path}/inputs/{input}");
    let detail = call(&f.router, f.request("GET", &url), None).await?;
    assert_eq!(detail.json["origin"], pending["origin"]);
    assert_eq!(
        detail.json["request"]["question"]["question"],
        "private question"
    );
    let reply = call(
        &f.router,
        f.request("POST", &url),
        Some(json!({"action":"answer","value":"private reply"})),
    )
    .await?;
    assert_eq!(reply.json["runId"], json!(owner.run_id));
    Ok(())
}

#[tokio::test]
async fn panel_can_answer_owner_question_but_operator_mcp_and_child_urls_cannot() -> TestResult {
    let (f, owner, child, _) = asking_child().await?;
    let router = patina_api::router_with_live_board(
        f.pool.clone(),
        TIMEOUT,
        Some(patina_api::AdminKeys {
            panel: "panel",
            mcp: Some("operator"),
        }),
        None,
        None,
        patina_store::notifications::RunWakeups::default(),
        patina_api::LiveBoardHub::default(),
    );
    let path = format!("/admin/v1/runs/{}", owner.run_id.0);
    let get = |path: &str, key: &str| {
        call(
            &router,
            Request::get(path).header("authorization", format!("Bearer {key}")),
            None,
        )
    };
    let snapshot = get(&path, "panel").await?;
    let input = snapshot.json["pendingInputs"][0]["inputId"]
        .as_str()
        .ok_or("no question")?;
    let url = format!("{path}/inputs/{input}");
    let detail = get(&url, "panel").await?;
    assert_eq!(detail.status, StatusCode::OK);
    assert_eq!(detail.headers["cache-control"], "no-store");
    assert_eq!(detail.json["origin"]["agent"], "reviewer");
    assert_eq!(detail.json["runId"], json!(owner.run_id));
    assert_eq!(
        detail.json["request"]["question"]["question"],
        "private question"
    );
    let submit = |path: &str, key: &str, value: &str| {
        call(
            &router,
            Request::post(path).header("authorization", format!("Bearer {key}")),
            Some(json!({"action":"answer","value":value})),
        )
    };
    assert_eq!(get(&url, "operator").await?.status, StatusCode::FORBIDDEN);
    submit(&url, "operator", "reply").await?.assert_error(
        StatusCode::FORBIDDEN,
        "forbidden",
        "The operator MCP key cannot answer questions.",
    );
    let other = Fixture::new().await?;
    for run in [
        child.run_id,
        queued_run(&f).await?,
        queued_run(&other).await?,
    ] {
        let hidden = format!("/admin/v1/runs/{}/inputs/{input}", run.0);
        assert_eq!(get(&hidden, "panel").await?.status, StatusCode::NOT_FOUND);
        assert_eq!(
            submit(&hidden, "panel", "reply").await?.status,
            StatusCode::NOT_FOUND
        );
    }
    submit(&url, "panel", " ").await?.assert_error(
        StatusCode::BAD_REQUEST,
        "invalid_request",
        "The request is not valid: value.",
    );
    let reply = submit(&url, "panel", "private answer").await?;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.headers["cache-control"], "no-store");
    assert_eq!(reply.json["runId"], json!(owner.run_id));
    assert_eq!(reply.json["inputId"], input);
    assert_eq!(get(&url, "panel").await?.json["receipt"], reply.json);
    assert_eq!(
        submit(&url, "panel", "private answer").await?.json,
        reply.json
    );
    assert_eq!(
        submit(&url, "panel", "changed").await?.status,
        StatusCode::CONFLICT
    );
    Ok(())
}
