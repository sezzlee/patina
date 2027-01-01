use std::{path::PathBuf, sync::Arc};

use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use patina_execution::{
    ClientMessage, DIAGNOSTIC_STDERR, DIAGNOSTIC_STDOUT, FrameCodec, LeaseIdentity, LeaseToken,
    Operation, OperationOutcome, OutputChunk, ServerMessage,
    launcher::{ATTACHMENT_PROTOCOL, CreateLease, CreatedLease, RenewLease},
    receive, send,
};
use patina_worker::launcher::{LauncherClient, capacity::LauncherCapacity};
use tokio::{net::UnixListener, sync::Mutex, time::Instant};
use tokio_util::codec::{FramedRead, FramedWrite};

use super::*;
use crate::worker::{Timing, Worker};

const FORMER_LIFETIME_MS: u64 = 6_000;
const RUN_MS: i32 = 45_000;

struct Socket(PathBuf);

impl Drop for Socket {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[derive(Default)]
struct Lease {
    identity: Option<LeaseIdentity>,
    created: Option<Instant>,
    lifetime_ms: u64,
    expiring: Option<Instant>,
    bound: bool,
    deleted: bool,
}

impl Lease {
    fn past_former_lifetime(&self, renew: &RenewLease, now: Instant) -> bool {
        renew.remaining_run_ms.is_none()
            && self.bound
            && now - self.created.unwrap() > Duration::from_millis(FORMER_LIFETIME_MS)
    }
}

struct Launcher {
    max_lifetime_ms: u64,
    incarnation: Uuid,
    state: Mutex<Lease>,
    past_former_lifetime: CancellationToken,
    runner_stop: CancellationToken,
    preparation: Option<(CancellationToken, CancellationToken)>,
}

impl Launcher {
    async fn wait_for_preparation(&self, method: &Method, path: &str) {
        if method == Method::POST
            && path == "/v1/leases"
            && let Some((started, release)) = &self.preparation
        {
            started.cancel();
            release.cancelled().await;
        }
    }

    fn health(
        &self,
        request: &Request<Incoming>,
        state: &Lease,
    ) -> (StatusCode, serde_json::Value) {
        assert_eq!(request.headers()["x-patina-cpu-millis"], "1000");
        assert_eq!(request.headers()["x-patina-memory-mib"], "1024");
        assert_eq!(
            request.headers()["x-patina-template-digest"],
            "sha256:".to_owned() + &"a".repeat(64)
        );
        let used = usize::from(state.identity.is_some() && !state.deleted);
        (
            StatusCode::OK,
            json!({
                "launcher_incarnation": self.incarnation,
                "free_slots": 1 - used,
                "capacity": patina_contracts::admin::BoxHostSample {
                    host: self.incarnation.to_string(),
                    incarnation: self.incarnation,
                    reserved_slots: used,
                    max_slots: 1,
                    ..Default::default()
                },
                "free_cpu_millis": 1000, "free_memory_mib": 1024,
                "max_lifetime_ms": self.max_lifetime_ms, "renewable": true, "deadline_limited": true,
            }),
        )
    }

    async fn handle(&self, mut request: Request<Incoming>) -> Response<Full<Bytes>> {
        let path = request.uri().path().to_owned();
        self.wait_for_preparation(request.method(), &path).await;
        let mut state = self.state.lock().await;
        let (status, value) = match (request.method(), path.as_str()) {
            (&Method::GET, "/v1/health") => self.health(&request, &state),
            (&Method::POST, "/v1/leases") => {
                let id = request.headers()["x-patina-lease-id"]
                    .to_str()
                    .unwrap()
                    .parse()
                    .unwrap();
                let bytes = request.into_body().collect().await.unwrap().to_bytes();
                let create: CreateLease = serde_json::from_slice(&bytes).unwrap();
                assert!(create.remaining_deadline_ms > FORMER_LIFETIME_MS);
                let identity = LeaseIdentity {
                    launcher_incarnation: self.incarnation,
                    lease_id: id,
                    application_id: create.application_id,
                    run_id: create.run_id,
                    fence: create.fence,
                };
                let now = Instant::now();
                state.identity = Some(identity);
                state.created = Some(now);
                state.lifetime_ms = create.lifetime_ms;
                state.expiring = Some(now + Duration::from_millis(create.heartbeat_ms.unwrap()));
                (
                    StatusCode::CREATED,
                    serde_json::to_value(CreatedLease {
                        identity,
                        attachment: Uuid::new_v4(),
                        execution_token: LeaseToken::new([9; 32]),
                    })
                    .unwrap(),
                )
            }
            (&Method::GET, _) if path.contains("/attachments/") => {
                let identity = state.identity.unwrap();
                let upgrade = hyper::upgrade::on(&mut request);
                let stop = self.runner_stop.clone();
                tokio::spawn(async move {
                    let stream = TokioIo::new(upgrade.await.unwrap());
                    tokio::select! {
                        () = stop.cancelled() => {},
                        () = serve_runner(stream, identity) => {}
                    }
                });
                return Response::builder()
                    .status(StatusCode::SWITCHING_PROTOCOLS)
                    .header("connection", "upgrade")
                    .header("upgrade", ATTACHMENT_PROTOCOL)
                    .body(Full::default())
                    .unwrap();
            }
            (&Method::POST, _) if path.ends_with("/renew") => {
                let bytes = request.into_body().collect().await.unwrap().to_bytes();
                let renew: RenewLease = serde_json::from_slice(&bytes).unwrap();
                let identity = state.identity.unwrap();
                assert_eq!(renew.fence, identity.fence);
                assert_eq!(renew.run_id, identity.run_id);
                let now = Instant::now();
                if state.expiring.unwrap() <= now {
                    self.runner_stop.cancel();
                    (StatusCode::GONE, Value::Null)
                } else {
                    if let Some(remaining) = renew.remaining_run_ms {
                        assert!(remaining > FORMER_LIFETIME_MS);
                        state.bound = true;
                    }
                    state.expiring = Some(now + Duration::from_millis(renew.extend_ms));
                    if state.past_former_lifetime(&renew, now) {
                        self.past_former_lifetime.cancel();
                    }
                    (StatusCode::OK, json!({"expires_in_ms": renew.extend_ms}))
                }
            }
            (&Method::DELETE, _) => {
                state.deleted = true;
                self.runner_stop.cancel();
                return Response::builder()
                    .status(StatusCode::NO_CONTENT)
                    .body(Full::default())
                    .unwrap();
            }
            _ => panic!("unexpected launcher endpoint {path}"),
        };
        Response::builder()
            .status(status)
            .body(Full::new(Bytes::from(value.to_string())))
            .unwrap()
    }
}

async fn serve_runner(stream: TokioIo<hyper::upgrade::Upgraded>, lease: LeaseIdentity) {
    let (read, write) = tokio::io::split(stream);
    let mut reader = FramedRead::new(read, FrameCodec::default());
    let mut writer = FramedWrite::new(write, FrameCodec::default());
    let deadline = Instant::now() + Duration::from_secs(60);
    assert!(matches!(
        receive(&mut reader, lease, deadline).await,
        Ok(ClientMessage::Hello { .. })
    ));
    send(&mut writer, lease, ServerMessage::Ready, deadline)
        .await
        .unwrap();
    let mut heartbeat = tokio::time::interval(Duration::from_secs(1));
    loop {
        let frame = tokio::select! {
            result = receive(&mut reader, lease, deadline) => {
                let Ok(frame) = result else { return };
                frame
            }
            _ = heartbeat.tick() => {
                if send(&mut writer, lease, ServerMessage::Heartbeat, deadline).await.is_err() {
                    return;
                }
                continue;
            }
        };
        if let ClientMessage::Execute {
            operation_id,
            operation,
            ..
        } = frame
        {
            assert!(matches!(operation, Operation::Diagnostic));
            for frame in [
                ServerMessage::Accepted { operation_id },
                ServerMessage::Stdout {
                    operation_id,
                    sequence: 0,
                    data: OutputChunk::new(DIAGNOSTIC_STDOUT.as_bytes().to_vec()).unwrap(),
                },
                ServerMessage::Stderr {
                    operation_id,
                    sequence: 1,
                    data: OutputChunk::new(DIAGNOSTIC_STDERR.as_bytes().to_vec()).unwrap(),
                },
                ServerMessage::Result {
                    operation_id,
                    sequence: 2,
                    outcome: OperationOutcome::Exited { code: 0 },
                    truncated: false,
                },
            ] {
                send(&mut writer, lease, frame, deadline).await.unwrap();
            }
        }
    }
}

async fn notified_slots(
    listener: &mut sqlx::postgres::PgListener,
    fixture: &Fixture,
    incarnation: Uuid,
    slots: i32,
) -> TestResult {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let event = listener.recv().await?;
            let capacity: Option<(i32, bool)> = query_as(
                "SELECT (box_host_sample->>'reservedSlots')::int, box_capacity_available
                 FROM worker_registration WHERE instance_id=$1
                   AND box_host_sample->>'incarnation'=$2",
            )
            .bind(Uuid::parse_str(event.payload())?)
            .bind(incarnation.to_string())
            .fetch_optional(&fixture.pool)
            .await?;
            if let Some((reserved, available)) = capacity {
                assert_eq!((reserved, available), (slots, slots == 0));
                return Ok(());
            }
        }
    })
    .await?
}

#[tokio::test]
async fn long_profiles_keep_the_box_and_notify_capacity_on_create_and_release() -> TestResult {
    let fixture = Fixture::new(None).await?;
    query("UPDATE profile_revision SET deadline_ms = $2, settings = $3 WHERE profile_id = $1")
        .bind(&fixture.profile.0)
        .bind(RUN_MS)
        .bind(json!({"model":"claude-sonnet-4-6","sandboxMode":"always"}))
        .execute(&fixture.pool)
        .await?;
    query("UPDATE application SET max_native_tools = 'full', max_web_search = 'off' WHERE id = $1")
        .bind(fixture.app.0)
        .execute(&fixture.pool)
        .await?;
    let sealer = ProviderKeySealer::parse(
        "fixture-v1:MCowBQYDK2VuAyEAempW4xutwKVlm6C18Sq1X2CKEXHOzVaf8U2wUZEenXA=",
    )?;
    query("UPDATE provider_key SET provider = 'anthropic', sealed_secret = $2 WHERE name = $1")
        .bind(&fixture.profile.0)
        .bind(sealer.seal(&fixture.profile.0, KEY)?)
        .execute(&fixture.pool)
        .await?;
    let mut notifications =
        sqlx::postgres::PgListener::connect(patina_store::test_database::url().await?).await?;
    notifications
        .listen(patina_store::notifications::BOX_CAPACITY)
        .await?;

    let socket = Socket(PathBuf::from(format!("/tmp/air-box-{}", Uuid::now_v7())));
    let listener = UnixListener::bind(&socket.0)?;
    let launcher = Arc::new(Launcher {
        max_lifetime_ms: 60_000,
        incarnation: Uuid::now_v7(),
        state: Mutex::default(),
        past_former_lifetime: CancellationToken::new(),
        runner_stop: CancellationToken::new(),
        preparation: None,
    });
    let server = launch_server(listener, Arc::clone(&launcher));
    let renewed = launcher.past_former_lifetime.clone();
    let provider = Server::start_async(move |_, _| {
        let renewed = renewed.clone();
        async move {
            renewed.cancelled().await;
            claude_stream()
        }
    })
    .await;
    let key = launcher_key()?;
    let capacity = LauncherCapacity::new(
        LauncherClient::new(socket.0.clone(), "test-launcher")?,
        "sha256:".to_owned() + &"a".repeat(64),
        1000,
        1024,
    );
    let timing = Timing {
        lease_ms: 15_000,
        heartbeat_ms: 120_000,
        poll: Duration::from_millis(300),
        ..Fixture::timing(Duration::from_millis(150))
    };
    let worker = Worker::new(fixture.pool.clone(), timing, Some(key))
        .with_api_key_test_host(provider.base.clone())
        .with_launcher(Some(capacity));
    let stop = CancellationToken::new();
    let task = tokio::spawn(worker.for_application(fixture.app).run(stop.clone()));
    notified_slots(&mut notifications, &fixture, launcher.incarnation, 0).await?;
    let run = fixture.enqueue(RUN_MS).await?;
    notified_slots(&mut notifications, &fixture, launcher.incarnation, 1).await?;
    notified_slots(&mut notifications, &fixture, launcher.incarnation, 0).await?;
    stop.cancel();
    task.await??;
    server.abort();
    let lease = launcher.state.lock().await;
    let row = fixture.snapshot(run).await?;
    if row.status != "succeeded" {
        let events = fixture.events(run).await?;
        let failure = events.iter().find(|(_, kind, _)| kind == "run.failed");
        panic!(
            "boxed run {}: {failure:?}; bound={}, renewed={}, deleted={}",
            row.status,
            lease.bound,
            launcher.past_former_lifetime.is_cancelled(),
            lease.deleted,
        );
    }
    assert_eq!(row.result, Some(json!({"kind": "text", "text": "Hello"})));
    assert!(launcher.past_former_lifetime.is_cancelled());
    assert!(lease.deleted);
    Ok(())
}

fn launch_server(listener: UnixListener, launcher: Arc<Launcher>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let launcher = Arc::clone(&launcher);
            tokio::spawn(async move {
                let _ = http1::Builder::new()
                    .serve_connection(
                        TokioIo::new(stream),
                        service_fn(move |request| {
                            let launcher = Arc::clone(&launcher);
                            async move {
                                Ok::<_, std::convert::Infallible>(launcher.handle(request).await)
                            }
                        }),
                    )
                    .with_upgrades()
                    .await;
            });
        }
    })
}

#[tokio::test]
async fn on_demand_preparation_frees_the_only_slot_and_cancel_releases_late_box() -> TestResult {
    let fixture = Fixture::new(None).await?;
    query("UPDATE profile_revision SET deadline_ms = $2, settings = $3 WHERE profile_id = $1")
        .bind(&fixture.profile.0)
        .bind(RUN_MS)
        .bind(json!({"model":"claude-sonnet-4-6"}))
        .execute(&fixture.pool)
        .await?;
    query("UPDATE application SET max_native_tools = 'full', max_web_search = 'off' WHERE id = $1")
        .bind(fixture.app.0)
        .execute(&fixture.pool)
        .await?;
    let socket = Socket(PathBuf::from(format!("/tmp/air-box-{}", Uuid::now_v7())));
    let listener = UnixListener::bind(&socket.0)?;
    let started = CancellationToken::new();
    let release = CancellationToken::new();
    let launcher = Arc::new(Launcher {
        max_lifetime_ms: 60_000,
        incarnation: Uuid::now_v7(),
        state: Mutex::default(),
        past_former_lifetime: CancellationToken::new(),
        runner_stop: CancellationToken::new(),
        preparation: Some((started.clone(), release.clone())),
    });
    let server = launch_server(listener, Arc::clone(&launcher));
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let provider = Server::start(move |_, _| {
        if seen.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 0 {
            parity::tool_stream("read", &json!({"path":"note.txt"}))
        } else {
            claude_stream()
        }
    })
    .await;
    let worker = parity::api_key_worker(&fixture, &provider)
        .await?
        .with_launcher(Some(LauncherCapacity::new(
            LauncherClient::new(socket.0.clone(), "test-launcher")?,
            "sha256:".to_owned() + &"a".repeat(64),
            1000,
            1024,
        )));
    let first = fixture.enqueue(RUN_MS).await?;
    let stop = CancellationToken::new();
    let task = tokio::spawn(worker.for_application(fixture.app).run(stop.clone()));
    let outcome = tokio::time::timeout(Duration::from_secs(15), async {
        started.cancelled().await;
        let second = fixture.enqueue(RUN_MS).await?;
        loop {
            let snapshot = fixture.snapshot(second).await?;
            if snapshot.status != "queued" && snapshot.status != "running" {
                assert_eq!(snapshot.status, "succeeded");
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(fixture.snapshot(first).await?.status, "waiting_mcp_task");
        request_run_cancel(&fixture.pool, fixture.scope(), first)
            .await?
            .ok_or("no waiter")?;
        release.cancel();
        launcher.runner_stop.cancelled().await;
        Ok::<_, Box<dyn std::error::Error>>(())
    })
    .await;
    stop.cancel();
    release.cancel();
    task.await??;
    server.abort();
    outcome??;
    let lease = launcher.state.lock().await;
    assert!(lease.deleted && !lease.bound);
    assert_eq!(lease.identity.unwrap().run_id, first.0);
    assert_eq!(fixture.snapshot(first).await?.status, "cancelled");
    assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 2);
    Ok(())
}

fn launcher_key() -> TestResult<ProviderKey> {
    let key = ProviderKey::parse(
        "fixture-v1:MC4CAQAwBQYDK2VuBCIEIKioFblBclTKlT6pE9TDh3W491/LSm5CHWkW6uonueFT",
    )?;
    Ok(key)
}

async fn always_box_lease(budget_ms: i64, maximum_ms: u64) -> TestResult<(u64, String)> {
    let fixture = Fixture::new(None).await?;
    fixture
        .neutral(json!({"model":"claude-sonnet-4-6","sandboxMode":"always"}))
        .await?;
    query(
        "UPDATE application SET max_native_tools='full', max_web_search='off',
           root_execution_limit_us=$2 WHERE id=$1",
    )
    .bind(fixture.app.0)
    .bind(budget_ms * 1000)
    .execute(&fixture.pool)
    .await?;
    query("UPDATE provider_key SET provider='anthropic' WHERE name=$1")
        .bind(&fixture.profile.0)
        .execute(&fixture.pool)
        .await?;
    let provider = Server::start(|_, _| claude_stream()).await;
    let socket = Socket(PathBuf::from(format!("/tmp/air-box-{}", Uuid::now_v7())));
    let launcher = Arc::new(Launcher {
        max_lifetime_ms: maximum_ms,
        incarnation: Uuid::now_v7(),
        state: Mutex::default(),
        past_former_lifetime: CancellationToken::new(),
        runner_stop: CancellationToken::new(),
        preparation: None,
    });
    let server = launch_server(UnixListener::bind(&socket.0)?, Arc::clone(&launcher));
    // Put the handover threshold at claim time without waiting out the lease.
    let worker = fixture
        .worker_with_grace(
            Some(launcher_key()?),
            Duration::from_millis(maximum_ms - 5000),
        )
        .with_api_key_test_host(provider.base.clone())
        .with_launcher(Some(LauncherCapacity::new(
            LauncherClient::new(socket.0.clone(), "test-launcher")?,
            "sha256:".to_owned() + &"a".repeat(64),
            1000,
            1024,
        )));
    let run = fixture.enqueue(None).await?;
    let stop = launcher.runner_stop.clone();
    let task = tokio::spawn(worker.for_application(fixture.app).run(stop.clone()));
    let released = timeout(Duration::from_secs(10), stop.cancelled()).await;
    stop.cancel();
    task.await??;
    server.abort();
    if released.is_err() {
        let row = fixture.snapshot(run).await?;
        panic!("box not released: {} {:?}", row.status, row.failure_code);
    }
    let lifetime = {
        let lease = launcher.state.lock().await;
        assert!(lease.bound && lease.deleted);
        lease.lifetime_ms
    };
    recover_expired_runs(&fixture.pool, Some(fixture.app)).await?;
    Ok((lifetime, fixture.snapshot(run).await?.status))
}

#[tokio::test]
async fn always_box_covers_the_first_ledger_budget_without_handover() -> TestResult {
    let (lifetime, status) = always_box_lease(900_000, 1_205_000).await?;
    assert_eq!(lifetime, 1_055_000);
    assert_eq!(status, "succeeded");
    Ok(())
}

#[tokio::test]
async fn always_box_hands_over_at_the_bound_launcher_maximum() -> TestResult {
    let (lifetime, status) = always_box_lease(900_000, 705_000).await?;
    assert_eq!(lifetime, 855_000);
    assert_eq!(status, "queued");
    Ok(())
}
