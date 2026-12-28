// file-length-exemption: Launcher control and lease tests share a socket harness and a backend that can pause creation or removal.
use std::{
    fs::{self, DirBuilder, OpenOptions},
    io::Write,
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, atomic::Ordering},
    time::Duration,
};

use patina_execution::{
    Client, ClientMessage, FrameCodec, LeaseIdentity, LeaseToken, Operation, ServerMessage,
    launcher::{ATTACHMENT_PROTOCOL, LEASES_PATH, RenewLease, RenewedLease},
    receive, send,
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    sync::Semaphore,
    task::{JoinHandle, yield_now},
    time::{Instant, advance, timeout},
};
use tokio_util::{
    codec::{FramedRead, FramedWrite},
    sync::CancellationToken,
};
use uuid::Uuid;

use crate::{
    backend::{Backend, FakeBackend, FakeFaults, RemoveFault},
    config::{ControlToken, Deployment, Limits, TemplateDigest},
    control,
    lease::{
        CreateError, CreateLease, CreatedLease, Leases, RECONCILE_INTERVAL, RETRY_INTERVAL,
        ReconcileError,
    },
    socket_lock::{LockedSocket, SocketError},
};

const TOKEN: &str = "test-launcher-authorization-secret";
const DIGEST: &str = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

mod session_box;
mod warm;

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new() -> Self {
        let path = Path::new("/tmp").join(format!("air-{}", Uuid::new_v4().simple()));
        DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }

    fn socket(&self) -> PathBuf {
        self.0.join("control.sock")
    }

    fn token(&self) -> ControlToken {
        let path = self.0.join("token");
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o640)
            .open(&path)
            .unwrap();
        writeln!(file, "{TOKEN}").unwrap();
        ControlToken::read(&path).unwrap()
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn deployment() -> Deployment {
    Deployment::parse("main").unwrap()
}

fn limits() -> Limits {
    Limits {
        templates: [TemplateDigest::parse(DIGEST).unwrap()].into(),
        named_network: false,
        slots: 2,
        warm_slots: 0,
        stopped_session_boxes: 2,
        cpu_millis: 2000,
        memory_mib: 2048,
        lifetime_ms: 10_000,
    }
}

fn request() -> CreateLease {
    CreateLease {
        application_id: Uuid::now_v7(),
        run_id: Uuid::now_v7(),
        fence: 1,
        template_digest: DIGEST.to_owned(),
        network_hosts: Vec::new(),
        cpu_millis: 1000,
        memory_mib: 1024,
        lifetime_ms: 10_000,
        remaining_deadline_ms: 20_000,
        heartbeat_ms: None,
    }
}

async fn start(backend: Arc<FakeBackend>, limits: Limits) -> Arc<Leases> {
    Leases::start(backend, deployment(), limits).await.unwrap()
}

async fn create(leases: &Arc<Leases>, request: CreateLease) -> Arc<CreatedLease> {
    let mut pending = leases.create(request, Instant::now()).await.unwrap();
    let created = pending.ready().await.unwrap();
    pending.delivered();
    created
}

#[tokio::test]
async fn launcher_network_is_disabled_by_default() {
    let leases = start(Arc::new(FakeBackend::default()), limits()).await;
    assert!(matches!(
        leases
            .create(
                CreateLease {
                    network_hosts: vec!["example.com".to_owned()],
                    ..request()
                },
                Instant::now(),
            )
            .await,
        Err(CreateError::Invalid)
    ));
    assert_eq!(leases.health().await.reserved_slots, 0);
    leases.shutdown().await.unwrap();
}

#[tokio::test]
async fn workspace_route_is_bound_to_the_attached_lease() {
    let leases = start(Arc::new(FakeBackend::default()), limits()).await;
    let created = create(&leases, request()).await;
    let control = TestControl::start(Arc::clone(&leases)).await;
    let id = created.identity.lease_id;
    let path = format!("{LEASES_PATH}/{id}/workspace");
    assert_eq!(control.call("GET", &path, true, "").await.0, 409);
    let (status, attachment) = control.upgrade(id, created.attachment).await;
    assert_eq!(status, 101);
    let mut oversized = UnixStream::connect(&control.path).await.unwrap();
    oversized
        .write_all(
            format!(
                "PUT {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {TOKEN}\r\n\
                 Content-Type: application/x-tar\r\nContent-Length: {}\r\n\r\n",
                patina_execution::workspace::MAX_WORKSPACE_BYTES + 1,
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut response = String::new();
    oversized.read_to_string(&mut response).await.unwrap();
    assert!(response.starts_with("HTTP/1.1 413 "));
    let exchange = |method, body| {
        let path = &path;
        let socket = &control.path;
        async move {
            let mut stream = UnixStream::connect(socket).await.unwrap();
            let message = format!(
                "{method} {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {TOKEN}\r\n\
                 Content-Type: application/x-tar\r\nContent-Length: {}\r\n\r\n{body}",
                str::len(body),
            );
            stream.write_all(message.as_bytes()).await.unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).await.unwrap();
            response
        }
    };
    assert!(
        exchange("PUT", "archive")
            .await
            .starts_with("HTTP/1.1 204 ")
    );
    assert!(exchange("PUT", "second").await.starts_with("HTTP/1.1 409 "));
    for _ in 0..2 {
        let response = exchange("GET", "").await;
        assert!(response.starts_with("HTTP/1.1 200 "));
        assert!(response.ends_with("\r\n\r\narchive"));
    }
    assert!(exchange("PUT", "third").await.starts_with("HTTP/1.1 409 "));
    drop(attachment);
    control.stop().await;
    leases.shutdown().await.unwrap();
}

async fn wait_for_slots(leases: &Leases, slots: usize, quarantined: usize) {
    for _ in 0..1000 {
        let health = leases.health().await;
        if (health.reserved_slots, health.quarantined_slots) == (slots, quarantined) {
            return;
        }
        yield_now().await;
    }
    let health = leases.health().await;
    assert_eq!(
        (health.reserved_slots, health.quarantined_slots),
        (slots, quarantined)
    );
}

fn name(id: Uuid) -> String {
    format!("{}{id}", deployment().box_prefix())
}

fn gated_backend() -> (Arc<FakeBackend>, Arc<Semaphore>) {
    let gate = Arc::new(Semaphore::new(0));
    let backend = Arc::new(FakeBackend::with_faults(FakeFaults {
        create_gate: Some(Arc::clone(&gate)),
        ..FakeFaults::default()
    }));
    (backend, gate)
}

#[tokio::test]
async fn socket_lock_refuses_second_instance_and_live_socket() {
    let directory = TestDirectory::new();
    let path = directory.socket();
    let first = LockedSocket::bind(&path).await.unwrap();
    assert_eq!(fs::metadata(&path).unwrap().mode() & 0o777, 0o660);
    assert!(matches!(
        LockedSocket::bind(&path).await,
        Err(SocketError::Locked)
    ));
    drop(first);

    let live = std::os::unix::net::UnixListener::bind(&path).unwrap();
    assert!(matches!(
        LockedSocket::bind(&path).await,
        Err(SocketError::Live)
    ));
    assert!(live.accept().is_ok());
}

#[tokio::test]
async fn stale_socket_replaced_only_under_lock_and_regular_file_preserved() {
    let directory = TestDirectory::new();
    let path = directory.socket();
    let other_socket = directory.0.join("other.sock");
    let owner = LockedSocket::bind(&other_socket).await.unwrap();
    drop(std::os::unix::net::UnixListener::bind(&path).unwrap());
    let stale = fs::metadata(&path).unwrap().ino();
    assert!(matches!(
        LockedSocket::bind(&path).await,
        Err(SocketError::Locked)
    ));
    assert_eq!(fs::metadata(&path).unwrap().ino(), stale);

    drop(owner);
    let replacement = LockedSocket::bind(&path).await.unwrap();
    assert!(UnixStream::connect(&path).await.is_ok());
    drop(replacement);
    assert!(!path.exists());
    fs::write(&path, b"keep").unwrap();
    assert!(matches!(
        LockedSocket::bind(&path).await,
        Err(SocketError::NotSocket)
    ));
    assert_eq!(fs::read(path).unwrap(), b"keep");
}

struct TestControl {
    path: PathBuf,
    stop: CancellationToken,
    task: JoinHandle<()>,
    _directory: TestDirectory,
}

impl TestControl {
    async fn start(leases: Arc<Leases>) -> Self {
        let directory = TestDirectory::new();
        let path = directory.socket();
        let socket = LockedSocket::bind(&path).await.unwrap();
        let token = Arc::new(directory.token());
        let stop = CancellationToken::new();
        let signal = stop.clone();
        let task = tokio::spawn(async move {
            control::serve(&socket.listener, leases, token, signal.cancelled())
                .await
                .unwrap();
        });
        Self {
            path,
            stop,
            task,
            _directory: directory,
        }
    }

    async fn upgrade(&self, id: Uuid, reference: Uuid) -> (u16, UnixStream) {
        let mut stream = UnixStream::connect(&self.path).await.unwrap();
        let request = format!(
            "GET {LEASES_PATH}/{id}/attachments/{reference} HTTP/1.1\r\nHost: localhost\r\n\
             Authorization: Bearer {TOKEN}\r\nConnection: upgrade\r\n\
             Upgrade: {ATTACHMENT_PROTOCOL}\r\n\r\n"
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut headers = Vec::new();
        while !headers.ends_with(b"\r\n\r\n") {
            assert!(headers.len() < 4096);
            headers.push(stream.read_u8().await.unwrap());
        }
        let status = std::str::from_utf8(&headers)
            .unwrap()
            .split_ascii_whitespace()
            .nth(1)
            .unwrap()
            .parse()
            .unwrap();
        (status, stream)
    }

    async fn send(&self, method: &str, path: &str, auth: &str, body: &str) -> UnixStream {
        let mut stream = UnixStream::connect(&self.path).await.unwrap();
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: launcher\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        stream
    }

    async fn call(&self, method: &str, path: &str, authorized: bool, body: &str) -> (u16, String) {
        let auth = if authorized {
            format!("Authorization: Bearer {TOKEN}\r\n")
        } else {
            String::new()
        };
        let mut stream = self.send(method, path, &auth, body).await;
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        let (headers, body) = response.split_once("\r\n\r\n").unwrap();
        let status = headers.split_whitespace().nth(1).unwrap().parse().unwrap();
        (status, body.to_owned())
    }

    async fn stop(self) {
        self.stop.cancel();
        self.task.await.unwrap();
    }

    async fn renew(&self, lease: LeaseIdentity, extend_ms: u64, auth: bool) -> (u16, String) {
        let body = serde_json::to_string(&RenewLease {
            application_id: lease.application_id,
            run_id: lease.run_id,
            fence: lease.fence,
            launcher_incarnation: lease.launcher_incarnation,
            extend_ms,
            remaining_run_ms: None,
        })
        .unwrap();
        self.call(
            "POST",
            &format!("{LEASES_PATH}/{}/renew", lease.lease_id),
            auth,
            &body,
        )
        .await
    }
}

#[tokio::test]
async fn attachment_runs_diagnostic_once_and_worker_disconnect_releases_capacity() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(Arc::clone(&backend), limits()).await;
    let control = TestControl::start(Arc::clone(&leases)).await;
    let created = create(&leases, request()).await;
    let id = created.identity.lease_id;
    assert_eq!(control.upgrade(id, Uuid::now_v7()).await.0, 404);
    let (status, socket) = control.upgrade(id, created.attachment).await;
    assert_eq!(status, 101);
    assert_eq!(control.upgrade(id, created.attachment).await.0, 409);
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut client = Client::attach(
        socket,
        created.identity,
        created.execution_token.clone(),
        deadline,
        patina_execution::Limits::default(),
        1024,
    )
    .await
    .unwrap();
    let outcome = client
        .execute(Operation::Diagnostic, deadline, &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(outcome.stdout, b"runner stdout\n");
    assert_eq!(outcome.stderr, b"runner stderr\n");
    drop(client);
    wait_for_slots(&leases, 0, 0).await;
    assert!(backend.list().await.unwrap().is_empty());
    assert_eq!(control.upgrade(id, created.attachment).await.0, 404);
    control.stop().await;
    leases.shutdown().await.unwrap();
}

struct Trace(Arc<Mutex<Vec<u8>>>);

impl Write for Trace {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        Write::write(&mut *self.0.lock().unwrap(), bytes)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn attachment_checks_token_and_identity_before_ready_and_keeps_credentials_out_of_logs() {
    let trace = Arc::new(Mutex::new(Vec::<u8>::new()));
    let output = Arc::clone(&trace);
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(tracing::Level::TRACE)
        .with_writer(move || Trace(Arc::clone(&output)))
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let backend = Arc::new(FakeBackend::default());
                let leases = start(Arc::clone(&backend), limits()).await;
                let control = TestControl::start(Arc::clone(&leases)).await;
                for wrong_identity in [false, true] {
                    let created = create(&leases, request()).await;
                    let (status, socket) = control
                        .upgrade(created.identity.lease_id, created.attachment)
                        .await;
                    assert_eq!(status, 101);
                    let (read, write) = socket.into_split();
                    let mut reader = FramedRead::<_, FrameCodec<ServerMessage>>::new(
                        read,
                        FrameCodec::default(),
                    );
                    let mut writer = FramedWrite::new(write, FrameCodec::default());
                    let mut identity = created.identity;
                    let token = if wrong_identity {
                        identity.fence += 1;
                        created.execution_token.clone()
                    } else {
                        LeaseToken::new([42; 32])
                    };
                    let deadline = Instant::now() + Duration::from_secs(2);
                    send(
                        &mut writer,
                        identity,
                        ClientMessage::Hello { token },
                        deadline,
                    )
                    .await
                    .unwrap();
                    assert!(matches!(
                        receive(&mut reader, identity, deadline).await,
                        Err(patina_execution::WireError::Disconnected)
                    ));
                    wait_for_slots(&leases, 0, 0).await;
                    assert!(backend.list().await.unwrap().is_empty());
                    for token in [&created.execution_token, &LeaseToken::new([42; 32])] {
                        let encoded = serde_json::to_value(token).unwrap();
                        let output = trace.lock().unwrap();
                        let logs = std::str::from_utf8(&output).unwrap();
                        assert!(logs.contains("lease revoked"));
                        assert!(!logs.contains(encoded.as_str().unwrap()));
                        assert!(!logs.contains(TOKEN));
                    }
                }
                control.stop().await;
                leases.shutdown().await.unwrap();
            });
    });
}

#[tokio::test(start_paused = true)]
async fn attachment_closes_on_deadline_delete_runner_exit_and_handshake_timeout() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(Arc::clone(&backend), limits()).await;
    let control = TestControl::start(Arc::clone(&leases)).await;
    for cause in ["deadline", "delete", "runner_exit", "handshake_timeout"] {
        let mut spec = request();
        if cause == "deadline" {
            spec.lifetime_ms = 200;
        }
        let created = create(&leases, spec).await;
        let id = created.identity.lease_id;
        let (status, mut socket) = control.upgrade(id, created.attachment).await;
        assert_eq!(status, 101);
        if cause != "handshake_timeout" {
            let (read, write) = socket.split();
            let mut writer = FramedWrite::new(write, FrameCodec::default());
            let mut reader =
                FramedRead::<_, FrameCodec<ServerMessage>>::new(read, FrameCodec::default());
            let deadline = Instant::now() + Duration::from_millis(150);
            send(
                &mut writer,
                created.identity,
                ClientMessage::Hello {
                    token: created.execution_token.clone(),
                },
                deadline,
            )
            .await
            .unwrap();
            assert!(matches!(
                receive(&mut reader, created.identity, deadline)
                    .await
                    .unwrap(),
                ServerMessage::Ready
            ));
        }
        match cause {
            "deadline" => advance(Duration::from_millis(201)).await,
            "delete" => assert_eq!(
                control
                    .call("DELETE", &format!("{LEASES_PATH}/{id}"), true, "")
                    .await
                    .0,
                204
            ),
            "runner_exit" => backend.exit(&name(id)).await,
            _ => {
                advance(patina_execution::Limits::default().handshake + Duration::from_millis(1))
                    .await;
            }
        }
        timeout(Duration::from_secs(1), socket.read_to_end(&mut Vec::new()))
            .await
            .unwrap()
            .unwrap();
        assert!(socket.write_all(b"closed").await.is_err(), "{cause}");
        wait_for_slots(&leases, 0, 0).await;
        assert!(backend.list().await.unwrap().is_empty(), "{cause}");
    }
    control.stop().await;
    leases.shutdown().await.unwrap();
}

fn control_body() -> Value {
    let request = request();
    json!({
        "application_id": request.application_id,
        "run_id": request.run_id,
        "fence": request.fence,
        "template_digest": request.template_digest,
        "cpu_millis": request.cpu_millis,
        "memory_mib": request.memory_mib,
        "lifetime_ms": request.lifetime_ms,
        "remaining_deadline_ms": request.remaining_deadline_ms,
    })
}

#[tokio::test]
async fn renewed_lease_accepts_prepare_headroom_above_the_maximum_and_obeys_the_deadline() {
    let (backend, gate) = gated_backend();
    let leases = start(Arc::clone(&backend), limits()).await;
    let control = TestControl::start(Arc::clone(&leases)).await;
    let started = Instant::now();
    let mut body = control_body();
    body["heartbeat_ms"] = json!(600);
    // The worker includes preparation headroom, which may push the request
    // above this launcher's advertised maximum even when the run fits.
    body["lifetime_ms"] = json!(15_000);
    body["remaining_deadline_ms"] = json!(15_000);
    let body = body.to_string();
    let ((status, response), ()) =
        tokio::join!(control.call("POST", LEASES_PATH, true, &body), async {
            backend.faults.create_started.notified().await;
            tokio::time::sleep(Duration::from_millis(750)).await;
            gate.add_permits(1);
        });
    assert_eq!(status, 201);
    let delivered = Instant::now();
    let created: CreatedLease = serde_json::from_str(&response).unwrap();
    let (status, socket) = control
        .upgrade(created.identity.lease_id, created.attachment)
        .await;
    assert_eq!(status, 101);
    let deadline = started + Duration::from_secs(2);
    let mut client = Client::attach(
        socket,
        created.identity,
        created.execution_token,
        deadline,
        patina_execution::Limits::default(),
        1024,
    )
    .await
    .unwrap();

    assert_eq!(control.renew(created.identity, 1000, false).await.0, 401);
    assert_eq!(control.renew(created.identity, 0, true).await.0, 400);
    let request = serde_json::to_string(&RenewLease {
        application_id: created.identity.application_id,
        run_id: created.identity.run_id,
        fence: created.identity.fence,
        launcher_incarnation: created.identity.launcher_incarnation,
        extend_ms: u64::MAX,
        remaining_run_ms: Some(
            u64::try_from(
                deadline
                    .saturating_duration_since(Instant::now())
                    .as_millis(),
            )
            .unwrap(),
        ),
    })
    .unwrap();
    let (status, response) = control
        .call(
            "POST",
            &format!("{LEASES_PATH}/{}/renew", created.identity.lease_id),
            true,
            &request,
        )
        .await;
    assert_eq!(status, 200);
    let renewed: RenewedLease = serde_json::from_str(&response).unwrap();
    assert!((900..=1250).contains(&renewed.expires_in_ms));
    let (status, response) = control.renew(created.identity, 1, true).await;
    assert_eq!(status, 200);
    let shorter: RenewedLease = serde_json::from_str(&response).unwrap();
    assert!((900..=renewed.expires_in_ms).contains(&shorter.expires_in_ms));

    tokio::time::sleep_until(delivered + Duration::from_millis(750)).await;
    let outcome = client
        .execute(Operation::Diagnostic, deadline, &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(outcome.stdout, b"runner stdout\n");

    tokio::time::sleep_until(deadline + Duration::from_millis(100)).await;
    wait_for_slots(&leases, 0, 0).await;
    assert!(backend.list().await.unwrap().is_empty());
    assert!(matches!(
        control.renew(created.identity, 600, true).await.0,
        404 | 410
    ));
    control.stop().await;
    leases.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn stale_renewals_leave_the_initial_heartbeat_expiry_in_place() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(Arc::clone(&backend), limits()).await;
    let control = TestControl::start(Arc::clone(&leases)).await;
    let created = create(
        &leases,
        CreateLease {
            heartbeat_ms: Some(600),
            ..request()
        },
    )
    .await;
    let identity = created.identity;
    for stale in [
        LeaseIdentity {
            fence: identity.fence + 1,
            ..identity
        },
        LeaseIdentity {
            launcher_incarnation: Uuid::new_v4(),
            ..identity
        },
        LeaseIdentity {
            run_id: Uuid::now_v7(),
            ..identity
        },
        LeaseIdentity {
            application_id: Uuid::now_v7(),
            ..identity
        },
    ] {
        let (status, response) = control.renew(stale, 20_000, true).await;
        assert_eq!(status, 409);
        assert_eq!(
            serde_json::from_str::<Value>(&response).unwrap()["error"],
            "stale_lease"
        );
    }
    advance(Duration::from_millis(650)).await;
    wait_for_slots(&leases, 0, 0).await;
    assert!(backend.list().await.unwrap().is_empty());
    control.stop().await;
    leases.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn unrenewed_lease_expires_after_delivery_and_legacy_lease_keeps_its_original_expiry() {
    let (backend, gate) = gated_backend();
    let leases = start(Arc::clone(&backend), limits()).await;
    let mut pending = leases
        .create(
            CreateLease {
                heartbeat_ms: Some(600),
                ..request()
            },
            Instant::now(),
        )
        .await
        .unwrap();
    backend.faults.create_started.notified().await;
    advance(Duration::from_millis(750)).await;
    gate.add_permits(2);
    pending.ready().await.unwrap();
    pending.delivered();
    let legacy = create(
        &leases,
        CreateLease {
            lifetime_ms: 2000,
            ..request()
        },
    )
    .await;
    advance(Duration::from_millis(550)).await;
    wait_for_slots(&leases, 2, 0).await;
    assert_eq!(backend.list().await.unwrap().len(), 2);
    advance(Duration::from_millis(100)).await;
    wait_for_slots(&leases, 1, 0).await;
    assert_eq!(
        backend.list().await.unwrap(),
        vec![name(legacy.identity.lease_id)]
    );
    advance(Duration::from_millis(1400)).await;
    wait_for_slots(&leases, 0, 0).await;
    assert!(backend.list().await.unwrap().is_empty());
    leases.shutdown().await.unwrap();
}

#[tokio::test]
async fn control_auth_and_idempotent_delete() {
    let leases = start(Arc::new(FakeBackend::default()), limits()).await;
    let control = TestControl::start(Arc::clone(&leases)).await;
    let body = control_body();
    assert_eq!(control.call("GET", "/v1/health", false, "").await.0, 401);
    assert_eq!(
        control
            .call("POST", "/v1/leases", false, &body.to_string())
            .await
            .0,
        401
    );
    for auth in [
        "Authorization: Bearer test-launcher-authorization-secreu\r\n".to_owned(),
        format!("Authorization: Bearer {TOKEN}\r\nAuthorization: Bearer {TOKEN}\r\n"),
    ] {
        let mut stream = control.send("GET", "/v1/health", &auth, "").await;
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 401 "));
    }
    let (status, result) = control
        .call("POST", "/v1/leases", true, &body.to_string())
        .await;
    assert_eq!(status, 201);
    let created: Value = serde_json::from_str(&result).unwrap();
    let identity: LeaseIdentity = serde_json::from_value(created["identity"].clone()).unwrap();
    let reference: Uuid = serde_json::from_value(created["attachment"].clone()).unwrap();
    let _: LeaseToken = serde_json::from_value(created["execution_token"].clone()).unwrap();
    assert_eq!(json!(identity.application_id), body["application_id"]);
    assert_eq!(json!(identity.run_id), body["run_id"]);
    assert_eq!(json!(identity.fence), body["fence"]);
    assert_ne!(identity.lease_id, reference);
    let (status, health) = control.call("GET", "/v1/health", true, "").await;
    assert_eq!(status, 200);
    let health: Value = serde_json::from_str(&health).unwrap();
    assert_eq!(
        health["launcher_incarnation"],
        json!(identity.launcher_incarnation)
    );
    assert_eq!(health["reserved_slots"], 1);
    assert_eq!(health["quarantined_slots"], 0);
    assert_eq!(health["free_slots"], 1);
    assert_eq!(health["renewable"], true);
    assert_eq!(health["free_cpu_millis"], 1000);
    assert_eq!(health["free_memory_mib"], 1024);
    assert_eq!(health["max_lifetime_ms"], 10_000);
    assert_eq!(health["named_network"], false);
    let path = format!("/v1/leases/{}", identity.lease_id);
    assert_eq!(control.call("DELETE", &path, false, "").await.0, 401);
    assert_eq!(control.call("DELETE", &path, true, "").await.0, 204);
    wait_for_slots(&leases, 0, 0).await;
    let (status, health) = control.call("GET", "/v1/health", true, "").await;
    assert_eq!(status, 200);
    let health: Value = serde_json::from_str(&health).unwrap();
    assert_eq!(health["free_slots"], 2);
    assert_eq!(health["free_cpu_millis"], 2000);
    assert_eq!(health["free_memory_mib"], 2048);
    assert_eq!(control.call("DELETE", &path, true, "").await.0, 204);
    control.stop().await;
    leases.shutdown().await.unwrap();
}

#[tokio::test]
async fn control_honors_caller_lease_id_for_cleanup_after_an_ambiguous_create() {
    let leases = start(Arc::new(FakeBackend::default()), limits()).await;
    let control = TestControl::start(Arc::clone(&leases)).await;
    let id = Uuid::now_v7();
    let auth = format!("Authorization: Bearer {TOKEN}\r\nx-patina-lease-id: {id}\r\n");
    let body = control_body().to_string();
    let mut stream = control.send("POST", "/v1/leases", &auth, &body).await;
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(headers.starts_with("HTTP/1.1 201 "));
    let created: CreatedLease = serde_json::from_str(body).unwrap();
    assert_eq!(created.identity.lease_id, id);
    assert_eq!(
        control
            .call("DELETE", &format!("/v1/leases/{id}"), true, "")
            .await
            .0,
        204,
    );
    wait_for_slots(&leases, 0, 0).await;
    control.stop().await;
    leases.shutdown().await.unwrap();
}

#[tokio::test]
async fn control_rejects_invalid_schema_resource_limits_and_oversized_bodies() {
    let leases = start(Arc::new(FakeBackend::default()), limits()).await;
    let control = TestControl::start(Arc::clone(&leases)).await;
    for (key, value) in [
        ("application_id", json!(Uuid::nil())),
        ("run_id", json!("invalid")),
        ("fence", json!(0)),
        (
            "template_digest",
            json!(format!("sha256:{}", "a".repeat(64))),
        ),
        ("template_digest", json!("latest")),
        ("cpu_millis", json!(0)),
        ("cpu_millis", json!(2001)),
        ("cpu_millis", json!(2.5)),
        ("memory_mib", json!(2049)),
        ("lifetime_ms", json!(10_001)),
        ("remaining_deadline_ms", json!(0)),
        ("extra", json!(true)),
    ] {
        let mut body = control_body();
        body[key] = value;
        assert_eq!(
            control
                .call("POST", "/v1/leases", true, &body.to_string())
                .await
                .0,
            400,
            "{key}"
        );
    }
    let mut missing = control_body();
    missing.as_object_mut().unwrap().remove("fence");
    assert_eq!(
        control
            .call("POST", "/v1/leases", true, &missing.to_string())
            .await
            .0,
        400
    );
    assert_eq!(
        control
            .call(
                "POST",
                "/v1/leases",
                true,
                &" ".repeat(control::MAX_REQUEST_BYTES + 1),
            )
            .await
            .0,
        413
    );
    let mut stream = UnixStream::connect(&control.path).await.unwrap();
    stream.write_all(format!(
        "POST /v1/leases HTTP/1.1\r\nHost: launcher\r\nAuthorization: Bearer {TOKEN}\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{}\r\n0\r\n\r\n",
        control::MAX_REQUEST_BYTES + 1,
        " ".repeat(control::MAX_REQUEST_BYTES + 1),
    ).as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    assert!(response.starts_with("HTTP/1.1 413 "));
    assert_eq!(
        control
            .call("DELETE", "/v1/leases/bad-id", true, "")
            .await
            .0,
        400
    );
    wait_for_slots(&leases, 0, 0).await;
    control.stop().await;
    leases.shutdown().await.unwrap();
}

#[tokio::test]
async fn dropping_http_create_connection_revokes_while_backend_is_creating() {
    let (backend, gate) = gated_backend();
    let leases = start(Arc::clone(&backend), limits()).await;
    let control = TestControl::start(Arc::clone(&leases)).await;
    let stream = control
        .send(
            "POST",
            "/v1/leases",
            &format!("Authorization: Bearer {TOKEN}\r\n"),
            &control_body().to_string(),
        )
        .await;
    backend.faults.create_started.notified().await;
    drop(stream);
    gate.add_permits(1);
    timeout(
        Duration::from_secs(1),
        backend.faults.remove_attempted.notified(),
    )
    .await
    .unwrap();
    wait_for_slots(&leases, 0, 0).await;
    assert!(backend.list().await.unwrap().is_empty());
    control.stop().await;
    leases.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn creating_active_and_quarantined_leases_hold_each_capacity_limit() {
    let (backend, gate) = gated_backend();
    let leases = start(Arc::clone(&backend), limits()).await;
    let mut first = leases.create(request(), Instant::now()).await.unwrap();
    backend.faults.create_started.notified().await;
    for req in [
        CreateLease {
            cpu_millis: 1001,
            ..request()
        },
        CreateLease {
            memory_mib: 1025,
            ..request()
        },
    ] {
        assert!(matches!(
            leases.create(req, Instant::now()).await,
            Err(CreateError::Capacity)
        ));
    }
    gate.add_permits(2);
    let created = first.ready().await.unwrap();
    first.delivered();
    backend
        .faults
        .removes
        .lock()
        .await
        .push_back(RemoveFault::Failed);
    leases
        .delete_lease(created.identity.lease_id)
        .await
        .unwrap();
    wait_for_slots(&leases, 1, 1).await;
    let health = leases.health().await;
    assert_eq!(health.quarantined_slots, 1);
    assert_eq!(health.free_slots, 1);
    assert_eq!(health.free_cpu_millis, 1000);
    assert_eq!(health.free_memory_mib, 1024);

    for req in [
        CreateLease {
            cpu_millis: 1001,
            ..request()
        },
        CreateLease {
            memory_mib: 1025,
            ..request()
        },
    ] {
        assert!(matches!(
            leases.create(req, Instant::now()).await,
            Err(CreateError::Capacity)
        ));
    }
    create(
        &leases,
        CreateLease {
            cpu_millis: 1,
            memory_mib: 1,
            ..request()
        },
    )
    .await;
    assert!(matches!(
        leases
            .create(
                CreateLease {
                    cpu_millis: 1,
                    memory_mib: 1,
                    ..request()
                },
                Instant::now(),
            )
            .await,
        Err(CreateError::Capacity)
    ));
    leases.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn worker_deadline_includes_time_before_reservation() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(Arc::clone(&backend), limits()).await;
    let started = Instant::now();
    advance(Duration::from_millis(300)).await;
    let mut pending = leases
        .create(
            CreateLease {
                remaining_deadline_ms: 1000,
                ..request()
            },
            started,
        )
        .await
        .unwrap();
    pending.ready().await.unwrap();
    pending.delivered();
    advance(Duration::from_millis(699)).await;
    wait_for_slots(&leases, 1, 0).await;
    assert!(backend.faults.remove_calls.lock().await.is_empty());
    advance(Duration::from_millis(1)).await;
    wait_for_slots(&leases, 0, 0).await;
    assert!(matches!(
        leases
            .create(
                CreateLease {
                    remaining_deadline_ms: 1000,
                    ..request()
                },
                started
            )
            .await,
        Err(CreateError::Revoked)
    ));
    leases.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn expiry_during_create_notifies_worker_and_waits_to_remove() {
    let (backend, gate) = gated_backend();
    let leases = start(Arc::clone(&backend), limits()).await;
    let mut pending = leases
        .create(
            CreateLease {
                lifetime_ms: 200,
                ..request()
            },
            Instant::now(),
        )
        .await
        .unwrap();
    backend.faults.create_started.notified().await;
    advance(Duration::from_millis(200)).await;
    assert!(matches!(pending.ready().await, Err(CreateError::Revoked)));
    assert!(backend.faults.remove_calls.lock().await.is_empty());
    wait_for_slots(&leases, 1, 0).await;
    gate.add_permits(1);
    wait_for_slots(&leases, 0, 0).await;
    assert!(backend.list().await.unwrap().is_empty());
    leases.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn delete_revokes_in_flight_create_before_serialized_removal() {
    let (backend, gate) = gated_backend();
    let leases = start(Arc::clone(&backend), limits()).await;
    let mut pending = leases.create(request(), Instant::now()).await.unwrap();
    backend.faults.create_started.notified().await;
    let id = pending.id();
    leases.delete_lease(id).await.unwrap();
    leases.delete_lease(id).await.unwrap();
    assert!(matches!(pending.ready().await, Err(CreateError::Revoked)));
    assert!(backend.faults.remove_calls.lock().await.is_empty());
    wait_for_slots(&leases, 1, 0).await;
    gate.add_permits(1);
    wait_for_slots(&leases, 0, 0).await;
    assert_eq!(*backend.faults.remove_calls.lock().await, [name(id)]);
    assert!(backend.list().await.unwrap().is_empty());
    leases.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn ambiguous_removal_retains_capacity_until_retry_confirms_absence() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(
        Arc::clone(&backend),
        Limits {
            slots: 1,
            ..limits()
        },
    )
    .await;
    let created = create(&leases, request()).await;
    backend
        .faults
        .removes
        .lock()
        .await
        .push_back(RemoveFault::TimedOutAfterRemoval);
    leases
        .delete_lease(created.identity.lease_id)
        .await
        .unwrap();
    wait_for_slots(&leases, 1, 1).await;
    assert!(backend.list().await.unwrap().is_empty());
    assert!(matches!(
        leases.create(request(), Instant::now()).await,
        Err(CreateError::Capacity)
    ));
    advance(
        RETRY_INTERVAL
            .checked_sub(Duration::from_millis(1))
            .unwrap(),
    )
    .await;
    assert_eq!(backend.faults.remove_calls.lock().await.len(), 1);
    advance(Duration::from_millis(1)).await;
    wait_for_slots(&leases, 0, 0).await;
    assert_eq!(backend.faults.remove_calls.lock().await.len(), 2);
    create(&leases, request()).await;
    leases.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn failed_create_rolls_back_and_shutdown_retries_quarantine() {
    let backend = Arc::new(FakeBackend::with_faults(FakeFaults {
        fail_create: true,
        ..FakeFaults::default()
    }));
    backend
        .faults
        .removes
        .lock()
        .await
        .push_back(RemoveFault::Failed);
    let leases = start(Arc::clone(&backend), limits()).await;
    let mut pending = leases.create(request(), Instant::now()).await.unwrap();
    assert!(matches!(pending.ready().await, Err(CreateError::Backend)));
    wait_for_slots(&leases, 1, 1).await;
    assert_eq!(backend.list().await.unwrap().len(), 1);
    leases.shutdown().await.unwrap();
    assert!(backend.list().await.unwrap().is_empty());
    assert!(matches!(
        leases.create(request(), Instant::now()).await,
        Err(CreateError::Unavailable)
    ));
}

#[tokio::test(start_paused = true)]
async fn shutdown_reports_unreconciled_box_and_restart_reaps_it() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(Arc::clone(&backend), limits()).await;
    let created = create(&leases, request()).await;
    backend
        .faults
        .removes
        .lock()
        .await
        .extend([RemoveFault::Failed, RemoveFault::Failed]);
    assert!(matches!(
        leases.shutdown().await,
        Err(ReconcileError::Shutdown)
    ));
    wait_for_slots(&leases, 1, 1).await;
    assert_eq!(
        backend.list().await.unwrap(),
        [name(created.identity.lease_id)]
    );
    let restarted = start(Arc::clone(&backend), limits()).await;
    assert!(backend.list().await.unwrap().is_empty());
    restarted.shutdown().await.unwrap();
}

#[tokio::test]
async fn backend_exit_revokes_and_removes_the_box() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(Arc::clone(&backend), limits()).await;
    let created = create(&leases, request()).await;
    backend.exit(&name(created.identity.lease_id)).await;
    wait_for_slots(&leases, 0, 0).await;
    assert!(backend.list().await.unwrap().is_empty());
    leases.shutdown().await.unwrap();
}

#[tokio::test]
async fn restart_reaps_only_exact_owned_names_and_changes_incarnation() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(Arc::clone(&backend), limits()).await;
    let owned = name(Uuid::now_v7());
    let foreign = [
        format!("patina-another-{}", Uuid::now_v7()),
        format!("{owned}-copy"),
        name(Uuid::new_v4()),
        format!("{}{}", deployment().box_prefix(), Uuid::now_v7().simple()),
        owned.to_uppercase(),
    ];
    for value in foreign.iter().chain(std::iter::once(&owned)) {
        backend.seed(value.clone()).await;
    }
    leases.shutdown().await.unwrap();
    let restarted = start(Arc::clone(&backend), limits()).await;
    let names = backend.list().await.unwrap();
    assert_eq!(names.len(), foreign.len());
    assert!(foreign.iter().all(|name| names.contains(name)));
    assert_ne!(
        restarted.health().await.launcher_incarnation,
        leases.health().await.launcher_incarnation
    );
    restarted.shutdown().await.unwrap();
}

#[tokio::test]
async fn restart_fails_closed_when_inventory_or_removal_is_ambiguous() {
    let backend = Arc::new(FakeBackend::with_faults(FakeFaults {
        fail_list: true.into(),
        ..FakeFaults::default()
    }));
    assert!(matches!(
        Leases::start(backend, deployment(), limits()).await,
        Err(ReconcileError::Inventory(_))
    ));

    let backend = Arc::new(FakeBackend::default());
    backend.seed(name(Uuid::now_v7())).await;
    backend
        .faults
        .removes
        .lock()
        .await
        .push_back(RemoveFault::TimedOutAfterRemoval);
    assert!(matches!(
        Leases::start(
            Arc::clone(&backend) as Arc<dyn Backend>,
            deployment(),
            limits()
        )
        .await,
        Err(ReconcileError::Remove(_))
    ));
    assert!(backend.list().await.unwrap().is_empty());
}

async fn sweep(backend: &FakeBackend) {
    let calls = backend.faults.list_calls.load(Ordering::Relaxed);
    advance(RECONCILE_INTERVAL).await;
    for _ in 0..1000 {
        yield_now().await;
        if backend.faults.list_calls.load(Ordering::Relaxed) > calls {
            return;
        }
    }
    panic!("runtime reconciliation did not list the backend");
}

#[test]
fn reconciliation_charges_a_late_box_until_removal_and_logs_outcomes() {
    let trace = Arc::new(Mutex::new(Vec::new()));
    let output = Arc::clone(&trace);
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || Trace(Arc::clone(&output)))
        .finish();
    let id = tracing::subscriber::with_default(subscriber, || {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(async {
                let backend = Arc::new(FakeBackend::default());
                let leases = start(
                    Arc::clone(&backend),
                    Limits {
                        cpu_millis: 750,
                        memory_mib: 768,
                        ..limits()
                    },
                )
                .await;
                let created = create(
                    &leases,
                    CreateLease {
                        cpu_millis: 500,
                        memory_mib: 512,
                        ..request()
                    },
                )
                .await;
                let id = created.identity.lease_id;
                let orphan = name(id);
                leases.delete_lease(id).await.unwrap();
                wait_for_slots(&leases, 0, 0).await;
                assert!(backend.list().await.unwrap().is_empty());
                backend.seed(orphan.clone()).await;

                sweep(&backend).await;
                let health = leases.health().await;
                assert_eq!(health.reserved_slots, 0);
                assert_eq!(health.quarantined_slots, 1);
                assert_eq!(health.free_slots, 1);
                assert_eq!(health.free_cpu_millis, 0);
                assert_eq!(health.free_memory_mib, 0);
                assert_eq!(
                    backend.faults.remove_calls.lock().await.as_slice(),
                    std::slice::from_ref(&orphan)
                );
                assert!(matches!(
                    leases
                        .create(
                            CreateLease {
                                cpu_millis: 500,
                                memory_mib: 512,
                                ..request()
                            },
                            Instant::now(),
                        )
                        .await,
                    Err(CreateError::Capacity)
                ));
                backend
                    .faults
                    .removes
                    .lock()
                    .await
                    .push_back(RemoveFault::Failed);
                sweep(&backend).await;
                assert_eq!(
                    *backend.faults.remove_calls.lock().await,
                    [orphan.clone(), orphan.clone()]
                );
                assert_eq!(leases.health().await.quarantined_slots, 1);
                assert_eq!(backend.list().await.unwrap(), [orphan]);
                sweep(&backend).await;
                let health = leases.health().await;
                assert_eq!(health.quarantined_slots, 0);
                assert_eq!(health.free_slots, 2);
                assert_eq!(health.free_cpu_millis, 750);
                assert_eq!(health.free_memory_mib, 768);
                assert!(backend.list().await.unwrap().is_empty());
                leases.shutdown().await.unwrap();
                id
            })
    });
    let lines = String::from_utf8(trace.lock().unwrap().clone()).unwrap();
    for outcome in ["orphan_remove_failed", "orphan_reaped"] {
        assert!(lines.lines().any(|line| {
            line.contains(&format!("lease_id={id}"))
                && line.contains(&format!("outcome=\"{outcome}\""))
        }));
    }
    assert!(!lines.contains(&name(id)));
}

#[tokio::test(start_paused = true)]
async fn reconciliation_preserves_in_flight_reservations_and_foreign_boxes() {
    let (backend, gate) = gated_backend();
    let leases = start(Arc::clone(&backend), limits()).await;
    let mut pending = leases.create(request(), Instant::now()).await.unwrap();
    backend.faults.create_started.notified().await;
    let in_flight = name(pending.id());
    let foreign = format!(
        "{}{}",
        Deployment::parse("other").unwrap().box_prefix(),
        Uuid::now_v7()
    );
    backend.seed(in_flight.clone()).await;
    backend.seed(foreign.clone()).await;

    for _ in 0..2 {
        sweep(&backend).await;
        let health = leases.health().await;
        assert_eq!((health.reserved_slots, health.quarantined_slots), (1, 0));
    }
    assert!(backend.faults.remove_calls.lock().await.is_empty());
    let names = backend.list().await.unwrap();
    assert!(names.contains(&in_flight) && names.contains(&foreign));

    assert!(matches!(pending.ready().await, Err(CreateError::Revoked)));
    gate.add_permits(1);
    wait_for_slots(&leases, 0, 0).await;
    leases.shutdown().await.unwrap();
    assert_eq!(backend.list().await.unwrap(), [foreign]);
}

#[tokio::test(start_paused = true)]
async fn reconciliation_preserves_warm_slots() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(
        Arc::clone(&backend),
        Limits {
            slots: 1,
            warm_slots: 1,
            ..limits()
        },
    )
    .await;
    let first = create(&leases, request()).await;
    let cold = name(first.identity.lease_id);
    leases.delete_lease(first.identity.lease_id).await.unwrap();
    warm::wait_for_warm(&leases, 1, 0).await;
    let warm = backend.faults.warm_creates.lock().await[0].clone();

    for _ in 0..2 {
        sweep(&backend).await;
        let health = leases.health().await;
        assert_eq!((health.warm_slots, health.quarantined_slots), (1, 0));
    }
    assert_eq!(*backend.faults.remove_calls.lock().await, [cold]);
    assert_eq!(backend.list().await.unwrap(), [warm]);

    let orphan = name(Uuid::now_v7());
    backend.seed(orphan).await;
    sweep(&backend).await;
    let health = leases.health().await;
    assert_eq!((health.warm_slots, health.quarantined_slots), (1, 1));
    assert_eq!(health.free_slots, 0);
    assert!(matches!(
        leases.create(request(), Instant::now()).await,
        Err(CreateError::Capacity)
    ));
    sweep(&backend).await;
    assert_eq!(leases.health().await.free_slots, 1);
    leases.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn reconciliation_keeps_its_charge_and_sighting_when_inventory_fails() {
    let backend = Arc::new(FakeBackend::default());
    let leases = start(Arc::clone(&backend), limits()).await;
    yield_now().await;
    let orphan = name(Uuid::now_v7());
    backend.seed(orphan.clone()).await;

    sweep(&backend).await;
    assert_eq!(leases.health().await.quarantined_slots, 1);
    backend.faults.fail_list.store(true, Ordering::Relaxed);
    sweep(&backend).await;
    let health = leases.health().await;
    assert_eq!(health.quarantined_slots, 1);
    assert_eq!(health.free_slots, 1);
    assert_eq!(health.free_cpu_millis, 1000);
    assert_eq!(health.free_memory_mib, 1024);
    assert!(backend.faults.remove_calls.lock().await.is_empty());

    backend.faults.fail_list.store(false, Ordering::Relaxed);
    sweep(&backend).await;
    assert_eq!(*backend.faults.remove_calls.lock().await, [orphan]);
    assert_eq!(leases.health().await.quarantined_slots, 0);
    assert!(backend.list().await.unwrap().is_empty());
    leases.shutdown().await.unwrap();
}
