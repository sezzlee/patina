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

mod admission;
mod attachment;
mod control_api;
mod heartbeat;
mod lease_cleanup;
mod reconciliation;
mod session_box;
mod socket_lock;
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

struct Trace(Arc<Mutex<Vec<u8>>>);

impl Write for Trace {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        Write::write(&mut *self.0.lock().unwrap(), bytes)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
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
