use std::{
    env,
    fs::File,
    io::Read,
    path::PathBuf,
    sync::{Arc, OnceLock},
    time::Duration,
};

use http_body_util::{BodyExt, Full, Limited};
use hyper::{Request, StatusCode};
use patina_execution::{
    Client, ClientError, DIAGNOSTIC_STDERR, DIAGNOSTIC_STDOUT, LeaseIdentity, OperationOutcome,
    WireError,
    launcher::{LEASE_CLEANUP_MARGIN_MS, RenewLease, SessionBoxInfo},
};
use patina_store::box_capacity::{
    BOX_PREPARE_TIMEOUT_MS as PREPARE_MS, BoxBudget, BoxCandidate, BoxHosting,
};
use patina_store::execution::WorkerBoxCapacity;
use patina_store::session_boxes::{Reservation, SessionBoxHost};
use serde::Deserialize;
use sqlx::PgPool;
use tokio::{
    sync::{Mutex, Notify},
    time::{Instant, sleep, sleep_until, timeout_at},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tracing::{debug, warn};
use uuid::Uuid;

use super::{CreateLease, LauncherClient, LauncherError, MAX_RESPONSE_BYTES, check_status};

const HEALTH_TIMEOUT: Duration = Duration::from_millis(500);
const RELEASE_BUDGET: Duration = Duration::from_secs(3);
const BOX_OUTPUT_BUDGET: usize = 8 * 1024 * 1024;

pub struct LauncherCapacity {
    launcher: Arc<LauncherClient>,
    template: String,
    cpu_millis: u32,
    memory_mib: u32,
    cleanup: TaskTracker,
    changed: Arc<Notify>,
}

#[derive(Clone)]
pub struct BoxAvailability {
    pub incarnation: Uuid,
    pub hosting: BoxHosting,
    pub renewable: bool,
    pub deadline_limited: bool,
    pub session_host: Option<SessionBoxHost>,
}

#[derive(Deserialize)]
struct Health {
    #[serde(default)]
    capacity: Option<patina_contracts::admin::BoxHostSample>,
    launcher_incarnation: Uuid,
    #[serde(default)]
    session_box_host: Option<String>,
    #[serde(default)]
    stopped_session_box_limit: usize,
    free_slots: usize,
    free_cpu_millis: u32,
    free_memory_mib: u32,
    max_lifetime_ms: i64,
    // Launchers built before this field existed never allow named hosts.
    #[serde(default)]
    named_network: bool,
    #[serde(default)]
    renewable: bool,
    #[serde(default)]
    deadline_limited: bool,
}

impl Health {
    fn max_run_ms(&self) -> Option<i64> {
        let reserve = if self.deadline_limited {
            i64::try_from(LEASE_CLEANUP_MARGIN_MS).ok()?
        } else {
            i64::from(PREPARE_MS)
        };
        self.max_lifetime_ms
            .checked_sub(reserve)
            .filter(|ms| *ms > 0)
    }
}

impl LauncherCapacity {
    #[cfg(test)]
    pub(super) fn fixture(launcher: LauncherClient) -> Self {
        Self::new(launcher, "test-template".to_owned(), 1000, 1024)
    }

    #[must_use]
    pub fn new(
        launcher: LauncherClient,
        template: String,
        cpu_millis: u32,
        memory_mib: u32,
    ) -> Self {
        Self {
            launcher: Arc::new(launcher),
            template,
            cpu_millis,
            memory_mib,
            cleanup: TaskTracker::new(),
            changed: Arc::default(),
        }
    }

    /// A worker without a socket only dispatches runs that do not require a box.
    ///
    /// # Errors
    ///
    /// Returns the setting name for incomplete or invalid launcher configuration.
    pub fn from_env() -> Result<Option<Self>, &'static str> {
        const SOCKET: &str = "WORKER_LAUNCHER_SOCKET";
        const TOKEN: &str = "WORKER_LAUNCHER_TOKEN_FILE";
        const TEMPLATE: &str = "WORKER_LAUNCHER_TEMPLATE_DIGEST";
        const CPU: &str = "WORKER_LAUNCHER_CPU_MILLIS";
        const MEMORY: &str = "WORKER_LAUNCHER_MEMORY_MIB";
        let socket = match env::var(SOCKET) {
            Ok(value) => PathBuf::from(value),
            Err(env::VarError::NotPresent)
                if [TOKEN, TEMPLATE, CPU, MEMORY]
                    .iter()
                    .all(|key| env::var_os(key).is_none()) =>
            {
                return Ok(None);
            }
            Err(_) => return Err(SOCKET),
        };
        if !socket.is_absolute() {
            return Err(SOCKET);
        }
        let token_file = PathBuf::from(env::var(TOKEN).map_err(|_| TOKEN)?);
        if !token_file.is_absolute() {
            return Err(TOKEN);
        }
        let mut token = String::new();
        let file = File::open(token_file).map_err(|_| TOKEN)?;
        if !file.metadata().map_err(|_| TOKEN)?.is_file() {
            return Err(TOKEN);
        }
        file.take(259)
            .read_to_string(&mut token)
            .map_err(|_| TOKEN)?;
        let token = token.strip_suffix('\n').unwrap_or(&token);
        let token = token.strip_suffix('\r').unwrap_or(token);
        if !(32..=256).contains(&token.len()) || !token.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(TOKEN);
        }
        let launcher = LauncherClient::new(socket, token).map_err(|_| TOKEN)?;
        let template = env::var(TEMPLATE).map_err(|_| TEMPLATE)?;
        let digest = template.strip_prefix("sha256:").ok_or(TEMPLATE)?;
        if digest.len() != 64
            || !digest
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Err(TEMPLATE);
        }
        let cpu_millis = positive(CPU)?;
        let memory_mib = positive(MEMORY)?;
        if !cpu_millis.is_multiple_of(1000) {
            return Err(CPU);
        }
        if memory_mib < 512 {
            return Err(MEMORY);
        }
        Ok(Some(Self::new(launcher, template, cpu_millis, memory_mib)))
    }

    pub async fn available(&self) -> Option<BoxAvailability> {
        let health = self.probe_health().await?;
        let hosting = BoxHosting {
            max_lifetime_ms: health.max_run_ms()?,
            named_network: health.named_network,
        };
        self.has_free_resources(&health).then_some(BoxAvailability {
            incarnation: health.launcher_incarnation,
            hosting,
            renewable: health.renewable,
            deadline_limited: health.deadline_limited,
            session_host: health
                .session_box_host
                .filter(|_| {
                    health.stopped_session_box_limit > 0
                        && health.renewable
                        && health.deadline_limited
                })
                .map(|name| SessionBoxHost {
                    name,
                    incarnation: health.launcher_incarnation,
                }),
        })
    }

    pub async fn capacity_changed(&self) {
        self.changed.notified().await;
    }

    pub async fn capacity(&self) -> WorkerBoxCapacity {
        let health = self.probe_health().await;
        let max_run_ms = health
            .as_ref()
            .and_then(Health::max_run_ms)
            .and_then(|ms| i32::try_from(ms).ok());
        WorkerBoxCapacity {
            sample: health.as_ref().and_then(|h| h.capacity.clone()),
            max_run_ms,
            named_network: max_run_ms.is_some() && health.as_ref().is_some_and(|h| h.named_network),
            available: health.as_ref().map(|h| self.has_free_resources(h)),
        }
    }

    fn has_free_resources(&self, health: &Health) -> bool {
        health.free_slots > 0
            && health.free_cpu_millis >= self.cpu_millis
            && health.free_memory_mib >= self.memory_mib
    }

    async fn probe_health(&self) -> Option<Health> {
        timeout_at(Instant::now() + HEALTH_TIMEOUT, self.health())
            .await
            .ok()?
            .ok()
    }

    /// # Errors
    ///
    /// Returns an error if the box could not be created, attached, or probed.
    pub async fn prepare(
        &self,
        candidate: &BoxCandidate,
        incarnation: Uuid,
        heartbeat_ms: Option<u64>,
        deadline_limited: bool,
        shutdown: &CancellationToken,
    ) -> Result<ReadyBox, LauncherError> {
        self.prepare_with_store(
            candidate,
            incarnation,
            heartbeat_ms,
            deadline_limited,
            shutdown,
            None,
        )
        .await
    }

    #[expect(
        clippy::too_many_lines,
        reason = "The cancellation scope covers lease creation, attachment and runner readiness"
    )]
    pub async fn prepare_with_store(
        &self,
        candidate: &BoxCandidate,
        incarnation: Uuid,
        heartbeat_ms: Option<u64>,
        deadline_limited: bool,
        shutdown: &CancellationToken,
        pool: Option<&PgPool>,
    ) -> Result<ReadyBox, LauncherError> {
        let now = Instant::now();
        let prepare_ms = u64::from(PREPARE_MS);
        let max_run_ms = u64::try_from(candidate.max_run_ms).map_err(|_| LauncherError::Request)?;
        let (lifetime_ms, capped) =
            preparation_lifetime(candidate.budget, max_run_ms, deadline_limited)?;
        let prepare_deadline = now + Duration::from_millis(prepare_ms.min(lifetime_ms));
        let lease_deadline = now + Duration::from_millis(lifetime_ms);
        let cleanup = BoxLease {
            id: Some(candidate.preparation_id),
            launcher: Arc::clone(&self.launcher),
            cleanup: self.cleanup.clone(),
            changed: Arc::clone(&self.changed),
        };
        let identity = candidate.identity;
        let reservation = candidate.session_box.as_deref().zip(pool);
        let request = CreateLease {
            application_id: identity.application_id.0,
            run_id: identity.run_id.0,
            fence: i64::from(identity.fence),
            template_digest: self.template.clone(),
            network_hosts: candidate.network_hosts.clone(),
            cpu_millis: self.cpu_millis,
            memory_mib: self.memory_mib,
            lifetime_ms,
            remaining_deadline_ms: lifetime_ms,
            heartbeat_ms,
        };
        let mut probe_started = None;
        let prepare = async {
            let (created, session_box) = self
                .launcher
                .create_box(
                    request,
                    reservation.map(|(box_, _)| &box_.key),
                    cleanup.id,
                    lease_deadline,
                    prepare_deadline,
                )
                .await?;
            let create_returned = Instant::now();
            self.changed.notify_one();
            if created.identity.launcher_incarnation != incarnation {
                return Err(LauncherError::Revoked);
            }
            let identity = created.identity;
            if let Some((reservation, _)) = reservation
                && session_box
                    .as_ref()
                    .is_none_or(|box_| box_.name != reservation.name)
            {
                return Err(LauncherError::Response);
            }
            if let Some((reservation, pool)) = reservation {
                let ms = heartbeat_ms.ok_or(LauncherError::Request)?;
                if !reservation
                    .cover_lease(pool, ms, true)
                    .await
                    .map_err(|_| LauncherError::Revoked)?
                {
                    return Err(LauncherError::Revoked);
                }
            }
            let heartbeat = heartbeat_ms.map(|ms| {
                LeaseHeartbeat::start(
                    Arc::clone(&self.launcher),
                    created.identity,
                    ms,
                    create_returned,
                    lease_deadline,
                    reservation.map(|(reservation, pool)| (reservation.clone(), pool.clone())),
                )
            });
            let mut client = self
                .launcher
                .attach(created, lease_deadline, BOX_OUTPUT_BUDGET)
                .await?;
            self.changed.notify_one();
            probe_started = Some(Instant::now());
            let output =
                client
                    .probe(prepare_deadline, shutdown)
                    .await
                    .map_err(|error| match error {
                        ClientError::Deadline => LauncherError::Timeout,
                        ClientError::Cancelled => LauncherError::Revoked,
                        _ => LauncherError::Diagnostic,
                    })?;
            if output.outcome == OperationOutcome::TimedOut {
                return Err(LauncherError::Timeout);
            }
            if output.outcome != (OperationOutcome::Exited { code: 0 })
                || output.truncated
                || output.stdout != DIAGNOSTIC_STDOUT.as_bytes()
                || output.stderr != DIAGNOSTIC_STDERR.as_bytes()
            {
                return Err(LauncherError::Diagnostic);
            }
            Ok((client, heartbeat, identity, session_box))
        };
        let result = tokio::select! {
            biased;
            () = shutdown.cancelled() => Err(LauncherError::Revoked),
            result = timeout_at(prepare_deadline, prepare) => {
                result.unwrap_or(Err(LauncherError::Timeout))
            }
        };
        if let Some(started) = probe_started {
            let duration_ms = started.elapsed().as_millis();
            match &result {
                Ok(_) => debug!(duration_ms, outcome = "succeeded", "box diagnostic"),
                Err(error) => warn!(duration_ms, outcome = %error, "box diagnostic"),
            }
        }
        match result {
            Ok((client, heartbeat, identity, session_box)) => Ok(ReadyBox {
                heartbeat,
                identity,
                session_box,
                retained: OnceLock::new(),
                client: Mutex::new(client),
                lease: cleanup,
                deadline: lease_deadline,
                max_run_ms,
                capped,
            }),
            Err(error) => {
                cleanup.release().await;
                Err(error)
            }
        }
    }

    pub async fn finish_cleanup(&self) {
        self.cleanup.close();
        self.cleanup.wait().await;
    }
}

fn preparation_lifetime(
    budget: BoxBudget,
    max_run_ms: u64,
    deadline_limited: bool,
) -> Result<(u64, bool), LauncherError> {
    let (remaining, preparation) = match budget {
        BoxBudget::BeforeClaim(ms) => (ms, u64::from(PREPARE_MS)),
        BoxBudget::Until(at) => ((at - chrono::Utc::now()).num_milliseconds(), 0),
    };
    let remaining = u64::try_from(remaining).map_err(|_| LauncherError::Revoked)?;
    let cleanup = if deadline_limited {
        LEASE_CLEANUP_MARGIN_MS
    } else {
        0
    };
    Ok((
        remaining.min(max_run_ms) + preparation + cleanup,
        remaining > max_run_ms,
    ))
}

fn positive(key: &'static str) -> Result<u32, &'static str> {
    env::var(key)
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|&value| value > 0)
        .ok_or(key)
}

impl LauncherCapacity {
    async fn health(&self) -> Result<Health, LauncherError> {
        let request = Request::get("/v1/health")
            .header("x-patina-template-digest", &self.template)
            .header("x-patina-cpu-millis", self.cpu_millis)
            .header("x-patina-memory-mib", self.memory_mib)
            .body(Full::default())
            .map_err(|_| LauncherError::Request)?;
        let response = self.launcher.send(request).await?;
        check_status(&response, StatusCode::OK)?;
        let body = Limited::new(response.into_body(), MAX_RESPONSE_BYTES)
            .collect()
            .await
            .map_err(|_| LauncherError::Response)?
            .to_bytes();
        serde_json::from_slice(&body).map_err(|_| LauncherError::Response)
    }

    pub async fn sweep_session_boxes(
        &self,
        pool: &PgPool,
        application: Option<patina_contracts::ApplicationId>,
    ) -> Result<(), patina_store::StoreError> {
        let Some(host) = self
            .probe_health()
            .await
            .and_then(|health| health.session_box_host)
        else {
            return Ok(());
        };
        let mut jobs = tokio::task::JoinSet::new();
        for eviction in
            patina_store::session_boxes::pending_evictions(pool, application, &host, 8).await?
        {
            let launcher = Arc::clone(&self.launcher);
            jobs.spawn(async move {
                launcher
                    .evict_session_box(&eviction.box_name, Instant::now() + Duration::from_secs(2))
                    .await
                    .ok()
                    .map(|()| eviction)
            });
        }
        while let Some(job) = jobs.join_next().await {
            if let Ok(Some(eviction)) = job {
                eviction.complete(pool).await?;
            }
        }
        Ok(())
    }

    pub async fn confirm_session_removal(&self, candidate: &BoxCandidate, pool: &PgPool) {
        if let Some(reservation) = &candidate.session_box
            && self
                .launcher
                .evict_session_box(&reservation.name, Instant::now() + Duration::from_secs(1))
                .await
                .is_ok()
            && reservation.removed(pool).await.is_err()
        {
            warn!("session box removal could not be recorded");
        }
    }
}

pub struct ReadyBox {
    heartbeat: Option<LeaseHeartbeat>,
    identity: LeaseIdentity,
    session_box: Option<SessionBoxInfo>,
    retained: OnceLock<()>,
    client: Mutex<Client>,
    lease: BoxLease,
    pub deadline: Instant,
    max_run_ms: u64,
    pub capped: bool,
}

impl ReadyBox {
    pub fn restarted(&self) -> bool {
        self.session_box.as_ref().is_some_and(|info| info.restarted)
    }

    pub async fn restore_workspace<E>(
        &self,
        deadline: Instant,
        load_archive: impl Future<Output = Result<hyper::body::Bytes, E>>,
    ) -> Result<(), E>
    where
        E: From<LauncherError>,
    {
        let id = self.lease.id.ok_or(LauncherError::Revoked)?;
        self.lease
            .launcher
            .restore_workspace(
                id,
                self.session_box.as_ref(),
                self.deadline.min(deadline),
                load_archive,
            )
            .await
    }

    pub async fn retain(&self, deadline: Instant) -> Result<&str, LauncherError> {
        let box_ = self.session_box.as_ref().ok_or(LauncherError::Request)?;
        self.lease
            .launcher
            .session_action(self.identity.lease_id, "retain", deadline)
            .await?;
        let _ = self.retained.set(());
        Ok(&box_.policy_digest)
    }

    pub fn was_retained(&self) -> bool {
        self.retained.get().is_some()
    }

    pub async fn bind_deadline(
        &mut self,
        heartbeat_ms: u64,
        run_ms: u64,
    ) -> Result<(), LauncherError> {
        // Binding applies the launcher limit again, without the preparation allowance.
        let bound_ms = run_ms.min(self.max_run_ms) + LEASE_CLEANUP_MARGIN_MS;
        let bound = Instant::now() + Duration::from_millis(bound_ms);
        let request = RenewLease {
            application_id: self.identity.application_id,
            run_id: self.identity.run_id,
            fence: self.identity.fence,
            launcher_incarnation: self.identity.launcher_incarnation,
            extend_ms: heartbeat_ms,
            remaining_run_ms: Some(bound_ms),
        };
        self.lease
            .launcher
            .renew(
                self.identity.lease_id,
                &request,
                self.deadline
                    .min(Instant::now() + Duration::from_millis(heartbeat_ms) / 3),
            )
            .await?;
        self.deadline = self.deadline.min(bound);
        self.capped = run_ms > self.max_run_ms;
        Ok(())
    }

    #[must_use]
    pub fn tools(&self, deadline: Instant) -> crate::box_tools::BoxTools<'_> {
        crate::box_tools::BoxTools::new(&self.client, deadline.min(self.deadline))
    }

    pub async fn wait_for_loss(&self) -> ClientError {
        let disconnected = async {
            let signal = self.client.lock().await.disconnect_signal();
            signal.await;
            self.client.lock().await.wait_for_loss().await
        };
        if let Some(heartbeat) = &self.heartbeat {
            tokio::select! {
                biased;
                () = heartbeat.lost.cancelled() => ClientError::BeforeOperation(WireError::Disconnected),
                loss = disconnected => loss,
            }
        } else {
            disconnected.await
        }
    }

    /// Collect the session archive after the last tool operation.
    ///
    /// # Errors
    ///
    /// Returns an error if the launcher could not collect the archive.
    pub async fn export_workspace(
        &self,
        deadline: Instant,
    ) -> Result<hyper::body::Bytes, LauncherError> {
        let id = self.lease.id.ok_or(LauncherError::Revoked)?;
        self.lease
            .launcher
            .export_workspace(id, self.deadline.min(deadline))
            .await
    }

    pub async fn is_live(&self) -> bool {
        tokio::select! {
            biased;
            _ = self.wait_for_loss() => false,
            () = sleep_until(self.deadline) => false,
            () = std::future::ready(()) => true,
        }
    }

    pub async fn release(self) {
        drop(self.heartbeat);
        drop(self.client);
        self.lease.release().await;
    }
}

struct LeaseHeartbeat {
    lost: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}

impl LeaseHeartbeat {
    fn start(
        launcher: Arc<LauncherClient>,
        identity: LeaseIdentity,
        heartbeat_ms: u64,
        create_returned: Instant,
        deadline: Instant,
        reservation: Option<(Reservation, PgPool)>,
    ) -> Self {
        let lost = CancellationToken::new();
        let signal = lost.clone();
        let task = tokio::spawn(async move {
            let request = RenewLease {
                application_id: identity.application_id,
                run_id: identity.run_id,
                fence: identity.fence,
                launcher_incarnation: identity.launcher_incarnation,
                extend_ms: heartbeat_ms,
                remaining_run_ms: None,
            };
            let interval = Duration::from_millis(heartbeat_ms) / 3;
            let mut confirmed = deadline.min(create_returned + Duration::from_millis(heartbeat_ms));
            let mut next = create_returned + interval;
            while next < confirmed {
                sleep_until(next).await;
                let sent = Instant::now();
                if sent >= confirmed {
                    break;
                }
                next = sent + interval;
                if let Some((reservation, pool)) = &reservation
                    && !matches!(
                        timeout_at(
                            next.min(confirmed),
                            reservation.cover_lease(pool, heartbeat_ms, false)
                        )
                        .await,
                        Ok(Ok(true))
                    )
                {
                    break;
                }
                match launcher
                    .renew(identity.lease_id, &request, next.min(confirmed))
                    .await
                {
                    Ok(renewed) => {
                        // The request start gives a lower bound without assuming an instant reply.
                        let remaining = Duration::from_millis(renewed.expires_in_ms)
                            .min(deadline.saturating_duration_since(sent));
                        confirmed = confirmed.max(sent + remaining);
                    }
                    Err(
                        LauncherError::Io(_)
                        | LauncherError::Http(_)
                        | LauncherError::Timeout
                        | LauncherError::Response,
                    ) => {}
                    Err(LauncherError::Rejected(status))
                        if status.is_server_error()
                            || matches!(
                                status,
                                StatusCode::TOO_MANY_REQUESTS | StatusCode::REQUEST_TIMEOUT
                            ) => {}
                    Err(_) => {
                        signal.cancel();
                        return;
                    }
                }
            }
            if confirmed < deadline {
                sleep_until(confirmed).await;
                signal.cancel();
            }
        });
        Self { lost, task }
    }
}

impl Drop for LeaseHeartbeat {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct BoxLease {
    id: Option<Uuid>,
    launcher: Arc<LauncherClient>,
    cleanup: TaskTracker,
    changed: Arc<Notify>,
}

impl BoxLease {
    async fn release(mut self) {
        if let Some(task) = self.start_release() {
            let _ = task.await;
        }
    }

    fn start_release(&mut self) -> Option<tokio::task::JoinHandle<()>> {
        let id = self.id.take()?;
        let launcher = Arc::clone(&self.launcher);
        let changed = Arc::clone(&self.changed);
        Some(self.cleanup.spawn(async move {
            let end = Instant::now() + RELEASE_BUDGET;
            while Instant::now() < end {
                let deadline = end.min(Instant::now() + Duration::from_secs(1));
                if launcher.delete(id, deadline).await.is_ok() {
                    changed.notify_one();
                    return;
                }
                sleep(Duration::from_millis(100)).await;
            }
            changed.notify_one();
            warn!("launcher release could not be confirmed");
        }))
    }
}

impl Drop for BoxLease {
    fn drop(&mut self) {
        let _ = self.start_release();
    }
}
