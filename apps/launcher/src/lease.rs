// file-length-exemption: Box creation, renewal and cleanup share the reservation that holds capacity until removal.
use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    sync::{Arc, OnceLock},
    time::{Duration, SystemTime},
};

use hyper::upgrade::OnUpgrade;
pub(crate) use patina_execution::launcher::{CreateLease, CreatedLease};
use patina_execution::launcher::{
    MAX_LEASE_PREPARATION_MS, RenewLease, RenewedLease, SessionBoxInfo, SessionBoxKey,
    is_session_box_id,
};
use patina_execution::{LeaseIdentity, LeaseToken};
use serde::Serialize;
use thiserror::Error;
use tokio::{
    sync::{Mutex, Notify, oneshot, watch},
    task::JoinHandle,
    time::{Instant, sleep, sleep_until},
};
use tokio_util::sync::CancellationToken;
use uuid::{Uuid, Variant};

use crate::{
    attachment,
    backend::{
        Backend, BackendError, BoxShape, BoxSpec, DEFAULT_BOX_RESOURCES, InventoryBox, RunningBox,
    },
    config::{Deployment, Limits, TemplateDigest},
};

mod session_box;
mod warm;
use warm::{BoxCleanup, Usage, WarmPool};

pub(crate) const RETRY_INTERVAL: Duration = Duration::from_secs(2);
pub(crate) const RECONCILE_INTERVAL: Duration = Duration::from_secs(60);

pub(crate) enum AttachError {
    Missing,
    Claimed,
}

pub(crate) enum RenewError {
    Invalid,
    Missing,
    Stale,
    Ended,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum WorkspaceError {
    Missing,
    State,
    Limit,
    Backend,
}

impl From<BackendError> for WorkspaceError {
    fn from(error: BackendError) -> Self {
        if matches!(error, BackendError::WorkspaceLimit) {
            Self::Limit
        } else {
            Self::Backend
        }
    }
}

#[derive(PartialEq, Eq)]
enum WorkspaceState {
    Fresh,
    Importing,
    Imported,
    Exported,
}

#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub(crate) enum CreateError {
    #[error("invalid lease request")]
    Invalid,
    #[error("lease capacity exhausted")]
    Capacity,
    #[error("lease revoked before delivery")]
    Revoked,
    #[error("box creation failed")]
    Backend,
    #[error("launcher unavailable")]
    Unavailable,
}

#[derive(Debug, Error)]
pub(crate) enum ReconcileError {
    #[error("could not inventory boxes at startup")]
    Inventory(#[source] BackendError),
    #[error("could not reconcile a launcher-owned box at startup")]
    Remove(#[source] BackendError),
    #[error("boxes remain quarantined after shutdown")]
    Shutdown,
}

#[derive(Serialize)]
pub(crate) struct Health {
    pub capacity: patina_contracts::admin::BoxHostSample,
    pub launcher_incarnation: Uuid,
    pub session_box_host: Option<String>,
    pub stopped_session_box_limit: usize,
    pub reserved_slots: usize,
    pub quarantined_slots: usize,
    pub free_slots: usize,
    pub free_cpu_millis: u32,
    pub free_memory_mib: u32,
    pub max_lifetime_ms: u64,
    pub deadline_limited: bool,
    pub renewable: bool,
    pub named_network: bool,
    pub warm_slots: usize,
}

struct Lease {
    spec: BoxSpec,
    session_box: Option<session_box::SessionBox>,
    retain: OnceLock<()>,
    stopped: OnceLock<()>,
    removed: OnceLock<()>,
    cleanup_attempted: CancellationToken,
    created: Arc<CreatedLease>,
    reserved_at: Instant,
    hard_deadline: Instant,
    run_deadline: OnceLock<Instant>,
    expiry: watch::Sender<Option<Instant>>,
    finished: CancellationToken,
    workspace: Mutex<WorkspaceState>,
}

impl Lease {
    fn revoke(&self, outcome: &'static str) {
        if self
            .expiry
            .send_if_modified(|expiry| expiry.take().is_some())
        {
            self.log_revocation(outcome);
        }
    }

    fn log_revocation(&self, outcome: &'static str) {
        tracing::debug!(lease_id = %self.created.identity.lease_id, outcome, "lease revoked");
    }

    fn is_revoked(&self) -> bool {
        self.expiry.borrow().is_none()
    }

    fn is_live(&self) -> bool {
        self.expiry
            .borrow()
            .is_some_and(|expiry| expiry > Instant::now())
    }

    fn expire_if_due(&self) {
        // A timer that fired while a renewal arrived must check the latest expiry.
        let expired = self.expiry.send_if_modified(|expiry| {
            if expiry.is_some_and(|expiry| expiry <= Instant::now()) {
                *expiry = None;
                true
            } else {
                false
            }
        });
        if expired {
            self.log_revocation("expired");
        }
    }

    fn renew(
        &self,
        extend_ms: u64,
        remaining_run_ms: Option<u64>,
        max_lifetime_ms: u64,
    ) -> Result<RenewedLease, RenewError> {
        let mut renewed = None;
        self.expiry.send_if_modified(|expiry| {
            let now = Instant::now();
            let Some(current) = expiry.as_mut().filter(|current| **current > now) else {
                return false;
            };
            if let Some(remaining) = remaining_run_ms {
                let deadline = now
                    + Duration::from_millis(remaining.min(max_lifetime_ms))
                        .min(self.hard_deadline - now);
                let _ = self.run_deadline.set(deadline);
            }
            let deadline = self
                .run_deadline
                .get()
                .copied()
                .unwrap_or(self.hard_deadline);
            let extension =
                Duration::from_millis(extend_ms).min(deadline.saturating_duration_since(now));
            let next = (*current).max(now + extension).min(deadline);
            renewed = Some(RenewedLease {
                expires_in_ms: u64::try_from((next - now).as_millis()).unwrap_or(u64::MAX),
            });
            let changed = next != *current;
            *current = next;
            changed
        });
        renewed.ok_or(RenewError::Ended)
    }

    async fn until_revoked(&self) {
        let mut changes = self.expiry.subscribe();
        loop {
            let Some(deadline) = *changes.borrow_and_update() else {
                return;
            };
            tokio::select! {
                biased;
                result = changes.changed() => {
                    if result.is_err() {
                        return;
                    }
                }
                () = sleep_until(deadline) => self.expire_if_due(),
            }
        }
    }
}

pub(crate) struct PendingLease {
    lease: Arc<Lease>,
    ready: oneshot::Receiver<Result<(), CreateError>>,
    heartbeat_ms: Option<u64>,
    delivered: bool,
}

impl PendingLease {
    pub fn session_box(&self) -> Option<SessionBoxInfo> {
        self.lease
            .session_box
            .as_ref()
            .map(|session_box| SessionBoxInfo {
                name: self.lease.spec.name.clone(),
                policy_digest: session_box.policy_digest.clone(),
                restarted: session_box.restarted.get().is_some(),
            })
    }
    #[cfg(test)]
    pub fn id(&self) -> Uuid {
        self.lease.created.identity.lease_id
    }

    pub async fn ready(&mut self) -> Result<Arc<CreatedLease>, CreateError> {
        (&mut self.ready)
            .await
            .map_err(|_| CreateError::Unavailable)??;
        // The worker can only renew once it has the lease identity.
        if let Some(heartbeat_ms) = self.heartbeat_ms {
            self.lease.expiry.send_if_modified(|expiry| {
                let now = Instant::now();
                let Some(current) = expiry.as_mut().filter(|current| **current > now) else {
                    return false;
                };
                let next =
                    now + Duration::from_millis(heartbeat_ms).min(self.lease.hard_deadline - now);
                let changed = next != *current;
                *current = next;
                changed
            });
        }
        self.lease.expire_if_due();
        if self.lease.is_revoked() {
            return Err(CreateError::Revoked);
        }
        Ok(Arc::clone(&self.lease.created))
    }

    pub fn delivered(mut self) {
        self.delivered = true;
    }
}

impl Drop for PendingLease {
    fn drop(&mut self) {
        if !self.delivered {
            self.lease.revoke("control_disconnected");
        }
    }
}

struct Reservation {
    lease: Arc<Lease>,
    attachment: Option<oneshot::Sender<OnUpgrade>>,
    attached: bool,
    quarantined: bool,
}

#[derive(Default)]
struct Reservations {
    leases: HashMap<Uuid, Reservation>,
    cpu_millis: u32,
    memory_mib: u32,
    warm: WarmPool,
    orphans: HashSet<String>,
}

impl Reservations {
    fn usage(&self) -> Usage {
        let orphans = u32::try_from(self.orphans.len()).unwrap_or(u32::MAX);
        let (cpu_millis, memory_mib) = DEFAULT_BOX_RESOURCES;
        Usage {
            slots: self.leases.len() + self.orphans.len(),
            cpu_millis: self
                .cpu_millis
                .saturating_add(cpu_millis.saturating_mul(orphans)),
            memory_mib: self
                .memory_mib
                .saturating_add(memory_mib.saturating_mul(orphans)),
        }
    }

    fn name_in_use(&self, name: &str) -> bool {
        // The sweep keeps a claim on each orphan while backend removal is in flight.
        self.orphans.contains(name) || self.references_name(name)
    }

    fn references_name(&self, name: &str) -> bool {
        self.leases
            .values()
            .any(|entry| entry.lease.spec.name == name)
            || self.warm.has_name(name)
    }
}

pub(crate) struct Leases {
    backend: Arc<dyn Backend>,
    prefix: String,
    incarnation: Uuid,
    limits: Limits,
    reservations: Mutex<Reservations>,
    stopping: CancellationToken,
    warm_changed: Notify,
    capacity_changed: Notify,
    warm_task: Mutex<Option<JoinHandle<()>>>,
    reconcile_task: Mutex<Option<JoinHandle<()>>>,
    stopped_boxes: Mutex<HashMap<String, SystemTime>>,
    session_box_usage: Option<PathBuf>,
    session_box_usage_warned: std::sync::Once,
    session_host: Option<String>,
}

impl Leases {
    pub async fn start(
        backend: Arc<dyn Backend>,
        deployment: Deployment,
        limits: Limits,
    ) -> Result<Arc<Self>, ReconcileError> {
        Self::start_with_usage(backend, deployment, limits, session_box::usage_directory()).await
    }

    pub(crate) async fn start_with_usage(
        backend: Arc<dyn Backend>,
        deployment: Deployment,
        limits: Limits,
        usage: Option<PathBuf>,
    ) -> Result<Arc<Self>, ReconcileError> {
        let prefix = deployment.box_prefix();
        let session_host = session_box::host_id(&prefix);
        let session_box_enabled = session_host.is_some() && limits.stopped_session_boxes > 0;
        let mut stopped_boxes = HashMap::new();
        let boxes = backend
            .inventory()
            .await
            .map_err(ReconcileError::Inventory)?;
        let mut owned = Vec::new();
        for InventoryBox { name, stopped } in boxes {
            if let Some(id) = owned_id(&prefix, &name) {
                let last_used = if stopped && is_session_box_id(id) {
                    session_box::last_used(usage.as_deref(), &name).await
                } else {
                    SystemTime::UNIX_EPOCH
                };
                owned.push((last_used, name, id, stopped));
            }
        }
        owned.sort_unstable_by(|a, b| b.cmp(a));
        for (last_used, name, id, stopped) in owned {
            if is_session_box_id(id)
                && session_box_enabled
                && stopped_boxes.len() < limits.stopped_session_boxes
                && stopped
            {
                stopped_boxes.insert(name, last_used);
                continue;
            }
            let result = backend.remove(&name).await;
            let outcome = if result.is_ok() {
                "reaped"
            } else {
                "reap_failed"
            };
            tracing::info!(lease_id = %id, outcome, "startup reconciliation");
            result.map_err(ReconcileError::Remove)?;
        }
        let session_box_usage = match usage {
            Some(directory) if session_box_enabled => {
                if tokio::fs::create_dir_all(&directory).await.is_ok() {
                    session_box::prune_usage(&directory, &prefix, &stopped_boxes).await;
                    Some(directory)
                } else {
                    tracing::warn!("session box last-use directory is unavailable");
                    None
                }
            }
            None if session_box_enabled && !cfg!(test) => {
                tracing::warn!("session box last-use directory is unavailable");
                None
            }
            _ => None,
        };
        let leases = Arc::new(Self {
            backend,
            prefix,
            incarnation: Uuid::new_v4(),
            limits,
            reservations: Mutex::default(),
            stopping: CancellationToken::new(),
            warm_changed: Notify::new(),
            capacity_changed: Notify::new(),
            warm_task: Mutex::default(),
            reconcile_task: Mutex::default(),
            stopped_boxes: Mutex::new(stopped_boxes),
            session_box_usage,
            session_box_usage_warned: std::sync::Once::new(),
            session_host,
        });
        if leases.limits.warm_slots != 0 {
            let worker = Arc::clone(&leases);
            *leases.warm_task.lock().await = Some(tokio::spawn(worker.maintain_warm()));
        }
        let worker = Arc::clone(&leases);
        *leases.reconcile_task.lock().await = Some(tokio::spawn(worker.maintain_reconciliation()));
        Ok(leases)
    }

    pub async fn create(
        self: &Arc<Self>,
        request: CreateLease,
        request_started: Instant,
    ) -> Result<PendingLease, CreateError> {
        self.create_with_id(request, request_started, Uuid::now_v7())
            .await
    }

    pub async fn create_with_id(
        self: &Arc<Self>,
        request: CreateLease,
        request_started: Instant,
        id: Uuid,
    ) -> Result<PendingLease, CreateError> {
        self.create_inner(request, request_started, id, None).await
    }

    async fn create_inner(
        self: &Arc<Self>,
        mut request: CreateLease,
        request_started: Instant,
        id: Uuid,
        key: Option<SessionBoxKey>,
    ) -> Result<PendingLease, CreateError> {
        if is_session_box_id(id) {
            return Err(CreateError::Invalid);
        }
        let shape = self.validate(&request)?;
        let reserved_at = Instant::now();
        let prepare_ms = if request.heartbeat_ms.is_some() {
            MAX_LEASE_PREPARATION_MS
        } else {
            0
        };
        let maximum = self.limits.lifetime_ms.saturating_add(prepare_ms);
        let lifetime_end = reserved_at
            .checked_add(Duration::from_millis(request.lifetime_ms.min(maximum)))
            .ok_or(CreateError::Invalid)?;
        let hard_deadline = request_started
            .checked_add(Duration::from_millis(request.remaining_deadline_ms))
            .map_or(lifetime_end, |deadline| lifetime_end.min(deadline));
        if hard_deadline <= reserved_at {
            return Err(CreateError::Revoked);
        }
        let persistent = key.is_some();
        let cold_name = key.as_ref().map_or_else(
            || format!("{}{id}", self.prefix),
            |key| self.session_name(request.application_id, key),
        );
        let (mut reservations, warm, generation) = self
            .reserve(&shape, id, &cold_name, hard_deadline, !persistent)
            .await?;
        let (name, waiting) =
            warm.map_or((cold_name, None), |(name, running)| (name, Some(running)));
        let identity = LeaseIdentity {
            launcher_incarnation: self.incarnation,
            lease_id: id,
            application_id: request.application_id,
            run_id: request.run_id,
            fence: request.fence,
        };
        let spec = BoxSpec {
            name,
            shape,
            network_hosts: std::mem::take(&mut request.network_hosts),
        };
        let lease = Arc::new(Lease {
            session_box: key
                .map(|key| session_box::SessionBox::new(self.backend.policy_domain(), &spec, key)),
            retain: OnceLock::new(),
            stopped: OnceLock::new(),
            removed: OnceLock::new(),
            cleanup_attempted: CancellationToken::new(),
            spec,
            created: Arc::new(CreatedLease {
                identity,
                attachment: Uuid::new_v4(),
                execution_token: LeaseToken::new(rand::random()),
            }),
            reserved_at,
            hard_deadline,
            run_deadline: OnceLock::new(),
            expiry: watch::Sender::new(Some(if persistent {
                hard_deadline.min(request_started + Duration::from_millis(MAX_LEASE_PREPARATION_MS))
            } else {
                hard_deadline
            })),
            finished: CancellationToken::new(),
            workspace: Mutex::new(WorkspaceState::Fresh),
        });
        reservations.cpu_millis += lease.spec.shape.cpu_millis;
        reservations.memory_mib += lease.spec.shape.memory_mib;
        reservations.leases.insert(
            id,
            Reservation {
                lease: Arc::clone(&lease),
                attachment: None,
                attached: false,
                quarantined: false,
            },
        );
        drop(reservations);

        let (ready, receiver) = oneshot::channel();
        tokio::spawn(Arc::clone(self).run(Arc::clone(&lease), ready, waiting, generation));
        Ok(PendingLease {
            lease,
            ready: receiver,
            heartbeat_ms: request.heartbeat_ms,
            delivered: false,
        })
    }

    fn validate(&self, request: &CreateLease) -> Result<BoxShape, CreateError> {
        if request.application_id.is_nil()
            || request.run_id.is_nil()
            || request.fence <= 0
            || request.lifetime_ms == 0
            || (request.heartbeat_ms.is_none() && request.lifetime_ms > self.limits.lifetime_ms)
            || request.remaining_deadline_ms == 0
            || request.heartbeat_ms == Some(0)
            || (!self.limits.named_network && !request.network_hosts.is_empty())
            || !crate::network::valid_hosts(&request.network_hosts)
        {
            return Err(CreateError::Invalid);
        }
        self.box_shape(
            &request.template_digest,
            request.cpu_millis,
            request.memory_mib,
        )
        .ok_or(CreateError::Invalid)
    }

    fn box_shape(&self, digest: &str, cpu_millis: u32, memory_mib: u32) -> Option<BoxShape> {
        let template = TemplateDigest::parse(digest)
            .filter(|digest| self.limits.templates.contains(digest))?;
        let (cpu_millis, memory_mib) = self.backend.resources(cpu_millis, memory_mib)?;
        if !(1..=self.limits.cpu_millis).contains(&cpu_millis)
            || !(1..=self.limits.memory_mib).contains(&memory_mib)
        {
            return None;
        }
        Some(BoxShape {
            template,
            cpu_millis,
            memory_mib,
        })
    }

    pub async fn health(&self) -> Health {
        let stopped = self.stopped_boxes.lock().await.len();
        let reservations = self.reservations.lock().await;
        let usable = reservations.warm.waiting();
        let usage = reservations.warm.charged(reservations.usage(), false);
        let charged = reservations.warm.charged(reservations.usage(), true);
        let quarantined = reservations
            .leases
            .values()
            .filter(|entry| entry.quarantined)
            .count()
            + reservations.warm.quarantined()
            + reservations.orphans.len();
        Health {
            capacity: patina_contracts::admin::BoxHostSample {
                host: self
                    .session_host
                    .clone()
                    .unwrap_or_else(|| self.incarnation.to_string()),
                incarnation: self.incarnation,
                active: reservations
                    .leases
                    .values()
                    .filter(|entry| entry.attached && !entry.quarantined)
                    .count(),
                preparing: reservations
                    .leases
                    .values()
                    .filter(|entry| !entry.attached && !entry.quarantined)
                    .count(),
                reserved_slots: charged.slots,
                max_slots: self.limits.slots,
                reserved_cpu_millis: charged.cpu_millis,
                max_cpu_millis: self.limits.cpu_millis,
                reserved_memory_mib: charged.memory_mib,
                max_memory_mib: self.limits.memory_mib,
                warm_ready: usable,
                warm_filling: reservations.warm.filling(),
                warm_target: self.limits.warm_slots,
                quarantined,
                stopped,
                stopped_limit: self.limits.stopped_session_boxes,
            },
            launcher_incarnation: self.incarnation,
            session_box_host: self.session_host.clone(),
            stopped_session_box_limit: self.limits.stopped_session_boxes,
            reserved_slots: reservations.leases.len(),
            free_slots: self.limits.slots.saturating_sub(usage.slots),
            free_cpu_millis: self.limits.cpu_millis.saturating_sub(usage.cpu_millis),
            free_memory_mib: self.limits.memory_mib.saturating_sub(usage.memory_mib),
            max_lifetime_ms: self.limits.lifetime_ms,
            deadline_limited: true,
            renewable: true,
            named_network: self.limits.named_network,
            warm_slots: usable,
            quarantined_slots: quarantined,
        }
    }

    pub async fn renew(&self, id: Uuid, request: RenewLease) -> Result<RenewedLease, RenewError> {
        if request.extend_ms == 0 || request.remaining_run_ms == Some(0) {
            return Err(RenewError::Invalid);
        }
        let reservations = self.reservations.lock().await;
        let lease = &reservations
            .leases
            .get(&id)
            .ok_or(RenewError::Missing)?
            .lease;
        let identity = LeaseIdentity {
            launcher_incarnation: request.launcher_incarnation,
            lease_id: id,
            application_id: request.application_id,
            run_id: request.run_id,
            fence: request.fence,
        };
        if identity != lease.created.identity {
            return Err(RenewError::Stale);
        }
        lease.renew(
            request.extend_ms,
            request.remaining_run_ms,
            self.limits.lifetime_ms,
        )
    }

    pub async fn delete_lease(&self, id: Uuid) -> Result<(), WorkspaceError> {
        let Some((lease, created)) = self.reservations.lock().await.leases.get(&id).map(|entry| {
            (
                Arc::clone(&entry.lease),
                entry.attached || entry.attachment.is_some(),
            )
        }) else {
            return Ok(());
        };
        lease.revoke("deleted");
        // The worker samples health after DELETE. Wait for release or quarantine,
        // but let an ambiguous in-flight create finish in the background.
        if created || lease.session_box.is_some() {
            tokio::select! {
                () = lease.cleanup_attempted.cancelled() => {}
                () = lease.finished.cancelled() => {}
            }
            if lease.session_box.is_some() && lease.removed.get().is_none() {
                return Err(WorkspaceError::Backend);
            }
        }
        Ok(())
    }

    pub async fn attach(
        &self,
        id: Uuid,
        reference: Uuid,
        upgrade: OnUpgrade,
    ) -> Result<(), AttachError> {
        let mut reservations = self.reservations.lock().await;
        let entry = reservations
            .leases
            .get_mut(&id)
            .ok_or(AttachError::Missing)?;
        if self.stopping.is_cancelled()
            || entry.lease.created.attachment != reference
            || !entry.lease.is_live()
        {
            return Err(AttachError::Missing);
        }
        entry
            .attachment
            .take()
            .ok_or(AttachError::Claimed)?
            .send(upgrade)
            .map_err(|_| AttachError::Missing)?;
        entry.attached = true;
        Ok(())
    }

    async fn workspace_lease(&self, id: Uuid) -> Result<Arc<Lease>, WorkspaceError> {
        let reservations = self.reservations.lock().await;
        let entry = reservations
            .leases
            .get(&id)
            .ok_or(WorkspaceError::Missing)?;
        if self.stopping.is_cancelled() || entry.lease.is_revoked() {
            return Err(WorkspaceError::Missing);
        }
        if !entry.attached {
            return Err(WorkspaceError::State);
        }
        Ok(Arc::clone(&entry.lease))
    }

    pub async fn import_workspace(&self, id: Uuid, archive: &[u8]) -> Result<(), WorkspaceError> {
        if archive.len() > patina_execution::workspace::MAX_WORKSPACE_BYTES {
            return Err(WorkspaceError::Limit);
        }
        let lease = self.workspace_lease(id).await?;
        let mut state = lease
            .workspace
            .try_lock()
            .map_err(|_| WorkspaceError::State)?;
        if *state != WorkspaceState::Fresh {
            return Err(WorkspaceError::State);
        }
        *state = WorkspaceState::Importing;
        tokio::select! {
            biased;
            () = lease.until_revoked() => return Err(WorkspaceError::Missing),
            result = self.backend.import_workspace(&lease.spec.name, archive) => result?,
        }
        *state = WorkspaceState::Imported;
        Ok(())
    }

    pub async fn export_workspace(&self, id: Uuid) -> Result<Vec<u8>, WorkspaceError> {
        let lease = self.workspace_lease(id).await?;
        let mut state = lease
            .workspace
            .try_lock()
            .map_err(|_| WorkspaceError::State)?;
        // The worker checkpoints the workspace after box mutations and saves it again at the end.
        if !matches!(*state, WorkspaceState::Imported | WorkspaceState::Exported) {
            return Err(WorkspaceError::State);
        }
        let archive = tokio::select! {
            biased;
            () = lease.until_revoked() => return Err(WorkspaceError::Missing),
            result = self.backend.export_workspace(&lease.spec.name) => result?,
        };
        *state = WorkspaceState::Exported;
        Ok(archive)
    }

    async fn run(
        self: Arc<Self>,
        lease: Arc<Lease>,
        ready: oneshot::Sender<Result<(), CreateError>>,
        waiting: Option<RunningBox>,
        generation: u64,
    ) {
        match self.serve_lease(&lease, ready, waiting, generation).await {
            BoxCleanup::Remove => {
                if lease.retain.get().is_some() && self.stop_session_box(&lease).await {
                    let _ = lease.stopped.set(());
                } else {
                    self.cleanup(&lease).await;
                }
            }
            BoxCleanup::QuarantineWarm => self.quarantine_waiter(&lease, generation).await,
        }
        lease.finished.cancel();
    }

    async fn serve_lease(
        &self,
        lease: &Lease,
        ready: oneshot::Sender<Result<(), CreateError>>,
        waiting: Option<RunningBox>,
        generation: u64,
    ) -> BoxCleanup {
        lease.expire_if_due();
        if lease.is_revoked() {
            let _ = ready.send(Err(CreateError::Revoked));
            return BoxCleanup::Remove;
        }
        let create = self.provide_box(lease, waiting);
        tokio::pin!(create);
        let box_result = tokio::select! {
            biased;
            () = lease.until_revoked() => {
                let _ = ready.send(Err(CreateError::Revoked));
                // The backend may still create a box. Settle create before removing by name.
                let result = create.await;
                self.warm_after(generation).await;
                return result.err().unwrap_or(BoxCleanup::Remove);
            }
            result = &mut create => result,
        };
        self.warm_after(generation).await;
        let running = match box_result {
            Ok(running) => running,
            Err(cleanup) => {
                lease.revoke("create_failed");
                let _ = ready.send(Err(CreateError::Backend));
                return cleanup;
            }
        };
        if running.exited.is_cancelled() {
            lease.revoke("backend_exited");
        }
        let (attach, receiver) = oneshot::channel();
        if let Some(entry) = self
            .reservations
            .lock()
            .await
            .leases
            .get_mut(&lease.created.identity.lease_id)
        {
            entry.attachment = Some(attach);
        }
        if ready.send(Ok(())).is_err() {
            lease.revoke("control_disconnected");
        }
        tokio::select! {
            biased;
            () = lease.until_revoked() => {}
            () = running.exited.cancelled() => lease.revoke("backend_exited"),
            outcome = async {
                match receiver.await {
                    Ok(upgrade) => attachment::serve(
                        &*self.backend,
                        &lease.spec.name,
                        &lease.created,
                        lease.hard_deadline,
                        upgrade,
                    ).await,
                    Err(_) => "attachment_closed",
                }
            } => lease.revoke(outcome),
        }
        BoxCleanup::Remove
    }

    async fn cleanup(&self, lease: &Lease) {
        drop(lease.workspace.lock().await);
        let id = lease.created.identity.lease_id;
        let mut retry = false;
        loop {
            let last_attempt = retry && self.stopping.is_cancelled();
            if self.backend.remove(&lease.spec.name).await.is_ok() {
                if lease.session_box.is_some() {
                    let mut stopped = self.stopped_boxes.lock().await;
                    self.forget_stopped(&mut stopped, &lease.spec.name).await;
                }
                let mut reservations = self.reservations.lock().await;
                self.release_reservation(&mut reservations, lease);
                let _ = lease.removed.set(());
                lease.cleanup_attempted.cancel();
                tracing::info!(
                    lease_id = %id,
                    outcome = "removed",
                    elapsed = ?lease.reserved_at.elapsed(),
                    "lease cleanup"
                );
                return;
            }
            if let Some(entry) = self.reservations.lock().await.leases.get_mut(&id) {
                entry.quarantined = true;
            }
            lease.cleanup_attempted.cancel();
            tracing::warn!(
                lease_id = %id,
                outcome = "quarantined",
                elapsed = ?lease.reserved_at.elapsed(),
                "lease cleanup"
            );
            if last_attempt {
                return;
            }
            retry = true;
            tokio::select! {
                () = sleep(RETRY_INTERVAL) => {}
                () = self.stopping.cancelled() => {}
            }
        }
    }

    async fn maintain_reconciliation(self: Arc<Self>) {
        loop {
            tokio::select! {
                biased;
                () = self.stopping.cancelled() => break,
                () = sleep(RECONCILE_INTERVAL) => self.reconcile_orphans().await,
            }
        }
    }

    async fn reconcile_orphans(&self) {
        let stopped = self.stopped_boxes.lock().await;
        let Ok(names) = self.backend.list().await else {
            return;
        };
        let candidates = {
            let mut reservations = self.reservations.lock().await;
            let mut observed = HashSet::new();
            let mut candidates = Vec::new();
            for name in names {
                let Some(id) = owned_id(&self.prefix, &name) else {
                    continue;
                };
                if !stopped.contains_key(&name)
                    && !reservations.references_name(&name)
                    && observed.insert(name.clone())
                    && reservations.orphans.contains(&name)
                {
                    candidates.push((name, id));
                }
            }
            if !reservations.orphans.is_subset(&observed) {
                self.warm_changed.notify_one();
                self.capacity_changed.notify_waiters();
            }
            reservations.orphans = observed;
            candidates
        };
        drop(stopped);
        for (name, id) in candidates {
            if self.stopping.is_cancelled() {
                break;
            }
            if self.backend.remove(&name).await.is_ok() {
                self.reservations.lock().await.orphans.remove(&name);
                self.warm_changed.notify_one();
                self.capacity_changed.notify_waiters();
                tracing::info!(lease_id = %id, outcome = "orphan_reaped", "runtime reconciliation");
            } else {
                tracing::warn!(
                    lease_id = %id,
                    outcome = "orphan_remove_failed",
                    "runtime reconciliation"
                );
            }
        }
    }

    pub async fn shutdown(&self) -> Result<(), ReconcileError> {
        let leases = {
            let reservations = self.reservations.lock().await;
            let leases: Vec<_> = reservations
                .leases
                .values()
                .map(|entry| {
                    entry.lease.revoke("shutdown");
                    Arc::clone(&entry.lease)
                })
                .collect();
            self.stopping.cancel();
            self.warm_changed.notify_one();
            self.capacity_changed.notify_waiters();
            leases
        };
        for lease in leases {
            lease.finished.cancelled().await;
        }
        let warm_task = self.warm_task.lock().await.take();
        let warm_stopped = match warm_task {
            Some(task) => task.await.is_ok(),
            None => true,
        };
        let reconcile_task = self.reconcile_task.lock().await.take();
        let reconciliation_stopped = match reconcile_task {
            Some(task) => task.await.is_ok(),
            None => true,
        };
        self.shutdown_warm().await;
        let reservations = self.reservations.lock().await;
        if warm_stopped
            && reconciliation_stopped
            && reservations.leases.is_empty()
            && reservations.warm.is_empty()
            && reservations.orphans.is_empty()
        {
            Ok(())
        } else {
            Err(ReconcileError::Shutdown)
        }
    }
}

pub(crate) fn owned_id(prefix: &str, name: &str) -> Option<Uuid> {
    let suffix = name.strip_prefix(prefix)?;
    let id = Uuid::parse_str(suffix).ok()?;
    (id.get_version_num() == 7
        && id.get_variant() == Variant::RFC4122
        && id.hyphenated().to_string() == suffix)
        .then_some(id)
}
