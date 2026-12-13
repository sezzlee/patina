use std::{
    collections::HashMap,
    env, fs,
    path::{Path, PathBuf},
    sync::OnceLock,
    time::SystemTime,
};

use sha2::{Digest, Sha256};

use super::{
    BackendError, BoxSpec, CreateError, Instant, Lease, Leases, PendingLease, Reservations,
    RunningBox, Uuid, WorkspaceError, WorkspaceState, owned_id,
};
use patina_execution::launcher::{SessionBoxKey, is_session_box_id};

pub(super) struct SessionBox {
    pub policy_digest: String,
    previous_policy: Option<String>,
    pub restarted: OnceLock<()>,
}

impl SessionBox {
    pub fn new(kit: &str, spec: &BoxSpec, key: SessionBoxKey) -> Self {
        let mut hash = Sha256::new();
        for item in [kit, spec.shape.template.as_str()] {
            hash.update(item.as_bytes());
            hash.update([0]);
        }
        hash.update(spec.shape.cpu_millis.to_be_bytes());
        hash.update(spec.shape.memory_mib.to_be_bytes());
        let mut hosts = spec.network_hosts.clone();
        hosts.sort_unstable();
        for host in hosts {
            hash.update(host.as_bytes());
            hash.update([0]);
        }
        Self {
            policy_digest: hash.finalize().iter().fold(
                String::with_capacity(64),
                |mut hex, byte| {
                    use std::fmt::Write;
                    let _ = write!(hex, "{byte:02x}");
                    hex
                },
            ),
            previous_policy: key.previous_policy,
            restarted: OnceLock::new(),
        }
    }
}

pub(super) fn host_id(prefix: &str) -> Option<String> {
    if cfg!(test) {
        return Some(format!("{prefix}/test"));
    }
    let host = env::var("LAUNCHER_SESSION_BOX_HOST")
        .ok()
        .or_else(|| fs::read_to_string("/etc/machine-id").ok())?;
    let host = host.trim();
    (!host.is_empty()
        && host.len() <= 100
        && host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')))
    .then(|| format!("{prefix}/{host}"))
}

pub(super) fn usage_directory() -> Option<PathBuf> {
    (!cfg!(test))
        .then(|| env::var_os("XDG_STATE_HOME"))
        .flatten()
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .map(|path| path.join("launcher-session-box-usage"))
}

pub(super) async fn last_used(directory: Option<&Path>, name: &str) -> SystemTime {
    let Some(directory) = directory else {
        return SystemTime::UNIX_EPOCH;
    };
    tokio::fs::metadata(directory.join(name))
        .await
        .and_then(|metadata| metadata.modified())
        .unwrap_or(SystemTime::UNIX_EPOCH)
}

pub(super) async fn prune_usage(
    directory: &Path,
    prefix: &str,
    stopped: &HashMap<String, SystemTime>,
) {
    let Ok(mut entries) = tokio::fs::read_dir(directory).await else {
        return;
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        let name = entry.file_name();
        if let Some(name) = name.to_str()
            && owned_id(prefix, name).is_some_and(is_session_box_id)
            && !stopped.contains_key(name)
        {
            let _ = tokio::fs::remove_file(entry.path()).await;
        }
    }
}

impl Leases {
    pub(super) fn session_name(&self, application: Uuid, key: &SessionBoxKey) -> String {
        key.name(&self.prefix, application)
    }

    pub(crate) async fn create_session(
        self: &std::sync::Arc<Self>,
        request: super::CreateLease,
        key: SessionBoxKey,
        started: Instant,
        id: Uuid,
    ) -> Result<PendingLease, CreateError> {
        if self.session_host.is_none()
            || self.limits.stopped_session_boxes == 0
            || request.heartbeat_ms.is_none_or(|ms| ms > 60_000)
            || key.session_id.is_nil()
            || key.generation.get_version_num() != 4
        {
            return Err(CreateError::Invalid);
        }
        self.create_inner(request, started, id, Some(key)).await
    }

    pub(super) async fn provide_session_box(
        &self,
        lease: &Lease,
        session_box: &SessionBox,
    ) -> Result<RunningBox, BackendError> {
        let name = &lease.spec.name;
        {
            let mut stopped = self.stopped_boxes.lock().await;
            if stopped.contains_key(name) {
                if session_box.previous_policy.as_ref() == Some(&session_box.policy_digest)
                    && self.backend.is_stopped(name).await?
                {
                    self.forget_stopped(&mut stopped, name).await;
                    drop(stopped);
                    let running = self.backend.restart(&lease.spec).await?;
                    let _ = session_box.restarted.set(());
                    return Ok(running);
                }
                self.backend.remove(name).await?;
                self.forget_stopped(&mut stopped, name).await;
            }
            self.trim_stopped(&mut stopped).await?;
        }
        self.backend.create(&lease.spec).await
    }

    async fn trim_stopped(
        &self,
        stopped: &mut HashMap<String, SystemTime>,
    ) -> Result<(), BackendError> {
        while stopped.len() >= self.limits.stopped_session_boxes {
            let Some(name) = stopped
                .iter()
                .min_by_key(|(name, used)| (**used, *name))
                .map(|(name, _)| name.clone())
            else {
                break;
            };
            self.backend.remove(&name).await?;
            self.forget_stopped(stopped, &name).await;
        }
        Ok(())
    }

    pub(super) async fn stop_session_box(&self, lease: &Lease) -> bool {
        let mut stopped = self.stopped_boxes.lock().await;
        if self.trim_stopped(&mut stopped).await.is_err()
            || self.backend.stop(&lease.spec.name).await.is_err()
        {
            return false;
        }
        let name = &lease.spec.name;
        if let Some(directory) = &self.session_box_usage
            && tokio::fs::write(directory.join(name), []).await.is_err()
        {
            self.session_box_usage_warned
                .call_once(|| tracing::warn!("session box last-use time could not be persisted"));
        }
        stopped.insert(name.clone(), SystemTime::now());
        let mut reservations = self.reservations.lock().await;
        self.release_reservation(&mut reservations, lease);
        true
    }

    pub(super) async fn forget_stopped(
        &self,
        stopped: &mut HashMap<String, SystemTime>,
        name: &str,
    ) {
        if stopped.remove(name).is_some()
            && let Some(directory) = &self.session_box_usage
        {
            let _ = tokio::fs::remove_file(directory.join(name)).await;
        }
    }

    pub(super) fn release_reservation(&self, reservations: &mut Reservations, lease: &Lease) {
        reservations.leases.remove(&lease.created.identity.lease_id);
        reservations.cpu_millis -= lease.spec.shape.cpu_millis;
        reservations.memory_mib -= lease.spec.shape.memory_mib;
        self.warm_changed.notify_one();
        self.capacity_changed.notify_waiters();
    }

    pub(crate) async fn reuse_workspace(&self, id: Uuid) -> Result<(), WorkspaceError> {
        let lease = self.workspace_lease(id).await?;
        let mut workspace = lease
            .workspace
            .try_lock()
            .map_err(|_| WorkspaceError::State)?;
        if *workspace != WorkspaceState::Fresh
            || lease
                .session_box
                .as_ref()
                .is_none_or(|box_| box_.restarted.get().is_none())
        {
            return Err(WorkspaceError::State);
        }
        *workspace = WorkspaceState::Imported;
        Ok(())
    }

    pub(crate) async fn retain_session_box(&self, id: Uuid) -> Result<(), WorkspaceError> {
        let lease = self.workspace_lease(id).await?;
        let workspace = lease
            .workspace
            .try_lock()
            .map_err(|_| WorkspaceError::State)?;
        if *workspace != WorkspaceState::Exported || lease.session_box.is_none() {
            return Err(WorkspaceError::State);
        }
        if !lease.expiry.send_if_modified(|expiry| {
            if !expiry.is_some_and(|deadline| deadline > Instant::now()) {
                return false;
            }
            let _ = lease.retain.set(());
            *expiry = None;
            true
        }) {
            return Err(WorkspaceError::Missing);
        }
        drop(workspace);
        lease.finished.cancelled().await;
        lease.stopped.get().copied().ok_or(WorkspaceError::Backend)
    }

    pub(crate) async fn evict_session_box(&self, name: &str) -> Result<(), WorkspaceError> {
        if !owned_id(&self.prefix, name).is_some_and(is_session_box_id) {
            return Err(WorkspaceError::Missing);
        }
        let mut stopped = self.stopped_boxes.lock().await;
        let mut reservations = self.reservations.lock().await;
        if reservations.references_name(name) || reservations.orphans.contains(name) {
            return Err(WorkspaceError::State);
        }
        // Reserve the name while the daemon settles the removal.
        reservations.orphans.insert(name.to_owned());
        drop(reservations);
        let result = self.backend.remove(name).await;
        self.reservations.lock().await.orphans.remove(name);
        result?;
        self.forget_stopped(&mut stopped, name).await;
        self.capacity_changed.notify_waiters();
        Ok(())
    }
}
