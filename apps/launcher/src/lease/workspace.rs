use std::sync::Arc;

use uuid::Uuid;

use super::{Lease, Leases};
use crate::backend::BackendError;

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
pub(super) enum WorkspaceState {
    Fresh,
    Importing,
    Imported,
    Exported,
}

impl Leases {
    pub(super) async fn workspace_lease(&self, id: Uuid) -> Result<Arc<Lease>, WorkspaceError> {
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
}
