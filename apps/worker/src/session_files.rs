use std::collections::{BTreeMap, HashSet};

use hyper::body::Bytes;
use patina_contracts::{
    ApplicationId,
    v1::{SESSION_FILE_MAX_BYTES, SessionFilePath},
};
use patina_execution::workspace::{self, ArchiveError, Builder, WORKSPACE, WORKSPACE_LISTING};
use patina_object_store::ObjectStore;
use patina_store::{
    StoreError,
    execution::RunFence,
    session_files::{
        WorkspaceSnapshot, WorkspaceStored, WorkspaceWrite, abandoned_uploads, load_run_workspace,
        next_session_file_cleanup, prepare_workspace_upload, record_session_workspace,
        session_file_prefix,
    },
};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use thiserror::Error;
use tokio::time::{Instant, timeout_at};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use patina_worker::launcher::{LauncherError, capacity::ReadyBox};

#[cfg(test)]
mod tests;

#[derive(Debug, Error)]
pub(crate) enum WorkspaceError {
    #[error(transparent)]
    Archive(#[from] ArchiveError),
    #[error(transparent)]
    Launcher(#[from] LauncherError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("session file could not be transferred")]
    Object,
    #[error("workspace saving stopped")]
    Stopped,
}

pub(crate) async fn import(
    pool: &PgPool,
    run: RunFence,
    objects: &dyn ObjectStore,
    ready: &ReadyBox,
    deadline: Instant,
) -> Result<Option<WorkspaceSnapshot>, WorkspaceError> {
    let Some(snapshot) = load_run_workspace(pool, run).await? else {
        return Ok(None);
    };
    ready
        .restore_workspace(deadline, load_archive(objects, &snapshot))
        .await?;
    Ok(Some(snapshot))
}

async fn load_archive(
    objects: &dyn ObjectStore,
    snapshot: &WorkspaceSnapshot,
) -> Result<Bytes, WorkspaceError> {
    let mut archive = Builder::default();
    for file in &snapshot.files {
        let Some(bytes) = objects
            .get(&file.object_key)
            .await
            .map_err(|_| WorkspaceError::Object)?
        else {
            return Err(WorkspaceError::Object);
        };
        let digest: [u8; 32] = Sha256::digest(&bytes).into();
        if bytes.len() > SESSION_FILE_MAX_BYTES
            || usize::try_from(file.size) != Ok(bytes.len())
            || file.sha256 != digest
        {
            return Err(WorkspaceError::Object);
        }
        archive.append(&format!("{WORKSPACE}/{}", file.path), &bytes)?;
    }
    Ok(archive.finish().into())
}

struct Export<'a> {
    files: BTreeMap<String, &'a [u8]>,
    listed: HashSet<&'a str>,
    reserved_skill_path: bool,
}

impl Export<'_> {
    fn is_exact(&self) -> bool {
        !self.reserved_skill_path
            && self
                .listed
                .iter()
                .all(|path| self.files.contains_key(*path))
    }
}

fn keep_path(path: &str) -> Option<SessionFilePath> {
    (!workspace::excluded(path) && !SessionFilePath::has_reserved_root(path))
        .then(|| SessionFilePath::try_from(path.to_owned()).ok())
        .flatten()
}

fn read_export(archive: &[u8]) -> Result<Export<'_>, ArchiveError> {
    let mut files = BTreeMap::new();
    let mut listing = None;
    workspace::read(archive, |entry| {
        if listing.is_some() {
            return Err(ArchiveError::Invalid);
        }
        let Some(path) = entry.path.as_deref() else {
            return Ok(());
        };
        if path == WORKSPACE_LISTING {
            if !entry.regular || (!entry.data.is_empty() && !entry.data.ends_with(&[0])) {
                return Err(ArchiveError::Invalid);
            }
            listing = Some(entry.data);
        } else if entry.regular
            && let Some(path) = workspace::relative_path(path)
            && keep_path(path).is_some()
            && files.insert(path.to_owned(), entry.data).is_some()
        {
            return Err(ArchiveError::Invalid);
        }
        Ok(())
    })?;
    let listing = listing.ok_or(ArchiveError::Invalid)?;
    let mut listed = HashSet::new();
    let mut reserved_skill_path = false;
    let names = listing.strip_suffix(&[0]).unwrap_or(listing);
    for name in names
        .split(|&byte| byte == 0)
        .filter(|_| !listing.is_empty())
    {
        if name.is_empty() {
            return Err(ArchiveError::Invalid);
        }
        if let Some(path) = std::str::from_utf8(name)
            .ok()
            .and_then(workspace::relative_path)
        {
            if keep_path(path).is_some() {
                listed.insert(path);
            } else if SessionFilePath::has_reserved_root(path)
                && !SessionFilePath::has_results_root(path)
            {
                reserved_skill_path = true;
            }
        }
    }
    if files.keys().any(|path| !listed.contains(path.as_str())) {
        return Err(ArchiveError::Invalid);
    }
    Ok(Export {
        files,
        listed,
        reserved_skill_path,
    })
}

struct Change<'a> {
    path: SessionFilePath,
    bytes: &'a [u8],
    digest: [u8; 32],
}

fn difference<'a>(
    export: Export<'a>,
    snapshot: &WorkspaceSnapshot,
) -> (Vec<Change<'a>>, Vec<SessionFilePath>, Vec<SessionFilePath>) {
    let old: BTreeMap<_, _> = snapshot
        .files
        .iter()
        .map(|file| (file.path.as_str(), file))
        .collect();
    let removed = old
        .keys()
        .filter(|&&path| !export.listed.contains(path))
        .filter_map(|path| keep_path(path))
        .collect();
    let mut too_large = Vec::new();
    let changed = export
        .files
        .into_iter()
        .filter_map(|(path, bytes)| {
            let digest: [u8; 32] = Sha256::digest(bytes).into();
            if old
                .get(path.as_str())
                .is_some_and(|file| file.sha256 == digest)
            {
                return None;
            }
            let path = keep_path(&path)?;
            if bytes.len() > SESSION_FILE_MAX_BYTES {
                too_large.push(path);
                return None;
            }
            Some(Change {
                path,
                bytes,
                digest,
            })
        })
        .collect();
    (changed, removed, too_large)
}

pub(crate) async fn save(
    pool: &PgPool,
    run: RunFence,
    objects: &dyn ObjectStore,
    ready: &ReadyBox,
    snapshot: &WorkspaceSnapshot,
    stop: &CancellationToken,
    deadline: Instant,
) -> bool {
    save_with_cache_status(pool, run, objects, ready, snapshot, stop, deadline)
        .await
        .is_some()
}

pub(crate) async fn save_with_cache_status(
    pool: &PgPool,
    run: RunFence,
    objects: &dyn ObjectStore,
    ready: &ReadyBox,
    snapshot: &WorkspaceSnapshot,
    stop: &CancellationToken,
    deadline: Instant,
) -> Option<bool> {
    if stop.is_cancelled() {
        return None;
    }
    let Ok(archive) = ready.export_workspace(deadline).await else {
        tracing::warn!("workspace_not_saved");
        return None;
    };
    save_archive(pool, run, objects, &archive, snapshot, stop, deadline).await
}

async fn save_archive(
    pool: &PgPool,
    run: RunFence,
    objects: &dyn ObjectStore,
    archive: &[u8],
    snapshot: &WorkspaceSnapshot,
    stop: &CancellationToken,
    deadline: Instant,
) -> Option<bool> {
    let mut staged = Vec::new();
    let result = save_inner(
        pool,
        run,
        objects,
        archive,
        snapshot,
        stop,
        deadline,
        &mut staged,
    )
    .await;
    let (saved, discard) = match result {
        Ok((saved, exact)) => {
            log_saved(&saved);
            (
                Some(exact && !saved.during_job && saved.dropped.is_empty()),
                saved.discard,
            )
        }
        Err(error) => {
            tracing::warn!("workspace_not_saved");
            // After a database error, commit may have succeeded. Keep staged
            // keys for session prefix cleanup instead of deleting a referenced object.
            if matches!(error, WorkspaceError::Store(_)) {
                return None;
            }
            (None, staged)
        }
    };
    for key in discard {
        if stop.is_cancelled() || Instant::now() >= deadline {
            break;
        }
        if matches!(timeout_at(deadline, objects.delete(&key)).await, Ok(Ok(()))) {
            // Only successful PUTs enter discard. A timed-out PUT may still arrive.
            if patina_store::session_files::forget_upload(
                pool,
                run.application_id.0,
                snapshot.session.0,
                &key,
            )
            .await
            .is_err()
            {
                tracing::warn!("workspace discard acknowledgement failed");
            }
        }
    }
    saved
}

fn log_saved(saved: &WorkspaceStored) {
    tracing::info!(
        during_job = saved.during_job,
        stored = saved.stored,
        removed = saved.removed,
        dropped = saved.dropped.len(),
        "workspace_saved"
    );
}

#[expect(
    clippy::too_many_arguments,
    reason = "uses the run's fence, lease, object store and stop budget"
)]
async fn save_inner(
    pool: &PgPool,
    run: RunFence,
    objects: &dyn ObjectStore,
    archive: &[u8],
    snapshot: &WorkspaceSnapshot,
    stop: &CancellationToken,
    deadline: Instant,
    staged: &mut Vec<String>,
) -> Result<(WorkspaceStored, bool), WorkspaceError> {
    let export = read_export(archive)?;
    let exact = export.is_exact()
        && !snapshot
            .files
            .iter()
            .any(|file| SessionFilePath::has_reserved_root(&file.path));
    let (changed, removed, too_large) = difference(export, snapshot);
    let should_stop = || stop.is_cancelled() || Instant::now() >= deadline;
    if should_stop() {
        return Err(WorkspaceError::Stopped);
    }
    let prefix = session_file_prefix(run.application_id, snapshot.session);
    let mut written = Vec::with_capacity(changed.len());
    for change in changed {
        let id = Uuid::now_v7();
        if should_stop() || !prepare_workspace_upload(pool, run, snapshot.session, &[id]).await? {
            return Err(WorkspaceError::Stopped);
        }
        let key = format!("{prefix}{id}");
        // Cancellation can arrive while the intent transaction is blocked.
        // Once PUT has been polled, only storage can resolve its outcome.
        let mut started = false;
        tokio::select! {
            biased;
            () = stop.cancelled() => {
                if !started {
                    patina_store::session_files::forget_upload(
                        pool, run.application_id.0, snapshot.session.0, &key,
                    ).await?;
                }
                return Err(WorkspaceError::Stopped);
            },
            result = timeout_at(deadline, async {
                started = true;
                objects.put(&key, Bytes::copy_from_slice(change.bytes)).await
            }) => {
                if !matches!(result, Ok(Ok(()))) {
                    return Err(WorkspaceError::Object);
                }
            }
        }
        staged.push(key);
        written.push(WorkspaceWrite {
            path: change.path,
            object_id: id,
            size: change.bytes.len(),
            sha256: change.digest,
        });
    }
    record_session_workspace(
        pool,
        run,
        snapshot.session,
        written,
        &removed,
        too_large,
        should_stop,
    )
    .await?
    .map(|saved| (saved, exact))
    .ok_or(WorkspaceError::Stopped)
}

pub(crate) async fn clean_prefixes(
    pool: &PgPool,
    application: Option<ApplicationId>,
    objects: &dyn ObjectStore,
    limit: u32,
) -> Result<(), StoreError> {
    for upload in abandoned_uploads(pool, application, limit).await? {
        if matches!(objects.exists(&upload.object_key).await, Ok(true))
            && objects.delete(&upload.object_key).await.is_ok()
        {
            upload.finish(pool).await?;
        }
    }
    let mut after = None;
    for _ in 0..limit {
        let Some(cleanup) = next_session_file_cleanup(pool, application, after).await? else {
            break;
        };
        after = Some(cleanup.session_id());
        if objects.delete_prefix(&cleanup.prefix()).await.is_err() {
            tracing::warn!("session file prefix could not be removed");
            continue;
        }
        cleanup.finish().await?;
    }
    Ok(())
}
