use std::collections::BTreeMap;

use patina_contracts::v1::{DroppedFileReason, DroppedSessionFile};
use serde_json::json;

use super::{
    ApplicationId, FileObject, PgConnection, PgPool, SESSION_FILE_MAX_BYTES,
    SESSION_FILES_MAX_BYTES, SESSION_FILES_MAX_COUNT, SessionFilePath, SessionId, StoreError, Uuid,
    query, query_as, query_scalar, record_object, session_file_prefix,
};
use crate::{
    box_capacity::needs_box,
    run::fence::{RunFence, lock_run_fence},
};

const ACTIVE: &str = concat!(
    "SELECT s.id FROM run r
    JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
    JOIN profile_revision p ON (p.profile_id, p.revision) = (s.profile_id, s.profile_revision)
    WHERE r.application_id = $1 AND r.id = $2 AND r.fence = $3 AND r.status = 'running'
      AND r.lease_expires_at > clock_timestamp()
      AND (r.cancel_requested_at IS NULL OR EXISTS (SELECT FROM box_job j
           WHERE (j.application_id,j.run_id,j.fence)=(r.application_id,r.id,r.fence) AND j.final_status IS NULL))
      AND s.workflow_id IS NOT DISTINCT FROM r.workflow_id
      AND (r.workflow_id IS NULL OR EXISTS (SELECT FROM workflow w
           WHERE (w.application_id,w.id)=(r.application_id,r.workflow_id) AND w.rust_owned))
      AND s.deletion_requested_at IS NULL
      AND p.adapter = 'patina' AND ",
    needs_box!()
);

#[derive(sqlx::FromRow)]
pub struct WorkspaceFile {
    pub path: String,
    pub object_key: String,
    pub size: i32,
    pub sha256: Vec<u8>,
}

pub struct WorkspaceSnapshot {
    pub session: SessionId,
    pub files: Vec<WorkspaceFile>,
}

pub struct WorkspaceWrite {
    pub path: SessionFilePath,
    pub object_id: Uuid,
    pub size: usize,
    pub sha256: [u8; 32],
}

#[derive(Default)]
pub struct WorkspaceStored {
    pub during_job: bool,
    pub stored: usize,
    pub removed: usize,
    pub dropped: Vec<DroppedSessionFile>,
    pub discard: Vec<String>,
}

const DROPPED_FILES_LISTED: usize = 100;

pub async fn load_run_workspace(
    pool: &PgPool,
    run: RunFence,
) -> Result<Option<WorkspaceSnapshot>, StoreError> {
    let mut tx = pool.begin().await?;
    let Some(session) = active(&mut tx, run).await? else {
        return Ok(None);
    };
    let mut files = files(&mut tx, run.application_id, session).await?;
    files.retain(|file| !SessionFilePath::has_results_root(&file.path));
    tx.commit().await?;
    Ok(Some(WorkspaceSnapshot { session, files }))
}

/// Track any staged object even if the upload is interrupted before its row is written.
pub async fn prepare_workspace_upload(
    pool: &PgPool,
    run: RunFence,
    session: SessionId,
    ids: &[Uuid],
) -> Result<bool, StoreError> {
    let mut tx = pool.begin().await?;
    if active(&mut tx, run).await? != Some(session) {
        return Ok(false);
    }
    let prefix = session_file_prefix(run.application_id, session);
    let keys: Vec<_> = ids.iter().map(|id| format!("{prefix}{id}")).collect();
    super::track_prefix(&mut tx, run.application_id, session, &keys).await?;
    tx.commit().await?;
    Ok(true)
}

/// Publish the staged changes atomically with a final fence and cancellation check.
/// `too_large` lists changed files that were never uploaded because they exceed one file's size.
pub async fn record_session_workspace(
    pool: &PgPool,
    run: RunFence,
    session: SessionId,
    mut written: Vec<WorkspaceWrite>,
    removed: &[SessionFilePath],
    too_large: Vec<SessionFilePath>,
    should_stop: impl Fn() -> bool + Send,
) -> Result<Option<WorkspaceStored>, StoreError> {
    if should_stop() {
        return Ok(None);
    }
    let mut tx = pool.begin().await?;
    if active(&mut tx, run).await? != Some(session) {
        return Ok(None);
    }
    let discarded = remove_workspace_files(&mut tx, run.application_id, session, removed).await?;
    let mut saved = WorkspaceStored {
        removed: discarded.len(),
        discard: discarded,
        dropped: too_large
            .into_iter()
            .map(|path| DroppedSessionFile {
                path,
                reason: DroppedFileReason::FileTooLarge,
            })
            .collect(),
        ..WorkspaceStored::default()
    };
    let mut kept: BTreeMap<_, _> = files(&mut tx, run.application_id, session)
        .await?
        .into_iter()
        .map(|file| (file.path, (file.size, file.object_key)))
        .collect();
    let mut bytes: i64 = kept.values().map(|(size, _)| i64::from(*size)).sum();
    // Account for every shrink before allocating space to new files and growing rewrites.
    let grows = |write: &WorkspaceWrite| {
        !kept.get(write.path.as_str()).is_some_and(|(size, _)| {
            usize::try_from(*size).is_ok_and(|old_size| write.size <= old_size)
        })
    };
    written.sort_unstable_by(|a, b| {
        grows(a)
            .cmp(&grows(b))
            .then_with(|| a.path.as_str().cmp(b.path.as_str()))
    });
    for write in written {
        if should_stop() {
            return Ok(None);
        }
        let key = format!(
            "{}{}",
            session_file_prefix(run.application_id, session),
            write.object_id
        );
        let path = write.path.as_str();
        if SessionFilePath::has_reserved_root(path) {
            saved.discard.push(key);
            continue;
        }
        let before = kept.get(path);
        let old_size = before.map_or(0, |(size, _)| i64::from(*size));
        let size = i32::try_from(write.size).unwrap_or(i32::MAX);
        let next_bytes = bytes - old_size + i64::from(size);
        if let Some(reason) = refusal(&write, &kept, bytes, next_bytes) {
            saved.dropped.push(DroppedSessionFile {
                path: write.path,
                reason,
            });
            saved.discard.push(key);
            continue;
        }
        let object = FileObject {
            path: write.path,
            key,
            size,
        };
        if record_object(
            &mut tx,
            run.application_id,
            session,
            &object,
            &write.sha256,
            Some(run.run_id),
        )
        .await?
        .is_none()
        {
            return Ok(None);
        }
        if let Some((_, key)) = kept.insert(object.path.as_str().to_owned(), (size, object.key)) {
            saved.discard.push(key);
        }
        bytes = next_bytes;
        saved.stored += 1;
    }
    if active(&mut tx, run).await? != Some(session) || should_stop() {
        return Ok(None);
    }
    saved.during_job = mark_job_copy(&mut tx, run).await?;
    if !saved.dropped.is_empty() {
        record_dropped(&mut tx, run, &mut saved.dropped).await?;
    }
    tx.commit().await?;
    Ok(Some(saved))
}

async fn remove_workspace_files(
    tx: &mut PgConnection,
    application: ApplicationId,
    session: SessionId,
    removed: &[SessionFilePath],
) -> Result<Vec<String>, StoreError> {
    let paths: Vec<_> = removed
        .iter()
        .map(SessionFilePath::as_str)
        .filter(|path| !SessionFilePath::has_reserved_root(path))
        .collect();
    Ok(query_scalar(
        "DELETE FROM session_file WHERE application_id = $1 AND session_id = $2
           AND path = ANY($3::text[]) RETURNING object_key",
    )
    .bind(application.0)
    .bind(session.0)
    .bind(paths)
    .fetch_all(tx)
    .await?)
}

async fn record_dropped(
    tx: &mut PgConnection,
    run: RunFence,
    dropped: &mut [DroppedSessionFile],
) -> Result<(), StoreError> {
    dropped.sort_unstable_by(|a, b| a.path.as_str().cmp(b.path.as_str()));
    let listed = &dropped[..dropped.len().min(DROPPED_FILES_LISTED)];
    let payload = json!({"files": listed, "omitted": dropped.len() - listed.len()});
    // Store operator metadata alongside an existing event so it follows event retention.
    query(
        "UPDATE run_event e SET payload = jsonb_set(e.payload, '{workspaceDrops}', $4) FROM run r
         WHERE (r.application_id, r.id, r.fence) = ($1, $2, $3)
           AND (e.application_id, e.run_id, e.seq) = (r.application_id, r.id, r.last_event_seq)",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(payload)
    .execute(tx)
    .await?;
    Ok(())
}

fn refusal<V>(
    write: &WorkspaceWrite,
    kept: &BTreeMap<String, V>,
    bytes: i64,
    next_bytes: i64,
) -> Option<DroppedFileReason> {
    let path = write.path.as_str();
    if write.size > SESSION_FILE_MAX_BYTES {
        Some(DroppedFileReason::FileTooLarge)
    } else if kept
        .keys()
        .any(|name| contains_path(name, path) || contains_path(path, name))
    {
        Some(DroppedFileReason::PathConflict)
    } else if !kept.contains_key(path) && kept.len() >= SESSION_FILES_MAX_COUNT {
        Some(DroppedFileReason::TooManyFiles)
    } else if next_bytes > bytes
        && !usize::try_from(next_bytes).is_ok_and(|n| n <= SESSION_FILES_MAX_BYTES)
    {
        Some(DroppedFileReason::SessionFull)
    } else {
        None
    }
}

fn contains_path(parent: &str, child: &str) -> bool {
    child
        .strip_prefix(parent)
        .is_some_and(|tail| tail.starts_with('/'))
}

async fn active(tx: &mut PgConnection, run: RunFence) -> Result<Option<SessionId>, StoreError> {
    lock_run_fence(tx, run).await?;
    Ok(query_scalar::<_, Uuid>(ACTIVE)
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .fetch_optional(tx)
        .await?
        .map(SessionId))
}

async fn files(
    tx: &mut PgConnection,
    application: ApplicationId,
    session: SessionId,
) -> Result<Vec<WorkspaceFile>, StoreError> {
    Ok(query_as(
        "SELECT path, object_key, size, sha256 FROM session_file
         WHERE application_id = $1 AND session_id = $2 ORDER BY path",
    )
    .bind(application.0)
    .bind(session.0)
    .fetch_all(tx)
    .await?)
}

async fn mark_job_copy(tx: &mut PgConnection, run: RunFence) -> Result<bool, StoreError> {
    Ok(query_scalar(
        "UPDATE run SET workspace_during_job=EXISTS (
        SELECT FROM box_job WHERE (application_id,run_id)=($1,$2) AND final_status IS NULL)
        WHERE (application_id,id,fence)=($1,$2,$3) RETURNING workspace_during_job",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_one(tx)
    .await?)
}
