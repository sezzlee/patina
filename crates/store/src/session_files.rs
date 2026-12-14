use chrono::{DateTime, SecondsFormat, Utc};
use patina_contracts::{
    ApplicationId, RunId, SessionId,
    v1::{
        SESSION_FILE_MAX_BYTES, SESSION_FILES_MAX_BYTES, SESSION_FILES_MAX_COUNT, SessionFile,
        SessionFileOrigin, SessionFilePath,
    },
};
use sqlx::{PgConnection, PgPool, Postgres, Transaction, query, query_as, query_scalar};
use uuid::Uuid;

use crate::{
    StoreError,
    sessions::{ActorScope, has_non_terminal_session_runs},
};

mod workspace;
pub use workspace::{
    WorkspaceFile, WorkspaceSnapshot, WorkspaceStored, WorkspaceWrite, load_run_workspace,
    prepare_workspace_upload, record_session_workspace,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FileRefusal {
    NotFound,
    Unsupported,
    Busy,
    InvalidPath,
    PathConflict(String),
    FileBytes,
    TotalBytes,
    Count,
}

pub type FileOutcome<T> = Result<T, FileRefusal>;

#[derive(sqlx::FromRow)]
pub struct FileRow {
    path: String,
    pub object_key: String,
    size: i32,
    sha256: String,
    origin: String,
    run_id: Option<Uuid>,
    updated_at: DateTime<Utc>,
}

impl TryFrom<FileRow> for SessionFile {
    type Error = StoreError;

    fn try_from(row: FileRow) -> Result<Self, Self::Error> {
        let path = SessionFilePath::try_from(row.path)
            .map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
        let size = u32::try_from(row.size).map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
        let origin = match row.origin.as_str() {
            "application" => SessionFileOrigin::Application,
            "agent" => SessionFileOrigin::Agent,
            _ => return Err(sqlx::Error::Protocol("invalid session file origin".into()).into()),
        };
        Ok(Self {
            path,
            size,
            sha256: row.sha256,
            origin,
            run_id: row.run_id.map(RunId),
            updated_at: row.updated_at.to_rfc3339_opts(SecondsFormat::Millis, true),
        })
    }
}

#[must_use]
pub fn session_file_prefix(application: ApplicationId, session: SessionId) -> String {
    format!("sessions/{}/{}/", application.0, session.0)
}

async fn plain_session(
    tx: &mut PgConnection,
    scope: ActorScope<'_>,
    session: SessionId,
    write: bool,
) -> Result<FileOutcome<()>, StoreError> {
    let mut sql = String::from(
        "SELECT workflow_id IS NOT NULL FROM session
         WHERE application_id = $1 AND id = $2 AND tenant_id = $3 AND actor_id = $4
           AND NOT EXISTS (SELECT FROM workflow w WHERE w.rust_owned
                           AND (w.application_id, w.id) = (session.application_id, session.workflow_id))
           AND deletion_requested_at IS NULL",
    );
    sql.push_str(if write {
        " FOR NO KEY UPDATE"
    } else {
        " FOR SHARE"
    });
    let owned = query_scalar::<_, bool>(&sql)
        .bind(scope.application_id.0)
        .bind(session.0)
        .bind(scope.tenant_id)
        .bind(scope.actor_id)
        .fetch_optional(tx)
        .await?;
    Ok(match owned {
        Some(false) => Ok(()),
        Some(true) => Err(FileRefusal::Unsupported),
        None => Err(FileRefusal::NotFound),
    })
}

pub async fn list_session_files(
    pool: &PgPool,
    scope: ActorScope<'_>,
    session: SessionId,
) -> Result<FileOutcome<Vec<FileRow>>, StoreError> {
    let mut tx = pool.begin().await?;
    if let Err(refusal) = plain_session(&mut tx, scope, session, false).await? {
        return Ok(Err(refusal));
    }
    let mut files: Vec<FileRow> = query_as(
        "SELECT path, object_key, size, encode(sha256, 'hex') AS sha256, origin, run_id, updated_at
         FROM session_file
         WHERE application_id = $1 AND session_id = $2 ORDER BY path",
    )
    .bind(scope.application_id.0)
    .bind(session.0)
    .fetch_all(&mut *tx)
    .await?;
    files.retain(|file| !SessionFilePath::has_results_root(&file.path));
    tx.commit().await?;
    Ok(Ok(files))
}

pub struct SessionFileRead {
    _tx: Transaction<'static, Postgres>,
    pub object_key: String,
}

pub async fn find_session_file(
    pool: &PgPool,
    scope: ActorScope<'_>,
    session: SessionId,
    path: &SessionFilePath,
) -> Result<FileOutcome<SessionFileRead>, StoreError> {
    let mut tx = pool.begin().await?;
    if let Err(refusal) = plain_session(&mut tx, scope, session, false).await? {
        return Ok(Err(refusal));
    }
    let key = query_scalar(
        "SELECT object_key FROM session_file
         WHERE application_id = $1 AND session_id = $2 AND path = $3",
    )
    .bind(scope.application_id.0)
    .bind(session.0)
    .bind(path.as_str())
    .fetch_optional(&mut *tx)
    .await?;
    Ok(key.map_or(Err(FileRefusal::NotFound), |object_key| {
        Ok(SessionFileRead {
            _tx: tx,
            object_key,
        })
    }))
}

pub struct SessionFileWrite {
    tx: Transaction<'static, Postgres>,
    application: ApplicationId,
    session: SessionId,
}

pub async fn begin_session_file_write(
    pool: &PgPool,
    scope: ActorScope<'_>,
    session: SessionId,
) -> Result<FileOutcome<SessionFileWrite>, StoreError> {
    let mut tx = pool.begin().await?;
    // Run insertion takes FOR SHARE on this session in reject_run_for_deleting_session.
    if let Err(refusal) = plain_session(&mut tx, scope, session, true).await? {
        return Ok(Err(refusal));
    }
    if has_non_terminal_session_runs(&mut tx, scope.application_id, session).await? {
        return Ok(Err(FileRefusal::Busy));
    }
    Ok(Ok(SessionFileWrite {
        tx,
        application: scope.application_id,
        session,
    }))
}

pub struct SessionFileUpload {
    write: SessionFileWrite,
    object: FileObject,
    previous_key: Option<String>,
}

struct FileObject {
    path: SessionFilePath,
    key: String,
    size: i32,
}

/// Persist the cleanup obligation before opening the transaction that spans the upload.
pub async fn prepare_session_file_upload(
    pool: &PgPool,
    scope: ActorScope<'_>,
    session: SessionId,
    path: SessionFilePath,
    size: usize,
) -> Result<FileOutcome<SessionFileUpload>, StoreError> {
    if SessionFilePath::has_reserved_root(path.as_str()) {
        return Ok(Err(FileRefusal::InvalidPath));
    }
    let Some(size) = i32::try_from(size)
        .ok()
        .filter(|_| size <= SESSION_FILE_MAX_BYTES)
    else {
        return Ok(Err(FileRefusal::FileBytes));
    };
    let mut write = match begin_session_file_write(pool, scope, session).await? {
        Ok(write) => write,
        Err(refusal) => return Ok(Err(refusal)),
    };
    let mut previous_key = match write.replacement(&path, size).await? {
        Ok(previous_key) => previous_key,
        Err(refusal) => return Ok(Err(refusal)),
    };
    if write.mark_prefix_pending().await? {
        write.tx.commit().await?;
        write = match begin_session_file_write(pool, scope, session).await? {
            Ok(write) => write,
            Err(refusal) => return Ok(Err(refusal)),
        };
        previous_key = match write.replacement(&path, size).await? {
            Ok(previous_key) => previous_key,
            Err(refusal) => return Ok(Err(refusal)),
        };
    }
    let key = format!(
        "{}{}",
        session_file_prefix(scope.application_id, session),
        Uuid::now_v7(),
    );
    Ok(Ok(SessionFileUpload {
        write,
        object: FileObject { path, key, size },
        previous_key,
    }))
}

impl SessionFileWrite {
    async fn mark_prefix_pending(&mut self) -> Result<bool, StoreError> {
        let updated = query(
            "UPDATE session SET session_file_prefix_pending = true
             WHERE application_id = $1 AND id = $2 AND session_file_prefix_pending IS DISTINCT FROM true",
        )
        .bind(self.application.0)
        .bind(self.session.0)
        .execute(&mut *self.tx)
        .await?;
        Ok(updated.rows_affected() != 0)
    }

    async fn replacement(
        &mut self,
        path: &SessionFilePath,
        size: i32,
    ) -> Result<FileOutcome<Option<String>>, StoreError> {
        check_replacement(&mut self.tx, self.application, self.session, path, size).await
    }

    pub async fn remove(
        mut self,
        path: &SessionFilePath,
    ) -> Result<FileOutcome<String>, StoreError> {
        let key = query_scalar(
            "DELETE FROM session_file WHERE application_id = $1 AND session_id = $2 AND path = $3
             RETURNING object_key",
        )
        .bind(self.application.0)
        .bind(self.session.0)
        .bind(path.as_str())
        .fetch_optional(&mut *self.tx)
        .await?;
        if let Some(key) = key {
            // A legacy file can be the only record of the prefix.
            self.mark_prefix_pending().await?;
            self.tx.commit().await?;
            Ok(Ok(key))
        } else {
            Ok(Err(FileRefusal::NotFound))
        }
    }
}

// Both application writes and future fenced workspace updates can validate under their own lock.
async fn check_replacement(
    tx: &mut PgConnection,
    application: ApplicationId,
    session: SessionId,
    path: &SessionFilePath,
    size: i32,
) -> Result<FileOutcome<Option<String>>, StoreError> {
    let files: Vec<(String, String, i32)> = query_as(
        "SELECT path, object_key, size FROM session_file WHERE application_id = $1 AND session_id = $2",
    )
    .bind(application.0)
    .bind(session.0)
    .fetch_all(tx)
    .await?;
    let path = path.as_str();
    let exists = files.iter().find(|(name, _, _)| name == path);
    if let Some((conflict, _, _)) = files.iter().find(|(name, _, _)| {
        name.strip_prefix(path)
            .is_some_and(|rest| rest.starts_with('/'))
            || path
                .strip_prefix(name.as_str())
                .is_some_and(|rest| rest.starts_with('/'))
    }) {
        return Ok(Err(FileRefusal::PathConflict(conflict.clone())));
    }
    if exists.is_none() && files.len() >= SESSION_FILES_MAX_COUNT {
        return Ok(Err(FileRefusal::Count));
    }
    let total = files
        .iter()
        .map(|(_, _, bytes)| i64::from(*bytes))
        .sum::<i64>()
        - exists.map_or(0, |(_, _, bytes)| i64::from(*bytes))
        + i64::from(size);
    if usize::try_from(total).is_ok_and(|bytes| bytes > SESSION_FILES_MAX_BYTES) {
        return Ok(Err(FileRefusal::TotalBytes));
    }
    Ok(Ok(exists.map(|(_, key, _)| key.clone())))
}

impl SessionFileUpload {
    #[must_use]
    pub fn object_key(&self) -> &str {
        &self.object.key
    }

    /// Call only after the object store accepted this upload's fresh key.
    pub async fn record(
        mut self,
        sha256: [u8; 32],
    ) -> Result<(FileRow, Option<String>), StoreError> {
        let row = record_object(
            &mut self.write.tx,
            self.write.application,
            self.write.session,
            &self.object,
            &sha256,
            None,
        )
        .await?;
        self.write.tx.commit().await?;
        Ok((row, self.previous_key))
    }
}

// Workspace writes can reuse this after validating the run fence and the replacement.
async fn record_object(
    tx: &mut PgConnection,
    application: ApplicationId,
    session: SessionId,
    object: &FileObject,
    sha256: &[u8; 32],
    run: Option<RunId>,
) -> Result<FileRow, StoreError> {
    let origin = if run.is_some() {
        "agent"
    } else {
        "application"
    };
    let file = query_as(
        "INSERT INTO session_file (application_id, session_id, path, object_key, size, sha256, origin, run_id)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
         ON CONFLICT (application_id, session_id, path) DO UPDATE SET
            object_key = EXCLUDED.object_key, size = EXCLUDED.size, sha256 = EXCLUDED.sha256,
            origin = EXCLUDED.origin, run_id = EXCLUDED.run_id, updated_at = statement_timestamp()
         RETURNING path, object_key, size, encode(sha256, 'hex') AS sha256, origin, run_id, updated_at",
    )
    .bind(application.0)
    .bind(session.0)
    .bind(object.path.as_str())
    .bind(&object.key)
    .bind(object.size)
    .bind(sha256.as_slice())
    .bind(origin)
    .bind(run.map(|id| id.0))
    .fetch_one(tx)
    .await?;
    Ok(file)
}

pub struct PendingSessionFileCleanup {
    tx: Transaction<'static, Postgres>,
    application: ApplicationId,
    session: SessionId,
}

pub async fn next_session_file_cleanup(
    pool: &PgPool,
    application: Option<ApplicationId>,
    after: Option<SessionId>,
) -> Result<Option<PendingSessionFileCleanup>, StoreError> {
    let mut tx = pool.begin().await?;
    let pending: Option<(Uuid, Uuid)> = query_as(
        "SELECT s.application_id, s.id FROM session s
         WHERE ($1::uuid IS NULL OR s.application_id = $1)
           AND ($2::uuid IS NULL OR s.id > $2)
           AND ((s.deletion_requested_at IS NOT NULL AND s.workflow_id IS NULL) OR s.workflow_retired)
           AND (s.session_file_prefix_pending IS DISTINCT FROM false
                OR EXISTS (SELECT 1 FROM session_file f
                           WHERE (f.application_id, f.session_id) = (s.application_id, s.id)))
           AND NOT EXISTS (SELECT 1 FROM run r WHERE (r.application_id, r.session_id) = (s.application_id, s.id)
                           AND (r.finished_at IS NULL OR (r.workflow_id IS NOT NULL AND NOT s.workflow_retired)))
         ORDER BY s.id LIMIT 1 FOR UPDATE OF s SKIP LOCKED",
    )
    .bind(application.map(|id| id.0))
    .bind(after.map(|id| id.0))
    .fetch_optional(&mut *tx)
    .await?;
    Ok(
        pending.map(|(application, session)| PendingSessionFileCleanup {
            tx,
            application: ApplicationId(application),
            session: SessionId(session),
        }),
    )
}

impl PendingSessionFileCleanup {
    #[must_use]
    pub fn session_id(&self) -> SessionId {
        self.session
    }

    #[must_use]
    pub fn prefix(&self) -> String {
        session_file_prefix(self.application, self.session)
    }

    /// Call once the object store has emptied the whole prefix.
    pub async fn finish(mut self) -> Result<(), StoreError> {
        query("DELETE FROM session_file WHERE application_id = $1 AND session_id = $2")
            .bind(self.application.0)
            .bind(self.session.0)
            .execute(&mut *self.tx)
            .await?;
        query("UPDATE session SET session_file_prefix_pending = false WHERE application_id = $1 AND id = $2")
            .bind(self.application.0)
            .bind(self.session.0)
            .execute(&mut *self.tx)
            .await?;
        self.tx.commit().await?;
        Ok(())
    }
}

/// The model sees paths and sizes only. Digests stay in message metadata for change detection.
#[derive(sqlx::FromRow)]
pub struct FileManifest {
    pub files: sqlx::types::Json<Vec<(String, i32)>>,
    pub digest: String,
    pub uploads: Option<String>,
}

pub async fn run_manifest(
    pool: &PgPool,
    run: crate::execution::RunFence,
) -> Result<FileManifest, StoreError> {
    Ok(query_as(
        "WITH files AS (
            SELECT f.path, f.size, f.origin, jsonb_build_array(f.path,f.size,encode(f.sha256,'hex')) AS identity
            FROM run r JOIN session_file f ON (f.application_id,f.session_id)=(r.application_id,r.session_id)
            WHERE (r.application_id,r.id,r.fence)=($1,$2,$3) AND r.status='running'
              AND split_part(f.path,'/',1) NOT IN ('@results','@skills')
            ORDER BY f.path COLLATE \"C\"
         )
         SELECT coalesce(jsonb_agg(jsonb_build_array(path,size)),'[]') AS files,
                encode(sha256(convert_to(coalesce(jsonb_agg(identity)::text,'[]'),'UTF8')),'hex') AS digest,
                encode(sha256(convert_to((jsonb_agg(identity) FILTER (WHERE origin='application'))::text,'UTF8')),'hex') AS uploads
         FROM files")
    .bind(run.application_id.0).bind(run.run_id.0).bind(run.fence).fetch_one(pool).await?)
}

pub async fn record_manifest(
    pool: &PgPool,
    run: crate::execution::RunFence,
    uploads: bool,
    changed: bool,
    readable: bool,
) -> Result<(), StoreError> {
    query(
        "UPDATE run SET had_uploads=$4, changed_uploads=$5, workspace_readable=$6
           WHERE (application_id,id,fence)=($1,$2,$3) AND status='running'
             AND lease_expires_at>clock_timestamp() AND had_uploads IS NULL",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(uploads)
    .bind(changed)
    .bind(readable)
    .execute(pool)
    .await?;
    Ok(())
}
