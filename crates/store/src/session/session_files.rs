use chrono::{DateTime, SecondsFormat, Utc};
use patina_contracts::{
    ApplicationId, RunId, SessionId,
    v1::{
        SESSION_FILE_MAX_BYTES, SESSION_FILES_MAX_BYTES, SESSION_FILES_MAX_COUNT, SessionFile,
        SessionFileOrigin, SessionFilePath,
    },
};
use sqlx::{
    AssertSqlSafe, PgConnection, PgPool, Postgres, Transaction, query, query_as, query_scalar,
};
use uuid::Uuid;

use crate::{StoreError, access::scope::ActorScope, session::sessions::blocking_run};

mod workspace;
pub use workspace::{
    WorkspaceFile, WorkspaceSnapshot, WorkspaceStored, WorkspaceWrite, load_run_workspace,
    prepare_workspace_upload, record_session_workspace,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FileRefusal {
    NotFound,
    Unsupported,
    Busy(RunId),
    Changed,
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
           AND split_owner_node_id IS NULL
           AND NOT EXISTS (SELECT FROM workflow w WHERE w.rust_owned
                           AND (w.application_id, w.id) = (session.application_id, session.workflow_id))
           AND deletion_requested_at IS NULL",
    );
    sql.push_str(if write {
        " FOR NO KEY UPDATE"
    } else {
        " FOR SHARE"
    });
    let owned = query_scalar::<_, bool>(AssertSqlSafe(sql))
        .bind(scope.application_id.0)
        .bind(session.0)
        .bind(scope.tenant_id)
        .bind(scope.actor_id)
        .fetch_optional(&mut *tx)
        .await?;
    // A concurrent revocation can commit while the session lock waits.
    // Read membership in a fresh statement under that lock.
    if owned.is_some()
        && query_scalar::<_, bool>(
            "SELECT revoked FROM team_member WHERE application_id=$1 AND session_id=$2",
        )
        .bind(scope.application_id.0)
        .bind(session.0)
        .fetch_optional(tx)
        .await?
            == Some(true)
    {
        return Ok(Err(FileRefusal::NotFound));
    }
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

#[derive(sqlx::FromRow, PartialEq, Eq)]
pub struct SessionFileRead {
    pub sha256: Vec<u8>,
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
    let file = query_as(
        "SELECT object_key,sha256 FROM session_file
         WHERE application_id = $1 AND session_id = $2 AND path = $3",
    )
    .bind(scope.application_id.0)
    .bind(session.0)
    .bind(path.as_str())
    .fetch_optional(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(file.ok_or(FileRefusal::NotFound))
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
    if let Some(run) = blocking_run(&mut tx, scope.application_id, session).await? {
        return Ok(Err(FileRefusal::Busy(run)));
    }
    Ok(Ok(SessionFileWrite {
        tx,
        application: scope.application_id,
        session,
    }))
}

pub struct SessionFileUpload<'a> {
    pool: &'a PgPool,
    scope: ActorScope<'a>,
    session: SessionId,
    object: FileObject,
    revision: i64,
}

struct FileObject {
    path: SessionFilePath,
    key: String,
    size: i32,
}

/// Persist the cleanup obligation and release the session before storage I/O.
pub async fn prepare_session_file_upload<'a>(
    pool: &'a PgPool,
    scope: ActorScope<'a>,
    session: SessionId,
    path: SessionFilePath,
    size: usize,
) -> Result<FileOutcome<SessionFileUpload<'a>>, StoreError> {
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
    if let Err(reason) = write.replacement(&path, size).await? {
        return Ok(Err(reason));
    }
    let revision = write.revision(&path).await?;
    let key = format!(
        "{}{}",
        session_file_prefix(scope.application_id, session),
        Uuid::now_v7(),
    );
    track_prefix(
        &mut write.tx,
        scope.application_id,
        session,
        std::slice::from_ref(&key),
    )
    .await?;
    write.tx.commit().await?;
    Ok(Ok(SessionFileUpload {
        pool,
        scope,
        session,
        object: FileObject { path, key, size },
        revision,
    }))
}

impl SessionFileWrite {
    async fn revision(&mut self, path: &SessionFilePath) -> Result<i64, StoreError> {
        Ok(query_scalar(
            "SELECT revision FROM session_file_revision
            WHERE (application_id,session_id,path)=($1,$2,$3)",
        )
        .bind(self.application.0)
        .bind(self.session.0)
        .bind(path.as_str())
        .fetch_optional(&mut *self.tx)
        .await?
        .unwrap_or(0))
    }

    async fn replacement(
        &mut self,
        path: &SessionFilePath,
        size: i32,
    ) -> Result<FileOutcome<Option<String>>, StoreError> {
        let files: Vec<(String, String, i32)> = query_as(
        "SELECT path, object_key, size FROM session_file WHERE application_id = $1 AND session_id = $2",
    )
    .bind(self.application.0)
    .bind(self.session.0)
    .fetch_all(&mut *self.tx)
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
            track_prefix(&mut self.tx, self.application, self.session, &[]).await?;
            self.tx.commit().await?;
            Ok(Ok(key))
        } else {
            Ok(Err(FileRefusal::NotFound))
        }
    }
}

impl SessionFileUpload<'_> {
    #[must_use]
    pub fn object_key(&self) -> &str {
        &self.object.key
    }

    /// A refused upload was positively acknowledged by storage and then deleted.
    pub async fn discarded(self) -> Result<(), StoreError> {
        forget_upload(
            self.pool,
            self.scope.application_id.0,
            self.session.0,
            &self.object.key,
        )
        .await
    }

    /// Call only after the object store accepted this upload's fresh key.
    pub async fn record(
        &self,
        sha256: [u8; 32],
    ) -> Result<FileOutcome<(FileRow, Option<String>)>, StoreError> {
        let mut write = match begin_session_file_write(self.pool, self.scope, self.session).await? {
            Ok(write) => write,
            Err(reason) => return Ok(Err(reason)),
        };
        if write.revision(&self.object.path).await? != self.revision {
            return Ok(Err(FileRefusal::Changed));
        }
        let previous = match write
            .replacement(&self.object.path, self.object.size)
            .await?
        {
            Ok(key) => key,
            Err(reason) => return Ok(Err(reason)),
        };
        let Some(row) = record_object(
            &mut write.tx,
            write.application,
            write.session,
            &self.object,
            &sha256,
            None,
        )
        .await?
        else {
            return Ok(Err(FileRefusal::Changed));
        };
        write.tx.commit().await?;
        Ok(Ok((row, previous)))
    }
}

// Publication and cleanup compete for the same intent. If the client loses
// the commit response, the database still owns either the file or the intent.
async fn record_object(
    tx: &mut PgConnection,
    application: ApplicationId,
    session: SessionId,
    object: &FileObject,
    sha256: &[u8; 32],
    run: Option<RunId>,
) -> Result<Option<FileRow>, StoreError> {
    let origin = if run.is_some() {
        "agent"
    } else {
        "application"
    };
    let file = query_as(
        "WITH claimed AS (
             DELETE FROM session_file_upload
             WHERE (application_id,session_id,object_key)=($1,$2,$4) AND NOT abandoned RETURNING object_key
         ) INSERT INTO session_file (application_id, session_id, path, object_key, size, sha256, origin, run_id)
         SELECT $1, $2, $3, object_key, $5, $6, $7, $8 FROM claimed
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
    .fetch_optional(tx)
    .await?;
    Ok(file)
}

pub(crate) async fn track_prefix(
    tx: &mut PgConnection,
    app: ApplicationId,
    session: SessionId,
    keys: &[String],
) -> Result<(), StoreError> {
    query(
        "WITH marked AS (
             UPDATE session SET session_file_prefix_pending=true
             WHERE (application_id,id)=($1,$2) AND session_file_prefix_pending IS DISTINCT FROM true
         ) INSERT INTO session_file_upload(application_id,session_id,object_key)
           SELECT $1,$2,unnest($3::text[])",
    )
    .bind(app.0)
    .bind(session.0)
    .bind(keys)
    .execute(tx)
    .await?;
    Ok(())
}

// An absent key may still be in flight. Retry until storage confirms
// existence and deletion, even if retention already removed the session.
#[derive(sqlx::FromRow)]
pub struct AbandonedUpload {
    application_id: Uuid,
    session_id: Uuid,
    pub object_key: String,
}

pub async fn abandoned_uploads(
    pool: &PgPool,
    application: Option<ApplicationId>,
    limit: u32,
) -> Result<Vec<AbandonedUpload>, StoreError> {
    Ok(query_as("WITH due AS (
        SELECT application_id,session_id,object_key FROM session_file_upload
        WHERE ($1::uuid IS NULL OR application_id=$1) AND check_at<=now()
        ORDER BY check_at LIMIT $2 FOR UPDATE SKIP LOCKED
    ) UPDATE session_file_upload u SET abandoned=true, check_at=now()+interval '1 hour'
      FROM due WHERE (u.application_id,u.session_id,u.object_key)=(due.application_id,due.session_id,due.object_key)
      RETURNING u.application_id,u.session_id,u.object_key")
        .bind(application.map(|id| id.0)).bind(i64::from(limit)).fetch_all(pool).await?)
}

impl AbandonedUpload {
    pub async fn finish(self, pool: &PgPool) -> Result<(), StoreError> {
        forget_upload(pool, self.application_id, self.session_id, &self.object_key).await
    }
}

/// Acknowledge a completed PUT only after storage confirms its deletion.
/// An absent key alone cannot rule out a PUT that is still in flight.
pub async fn forget_upload(
    pool: &PgPool,
    app: Uuid,
    session: Uuid,
    key: &str,
) -> Result<(), StoreError> {
    query(
        "DELETE FROM session_file_upload WHERE (application_id,session_id,object_key)=($1,$2,$3)",
    )
    .bind(app)
    .bind(session)
    .bind(key)
    .execute(pool)
    .await?;
    Ok(())
}

pub struct PendingSessionFileCleanup {
    pool: PgPool,
    application: ApplicationId,
    session: SessionId,
}

pub async fn next_session_file_cleanup(
    pool: &PgPool,
    application: Option<ApplicationId>,
    after: Option<SessionId>,
) -> Result<Option<PendingSessionFileCleanup>, StoreError> {
    // Deletion and retirement are irreversible. Concurrent workers may
    // empty the same prefix safely. The selection lock ends with this statement.
    let pending: Option<(Uuid, Uuid)> = query_as(
        "SELECT s.application_id, s.id FROM session s
         WHERE ($1::uuid IS NULL OR s.application_id = $1)
           AND ($2::uuid IS NULL OR s.id > $2)
           AND ((s.deletion_requested_at IS NOT NULL AND s.workflow_id IS NULL) OR s.workflow_retired)
           AND (s.split_owner_node_id IS NULL OR NOT open_split_owner(s.application_id,s.split_owner_node_id))
           AND (s.session_file_prefix_pending IS DISTINCT FROM false
                OR EXISTS (SELECT 1 FROM session_file f
                           WHERE (f.application_id, f.session_id) = (s.application_id, s.id)))
           AND NOT EXISTS (SELECT 1 FROM run r WHERE (r.application_id, r.session_id) = (s.application_id, s.id)
                           AND (r.finished_at IS NULL OR (r.workflow_id IS NOT NULL AND NOT s.workflow_retired)
                                OR open_split_run(r.application_id,r.execution_root_id,r.id)
                                OR plan_blocks_retention(r.application_id,r.execution_root_id)))
         ORDER BY s.id LIMIT 1 FOR UPDATE OF s SKIP LOCKED",
    )
    .bind(application.map(|id| id.0))
    .bind(after.map(|id| id.0))
    .fetch_optional(pool)
    .await?;
    Ok(
        pending.map(|(application, session)| PendingSessionFileCleanup {
            pool: pool.clone(),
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
    pub async fn finish(self) -> Result<(), StoreError> {
        query(
            "WITH cleared AS (
                 UPDATE session SET session_file_prefix_pending=false
                 WHERE (application_id,id)=($1,$2)
                   AND ((deletion_requested_at IS NOT NULL AND workflow_id IS NULL) OR workflow_retired)
                 RETURNING application_id,id
             ), retired AS (
                 UPDATE session_file_upload u SET abandoned=true, check_at=now()
                 FROM cleared c WHERE (u.application_id,u.session_id)=(c.application_id,c.id)
             ) DELETE FROM session_file f USING cleared c
               WHERE (f.application_id,f.session_id)=(c.application_id,c.id)",
        )
        .bind(self.application.0)
        .bind(self.session.0)
        .execute(&self.pool)
        .await?;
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
    run: crate::run::fence::RunFence,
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
    run: crate::run::fence::RunFence,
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
