//! Authoring and execution share the exact same compiler. Only admission retains a manifest.
use patina_contracts::{
    ApplicationId,
    v1::{
        CatalogDefinition, CatalogEntry, CatalogKind, CatalogValidation, CatalogVersion,
        CreateCatalogEntry, PositiveInt, PublishCatalogVersion,
    },
};
use patina_runtime::workflow::canonical_digest;

use crate::StoreError;
use sqlx::{PgConnection, PgPool, Postgres, Transaction, query, query_scalar, types::Json};
use uuid::Uuid;

/// Only new snapshot admissions require compatible dispatchers. Health,
/// historical reads and replay remain available through a rolling deploy.
pub async fn workers_compatible(
    connection: &mut PgConnection,
) -> std::result::Result<bool, StoreError> {
    Ok(query_scalar(
        "SELECT NOT EXISTS (SELECT FROM worker_registration WHERE NOT draining AND expires_at > clock_timestamp()
            AND adapters ? $1 AND adapters->$1->>'catalogVersion' IS DISTINCT FROM '1')",
    )
    .bind(crate::access::profiles::ADAPTER)
    .fetch_one(connection)
    .await?)
}

pub mod plan_source;
pub mod publication;
mod resolve;
mod rollback;
pub use rollback::rollback;
#[cfg(test)]
mod tests;
pub(crate) use resolve::{
    AgentRole, Completed, Leaf, Resolved, leaves, preview, resolve_agent, resolve_workflow,
    validate_in,
};

#[derive(Debug)]
pub enum Refusal {
    WorkersUpdating,
    NotFound,
    Invalid,
    Unsupported,
    Archived,
    Conflict,
    SourceConflict,
    ApprovalConflict,
    IdempotencyConflict,
    Forbidden,
    AuthorityExceeded,
}

#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    #[error("catalog request refused")]
    Refused(Refusal),
    #[error("catalog storage failed")]
    Store(#[from] StoreError),
}
impl From<sqlx::Error> for CatalogError {
    fn from(e: sqlx::Error) -> Self {
        Self::Store(e.into())
    }
}
impl From<serde_json::Error> for CatalogError {
    fn from(e: serde_json::Error) -> Self {
        Self::Store(e.into())
    }
}
type Result<T> = std::result::Result<T, CatalogError>;
use CatalogError::Refused;
use Refusal::{Invalid, NotFound};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Publisher {
    Application,
    Operator,
}

impl Publisher {
    fn as_str(self) -> &'static str {
        match self {
            Self::Application => "application",
            Self::Operator => "operator",
        }
    }
}

pub enum Publication {
    Create(CreateCatalogEntry),
    Version(Uuid, PublishCatalogVersion),
}

fn validate_name(name: &str, display: &str) -> Result<()> {
    if !(1..=64).contains(&name.len())
        || !name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"_-".contains(&b))
        || display.trim().is_empty()
        || display.len() > 160
        || display.contains('\0')
    {
        return Err(Refused(Invalid));
    }
    Ok(())
}

pub async fn validate(
    pool: &PgPool,
    app: ApplicationId,
    definition: CatalogDefinition,
) -> Result<CatalogValidation> {
    let mut tx = pool.begin().await?;
    query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    let validation = validate_in(&mut tx, app, definition).await?;
    tx.commit().await?;
    Ok(CatalogValidation {
        valid: validation.issues.is_empty(),
        issues: validation.issues,
        resolved: validation.completed.map(|c| c.body),
    })
}

pub async fn publish(
    pool: &PgPool,
    app: ApplicationId,
    key: &str,
    author: Publisher,
    publication: Publication,
) -> Result<CatalogVersion> {
    let digest = match &publication {
        Publication::Create(p) => canonical_digest("create/v1", p)?,
        Publication::Version(id, p) => canonical_digest("publish/v1", &(id, p))?,
    };
    let mut tx = pool.begin().await?;
    let pending =
        match lock_publication(&mut tx, app, key, author, RequestDigest::Exact(digest)).await? {
            PublicationStart::Replay(version) => return Ok(version),
            PublicationStart::Fresh(pending) => pending,
        };
    let (entry, body) = match publication {
        Publication::Create(p) => {
            let entry = pending.create_entry(&p).await?;
            (entry, p.body)
        }
        Publication::Version(id, p) => {
            let entry = pending
                .lock_entry(id, kind(&p.body), p.expected_latest_version)
                .await?;
            (entry, p.body)
        }
    };
    let prepared = entry.prepare(body).await?;
    let result = prepared.append().await?;
    tx.commit().await?;
    Ok(result)
}

fn kind(body: &CatalogDefinition) -> CatalogKind {
    match body {
        CatalogDefinition::Agent(_) => CatalogKind::Agent,
        CatalogDefinition::Workflow(_) => CatalogKind::Workflow,
    }
}

fn kind_name(kind: CatalogKind) -> &'static str {
    match kind {
        CatalogKind::Agent => "agent",
        CatalogKind::Workflow => "workflow",
    }
}

pub(crate) enum PublicationStart<'a> {
    Replay(CatalogVersion),
    Fresh(PendingPublication<'a>),
}

pub(crate) enum RequestDigest {
    Exact(String),
    // Plan approval binds the completed definition. A retry can use the
    // committed digest even when the source and its dependencies are gone.
    Plan(String),
}

impl RequestDigest {
    fn for_definition(self, definition: &str) -> Result<String> {
        match self {
            Self::Exact(digest) => Ok(digest),
            Self::Plan(request) => Ok(canonical_digest(
                "plan-publication/v1",
                &(request, definition),
            )?),
        }
    }
}

pub(crate) struct PendingPublication<'a> {
    pub(crate) tx: &'a mut PgConnection,
    app: ApplicationId,
    key: &'a str,
    author: Publisher,
    digest: RequestDigest,
}

pub(crate) struct LockedEntry<'a> {
    pending: PendingPublication<'a>,
    id: Uuid,
    latest: i32,
}

pub(crate) struct PreparedPublication<'a> {
    entry: LockedEntry<'a>,
    completed: Completed,
}

// A retry still needs current permission, but its original head and dependencies
// may no longer be available. Check the key before locking either.
pub(crate) async fn lock_publication<'a>(
    tx: &'a mut Transaction<'_, Postgres>,
    app: ApplicationId,
    key: &'a str,
    author: Publisher,
    digest: RequestDigest,
) -> Result<PublicationStart<'a>> {
    authorize(tx, app, author).await?;
    query("SELECT pg_advisory_xact_lock(hashtextextended($1,0))")
        .bind(format!("catalog:{}:{key}", app.0))
        .execute(&mut **tx)
        .await?;
    let prior = sqlx::query_as::<_, (Uuid, i32, String, String)>(
        "SELECT entry_id,version,request_digest,definition_digest FROM catalog_version
         WHERE application_id=$1 AND publication_key=$2",
    )
    .bind(app.0)
    .bind(key)
    .fetch_optional(&mut **tx)
    .await?;
    if let Some((entry, version, original, definition)) = prior {
        if original != digest.for_definition(&definition)? {
            return Err(Refused(Refusal::IdempotencyConflict));
        }
        return Ok(PublicationStart::Replay(
            read_version(tx, app, entry, version).await?,
        ));
    }
    Ok(PublicationStart::Fresh(PendingPublication {
        tx,
        app,
        key,
        author,
        digest,
    }))
}

impl<'a> PendingPublication<'a> {
    pub(crate) async fn create_entry(self, create: &CreateCatalogEntry) -> Result<LockedEntry<'a>> {
        validate_name(&create.name, &create.display_name)?;
        let id = query_scalar(
            "INSERT INTO catalog_entry(application_id,kind,name,display_name) VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING RETURNING id",
        )
        .bind(self.app.0)
        .bind(kind_name(kind(&create.body)))
        .bind(&create.name)
        .bind(&create.display_name)
        .fetch_optional(&mut *self.tx)
        .await?
        .ok_or(Refused(Refusal::Conflict))?;
        Ok(LockedEntry {
            pending: self,
            id,
            latest: 0,
        })
    }

    pub(crate) async fn lock_entry(
        self,
        id: Uuid,
        kind: CatalogKind,
        expected: Option<PositiveInt>,
    ) -> Result<LockedEntry<'a>> {
        let (latest, archived): (i32, bool) = sqlx::query_as(
            "SELECT latest_version,archived_at IS NOT NULL FROM catalog_entry WHERE application_id=$1 AND id=$2 AND kind=$3 FOR UPDATE",
        )
        .bind(self.app.0)
        .bind(id)
        .bind(kind_name(kind))
        .fetch_optional(&mut *self.tx)
        .await?
        .ok_or(Refused(NotFound))?;
        if archived {
            return Err(Refused(Refusal::Archived));
        }
        if expected.is_some_and(|e| i32::try_from(e.get()) != Ok(latest)) {
            return Err(Refused(Refusal::Conflict));
        }
        Ok(LockedEntry {
            pending: self,
            id,
            latest,
        })
    }
}

impl<'a> LockedEntry<'a> {
    pub(crate) async fn prepare(self, body: CatalogDefinition) -> Result<PreparedPublication<'a>> {
        let completed =
            resolve::prepare_publication(self.pending.tx, self.pending.app, body).await?;
        Ok(PreparedPublication {
            entry: self,
            completed,
        })
    }
}

impl PreparedPublication<'_> {
    pub(crate) fn completed(&self) -> &Completed {
        &self.completed
    }

    pub(crate) async fn append(self) -> Result<CatalogVersion> {
        let kind = kind_name(kind(&self.completed().body));
        let PendingPublication {
            tx,
            app,
            key,
            author,
            digest,
        } = self.entry.pending;
        let id = self.entry.id;
        let version = self
            .entry
            .latest
            .checked_add(1)
            .ok_or(Refused(Refusal::Conflict))?;
        query(
            "INSERT INTO catalog_version(application_id,entry_id,kind,version,definition_digest,published_by,publication_key,request_digest) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
        )
        .bind(app.0)
        .bind(id)
        .bind(kind)
        .bind(version)
        .bind(&self.completed.digest)
        .bind(author.as_str())
        .bind(key)
        .bind(digest.for_definition(&self.completed.digest)?)
        .execute(&mut *tx)
        .await?;
        query("UPDATE catalog_entry SET latest_version=$3 WHERE application_id=$1 AND id=$2")
            .bind(app.0)
            .bind(id)
            .bind(version)
            .execute(&mut *tx)
            .await?;
        read_version(tx, app, id, version).await
    }
}

async fn authorize(tx: &mut PgConnection, app: ApplicationId, author: Publisher) -> Result<()> {
    let enabled: bool =
        query_scalar("SELECT catalog_management FROM application WHERE id=$1 FOR SHARE")
            .bind(app.0)
            .fetch_optional(tx)
            .await?
            .ok_or(Refused(NotFound))?;
    if !enabled && author != Publisher::Operator {
        return Err(Refused(Refusal::Forbidden));
    }
    Ok(())
}

pub async fn entries(
    pool: &PgPool,
    app: ApplicationId,
    id: Option<Uuid>,
    kind: Option<CatalogKind>,
) -> Result<Vec<CatalogEntry>> {
    let rows = query_scalar::<_,Json<CatalogEntry>>(
        "SELECT jsonb_build_object('id',id,'kind',kind,'name',name,'displayName',display_name,'latestVersion',latest_version,'createdAt',created_at,'archivedAt',archived_at)
         FROM catalog_entry WHERE application_id=$1 AND ($2::uuid IS NULL OR id=$2) AND ($3::text IS NULL OR kind=$3) ORDER BY name,kind",
    )
    .bind(app.0)
    .bind(id)
    .bind(kind.map(kind_name))
    .fetch_all(pool)
    .await?;
    if rows.is_empty() && id.is_some() {
        return Err(Refused(NotFound));
    }
    Ok(rows.into_iter().map(|r| r.0).collect())
}

async fn read_version(
    tx: &mut PgConnection,
    app: ApplicationId,
    id: Uuid,
    version: i32,
) -> Result<CatalogVersion> {
    versions_in(tx, app, id, Some(version))
        .await?
        .pop()
        .ok_or(Refused(NotFound))
}
pub async fn versions(
    pool: &PgPool,
    app: ApplicationId,
    id: Uuid,
    version: Option<i32>,
) -> Result<Vec<CatalogVersion>> {
    versions_in(&mut *pool.acquire().await?, app, id, version).await
}
async fn versions_in(
    tx: &mut PgConnection,
    app: ApplicationId,
    id: Uuid,
    version: Option<i32>,
) -> Result<Vec<CatalogVersion>> {
    let rows = query_scalar::<_,Json<CatalogVersion>>(
        "SELECT jsonb_build_object('entryId',v.entry_id,'version',v.version,'digest',d.digest,'publishedAt',v.published_at,'publishedBy',v.published_by,'body',jsonb_build_object('kind',v.kind,'definition',d.body))
         FROM catalog_version v JOIN catalog_definition d ON (d.application_id,d.kind,d.digest)=(v.application_id,v.kind,v.definition_digest)
         WHERE v.application_id=$1 AND v.entry_id=$2 AND ($3::integer IS NULL OR v.version=$3) ORDER BY v.version DESC",
    ).bind(app.0).bind(id).bind(version).fetch_all(tx).await?;
    if rows.is_empty() {
        return Err(Refused(NotFound));
    }
    Ok(rows.into_iter().map(|r| r.0).collect())
}
pub async fn archive(pool: &PgPool, app: ApplicationId, id: Uuid, author: Publisher) -> Result<()> {
    let mut tx = pool.begin().await?;
    authorize(&mut tx, app, author).await?;
    let changed = query(
        "UPDATE catalog_entry SET archived_at=coalesce(archived_at,now()),archived_by=coalesce(archived_by,$3)
         WHERE application_id=$1 AND id=$2",
    ).bind(app.0).bind(id).bind(author.as_str()).execute(&mut *tx).await?;
    if changed.rows_affected() == 0 {
        return Err(Refused(NotFound));
    }
    tx.commit().await?;
    Ok(())
}

// A workflow can outlive its parent session. Retire manifests only once all
// owners have gone. Writers take key-share locks when reusing a body.
pub(crate) async fn collect_unused(
    pool: &PgPool,
    app: Option<ApplicationId>,
    limit: u32,
) -> std::result::Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    query(
        "WITH unused AS (
                SELECT x.application_id,x.id FROM execution_snapshot x
                WHERE ($1::uuid IS NULL OR x.application_id=$1)
                  AND NOT EXISTS (SELECT FROM session s WHERE (s.application_id,s.snapshot_id)=(x.application_id,x.id))
                  AND NOT EXISTS (SELECT FROM workflow w WHERE (w.application_id,w.snapshot_id)=(x.application_id,x.id))
                  AND NOT EXISTS (SELECT FROM run r WHERE (r.application_id,r.snapshot_id)=(x.application_id,x.id))
                  AND NOT EXISTS (SELECT FROM workflow_invocation i WHERE (i.application_id,i.snapshot_id)=(x.application_id,x.id))
                  AND NOT EXISTS (SELECT FROM execution_plan_revision p WHERE (p.application_id,p.snapshot_id)=(x.application_id,x.id))
                ORDER BY x.application_id,x.id LIMIT $2 FOR UPDATE OF x SKIP LOCKED
            ) DELETE FROM execution_snapshot x USING unused u WHERE (x.application_id,x.id)=(u.application_id,u.id)",
    )
    .bind(app.map(|a|a.0)).bind(i64::from(limit)).execute(&mut *tx).await?;
    query(
        "WITH unused AS (
                SELECT d.application_id,d.kind,d.digest FROM catalog_definition d
                WHERE ($1::uuid IS NULL OR d.application_id=$1)
                  AND NOT EXISTS (SELECT FROM catalog_version v WHERE (v.application_id,v.kind,v.definition_digest)=(d.application_id,d.kind,d.digest))
                  AND NOT EXISTS (SELECT FROM execution_snapshot_definition s WHERE (s.application_id,s.kind,s.digest)=(d.application_id,d.kind,d.digest))
                ORDER BY d.application_id,d.kind,d.digest LIMIT $2 FOR UPDATE OF d SKIP LOCKED
            ) DELETE FROM catalog_definition d USING unused u WHERE (d.application_id,d.kind,d.digest)=(u.application_id,u.kind,u.digest)",
    )
    .bind(app.map(|a|a.0)).bind(i64::from(limit)).execute(&mut *tx).await?;
    tx.commit().await
}
