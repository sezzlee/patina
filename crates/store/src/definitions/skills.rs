//! Agent Skills packages and the versions a run pins.

use chrono::{DateTime, Utc};
use patina_contracts::{ApplicationId, RunId, SessionId};
use serde_json::Value;
use sqlx::{
    AssertSqlSafe, FromRow, PgConnection, PgPool, Postgres, Transaction, query, query_as,
    query_scalar,
};
use uuid::Uuid;

use crate::{
    StoreError,
    run::fence::{RunFence, lock_run_fence},
    run::run_steps::{AppendStep, StepKind, append_locked},
};

/// More skills than this would crowd the catalog every run carries in its instructions.
pub const RUN_SKILLS_MAX: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SkillOwner {
    /// The operator's shared skill, visible to the applications it is enabled for.
    Shared,
    Application(ApplicationId),
}

impl SkillOwner {
    fn application(self) -> Option<Uuid> {
        match self {
            Self::Shared => None,
            Self::Application(app) => Some(app.0),
        }
    }
}

#[must_use]
pub fn skill_object_prefix(skill: Uuid) -> String {
    format!("skills/{skill}/")
}

#[must_use]
pub fn skill_object_key(skill: Uuid, sha256: &[u8; 32]) -> String {
    format!("{}{}", skill_object_prefix(skill), hex::encode(sha256))
}

#[derive(Debug, FromRow)]
pub struct Skill {
    pub plugin_id: Option<Uuid>,
    pub id: Uuid,
    pub name: String,
    pub default_version: Option<i32>,
    pub latest_version: Option<i32>,
    pub description: Option<String>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, FromRow)]
pub struct SkillVersion {
    pub version: i32,
    pub sha256: Vec<u8>,
    pub description: String,
    pub manifest: Value,
    pub source: Value,
    pub size_bytes: i32,
    pub file_count: i64,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, FromRow)]
pub struct LatestSkillSource {
    pub name: String,
    pub version: i32,
    pub source: Value,
}

pub struct NewSkillFile<'a> {
    pub path: &'a str,
    pub sha256: [u8; 32],
    pub size_bytes: i32,
}

/// A validated package to record; its files are already in the object store under
/// [`skill_object_key`].
pub struct NewSkillVersion<'a> {
    pub name: &'a str,
    pub description: &'a str,
    pub manifest: &'a Value,
    pub source: &'a Value,
    pub sha256: [u8; 32],
    pub files: &'a [NewSkillFile<'a>],
    pub make_default: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub enum VersionWrite {
    Created {
        skill: Uuid,
        version: i32,
    },
    /// The skill already has a version with this digest.
    Existing {
        skill: Uuid,
        version: i32,
    },
    OwnerNotFound,
    ReservedName,
}

#[derive(Debug, PartialEq, Eq)]
pub enum DefaultWrite {
    Saved,
    SkillNotFound,
    VersionNotFound,
}

#[derive(Debug, PartialEq, Eq)]
pub enum SharingWrite {
    Saved,
    ApplicationNotFound,
    SkillNotFound,
}

#[derive(Debug, PartialEq, Eq)]
pub enum PinRefusal {
    Unknown(String),
    TooMany,
}

#[derive(Debug, FromRow, PartialEq, Eq)]
pub struct RunSkill {
    pub skill_id: Uuid,
    pub version: i32,
    pub name: String,
    pub description: String,
}

#[derive(Debug, PartialEq, Eq)]
pub struct RunSkillFile {
    pub object_key: String,
    pub size_bytes: i32,
}

#[derive(Debug, FromRow)]
pub struct PinnedSkillFile {
    pub skill_id: Uuid,
    pub name: String,
    pub path: String,
    pub sha256: Vec<u8>,
    pub size_bytes: i32,
}

#[derive(Debug, PartialEq, Eq)]
pub struct SkillVersionUsage {
    pub version: i32,
    pub pinned_runs: i64,
    pub loaded_runs: i64,
    pub last_loaded_at: Option<DateTime<Utc>>,
}

const OWNED: &str = "application_id IS NOT DISTINCT FROM $1";
const SKILL_SUMMARY: &str =
    "SELECT s.id, s.plugin_id, s.name, s.default_version, l.version AS latest_version,
            COALESCE(d.description, l.description) AS description, s.updated_at
     FROM skill s
     LEFT JOIN skill_version d ON d.skill_id = s.id AND d.version = s.default_version
     LEFT JOIN LATERAL (SELECT version, description FROM skill_version v
                        WHERE v.skill_id = s.id ORDER BY version DESC LIMIT 1) l ON true";
const VERSION_SUMMARY: &str =
    "SELECT v.version, v.sha256, v.description, v.manifest, v.source, v.size_bytes, v.created_at,
            (SELECT COUNT(*) FROM skill_file f
             WHERE f.skill_id = v.skill_id AND f.version = v.version) AS file_count
     FROM skill_version v";

pub async fn list_skills(pool: &PgPool, owner: SkillOwner) -> Result<Vec<Skill>, StoreError> {
    Ok(query_as(AssertSqlSafe(format!(
        "{SKILL_SUMMARY} WHERE s.{OWNED} ORDER BY s.name"
    )))
    .bind(owner.application())
    .fetch_all(pool)
    .await?)
}

pub async fn list_shared_skills(
    pool: &PgPool,
    app: ApplicationId,
) -> Result<Vec<Skill>, StoreError> {
    Ok(query_as(AssertSqlSafe(format!(
        "{SKILL_SUMMARY} WHERE s.application_id IS NULL
         AND EXISTS (SELECT FROM application_skill a WHERE a.application_id = $1
                     AND a.skill_id = s.id)
         ORDER BY s.name"
    )))
    .bind(app.0)
    .fetch_all(pool)
    .await?)
}

pub async fn list_skill_versions(
    pool: &PgPool,
    owner: SkillOwner,
    skill: Uuid,
) -> Result<Option<Vec<SkillVersion>>, StoreError> {
    let mut tx = pool.begin().await?;
    if query(AssertSqlSafe(format!(
        "SELECT FROM skill WHERE id = $2 AND {OWNED}"
    )))
    .bind(owner.application())
    .bind(skill)
    .fetch_optional(&mut *tx)
    .await?
    .is_none()
    {
        return Ok(None);
    }
    let versions = query_as(AssertSqlSafe(format!(
        "{VERSION_SUMMARY} WHERE v.skill_id = $1 ORDER BY v.version DESC"
    )))
    .bind(skill)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(versions))
}

pub async fn skill_usage(
    pool: &PgPool,
    owner: SkillOwner,
    skill: Uuid,
) -> Result<Option<Vec<SkillVersionUsage>>, StoreError> {
    let rows = query_as::<_, (Option<i32>, i64, i64, Option<DateTime<Utc>>)>(
        "SELECT v.version, counts.pinned_runs, counts.loaded_runs, counts.last_loaded_at
         FROM skill s
         LEFT JOIN skill_version v ON v.skill_id = s.id
         CROSS JOIN LATERAL (
             SELECT COUNT(*) FILTER (WHERE r.created_at >= cutoff.start_at) AS pinned_runs,
                    COUNT(*) FILTER (WHERE rs.loaded_at >= cutoff.start_at) AS loaded_runs,
                    MAX(rs.loaded_at) FILTER (WHERE rs.loaded_at >= cutoff.start_at) AS last_loaded_at
             FROM run_skill rs
             JOIN run r ON r.application_id = rs.application_id AND r.id = rs.run_id
             CROSS JOIN (SELECT now() - interval '30 days' AS start_at) cutoff
             WHERE rs.skill_id = s.id AND rs.version = v.version
               AND (s.application_id IS NULL OR rs.application_id = s.application_id)
         ) counts
         WHERE s.application_id IS NOT DISTINCT FROM $1 AND s.id = $2
         ORDER BY v.version DESC",
    )
    .bind(owner.application())
    .bind(skill)
    .fetch_all(pool)
    .await?;
    if rows.is_empty() {
        return Ok(None);
    }
    Ok(Some(
        rows.into_iter()
            .filter_map(|(version, pinned_runs, loaded_runs, last_loaded_at)| {
                version.map(|version| SkillVersionUsage {
                    version,
                    pinned_runs,
                    loaded_runs,
                    last_loaded_at,
                })
            })
            .collect(),
    ))
}

pub async fn latest_skill_source(
    pool: &PgPool,
    owner: SkillOwner,
    skill: Uuid,
) -> Result<Option<LatestSkillSource>, StoreError> {
    Ok(query_as(AssertSqlSafe(format!(
        "SELECT s.name, v.version, v.source FROM skill s
         JOIN LATERAL (SELECT version, source FROM skill_version
                       WHERE skill_id = s.id ORDER BY version DESC LIMIT 1) v ON true
         WHERE s.id = $2 AND s.{OWNED}"
    )))
    .bind(owner.application())
    .bind(skill)
    .fetch_optional(pool)
    .await?)
}

/// Returns the skill's id, creating the row, so its files can be stored under
/// [`skill_object_key`] before [`record_skill_version`] references them. `None` when the owning
/// application does not exist or the name is reserved for a plugin.
pub async fn ensure_skill(
    pool: &PgPool,
    owner: SkillOwner,
    name: &str,
) -> Result<Option<Uuid>, StoreError> {
    if name.contains(':') {
        return Ok(None);
    }
    let mut tx = pool.begin().await?;
    if let Some(app) = owner.application()
        && query("SELECT FROM application WHERE id = $1 FOR KEY SHARE")
            .bind(app)
            .fetch_optional(&mut *tx)
            .await?
            .is_none()
    {
        return Ok(None);
    }
    let skill = query_scalar(
        "INSERT INTO skill (application_id, name) VALUES ($1, $2)
         ON CONFLICT (application_id, name) DO UPDATE SET name = EXCLUDED.name
         RETURNING id",
    )
    .bind(owner.application())
    .bind(name)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(skill))
}

/// Records a package whose files are already stored. Uploads of one skill are serialised on
/// its row, so version numbers have no gaps and a repeated upload returns its version.
pub async fn record_skill_version(
    pool: &PgPool,
    owner: SkillOwner,
    new: &NewSkillVersion<'_>,
) -> Result<VersionWrite, StoreError> {
    if new.name.contains(':') {
        return Ok(VersionWrite::ReservedName);
    }
    let mut tx = pool.begin().await?;
    if let Some(app) = owner.application()
        && query("SELECT FROM application WHERE id = $1 FOR KEY SHARE")
            .bind(app)
            .fetch_optional(&mut *tx)
            .await?
            .is_none()
    {
        return Ok(VersionWrite::OwnerNotFound);
    }
    let skill: Uuid = query_scalar(
        "INSERT INTO skill (application_id, name) VALUES ($1, $2)
         ON CONFLICT (application_id, name) DO UPDATE SET updated_at = clock_timestamp()
         RETURNING id",
    )
    .bind(owner.application())
    .bind(new.name)
    .fetch_one(&mut *tx)
    .await?;
    let (version, created) = write_version(&mut tx, skill, new).await?;
    tx.commit().await?;
    Ok(if created {
        VersionWrite::Created { skill, version }
    } else {
        VersionWrite::Existing { skill, version }
    })
}

pub(crate) async fn write_version(
    conn: &mut PgConnection,
    skill: Uuid,
    new: &NewSkillVersion<'_>,
) -> Result<(i32, bool), StoreError> {
    let existing: Option<i32> =
        query_scalar("SELECT version FROM skill_version WHERE skill_id = $1 AND sha256 = $2")
            .bind(skill)
            .bind(new.sha256.as_slice())
            .fetch_optional(&mut *conn)
            .await?;
    let (version, created) = if let Some(version) = existing {
        (version, false)
    } else {
        let version: i32 = query_scalar(
            "INSERT INTO skill_version (skill_id, version, sha256, description, manifest, source,
                                        size_bytes)
             SELECT $1, COALESCE(MAX(version), 0) + 1, $2, $3, $4, $5, $6
             FROM skill_version WHERE skill_id = $1
             RETURNING version",
        )
        .bind(skill)
        .bind(new.sha256.as_slice())
        .bind(new.description)
        .bind(new.manifest)
        .bind(new.source)
        .bind(new.files.iter().map(|file| file.size_bytes).sum::<i32>())
        .fetch_one(&mut *conn)
        .await?;
        query(
            "INSERT INTO skill_file (skill_id, version, path, sha256, size_bytes)
             SELECT $1, $2, * FROM UNNEST($3::text[], $4::bytea[], $5::int[])",
        )
        .bind(skill)
        .bind(version)
        .bind(new.files.iter().map(|file| file.path).collect::<Vec<_>>())
        .bind(
            new.files
                .iter()
                .map(|file| file.sha256.to_vec())
                .collect::<Vec<_>>(),
        )
        .bind(
            new.files
                .iter()
                .map(|file| file.size_bytes)
                .collect::<Vec<_>>(),
        )
        .execute(&mut *conn)
        .await?;
        (version, true)
    };
    if new.make_default {
        query("UPDATE skill SET default_version = $2 WHERE id = $1")
            .bind(skill)
            .bind(version)
            .execute(&mut *conn)
            .await?;
    }
    Ok((version, created))
}

/// Holds the skill row stable while its upload or failed-upload cleanup changes object storage.
pub struct SkillUpload {
    tx: Transaction<'static, Postgres>,
    skill: Uuid,
}

pub async fn lock_skill_upload(
    pool: &PgPool,
    owner: SkillOwner,
    skill: Uuid,
) -> Result<Option<SkillUpload>, StoreError> {
    let mut tx = pool.begin().await?;
    let exists = query(AssertSqlSafe(format!(
        "SELECT FROM skill WHERE id = $2 AND {OWNED} FOR NO KEY UPDATE"
    )))
    .bind(owner.application())
    .bind(skill)
    .fetch_optional(&mut *tx)
    .await?
    .is_some();
    Ok(exists.then_some(SkillUpload { tx, skill }))
}

impl SkillUpload {
    pub async fn latest_version(&mut self) -> Result<Option<i32>, StoreError> {
        Ok(
            query_scalar("SELECT MAX(version) FROM skill_version WHERE skill_id = $1")
                .bind(self.skill)
                .fetch_one(&mut *self.tx)
                .await?,
        )
    }

    pub async fn record(
        mut self,
        new: &NewSkillVersion<'_>,
    ) -> Result<(Skill, SkillVersion, bool), StoreError> {
        query("UPDATE skill SET updated_at = clock_timestamp() WHERE id = $1")
            .bind(self.skill)
            .execute(&mut *self.tx)
            .await?;
        let (version, created) = write_version(&mut self.tx, self.skill, new).await?;
        let skill = query_as(AssertSqlSafe(format!("{SKILL_SUMMARY} WHERE s.id = $1")))
            .bind(self.skill)
            .fetch_one(&mut *self.tx)
            .await?;
        let version = query_as(AssertSqlSafe(format!(
            "{VERSION_SUMMARY} WHERE v.skill_id = $1 AND v.version = $2"
        )))
        .bind(self.skill)
        .bind(version)
        .fetch_one(&mut *self.tx)
        .await?;
        self.tx.commit().await?;
        Ok((skill, version, created))
    }

    pub async fn referenced_digests(
        &mut self,
        digests: &[[u8; 32]],
    ) -> Result<Vec<Vec<u8>>, StoreError> {
        let digests = digests
            .iter()
            .map(|digest| digest.to_vec())
            .collect::<Vec<_>>();
        Ok(query_scalar(
            "SELECT DISTINCT sha256 FROM skill_file
             WHERE skill_id = $1 AND sha256 = ANY($2)",
        )
        .bind(self.skill)
        .bind(digests)
        .fetch_all(&mut *self.tx)
        .await?)
    }
}

/// Promotes a version to the one runs pin, or with `None` takes the skill out of catalogs.
pub async fn set_default_version(
    pool: &PgPool,
    owner: SkillOwner,
    skill: Uuid,
    version: Option<i32>,
) -> Result<DefaultWrite, StoreError> {
    let saved = query(AssertSqlSafe(format!(
        "UPDATE skill SET default_version = $3, updated_at = clock_timestamp()
         WHERE id = $2 AND {OWNED}
           AND ($3::int IS NULL OR EXISTS (SELECT FROM skill_version
                                          WHERE skill_id = $2 AND version = $3))"
    )))
    .bind(owner.application())
    .bind(skill)
    .bind(version)
    .execute(pool)
    .await?;
    if saved.rows_affected() > 0 {
        return Ok(DefaultWrite::Saved);
    }
    Ok(
        if query(AssertSqlSafe(format!(
            "SELECT FROM skill WHERE id = $2 AND {OWNED}"
        )))
        .bind(owner.application())
        .bind(skill)
        .fetch_optional(pool)
        .await?
        .is_some()
        {
            DefaultWrite::VersionNotFound
        } else {
            DefaultWrite::SkillNotFound
        },
    )
}

/// Deletes the skill and every run's pin of it; the caller then removes
/// [`skill_object_prefix`]. A run that already loaded the skill keeps the text in its history.
#[derive(Debug, PartialEq, Eq)]
pub enum SkillDeletion {
    Deleted,
    NotFound,
    InUse,
    OwnedByPlugin,
}

/// Refuses while a run that has not finished pins the skill. The row lock conflicts with the
/// key-share lock run acceptance takes when it pins, so no run can pin a skill being deleted.
pub async fn delete_skill(
    pool: &PgPool,
    owner: SkillOwner,
    skill: Uuid,
) -> Result<SkillDeletion, StoreError> {
    let mut tx = pool.begin().await?;
    let result = delete_locked(&mut tx, owner, skill, None).await?;
    tx.commit().await?;
    Ok(result)
}

pub(crate) async fn delete_locked(
    tx: &mut PgConnection,
    owner: SkillOwner,
    skill: Uuid,
    plugin: Option<Uuid>,
) -> Result<SkillDeletion, StoreError> {
    let found: Option<Option<Uuid>> = query_scalar(AssertSqlSafe(format!(
        "SELECT plugin_id FROM skill WHERE id = $2 AND {OWNED} FOR UPDATE"
    )))
    .bind(owner.application())
    .bind(skill)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(actual) = found else {
        return Ok(SkillDeletion::NotFound);
    };
    if actual != plugin {
        return Ok(SkillDeletion::OwnedByPlugin);
    }
    let in_use: bool = query_scalar(
        "SELECT EXISTS (
            SELECT FROM run_skill p
            JOIN run r ON r.application_id = p.application_id AND r.id = p.run_id
            WHERE p.skill_id = $1 AND ($2::uuid IS NULL OR p.application_id=$2) AND r.status NOT IN ('succeeded', 'failed', 'cancelled'))",
    )
    .bind(skill).bind(owner.application())
    .fetch_one(&mut *tx)
    .await?;
    if in_use {
        return Ok(SkillDeletion::InUse);
    }
    query(AssertSqlSafe(format!(
        "DELETE FROM skill WHERE id = $2 AND {OWNED}"
    )))
    .bind(owner.application())
    .bind(skill)
    .execute(&mut *tx)
    .await?;
    Ok(SkillDeletion::Deleted)
}

pub async fn set_shared_skill(
    pool: &PgPool,
    app: ApplicationId,
    skill: Uuid,
    enabled: bool,
) -> Result<SharingWrite, StoreError> {
    let mut tx = pool.begin().await?;
    if query("SELECT FROM application WHERE id = $1 FOR KEY SHARE")
        .bind(app.0)
        .fetch_optional(&mut *tx)
        .await?
        .is_none()
    {
        return Ok(SharingWrite::ApplicationNotFound);
    }
    if query("SELECT FROM skill WHERE id = $1 AND application_id IS NULL FOR KEY SHARE")
        .bind(skill)
        .fetch_optional(&mut *tx)
        .await?
        .is_none()
    {
        return Ok(SharingWrite::SkillNotFound);
    }
    let sql = if enabled {
        "INSERT INTO application_skill (application_id, skill_id) VALUES ($1, $2)
         ON CONFLICT DO NOTHING"
    } else {
        "DELETE FROM application_skill WHERE application_id = $1 AND skill_id = $2"
    };
    query(sql).bind(app.0).bind(skill).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(SharingWrite::Saved)
}

/// Pins, inside run acceptance, the default version of every skill the application can see,
/// or of the named ones. An application's own skill hides a shared skill of the same name.
/// The skill versions a run will pin, chosen before the run row exists so a refused selection
/// leaves nothing behind.
#[derive(Debug, Default)]
pub struct SelectedSkills(Vec<(Uuid, i32, String)>);

pub async fn select_run_skills(
    conn: &mut PgConnection,
    app: ApplicationId,
    selection: Option<&[String]>,
) -> Result<Result<SelectedSkills, PinRefusal>, StoreError> {
    if selection.is_some_and(|names| names.len() > RUN_SKILLS_MAX) {
        return Ok(Err(PinRefusal::TooMany));
    }
    if selection.is_some_and(<[String]>::is_empty) {
        return Ok(Ok(SelectedSkills::default()));
    }
    let rows: Vec<(Uuid, i32, String)> = query_as(
        "SELECT s.id, s.default_version, s.name FROM skill s
         WHERE s.default_version IS NOT NULL
           AND ($2::text[] IS NULL OR s.name = ANY($2))
           AND (s.application_id = $1
                OR (s.application_id IS NULL
                    AND EXISTS (SELECT FROM application_skill a
                                WHERE a.application_id = $1 AND a.skill_id = s.id)))
         ORDER BY s.name, s.application_id NULLS LAST
         FOR KEY SHARE OF s",
    )
    .bind(app.0)
    .bind(selection)
    .fetch_all(&mut *conn)
    .await?;
    let mut pinned: Vec<(Uuid, i32, String)> = Vec::with_capacity(rows.len());
    for row in rows {
        if pinned.last().is_none_or(|last| last.2 != row.2) {
            pinned.push(row);
        }
    }
    if let Some(missing) = selection
        .into_iter()
        .flatten()
        .find(|name| !pinned.iter().any(|row| &row.2 == *name))
    {
        return Ok(Err(PinRefusal::Unknown(missing.clone())));
    }
    if pinned.len() > RUN_SKILLS_MAX {
        return Ok(Err(PinRefusal::TooMany));
    }
    Ok(Ok(SelectedSkills(pinned)))
}

pub async fn pin_run_skills(
    conn: &mut PgConnection,
    app: ApplicationId,
    run: RunId,
    selected: SelectedSkills,
) -> Result<(), StoreError> {
    if selected.0.is_empty() {
        return Ok(());
    }
    let (skills, rest): (Vec<_>, Vec<_>) = selected
        .0
        .into_iter()
        .map(|(skill, version, name)| (skill, (version, name)))
        .unzip();
    let (versions, names): (Vec<_>, Vec<_>) = rest.into_iter().unzip();
    query(
        "INSERT INTO run_skill (application_id, run_id, skill_id, version, name)
         SELECT $1, $2, * FROM UNNEST($3::uuid[], $4::int[], $5::text[])",
    )
    .bind(app.0)
    .bind(run.0)
    .bind(skills)
    .bind(versions)
    .bind(names)
    .execute(conn)
    .await?;
    Ok(())
}

/// The catalog a run shows the model, in a stable order so the prompt prefix stays cacheable.
pub async fn run_skills(
    pool: &PgPool,
    app: ApplicationId,
    run: RunId,
) -> Result<Vec<RunSkill>, StoreError> {
    Ok(query_as(
        "SELECT r.skill_id, r.version, r.name, v.description
         FROM run_skill r JOIN skill_version v USING (skill_id, version)
         WHERE r.application_id = $1 AND r.run_id = $2 ORDER BY r.name",
    )
    .bind(app.0)
    .bind(run.0)
    .fetch_all(pool)
    .await?)
}

/// Records a successful skill load at the same boundary as its tool result.
pub async fn record_skill_result(
    pool: &PgPool,
    run: RunFence,
    skill: &str,
    payload: &Value,
) -> Result<AppendStep, StoreError> {
    let mut tx = pool.begin().await?;
    lock_run_fence(&mut tx, run).await?;
    let outcome = append_locked(&mut tx, run, StepKind::ToolResult, payload).await?;
    if outcome != AppendStep::Committed {
        if outcome == AppendStep::PayloadTooLarge {
            tx.commit().await?;
        }
        return Ok(outcome);
    }
    query(
        "UPDATE run_skill SET loaded_at = now()
         WHERE application_id = $1 AND run_id = $2 AND name = $3 AND loaded_at IS NULL",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(skill)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(outcome)
}

pub async fn session_loaded_skills(
    pool: &PgPool,
    application: ApplicationId,
    session: SessionId,
    run: RunId,
) -> Result<Vec<(String, i32)>, StoreError> {
    Ok(query_as(
        "SELECT pinned.name, pinned.version
         FROM run_skill pinned
         WHERE pinned.application_id = $1 AND pinned.run_id = $2
           AND EXISTS (
               SELECT 1 FROM run r
               JOIN run_skill loaded ON loaded.application_id = r.application_id
                                    AND loaded.run_id = r.id AND loaded.name = pinned.name
               WHERE r.application_id = $1 AND r.session_id = $3 AND loaded.loaded_at IS NOT NULL
           )
         ORDER BY pinned.name COLLATE \"C\"",
    )
    .bind(application.0)
    .bind(run.0)
    .bind(session.0)
    .fetch_all(pool)
    .await?)
}

pub async fn run_skill_file(
    pool: &PgPool,
    app: ApplicationId,
    run: RunId,
    name: &str,
    path: &str,
) -> Result<Option<RunSkillFile>, StoreError> {
    let row: Option<(Uuid, Vec<u8>, i32)> = query_as(
        "SELECT r.skill_id, f.sha256, f.size_bytes
         FROM run_skill r JOIN skill_file f USING (skill_id, version)
         WHERE r.application_id = $1 AND r.run_id = $2 AND r.name = $3 AND f.path = $4",
    )
    .bind(app.0)
    .bind(run.0)
    .bind(name)
    .bind(path)
    .fetch_optional(pool)
    .await?;
    row.map(|(skill, sha256, size_bytes)| {
        let sha256: [u8; 32] = sha256
            .try_into()
            .map_err(|_| sqlx::Error::Protocol("invalid skill file digest".into()))?;
        Ok(RunSkillFile {
            object_key: skill_object_key(skill, &sha256),
            size_bytes,
        })
    })
    .transpose()
}

pub async fn run_skill_files(
    pool: &PgPool,
    app: ApplicationId,
    run: RunId,
) -> Result<Vec<PinnedSkillFile>, StoreError> {
    Ok(query_as(
        "SELECT r.skill_id, r.name, f.path, f.sha256, f.size_bytes
         FROM run_skill r JOIN skill_file f USING (skill_id, version)
         WHERE r.application_id = $1 AND r.run_id = $2
         ORDER BY r.name, f.path COLLATE \"C\"",
    )
    .bind(app.0)
    .bind(run.0)
    .fetch_all(pool)
    .await?)
}
