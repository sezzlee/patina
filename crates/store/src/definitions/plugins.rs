//! Application plugin snapshots and atomic replacement of their children.
use crate::{
    StoreError,
    definitions::skills::{self, NewSkillVersion, SkillDeletion, SkillOwner},
    gateway::{external, oauth},
};
use chrono::{DateTime, Utc};
use patina_contracts::{
    ApplicationId,
    admin::{
        InstalledPlugin, PluginCompatibility, PluginIssue, PluginServer, PluginSetup, PluginSkill,
    },
    v1::valid_skill_segment,
};
use sqlx::{Acquire as _, FromRow, PgPool, Postgres, Transaction, query, query_as, query_scalar};
use uuid::Uuid;

#[derive(FromRow)]
struct Snapshot {
    id: Uuid,
    name: String,
    marketplace: String,
    repository: String,
    path: String,
    commit: String,
    version: Option<String>,
    description: Option<String>,
    installed_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    #[sqlx(json)]
    unsupported: Vec<PluginIssue>,
    #[sqlx(json)]
    skills: Vec<PluginSkill>,
    #[sqlx(json)]
    servers: Vec<PluginServer>,
}

impl From<Snapshot> for InstalledPlugin {
    fn from(p: Snapshot) -> Self {
        Self {
            id: p.id,
            name: p.name,
            marketplace: p.marketplace,
            repository: p.repository,
            path: p.path,
            commit: p.commit,
            version: p.version,
            description: p.description,
            installed_at: p.installed_at.to_rfc3339(),
            updated_at: p.updated_at.to_rfc3339(),
            compatibility: PluginCompatibility::for_components(
                p.skills.len() + p.servers.len(),
                p.unsupported.len(),
            ),
            skills: p.skills,
            servers: p.servers,
            unsupported: p.unsupported,
        }
    }
}

pub async fn list(
    pool: &PgPool,
    app: ApplicationId,
    id: Option<Uuid>,
) -> Result<Vec<InstalledPlugin>, StoreError> {
    let rows = query_as::<_, Snapshot>(
        "SELECT p.*,
            COALESCE((
                SELECT jsonb_agg(jsonb_build_object(
                    'id', s.id, 'name', s.name, 'sha256', encode(v.sha256, 'hex')
                ) ORDER BY s.name)
                FROM skill s
                LEFT JOIN skill_version v ON (v.skill_id, v.version) = (s.id, s.default_version)
                WHERE s.application_id = $1 AND s.plugin_id = p.id
            ), '[]') AS skills,
            COALESCE((
                SELECT jsonb_agg(jsonb_build_object(
                    'id', m.id, 'key', m.plugin_key, 'name', m.name, 'url', m.url,
                    'headerNames', m.plugin_header_names, 'redirectUri', m.plugin_redirect_uri,
                    'status', CASE
                        WHEN m.enabled THEN 'enabled'
                        WHEN m.plugin_status = 'needs_oauth_client'
                            AND m.oauth_issuer IS NOT NULL THEN 'disabled'
                        WHEN m.plugin_status = 'needs_secret_headers'
                            AND 'application_secret' = ANY(m.auth_modes) THEN 'disabled'
                        ELSE m.plugin_status END
                ) ORDER BY m.name)
                FROM mcp_server m WHERE m.application_id = $1 AND m.plugin_id = p.id
            ), '[]') AS servers
         FROM plugin p WHERE application_id = $1 AND ($2::uuid IS NULL OR id = $2) ORDER BY name",
    )
    .bind(app.0)
    .bind(id)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(Into::into).collect())
}

pub struct PluginVersion<'a> {
    pub name: &'a str,
    pub marketplace: &'a str,
    pub repository: &'a str,
    pub path: &'a str,
    pub commit: &'a str,
    pub version: Option<&'a str>,
    pub description: Option<&'a str>,
    pub unsupported: &'a [PluginIssue],
}

pub struct Server<'a> {
    pub id: Uuid,
    pub key: &'a str,
    pub name: &'a str,
    pub url: &'a str,
    pub headers: &'a [String],
    pub status: PluginSetup,
    pub redirect_uri: Option<&'a str>,
    pub oauth: Option<(oauth::OAuthTarget<'a>, oauth::OAuthClient<'a>)>,
}

impl Server<'_> {
    fn hint(&self) -> &'static str {
        match self.status {
            PluginSetup::NeedsOauthClient => "needs_oauth_client",
            PluginSetup::NeedsSecretHeaders => "needs_secret_headers",
            PluginSetup::Unreachable => "unreachable",
            _ => "disabled",
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum PluginWrite {
    Saved,
    NameTaken,
    NotFound,
    Stale,
    SkillInUse(String),
    ServerNameTaken(String),
    InvalidName,
}

/// The skill row locks cover object writes and the subsequent version commit.
pub struct Install {
    tx: Transaction<'static, Postgres>,
    app: ApplicationId,
    id: Uuid,
    name: String,
    removed: Vec<Uuid>,
}

async fn lock_previous(
    tx: &mut Transaction<'_, Postgres>,
    app: ApplicationId,
    old: &InstalledPlugin,
) -> Result<PluginWrite, StoreError> {
    let row: Option<(String, String)> =
        query_as("SELECT name,commit FROM plugin WHERE application_id=$1 AND id=$2 FOR UPDATE")
            .bind(app.0)
            .bind(old.id)
            .fetch_optional(&mut **tx)
            .await?;
    Ok(match row {
        None => PluginWrite::NotFound,
        Some((name, commit)) if name == old.name && commit == old.commit => PluginWrite::Saved,
        _ => PluginWrite::Stale,
    })
}

async fn remove_children(
    tx: &mut Transaction<'_, Postgres>,
    app: ApplicationId,
    old: &InstalledPlugin,
    keep_skills: &[String],
    keep_servers: &[String],
) -> Result<Result<Vec<Uuid>, PluginWrite>, StoreError> {
    let mut removed = Vec::new();
    for s in &old.skills {
        if keep_skills.contains(&s.name) {
            continue;
        }
        match skills::delete_locked(tx, SkillOwner::Application(app), s.id, Some(old.id)).await? {
            SkillDeletion::InUse => return Ok(Err(PluginWrite::SkillInUse(s.name.clone()))),
            SkillDeletion::Deleted => removed.push(s.id),
            _ => return Ok(Err(PluginWrite::Stale)),
        }
    }
    for s in &old.servers {
        if !keep_servers.contains(&s.key)
            && external::delete_locked(tx, app, s.id, Some(old.id)).await?
                != external::ServerDeletion::Deleted
        {
            return Ok(Err(PluginWrite::Stale));
        }
    }
    Ok(Ok(removed))
}

pub async fn uninstall(
    pool: &PgPool,
    app: ApplicationId,
    old: &InstalledPlugin,
) -> Result<PluginWrite, StoreError> {
    let mut tx = pool.begin().await?;
    let outcome = lock_previous(&mut tx, app, old).await?;
    if outcome != PluginWrite::Saved {
        return Ok(outcome);
    }
    if let Err(outcome) = remove_children(&mut tx, app, old, &[], &[]).await? {
        return Ok(outcome);
    }
    query("DELETE FROM plugin WHERE application_id=$1 AND id=$2")
        .bind(app.0)
        .bind(old.id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(PluginWrite::Saved)
}

/// Lock an existing installation for setup retries without replacing its contents.
pub async fn retry_setup(
    pool: &PgPool,
    app: ApplicationId,
    old: &InstalledPlugin,
) -> Result<Result<Install, PluginWrite>, StoreError> {
    let mut tx = pool.begin().await?;
    let outcome = lock_previous(&mut tx, app, old).await?;
    if outcome != PluginWrite::Saved {
        return Ok(Err(outcome));
    }
    Ok(Ok(Install {
        tx,
        app,
        id: old.id,
        name: old.name.clone(),
        removed: Vec::new(),
    }))
}

pub async fn begin(
    pool: &PgPool,
    app: ApplicationId,
    old: Option<&InstalledPlugin>,
    new: &PluginVersion<'_>,
    keep_skills: &[String],
    keep_servers: &[String],
) -> Result<Result<Install, PluginWrite>, StoreError> {
    if !valid_skill_segment(new.name) {
        return Ok(Err(PluginWrite::InvalidName));
    }
    let mut tx = pool.begin().await?;
    if query("SELECT FROM application WHERE id=$1 FOR KEY SHARE")
        .bind(app.0)
        .fetch_optional(&mut *tx)
        .await?
        .is_none()
    {
        return Ok(Err(PluginWrite::NotFound));
    }
    let (id, removed) = if let Some(old) = old {
        let outcome = lock_previous(&mut tx, app, old).await?;
        if outcome != PluginWrite::Saved {
            return Ok(Err(outcome));
        }
        if new.name != old.name {
            return Ok(Err(PluginWrite::InvalidName));
        }
        let removed = match remove_children(&mut tx, app, old, keep_skills, keep_servers).await? {
            Ok(ids) => ids,
            Err(e) => return Ok(Err(e)),
        };
        (old.id, removed)
    } else {
        (Uuid::now_v7(), Vec::new())
    };
    let saved = query(
        "INSERT INTO plugin (application_id, id, name, marketplace, repository, path, commit,
                             version, description, unsupported)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
         ON CONFLICT (application_id, name) DO UPDATE SET repository = $5, path = $6,
             commit = $7, version = $8, description = $9, unsupported = $10,
             updated_at = clock_timestamp()
         WHERE plugin.id = $2 AND plugin.application_id = $1",
    )
    .bind(app.0)
    .bind(id)
    .bind(new.name)
    .bind(new.marketplace)
    .bind(new.repository)
    .bind(new.path)
    .bind(new.commit)
    .bind(new.version)
    .bind(new.description)
    .bind(sqlx::types::Json(new.unsupported))
    .execute(&mut *tx)
    .await?;
    if saved.rows_affected() == 0 {
        return Ok(Err(PluginWrite::NameTaken));
    }
    Ok(Ok(Install {
        tx,
        app,
        id,
        name: new.name.into(),
        removed,
    }))
}

impl Install {
    #[must_use]
    pub fn id(&self) -> Uuid {
        self.id
    }

    pub async fn skill(
        &mut self,
        new: &NewSkillVersion<'_>,
    ) -> Result<Result<Uuid, PluginWrite>, StoreError> {
        if !new
            .name
            .split_once(':')
            .is_some_and(|(plugin, name)| plugin == self.name && valid_skill_segment(name))
        {
            return Ok(Err(PluginWrite::InvalidName));
        }
        let skill: Option<Uuid> = query_scalar(
            "INSERT INTO skill (application_id, name, plugin_id) VALUES ($1, $2, $3)
             ON CONFLICT (application_id, name) DO UPDATE SET updated_at = clock_timestamp()
             WHERE skill.application_id = $1 AND skill.plugin_id = $3 RETURNING id",
        )
        .bind(self.app.0)
        .bind(new.name)
        .bind(self.id)
        .fetch_optional(&mut *self.tx)
        .await?;
        let Some(skill) = skill else {
            return Ok(Err(PluginWrite::NameTaken));
        };
        skills::write_version(&mut self.tx, skill, new).await?;
        Ok(Ok(skill))
    }

    pub async fn server(&mut self, s: &Server<'_>) -> Result<PluginWrite, StoreError> {
        let status = s.hint();
        let inserted = query(
            "INSERT INTO mcp_server (application_id, plugin_id, id, plugin_key, name, url, enabled,
                                     plugin_status, plugin_header_names, plugin_redirect_uri, allow_writes)
             VALUES ($1, $2, $3, $4, $5, $6, false, $7, $8, $9, false)
             ON CONFLICT (application_id, name) DO NOTHING",
        )
        .bind(self.app.0)
        .bind(self.id)
        .bind(s.id)
        .bind(s.key)
        .bind(s.name)
        .bind(s.url)
        .bind(status)
        .bind(s.headers)
        .bind(s.redirect_uri)
        .execute(&mut *self.tx)
        .await?;
        if inserted.rows_affected() == 0 {
            return Ok(PluginWrite::ServerNameTaken(s.name.into()));
        }
        self.setup(s).await
    }

    pub async fn refresh_server(&mut self, s: &Server<'_>) -> Result<PluginWrite, StoreError> {
        // Recheck enablement under the row lock after probing outside the transaction.
        let state: Option<(bool,bool)> = query_as(
            "UPDATE mcp_server SET plugin_status = $6, plugin_header_names = $7,
                 plugin_redirect_uri = $8, updated_at = clock_timestamp()
             WHERE application_id = $1 AND plugin_id = $2 AND id = $3 AND plugin_key = $4 AND url = $5
             RETURNING enabled, oauth_issuer IS NOT NULL",
        )
        .bind(self.app.0).bind(self.id).bind(s.id).bind(s.key).bind(s.url)
        .bind(s.hint()).bind(s.headers).bind(s.redirect_uri)
        .fetch_optional(&mut *self.tx).await?;
        match state {
            None => Ok(PluginWrite::Stale),
            Some((true, _)) => Ok(PluginWrite::Saved),
            Some((false, true)) if s.status == PluginSetup::NeedsOauthClient => {
                // Retain an operator's registered client when setup is retried.
                self.enable(s.id, "oauth_connection").await?;
                Ok(PluginWrite::Saved)
            }
            Some((false, _)) => self.setup(s).await,
        }
    }

    async fn setup(&mut self, s: &Server<'_>) -> Result<PluginWrite, StoreError> {
        if s.status == PluginSetup::Enabled {
            self.enable(s.id, "none").await?;
        } else if let Some((target, client)) = &s.oauth {
            // Failed client sealing or rejected registration leaves only this server disabled.
            let mut savepoint = self.tx.begin().await?;
            if matches!(
                oauth::configure_locked(&mut savepoint, self.app, s.id, target, client).await,
                Ok(oauth::OAuthWrite::Saved)
            ) {
                savepoint.commit().await?;
                self.enable(s.id, "oauth_connection").await?;
            } else {
                savepoint.rollback().await?;
            }
        }
        Ok(PluginWrite::Saved)
    }

    async fn enable(&mut self, id: Uuid, mode: &str) -> Result<(), StoreError> {
        query(
            "UPDATE mcp_server SET enabled = true, auth_modes = ARRAY[$4]::text[],
                 plugin_status = 'disabled'
             WHERE application_id = $1 AND plugin_id = $2 AND id = $3",
        )
        .bind(self.app.0)
        .bind(self.id)
        .bind(id)
        .bind(mode)
        .execute(&mut *self.tx)
        .await?;
        Ok(())
    }

    pub async fn change_url(
        &mut self,
        id: Uuid,
        url: &str,
        headers: &[String],
    ) -> Result<PluginWrite, StoreError> {
        // Never forward credentials or a pending run's bearer to a different endpoint.
        let changed = query(
            "UPDATE mcp_server SET url = $4, enabled = false, plugin_status = 'url_changed',
                 allow_writes = false, tool_ceiling = DEFAULT, max_concurrent_calls = DEFAULT,
                 plugin_redirect_uri = NULL, plugin_header_names = $5,
                 auth_modes = ARRAY['caller_bearer'], oauth_issuer = NULL, oauth_resource = NULL,
                 oauth_scopes = '{}', oauth_issuer_in_callback = true,
                 secret_headers_generation = secret_headers_generation + 1,
                 updated_at = clock_timestamp()
             WHERE application_id = $1 AND plugin_id = $2 AND id = $3",
        )
        .bind(self.app.0)
        .bind(self.id)
        .bind(id)
        .bind(url)
        .bind(headers)
        .execute(&mut *self.tx)
        .await?;
        if changed.rows_affected() == 0 {
            return Ok(PluginWrite::NotFound);
        }
        crate::waits::termination::end_for_server(&mut self.tx, self.app, id).await?;
        oauth::retire_server_client(&mut self.tx, self.app, id).await?;
        for sql in [
            "DELETE FROM mcp_server_secret_header WHERE application_id=$1 AND server_id=$2",
            "DELETE FROM run_mcp_server WHERE application_id=$1 AND server_id=$2",
        ] {
            query(sql)
                .bind(self.app.0)
                .bind(id)
                .execute(&mut *self.tx)
                .await?;
        }
        Ok(PluginWrite::Saved)
    }

    pub async fn commit(self) -> Result<Vec<Uuid>, StoreError> {
        self.tx.commit().await?;
        Ok(self.removed)
    }
}
