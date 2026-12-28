mod analyze;
mod catalog;
mod install;

use axum::{
    Extension, Json,
    extract::{
        FromRequestParts, Path, Query, State,
        rejection::{JsonRejection, PathRejection, QueryRejection},
    },
    http::{StatusCode, request::Parts},
};
use patina_contracts::{
    ApplicationId,
    admin::{
        InstallPluginRequest, InstalledPlugin, PluginCatalog, PluginList, PluginPreview,
        PluginUpdate, PreviewPluginRequest, UpdatePluginRequest,
    },
    v1::ErrorCode,
};
use patina_store::{
    applications::application_exists,
    gateway::external,
    plugins::{self, PluginWrite},
};
use patina_tools::skill::source::valid_commit;
use serde::Deserialize;
use sqlx::PgPool;
use std::sync::Arc;
use uuid::Uuid;

use crate::{
    error::ApiError,
    extract::ResourceId,
    session_files::SessionObjects,
    skills::{
        self,
        github::{self, GitHubBases},
    },
};
use analyze::Analysis;
pub use analyze::PluginProbeFn;
pub use catalog::PluginMarketplace;
use catalog::{Cache, Catalog};

pub(super) const CATALOG: &str = "/plugin-catalog";
pub(super) const ROOT: &str = "/applications/{application_id}/plugins";
pub(super) const PREVIEW: &str = "/applications/{application_id}/plugins/preview";
pub(super) const BY_ID: &str = "/applications/{application_id}/plugins/{plugin_id}";
pub(super) const UPDATE: &str = "/applications/{application_id}/plugins/{plugin_id}/update";

admin_routes! {
    () {
        get CATALOG => catalog;
        get ROOT => list;
        post PREVIEW => preview;
        post ROOT => install;
        get BY_ID => get;
        delete BY_ID => uninstall;
        get UPDATE => check;
        post UPDATE => update;
    }
    layer Extension(Cache::default())
}

struct Context {
    pool: PgPool,
    bases: GitHubBases,
    config: Option<PluginMarketplace>,
    probe: Option<PluginProbeFn>,
    cache: Cache,
    objects: SessionObjects,
}

impl FromRequestParts<PgPool> for Context {
    type Rejection = ApiError;
    fn from_request_parts(
        parts: &mut Parts,
        pool: &PgPool,
    ) -> impl Future<Output = Result<Self, ApiError>> + Send {
        std::future::ready(Self::extract(parts, pool))
    }
}
impl Context {
    fn extract(parts: &Parts, pool: &PgPool) -> Result<Self, ApiError> {
        let ext = &parts.extensions;
        Ok(Self {
            pool: pool.clone(),
            bases: ext.get().cloned().ok_or_else(ApiError::internal)?,
            config: ext.get().cloned(),
            probe: ext.get().copied(),
            cache: ext.get().cloned().ok_or_else(ApiError::internal)?,
            objects: ext.get().cloned().ok_or_else(ApiError::internal)?,
        })
    }
}

const MISSING: &str = "The application or plugin was not found.";
type Segments = Result<Path<(String, String)>, PathRejection>;
fn ids(segments: Segments) -> Result<(ApplicationId, Uuid), ApiError> {
    let Path((app, id)) = segments?;
    Ok((
        ApplicationId(ResourceId::parse(&app)?.0),
        ResourceId::parse(&id)?.0,
    ))
}

fn conflict(message: impl Into<String>) -> ApiError {
    ApiError::new(StatusCode::CONFLICT, ErrorCode::Conflict, message)
}
fn refusal(result: PluginWrite) -> ApiError {
    match result {
        PluginWrite::NotFound => ApiError::not_found(MISSING),
        PluginWrite::NameTaken => {
            conflict("A plugin or skill with this name is already installed.")
        }
        PluginWrite::ServerNameTaken(name) => conflict(format!(
            "MCP server {name} already exists. Preview the plugin again."
        )),
        PluginWrite::SkillInUse(name) => conflict(format!(
            "An unfinished run uses {name}. Retry after it ends."
        )),
        PluginWrite::InvalidName => ApiError::validation("name"),
        PluginWrite::Stale => conflict("The plugin changed. Preview it again."),
        PluginWrite::Saved => ApiError::internal(),
    }
}

async fn installed(
    pool: &PgPool,
    app: ApplicationId,
    id: Uuid,
) -> Result<InstalledPlugin, ApiError> {
    plugins::list(pool, app, Some(id))
        .await?
        .pop()
        .ok_or_else(|| ApiError::not_found(MISSING))
}

impl Context {
    async fn catalog(&self, refresh: bool) -> Result<Arc<Catalog>, ApiError> {
        self.cache
            .load(&self.bases, self.config.as_ref(), refresh)
            .await
    }

    async fn analyze(
        &self,
        app: ApplicationId,
        catalog: &Catalog,
        name: &str,
        expected: Option<&str>,
        old: Option<&InstalledPlugin>,
    ) -> Result<Option<Analysis>, ApiError> {
        if expected.is_some_and(|c| !valid_commit(c)) {
            return Err(ApiError::validation("commit"));
        }
        let (entry, repo, commit) = catalog.locate(&self.bases, name).await?;
        if expected.is_some_and(|c| c != commit)
            || old.is_some_and(|p| p.marketplace != catalog.response.marketplace)
        {
            return Err(refusal(PluginWrite::Stale));
        }
        if expected.is_none() && old.is_some_and(|p| p.commit == commit) {
            return Ok(None);
        }
        let data = github::archive_bytes(&self.bases, &github::client()?, repo, &commit).await?;
        let directory = repo.path.clone().unwrap_or_default();
        let entry = entry.clone();
        let (mut analysis, configs) = tokio::task::spawn_blocking(move || {
            let files = github::archive::plugin(&data, &directory, |files| {
                analyze::plugin_paths(files, &entry)
            })?;
            Analysis::new(&files, &entry, commit)
        })
        .await
        .map_err(|_| ApiError::internal())??;
        let names = external::list_servers(&self.pool, app)
            .await?
            .ok_or_else(|| ApiError::not_found(MISSING))?
            .into_iter()
            .map(|s| s.name)
            .collect();
        analysis.probe(configs, names, old, self.probe).await;
        Ok(Some(analysis))
    }
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct Refresh {
    refresh: bool,
}

async fn catalog(
    ctx: Context,
    query: Result<Query<Refresh>, QueryRejection>,
) -> Result<Json<PluginCatalog>, ApiError> {
    Ok(Json(ctx.catalog(query?.refresh).await?.response.clone()))
}

async fn list(
    State(pool): State<PgPool>,
    ResourceId(id): ResourceId,
) -> Result<Json<PluginList>, ApiError> {
    let app = ApplicationId(id);
    if !application_exists(&pool, app).await? {
        return Err(ApiError::not_found(MISSING));
    }
    Ok(Json(PluginList {
        plugins: plugins::list(&pool, app, None).await?,
    }))
}
async fn get(
    State(pool): State<PgPool>,
    segments: Segments,
) -> Result<Json<InstalledPlugin>, ApiError> {
    let (app, id) = ids(segments)?;
    installed(&pool, app, id).await.map(Json)
}

async fn preview(
    ctx: Context,
    ResourceId(id): ResourceId,
    body: Result<Json<PreviewPluginRequest>, JsonRejection>,
) -> Result<Json<PluginPreview>, ApiError> {
    let Json(body) = body?;
    let app = ApplicationId(id);
    if !application_exists(&ctx.pool, app).await? {
        return Err(ApiError::not_found(MISSING));
    }
    let catalog = ctx.catalog(false).await?;
    let analysis = ctx
        .analyze(app, &catalog, &body.name, None, None)
        .await?
        .ok_or_else(ApiError::internal)?;
    Ok(Json(analysis.preview))
}

async fn install(
    ctx: Context,
    ResourceId(id): ResourceId,
    body: Result<Json<InstallPluginRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<InstalledPlugin>), ApiError> {
    let Json(body) = body?;
    let app = ApplicationId(id);
    if !application_exists(&ctx.pool, app).await? {
        return Err(ApiError::not_found(MISSING));
    }
    if plugins::list(&ctx.pool, app, None)
        .await?
        .iter()
        .any(|p| p.name == body.name)
    {
        return Err(refusal(PluginWrite::NameTaken));
    }
    let catalog = ctx.catalog(true).await?;
    let analysis = ctx
        .analyze(app, &catalog, &body.name, Some(&body.commit), None)
        .await?
        .ok_or_else(ApiError::internal)?;
    let plugin = install::save(&ctx, app, &catalog.response.marketplace, &analysis, None).await?;
    Ok((StatusCode::CREATED, Json(plugin)))
}

async fn check(ctx: Context, segments: Segments) -> Result<Json<PluginUpdate>, ApiError> {
    let (app, id) = ids(segments)?;
    let old = installed(&ctx.pool, app, id).await?;
    let catalog = ctx.catalog(true).await?;
    let Some(analysis) = ctx
        .analyze(app, &catalog, &old.name, None, Some(&old))
        .await?
    else {
        return Ok(Json(PluginUpdate {
            up_to_date: true,
            commit: old.commit,
            version: old.version,
            ..PluginUpdate::default()
        }));
    };
    Ok(Json(install::diff(&old, &analysis)))
}

async fn update(
    ctx: Context,
    segments: Segments,
    body: Result<Json<UpdatePluginRequest>, JsonRejection>,
) -> Result<Json<InstalledPlugin>, ApiError> {
    let Json(body) = body?;
    let (app, id) = ids(segments)?;
    let old = installed(&ctx.pool, app, id).await?;
    let catalog = ctx.catalog(true).await?;
    let Some(analysis) = ctx
        .analyze(app, &catalog, &old.name, Some(&body.commit), Some(&old))
        .await?
    else {
        return Ok(Json(old));
    };
    install::save(
        &ctx,
        app,
        &catalog.response.marketplace,
        &analysis,
        Some(&old),
    )
    .await
    .map(Json)
}

async fn uninstall(ctx: Context, segments: Segments) -> Result<StatusCode, ApiError> {
    let (app, id) = ids(segments)?;
    let old = installed(&ctx.pool, app, id).await?;
    let result = plugins::uninstall(&ctx.pool, app, &old).await?;
    if result != PluginWrite::Saved {
        return Err(refusal(result));
    }
    for s in old.skills {
        skills::remove_objects(&ctx.objects, s.id).await;
    }
    Ok(StatusCode::NO_CONTENT)
}
