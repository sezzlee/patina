use axum::{
    Extension, Json,
    extract::{
        Path, Query, Request, State,
        rejection::{JsonRejection, PathRejection, QueryRejection},
    },
    http::{Method, StatusCode},
};
use patina_contracts::{
    ApplicationId,
    admin::{
        ImportSkillLockRequest, ImportSkillRequest, SetSkillDefaultRequest, SkillList, SkillUsage,
        SkillUsageCounts, SkillVersionList, SkillVersionUsage, SyncSkillRequest,
    },
};
use patina_store::{
    applications::application_exists,
    skills::{SharingWrite, SkillOwner, list_shared_skills, set_shared_skill, skill_usage},
};
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    NoStore,
    error::ApiError,
    extract::ResourceId,
    no_store,
    resources::timestamp,
    session_files::SessionObjects,
    skills::{self, UploadQuery, UploadResponse, github::GitHubBases},
};

pub(super) const SHARED: &str = "/skills";
pub(super) const SHARED_IMPORT: &str = "/skills/import";
pub(super) const SHARED_IMPORT_LOCK: &str = "/skills/import-lock";
pub(super) const SHARED_SYNC: &str = "/skills/{skill_id}/sync";
pub(super) const SHARED_VERSIONS: &str = "/skills/{skill_id}/versions";
pub(super) const SHARED_USAGE: &str = "/skills/{skill_id}/usage";
pub(super) const SHARED_DEFAULT: &str = "/skills/{skill_id}/default";
pub(super) const SHARED_SKILL: &str = "/skills/{skill_id}";
pub(super) const OWNED: &str = "/applications/{application_id}/skills";
pub(super) const OWNED_IMPORT: &str = "/applications/{application_id}/skills/import";
pub(super) const OWNED_IMPORT_LOCK: &str = "/applications/{application_id}/skills/import-lock";
pub(super) const OWNED_SYNC: &str = "/applications/{application_id}/skills/{skill_id}/sync";
pub(super) const OWNED_VERSIONS: &str = "/applications/{application_id}/skills/{skill_id}/versions";
pub(super) const OWNED_USAGE: &str = "/applications/{application_id}/skills/{skill_id}/usage";
pub(super) const OWNED_DEFAULT: &str = "/applications/{application_id}/skills/{skill_id}/default";
pub(super) const OWNED_SKILL: &str = "/applications/{application_id}/skills/{skill_id}";
pub(super) const ENABLED: &str = "/applications/{application_id}/shared-skills";
pub(super) const ENABLED_SKILL: &str = "/applications/{application_id}/shared-skills/{skill_id}";

const APPLICATION_NOT_FOUND: &str = "The application was not found.";

admin_routes! {
    () {
        get SHARED => list_shared;
        post SHARED => upload_shared;
        post SHARED_IMPORT => import_shared;
        post SHARED_IMPORT_LOCK => import_shared_lock;
        post SHARED_SYNC => sync_shared;
        get SHARED_VERSIONS => shared_versions;
        get SHARED_USAGE => shared_usage;
        put SHARED_DEFAULT => set_shared_default;
        delete SHARED_SKILL => delete_shared;
        get OWNED => list_application;
        post OWNED => upload_application;
        post OWNED_IMPORT => import_application;
        post OWNED_IMPORT_LOCK => import_application_lock;
        post OWNED_SYNC => sync_application;
        get OWNED_VERSIONS => application_versions;
        get OWNED_USAGE => application_usage;
        put OWNED_DEFAULT => set_application_default;
        delete OWNED_SKILL => delete_application;
        get ENABLED => list_enabled;
        put ENABLED_SKILL => share;
        delete ENABLED_SKILL => share;
    }
}

async fn list_shared(State(pool): State<PgPool>) -> Result<NoStore<Json<SkillList>>, ApiError> {
    skills::list_owned(&pool, SkillOwner::Shared).await
}

async fn upload_shared(
    State(pool): State<PgPool>,
    Extension(objects): Extension<SessionObjects>,
    query: Result<Query<UploadQuery>, QueryRejection>,
    request: Request,
) -> Result<UploadResponse, ApiError> {
    skills::upload_owned(&pool, SkillOwner::Shared, &objects, query, request).await
}

async fn import_shared(
    State(pool): State<PgPool>,
    Extension(objects): Extension<SessionObjects>,
    Extension(bases): Extension<GitHubBases>,
    body: Result<Json<ImportSkillRequest>, JsonRejection>,
) -> Result<UploadResponse, ApiError> {
    skills::import_owned(&pool, SkillOwner::Shared, &objects, &bases, body?.0).await
}

async fn import_shared_lock(
    State(pool): State<PgPool>,
    Extension(objects): Extension<SessionObjects>,
    Extension(bases): Extension<GitHubBases>,
    body: Result<Json<ImportSkillLockRequest>, JsonRejection>,
) -> Result<skills::lock::Response, ApiError> {
    skills::lock::import_owned(&pool, SkillOwner::Shared, &objects, &bases, body?.0).await
}

async fn sync_shared(
    State(pool): State<PgPool>,
    ResourceId(skill): ResourceId,
    Extension(objects): Extension<SessionObjects>,
    Extension(bases): Extension<GitHubBases>,
    body: Result<Json<SyncSkillRequest>, JsonRejection>,
) -> Result<UploadResponse, ApiError> {
    skills::sync_owned(&pool, SkillOwner::Shared, skill, &objects, &bases, body?.0).await
}

async fn shared_versions(
    State(pool): State<PgPool>,
    ResourceId(skill): ResourceId,
) -> Result<NoStore<Json<SkillVersionList>>, ApiError> {
    skills::versions_owned(&pool, SkillOwner::Shared, skill).await
}

async fn shared_usage(
    State(pool): State<PgPool>,
    ResourceId(skill): ResourceId,
) -> Result<NoStore<Json<SkillUsage>>, ApiError> {
    usage(&pool, SkillOwner::Shared, skill).await
}

async fn set_shared_default(
    State(pool): State<PgPool>,
    ResourceId(skill): ResourceId,
    body: Result<Json<SetSkillDefaultRequest>, JsonRejection>,
) -> Result<NoStore<StatusCode>, ApiError> {
    skills::set_default_owned(&pool, SkillOwner::Shared, skill, body?.0).await
}

async fn delete_shared(
    State(pool): State<PgPool>,
    ResourceId(skill): ResourceId,
    Extension(objects): Extension<SessionObjects>,
) -> Result<NoStore<StatusCode>, ApiError> {
    skills::delete_owned(&pool, SkillOwner::Shared, skill, &objects).await
}

async fn list_application(
    State(pool): State<PgPool>,
    ResourceId(app): ResourceId,
) -> Result<NoStore<Json<SkillList>>, ApiError> {
    let app = ApplicationId(app);
    require_application(&pool, app).await?;
    skills::list_owned(&pool, SkillOwner::Application(app)).await
}

async fn upload_application(
    State(pool): State<PgPool>,
    ResourceId(app): ResourceId,
    Extension(objects): Extension<SessionObjects>,
    query: Result<Query<UploadQuery>, QueryRejection>,
    request: Request,
) -> Result<UploadResponse, ApiError> {
    skills::upload_owned(
        &pool,
        SkillOwner::Application(ApplicationId(app)),
        &objects,
        query,
        request,
    )
    .await
}

async fn import_application(
    State(pool): State<PgPool>,
    ResourceId(app): ResourceId,
    Extension(objects): Extension<SessionObjects>,
    Extension(bases): Extension<GitHubBases>,
    body: Result<Json<ImportSkillRequest>, JsonRejection>,
) -> Result<UploadResponse, ApiError> {
    skills::import_owned(
        &pool,
        SkillOwner::Application(ApplicationId(app)),
        &objects,
        &bases,
        body?.0,
    )
    .await
}

async fn import_application_lock(
    State(pool): State<PgPool>,
    ResourceId(app): ResourceId,
    Extension(objects): Extension<SessionObjects>,
    Extension(bases): Extension<GitHubBases>,
    body: Result<Json<ImportSkillLockRequest>, JsonRejection>,
) -> Result<skills::lock::Response, ApiError> {
    skills::lock::import_owned(
        &pool,
        SkillOwner::Application(ApplicationId(app)),
        &objects,
        &bases,
        body?.0,
    )
    .await
}

async fn sync_application(
    State(pool): State<PgPool>,
    path: Result<Path<(String, String)>, PathRejection>,
    Extension(objects): Extension<SessionObjects>,
    Extension(bases): Extension<GitHubBases>,
    body: Result<Json<SyncSkillRequest>, JsonRejection>,
) -> Result<UploadResponse, ApiError> {
    let (app, skill) = scoped_ids(path)?;
    skills::sync_owned(
        &pool,
        SkillOwner::Application(app),
        skill,
        &objects,
        &bases,
        body?.0,
    )
    .await
}

async fn application_versions(
    State(pool): State<PgPool>,
    path: Result<Path<(String, String)>, PathRejection>,
) -> Result<NoStore<Json<SkillVersionList>>, ApiError> {
    let (app, skill) = scoped_ids(path)?;
    skills::versions_owned(&pool, SkillOwner::Application(app), skill).await
}

async fn application_usage(
    State(pool): State<PgPool>,
    path: Result<Path<(String, String)>, PathRejection>,
) -> Result<NoStore<Json<SkillUsage>>, ApiError> {
    let (app, skill) = scoped_ids(path)?;
    usage(&pool, SkillOwner::Application(app), skill).await
}

async fn usage(
    pool: &PgPool,
    owner: SkillOwner,
    skill: Uuid,
) -> Result<NoStore<Json<SkillUsage>>, ApiError> {
    let rows = skill_usage(pool, owner, skill)
        .await?
        .ok_or_else(|| ApiError::not_found(skills::NOT_FOUND))?;
    let (mut pinned_runs, mut loaded_runs, mut last_loaded_at) = (0, 0, None);
    let versions = rows
        .into_iter()
        .map(|row| {
            pinned_runs += row.pinned_runs;
            loaded_runs += row.loaded_runs;
            last_loaded_at = last_loaded_at.max(row.last_loaded_at);
            SkillVersionUsage {
                version: row.version,
                usage: SkillUsageCounts {
                    pinned_runs: row.pinned_runs,
                    loaded_runs: row.loaded_runs,
                    last_loaded_at: row.last_loaded_at.map(timestamp),
                },
            }
        })
        .collect();
    Ok(no_store(Json(SkillUsage {
        versions,
        totals: SkillUsageCounts {
            pinned_runs,
            loaded_runs,
            last_loaded_at: last_loaded_at.map(timestamp),
        },
    })))
}

async fn set_application_default(
    State(pool): State<PgPool>,
    path: Result<Path<(String, String)>, PathRejection>,
    body: Result<Json<SetSkillDefaultRequest>, JsonRejection>,
) -> Result<NoStore<StatusCode>, ApiError> {
    let (app, skill) = scoped_ids(path)?;
    skills::set_default_owned(&pool, SkillOwner::Application(app), skill, body?.0).await
}

async fn delete_application(
    State(pool): State<PgPool>,
    path: Result<Path<(String, String)>, PathRejection>,
    Extension(objects): Extension<SessionObjects>,
) -> Result<NoStore<StatusCode>, ApiError> {
    let (app, skill) = scoped_ids(path)?;
    skills::delete_owned(&pool, SkillOwner::Application(app), skill, &objects).await
}

async fn list_enabled(
    State(pool): State<PgPool>,
    ResourceId(app): ResourceId,
) -> Result<NoStore<Json<SkillList>>, ApiError> {
    let app = ApplicationId(app);
    require_application(&pool, app).await?;
    Ok(skills::skill_list(list_shared_skills(&pool, app).await?))
}

async fn share(
    State(pool): State<PgPool>,
    path: Result<Path<(String, String)>, PathRejection>,
    method: Method,
) -> Result<NoStore<StatusCode>, ApiError> {
    let (app, skill) = scoped_ids(path)?;
    match set_shared_skill(&pool, app, skill, method == Method::PUT).await? {
        SharingWrite::Saved => Ok(no_store(StatusCode::NO_CONTENT)),
        SharingWrite::ApplicationNotFound => Err(ApiError::not_found(APPLICATION_NOT_FOUND)),
        SharingWrite::SkillNotFound => Err(ApiError::not_found(skills::NOT_FOUND)),
    }
}

async fn require_application(pool: &PgPool, app: ApplicationId) -> Result<(), ApiError> {
    if application_exists(pool, app).await? {
        Ok(())
    } else {
        Err(ApiError::not_found(APPLICATION_NOT_FOUND))
    }
}

fn scoped_ids(
    path: Result<Path<(String, String)>, PathRejection>,
) -> Result<(ApplicationId, Uuid), ApiError> {
    let Path((app, skill)) = path.map_err(|_| ApiError::validation("request"))?;
    let ResourceId(app) = ResourceId::parse(&app)?;
    let ResourceId(skill) = ResourceId::parse(&skill)?;
    Ok((ApplicationId(app), skill))
}
