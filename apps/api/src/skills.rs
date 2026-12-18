pub(crate) mod github;
pub(crate) mod lock;
#[cfg(feature = "openapi")]
pub(crate) mod openapi;

use std::{collections::HashSet, error::Error as _};

use axum::{
    Extension, Json,
    body::to_bytes,
    extract::{Query, Request, State, rejection::QueryRejection},
    http::{StatusCode, header::CONTENT_TYPE},
};
use patina_contracts::v1::{
    ErrorCode, ImportSkillRequest, SetSkillDefaultRequest, SkillList, SkillSummary,
    SkillUploadResponse, SkillVersion, SkillVersionList, SkillVersionSource, SyncSkillRequest,
};
use patina_object_store::ObjectStore;
use patina_store::skills::{
    self as store, DefaultWrite, NewSkillFile, NewSkillVersion, SkillOwner, ensure_skill,
    lock_skill_upload, skill_object_key, skill_object_prefix,
};
use patina_tools::skill::source::{GitHubSource, SourceError};
use patina_tools::skill::{MAX_ZIP_BYTES, PackageError, SkillManifest, SkillPackage};
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::PgPool;
use uuid::Uuid;

use self::github::GitHubBases;

use crate::{
    NoStore,
    error::ApiError,
    extract::{Application, ResourceId, decode},
    no_store,
    resources::timestamp,
    session_files::SessionObjects,
};

pub(crate) const NOT_FOUND: &str = "The skill was not found.";
pub(crate) const ZIP: &str = "application/zip";

pub(crate) type UploadResponse = NoStore<(StatusCode, Json<SkillUploadResponse>)>;

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct UploadQuery {
    make_default: bool,
}

pub(crate) async fn list(
    State(pool): State<PgPool>,
    Application(app): Application,
) -> Result<NoStore<Json<SkillList>>, ApiError> {
    list_owned(&pool, SkillOwner::Application(app)).await
}

pub(crate) async fn upload(
    State(pool): State<PgPool>,
    Application(app): Application,
    Extension(objects): Extension<SessionObjects>,
    query: Result<Query<UploadQuery>, QueryRejection>,
    request: Request,
) -> Result<UploadResponse, ApiError> {
    upload_owned(
        &pool,
        SkillOwner::Application(app),
        &objects,
        query,
        request,
    )
    .await
}

pub(crate) async fn import(
    State(pool): State<PgPool>,
    Application(app): Application,
    Extension(objects): Extension<SessionObjects>,
    Extension(bases): Extension<GitHubBases>,
    mut request: Request,
) -> Result<UploadResponse, ApiError> {
    import_owned(
        &pool,
        SkillOwner::Application(app),
        &objects,
        &bases,
        decode(&mut request)?,
    )
    .await
}

pub(crate) async fn sync(
    State(pool): State<PgPool>,
    Application(app): Application,
    ResourceId(id): ResourceId,
    Extension(objects): Extension<SessionObjects>,
    Extension(bases): Extension<GitHubBases>,
    mut request: Request,
) -> Result<UploadResponse, ApiError> {
    sync_owned(
        &pool,
        SkillOwner::Application(app),
        id,
        &objects,
        &bases,
        decode(&mut request)?,
    )
    .await
}

pub(crate) async fn versions(
    State(pool): State<PgPool>,
    Application(app): Application,
    ResourceId(id): ResourceId,
) -> Result<NoStore<Json<SkillVersionList>>, ApiError> {
    versions_owned(&pool, SkillOwner::Application(app), id).await
}

pub(crate) async fn set_default(
    State(pool): State<PgPool>,
    Application(app): Application,
    ResourceId(id): ResourceId,
    mut request: Request,
) -> Result<NoStore<StatusCode>, ApiError> {
    set_default_owned(
        &pool,
        SkillOwner::Application(app),
        id,
        decode(&mut request)?,
    )
    .await
}

pub(crate) async fn delete(
    State(pool): State<PgPool>,
    Application(app): Application,
    ResourceId(id): ResourceId,
    Extension(objects): Extension<SessionObjects>,
) -> Result<NoStore<StatusCode>, ApiError> {
    delete_owned(&pool, SkillOwner::Application(app), id, &objects).await
}

pub(crate) async fn list_owned(
    pool: &PgPool,
    owner: SkillOwner,
) -> Result<NoStore<Json<SkillList>>, ApiError> {
    Ok(skill_list(store::list_skills(pool, owner).await?))
}

pub(crate) fn skill_list(skills: Vec<store::Skill>) -> NoStore<Json<SkillList>> {
    no_store(Json(SkillList {
        skills: skills.into_iter().map(summary).collect(),
    }))
}

pub(crate) async fn versions_owned(
    pool: &PgPool,
    owner: SkillOwner,
    id: Uuid,
) -> Result<NoStore<Json<SkillVersionList>>, ApiError> {
    let versions = store::list_skill_versions(pool, owner, id)
        .await?
        .ok_or_else(|| ApiError::not_found(NOT_FOUND))?;
    Ok(no_store(Json(SkillVersionList {
        versions: versions.into_iter().map(version_summary).collect(),
    })))
}

pub(crate) async fn set_default_owned(
    pool: &PgPool,
    owner: SkillOwner,
    id: Uuid,
    input: SetSkillDefaultRequest,
) -> Result<NoStore<StatusCode>, ApiError> {
    if input.version.is_some_and(|version| version < 1) {
        return Err(ApiError::validation("version"));
    }
    match store::set_default_version(pool, owner, id, input.version).await? {
        DefaultWrite::Saved => Ok(no_store(StatusCode::NO_CONTENT)),
        DefaultWrite::SkillNotFound => Err(ApiError::not_found(NOT_FOUND)),
        DefaultWrite::VersionNotFound => {
            Err(ApiError::not_found("The skill version was not found."))
        }
    }
}

pub(crate) async fn delete_owned(
    pool: &PgPool,
    owner: SkillOwner,
    id: Uuid,
    objects: &SessionObjects,
) -> Result<NoStore<StatusCode>, ApiError> {
    match store::delete_skill(pool, owner, id).await? {
        store::SkillDeletion::Deleted => {}
        store::SkillDeletion::OwnedByPlugin => return Err(ApiError::owned_by_plugin()),
        store::SkillDeletion::NotFound => return Err(ApiError::not_found(NOT_FOUND)),
        store::SkillDeletion::InUse => {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                ErrorCode::Conflict,
                "A run that has not finished uses this skill. Retry once it ends.",
            ));
        }
    }
    remove_objects(objects, id).await;
    Ok(no_store(StatusCode::NO_CONTENT))
}

pub(crate) async fn remove_objects(objects: &SessionObjects, id: Uuid) {
    if let Some(objects) = &objects.0
        && objects
            .delete_prefix(&skill_object_prefix(id))
            .await
            .is_err()
    {
        tracing::warn!(skill_id = %id, "skill objects could not be removed");
    }
}

pub(crate) async fn upload_owned(
    pool: &PgPool,
    owner: SkillOwner,
    objects: &SessionObjects,
    query: Result<Query<UploadQuery>, QueryRejection>,
    request: Request,
) -> Result<UploadResponse, ApiError> {
    let Query(query) = query.map_err(|_| ApiError::validation("makeDefault"))?;
    validate_make_default(owner, query.make_default)?;
    let package = read_package(request).await?;
    save_package(
        pool,
        owner,
        objects,
        &package,
        SaveVersion {
            source: SkillVersionSource::Zip,
            make_default: query.make_default,
            sync_target: None,
        },
    )
    .await
}

pub(crate) async fn import_owned(
    pool: &PgPool,
    owner: SkillOwner,
    objects: &SessionObjects,
    bases: &GitHubBases,
    input: ImportSkillRequest,
) -> Result<UploadResponse, ApiError> {
    validate_make_default(owner, input.make_default)?;
    let mut source = GitHubSource::parse(&input.source).map_err(source_error)?;
    if let Some(skill) = input.skill {
        source.select_skill(skill).map_err(source_error)?;
    }
    objects.require("This instance keeps no skill files.")?;
    if let SkillOwner::Application(app) = owner
        && !patina_store::applications::application_exists(pool, app).await?
    {
        return Err(ApiError::not_found("The application was not found."));
    }
    let (package, source) = github::fetch(bases, source).await?;
    save_package(
        pool,
        owner,
        objects,
        &package,
        SaveVersion {
            source,
            make_default: input.make_default,
            sync_target: None,
        },
    )
    .await
}

pub(crate) async fn sync_owned(
    pool: &PgPool,
    owner: SkillOwner,
    id: Uuid,
    objects: &SessionObjects,
    bases: &GitHubBases,
    input: SyncSkillRequest,
) -> Result<UploadResponse, ApiError> {
    validate_make_default(owner, input.make_default)?;
    let latest = store::latest_skill_source(pool, owner, id)
        .await?
        .ok_or_else(|| ApiError::not_found(NOT_FOUND))?;
    if latest.name.contains(':') {
        return Err(ApiError::owned_by_plugin());
    }
    let Ok(SkillVersionSource::Github {
        repository,
        git_ref,
        path,
        ..
    }) = serde_json::from_value(latest.source)
    else {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::UnsupportedCapability,
            "The latest skill version does not have a GitHub source.",
        ));
    };
    objects.require("This instance keeps no skill files.")?;
    let mut source = GitHubSource::parse(&format!("{repository}@{git_ref}"))
        .map_err(|_| ApiError::internal())?;
    source.path = Some(path);
    source
        .select_skill(latest.name)
        .map_err(|_| ApiError::internal())?;
    let (package, source) = github::fetch(bases, source).await?;
    save_package(
        pool,
        owner,
        objects,
        &package,
        SaveVersion {
            source,
            make_default: input.make_default,
            sync_target: Some((id, latest.version)),
        },
    )
    .await
}

fn validate_make_default(owner: SkillOwner, make_default: bool) -> Result<(), ApiError> {
    if make_default && owner == SkillOwner::Shared {
        return Err(ApiError::validation(
            "publish a shared skill using its default endpoint",
        ));
    }
    Ok(())
}

fn source_error(error: SourceError) -> ApiError {
    let field = match error {
        SourceError::Skill | SourceError::ConflictingSkills => "skill",
        _ => "source",
    };
    ApiError::validation(&format!("{field}: {error}"))
}

struct SaveVersion {
    source: SkillVersionSource,
    make_default: bool,
    sync_target: Option<(Uuid, i32)>,
}

pub(crate) fn package_files(package: &SkillPackage) -> Result<Vec<NewSkillFile<'_>>, ApiError> {
    let files = package
        .files()
        .iter()
        .map(|file| {
            Ok(NewSkillFile {
                path: file.path(),
                sha256: file.sha256(),
                size_bytes: i32::try_from(file.bytes().len()).map_err(|_| ApiError::internal())?,
            })
        })
        .collect::<Result<Vec<_>, ApiError>>()?;
    Ok(files)
}

async fn save_package(
    pool: &PgPool,
    owner: SkillOwner,
    objects: &SessionObjects,
    package: &SkillPackage,
    options: SaveVersion,
) -> Result<UploadResponse, ApiError> {
    let store = objects.require("This instance keeps no skill files.")?;
    let manifest = package.manifest();
    let manifest_json = manifest_json(manifest)?;
    let name = manifest.name().as_str();
    if name.contains(':') {
        return Err(ApiError::validation("skill name is reserved for plugins"));
    }
    let id = match options.sync_target {
        Some((id, _)) => id,
        None => ensure_skill(pool, owner, name)
            .await?
            .ok_or_else(|| ApiError::not_found("The application was not found."))?,
    };
    let mut upload = lock_skill_upload(pool, owner, id)
        .await?
        .ok_or_else(|| ApiError::not_found(NOT_FOUND))?;
    if let Some((_, expected)) = options.sync_target
        && upload.latest_version().await? != Some(expected)
    {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "The latest skill version changed during sync. Retry the sync.",
        ));
    }

    let files = package_files(package)?;
    let source = serde_json::to_value(options.source).map_err(|_| ApiError::internal())?;
    let new = NewSkillVersion {
        name,
        description: manifest.description(),
        manifest: &manifest_json,
        source: &source,
        sha256: package.digest(),
        files: &files,
        make_default: options.make_default,
    };
    let mut attempted = HashSet::new();
    for file in package.files() {
        if attempted.insert(file.sha256())
            && store
                .put(&skill_object_key(id, &file.sha256()), file.bytes().clone())
                .await
                .is_err()
        {
            drop(upload);
            discard_unreferenced(pool, owner, id, store, attempted).await;
            tracing::error!(skill_id = %id, "skill object write failed");
            return Err(ApiError::internal());
        }
    }

    match upload.record(&new).await {
        Ok((skill, version, created)) => {
            let status = if created {
                StatusCode::CREATED
            } else {
                StatusCode::OK
            };
            Ok(no_store((
                status,
                Json(SkillUploadResponse {
                    skill: summary(skill),
                    version: version_summary(version),
                    created,
                }),
            )))
        }
        Err(error) => {
            discard_unreferenced(pool, owner, id, store, attempted).await;
            Err(error.into())
        }
    }
}

pub(crate) async fn discard_unreferenced(
    pool: &PgPool,
    owner: SkillOwner,
    id: Uuid,
    objects: &dyn ObjectStore,
    attempted: HashSet<[u8; 32]>,
) {
    // A racing upload may have committed during rollback, or the failed commit may have landed.
    let result = async {
        let mut lock = lock_skill_upload(pool, owner, id).await?;
        let digests: Vec<_> = attempted.into_iter().collect();
        let referenced = match &mut lock {
            Some(upload) => upload.referenced_digests(&digests).await?,
            None => Vec::new(),
        };
        for digest in digests {
            if !referenced.iter().any(|used| used.as_slice() == digest)
                && objects
                    .delete(&skill_object_key(id, &digest))
                    .await
                    .is_err()
            {
                tracing::warn!(skill_id = %id, "unused skill object could not be removed");
            }
        }
        Ok::<_, patina_store::StoreError>(())
    }
    .await;
    if result.is_err() {
        tracing::warn!(skill_id = %id, "unused skill objects could not be identified");
    }
}

async fn read_package(request: Request) -> Result<SkillPackage, ApiError> {
    let zip = request
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|header| header.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|media| {
            let media = media.trim();
            media.eq_ignore_ascii_case(ZIP)
                || media.eq_ignore_ascii_case("application/octet-stream")
        });
    if !zip {
        return Err(ApiError::validation(
            "send the package as an application/zip body",
        ));
    }
    let bytes = to_bytes(request.into_body(), MAX_ZIP_BYTES)
        .await
        .map_err(|error| {
            let status = if error
                .source()
                .is_some_and(<dyn std::error::Error>::is::<http_body_util::LengthLimitError>)
            {
                StatusCode::PAYLOAD_TOO_LARGE
            } else {
                StatusCode::BAD_REQUEST
            };
            ApiError::malformed(status)
        })?;
    tokio::task::spawn_blocking(move || SkillPackage::from_zip(&bytes))
        .await
        .map_err(|_| ApiError::internal())?
        .map_err(package_error)
}

fn package_error(error: PackageError) -> ApiError {
    let problem = match error {
        PackageError::ZipTooLarge => return ApiError::malformed(StatusCode::PAYLOAD_TOO_LARGE),
        PackageError::FileTooLarge { .. } => "a package file exceeds the size limit".into(),
        PackageError::InvalidPath { .. } => "invalid package path".into(),
        PackageError::EncryptedEntry { .. } => "the ZIP contains an encrypted entry".into(),
        PackageError::UnsupportedCompression { .. } => "unsupported ZIP compression method".into(),
        PackageError::Symlink { .. } => "the package contains a link".into(),
        PackageError::UnsupportedFileType { .. } => "unsupported ZIP file type".into(),
        PackageError::UnreadableEntry { .. } => "could not read a ZIP entry".into(),
        error => error.to_string(),
    };
    ApiError::validation(&problem)
}

pub(crate) fn manifest_json(manifest: &SkillManifest) -> Result<Value, ApiError> {
    let optional = [
        manifest.license(),
        manifest.compatibility(),
        manifest.allowed_tools(),
    ];
    if std::iter::once(manifest.description())
        .chain(optional.into_iter().flatten())
        .chain(
            manifest
                .metadata()
                .iter()
                .flat_map(|(key, value)| [key.as_str(), value.as_str()]),
        )
        .any(|value| value.contains('\0'))
    {
        return Err(ApiError::validation(
            "SKILL.md frontmatter contains a NUL character",
        ));
    }
    Ok(json!({
        "name": manifest.name().as_str(),
        "description": manifest.description(),
        "license": manifest.license(),
        "compatibility": manifest.compatibility(),
        "metadata": manifest.metadata(),
        "allowed-tools": manifest.allowed_tools(),
    }))
}

fn summary(skill: store::Skill) -> SkillSummary {
    SkillSummary {
        id: skill.id,
        plugin_id: skill.plugin_id,
        name: skill.name,
        description: skill.description,
        default_version: skill.default_version,
        latest_version: skill.latest_version,
        updated_at: timestamp(skill.updated_at),
    }
}

pub(crate) fn digest_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    bytes
        .iter()
        .copied()
        .flat_map(|byte| {
            [
                char::from(HEX[usize::from(byte >> 4)]),
                char::from(HEX[usize::from(byte & 15)]),
            ]
        })
        .collect()
}
fn version_summary(version: store::SkillVersion) -> SkillVersion {
    let sha256 = digest_hex(&version.sha256);
    SkillVersion {
        version: version.version,
        sha256,
        source: serde_json::from_value(version.source).ok(),
        description: version.description,
        size_bytes: version.size_bytes,
        file_count: version.file_count,
        created_at: timestamp(version.created_at),
    }
}
