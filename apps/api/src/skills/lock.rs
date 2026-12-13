use axum::{
    Extension, Json,
    extract::{State, rejection::JsonRejection},
    http::StatusCode,
};
use patina_contracts::v1::{
    ErrorCode, ImportSkillLockRequest, SkillLockImportOutcome, SkillLockImportResponse,
    SkillLockImportResult,
};
use patina_store::{applications::application_exists, skills::SkillOwner};
use patina_tools::skill::lock::{LockError, parse};
use sqlx::PgPool;

use super::{
    SaveVersion,
    github::{self, GitHubBases, GitHubError},
    save_package, validate_make_default,
};
use crate::{
    NoStore, error::ApiError, extract::Application, no_store, session_files::SessionObjects,
};

pub(crate) type Response = NoStore<Json<SkillLockImportResponse>>;

pub(crate) async fn import(
    State(pool): State<PgPool>,
    Application(app): Application,
    Extension(objects): Extension<SessionObjects>,
    Extension(bases): Extension<GitHubBases>,
    body: Result<Json<ImportSkillLockRequest>, JsonRejection>,
) -> Result<Response, ApiError> {
    import_owned(
        &pool,
        SkillOwner::Application(app),
        &objects,
        &bases,
        body?.0,
    )
    .await
}

pub(crate) async fn import_owned(
    pool: &PgPool,
    owner: SkillOwner,
    objects: &SessionObjects,
    bases: &GitHubBases,
    input: ImportSkillLockRequest,
) -> Result<Response, ApiError> {
    validate_make_default(owner, input.make_default)?;
    let entries = parse(input.lock.get()).map_err(|error| lock_error(&error))?;
    if let SkillOwner::Application(app) = owner
        && !application_exists(pool, app).await?
    {
        return Err(ApiError::not_found("The application was not found."));
    }
    let storage = objects.require("This instance keeps no skill files.");

    let mut results = Vec::with_capacity(entries.len());
    let mut rate_limited = false;
    for entry in entries {
        let (outcome, version, reason) = if rate_limited {
            failed(GitHubError::RateLimited)
        } else {
            match (entry.source, &storage) {
                (Err(error), _) => (
                    SkillLockImportOutcome::Refused,
                    None,
                    Some(error.to_string()),
                ),
                (Ok(_), Err(error)) => failed(error),
                (Ok(pin), Ok(_)) => match github::fetch_pinned(bases, pin).await {
                    Ok((package, source)) => {
                        let saved = save_package(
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
                        .await;
                        match saved {
                            Ok((_, (_, Json(upload)))) => (
                                if upload.created {
                                    SkillLockImportOutcome::Created
                                } else {
                                    SkillLockImportOutcome::Existing
                                },
                                Some(upload.version.version),
                                None,
                            ),
                            Err(error) => failed(error),
                        }
                    }
                    Err(error) => {
                        rate_limited = matches!(error, GitHubError::RateLimited);
                        failed(ApiError::from(error))
                    }
                },
            }
        };
        results.push(SkillLockImportResult {
            name: entry.name,
            outcome,
            version,
            reason,
        });
    }
    Ok(no_store(Json(SkillLockImportResponse { results })))
}

fn failed(error: impl std::fmt::Display) -> (SkillLockImportOutcome, Option<i32>, Option<String>) {
    (
        SkillLockImportOutcome::Failed,
        None,
        Some(error.to_string()),
    )
}

fn lock_error(error: &LockError) -> ApiError {
    let status = match error {
        LockError::Invalid => StatusCode::BAD_REQUEST,
        LockError::TooLarge | LockError::TooManySkills => StatusCode::PAYLOAD_TOO_LARGE,
    };
    ApiError::new(status, ErrorCode::InvalidRequest, error.to_string())
}
