#[cfg(feature = "openapi")]
pub(super) mod openapi;

use std::error::Error as _;

use axum::{
    Extension, Json,
    body::{Bytes, to_bytes},
    extract::{Query, Request, State, rejection::QueryRejection},
    http::{
        HeaderName, StatusCode,
        header::{CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_TYPE, X_CONTENT_TYPE_OPTIONS},
    },
};
use patina_contracts::{
    SessionId,
    v1::{
        ErrorCode, SESSION_FILE_MAX_BYTES, SESSION_FILES_MAX_BYTES, SESSION_FILES_MAX_COUNT,
        SessionFile, SessionFileList, SessionFilePath, SessionFileQuery,
    },
};
use patina_object_store::{ObjectStore, SharedObjectStore};
use patina_store::session_files::{
    FileRefusal, begin_session_file_write, find_session_file, list_session_files,
    prepare_session_file_upload,
};
use sha2::{Digest, Sha256};
use sqlx::PgPool;

use crate::{
    NoStore,
    error::ApiError,
    extract::{ResourceId, Scope},
    no_store,
};

#[derive(Clone)]
pub(crate) struct SessionObjects(pub(crate) Option<SharedObjectStore>);

impl SessionObjects {
    fn get(&self) -> Result<&dyn ObjectStore, ApiError> {
        self.require("This instance keeps no session files.")
    }

    pub(crate) fn require(&self, message: &'static str) -> Result<&dyn ObjectStore, ApiError> {
        self.0.as_deref().ok_or_else(|| {
            ApiError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                ErrorCode::UnsupportedCapability,
                message,
            )
        })
    }
}

fn refused(refusal: FileRefusal, missing: &'static str) -> ApiError {
    match refusal {
        FileRefusal::NotFound => ApiError::not_found(missing),
        FileRefusal::InvalidPath => ApiError::validation("path"),
        FileRefusal::Unsupported => ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorCode::UnsupportedCapability,
            "A workflow session keeps no files.",
        ),
        FileRefusal::Changed => ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "The file changed during the upload.",
        ),
        FileRefusal::Busy => ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::SessionBusy,
            "The session has an active run; its files change when the run ends.",
        ),
        FileRefusal::PathConflict(path) => ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            format!(
                "The session already has a file at {path}, and a path cannot be both a file and a folder."
            ),
        ),
        FileRefusal::FileBytes => ApiError::new(
            StatusCode::BAD_REQUEST,
            ErrorCode::InvalidRequest,
            format!("A file is at most {SESSION_FILE_MAX_BYTES} bytes."),
        ),
        FileRefusal::TotalBytes => ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            format!("A session's files total at most {SESSION_FILES_MAX_BYTES} bytes."),
        ),
        FileRefusal::Count => ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            format!("A session keeps at most {SESSION_FILES_MAX_COUNT} files."),
        ),
    }
}

fn object_error() -> ApiError {
    tracing::error!("session file object store operation failed");
    ApiError::internal()
}

async fn discard(store: &dyn ObjectStore, key: &str) -> bool {
    if store.delete(key).await.is_err() {
        tracing::warn!("session file object could not be removed");
        return false;
    }
    true
}

pub(crate) async fn list(
    State(pool): State<PgPool>,
    Extension(objects): Extension<SessionObjects>,
    scope: Scope,
    ResourceId(session): ResourceId,
) -> Result<NoStore<Json<SessionFileList>>, ApiError> {
    objects.get()?;
    let files = list_session_files(&pool, scope.as_store_scope(), SessionId(session))
        .await?
        .map_err(|reason| refused(reason, "The session was not found."))?
        .into_iter()
        .map(SessionFile::try_from)
        .collect::<Result<_, _>>()?;
    Ok(no_store(Json(SessionFileList { files })))
}

pub(crate) async fn put(
    State(pool): State<PgPool>,
    Extension(objects): Extension<SessionObjects>,
    scope: Scope,
    ResourceId(session): ResourceId,
    query: Result<Query<SessionFileQuery>, QueryRejection>,
    request: Request,
) -> Result<Json<SessionFile>, ApiError> {
    let Query(query) = query.map_err(|_| ApiError::validation("path"))?;
    if SessionFilePath::has_reserved_root(query.path.as_str()) {
        return Err(ApiError::validation("path"));
    }
    let invalid_body = || {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            ErrorCode::InvalidRequest,
            "Send the file as a non-empty application/octet-stream body.",
        )
    };
    let binary = request
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|header| header.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|value| {
            value
                .trim()
                .eq_ignore_ascii_case("application/octet-stream")
        });
    if !binary {
        return Err(invalid_body());
    }
    let bytes = to_bytes(request.into_body(), SESSION_FILE_MAX_BYTES)
        .await
        .map_err(|error| {
            if error
                .source()
                .is_some_and(<dyn std::error::Error>::is::<http_body_util::LengthLimitError>)
            {
                ApiError::malformed(StatusCode::PAYLOAD_TOO_LARGE)
            } else {
                ApiError::malformed(StatusCode::BAD_REQUEST)
            }
        })?;
    if bytes.is_empty() {
        return Err(invalid_body());
    }
    let store = objects.get()?;
    let digest = Sha256::digest(&bytes).into();
    let upload = prepare_session_file_upload(
        &pool,
        scope.as_store_scope(),
        SessionId(session),
        query.path,
        bytes.len(),
    )
    .await?
    .map_err(|reason| refused(reason, "The session was not found."))?;
    store
        .put(upload.object_key(), bytes)
        .await
        .map_err(|_| object_error())?;
    // Only a definitive refusal proves the new key was never committed.
    let (file, previous_key) = match upload.record(digest).await? {
        Ok(recorded) => recorded,
        Err(reason) => {
            if discard(store, upload.object_key()).await {
                // The worker can safely retry cleanup if this acknowledgement fails.
                let _ = upload.discarded().await;
            }
            return Err(refused(reason, "The session was not found."));
        }
    };
    if let Some(previous_key) = previous_key {
        discard(store, &previous_key).await;
    }
    Ok(Json(SessionFile::try_from(file)?))
}

pub(crate) type Attachment = ([(HeaderName, &'static str); 4], Bytes);

pub(crate) async fn content(
    State(pool): State<PgPool>,
    Extension(objects): Extension<SessionObjects>,
    scope: Scope,
    ResourceId(session): ResourceId,
    query: Result<Query<SessionFileQuery>, QueryRejection>,
) -> Result<Attachment, ApiError> {
    let Query(query) = query.map_err(|_| ApiError::validation("path"))?;
    let store = objects.get()?;
    let file = find_session_file(
        &pool,
        scope.as_store_scope(),
        SessionId(session),
        &query.path,
    )
    .await?
    .map_err(|reason| refused(reason, "The file was not found."))?;
    let content = store.get(&file.object_key).await;
    let current = find_session_file(
        &pool,
        scope.as_store_scope(),
        SessionId(session),
        &query.path,
    )
    .await?
    .map_err(|reason| refused(reason, "The file was not found."))?;
    if file != current {
        return Err(ApiError::not_found("The file was not found."));
    }
    let content = content
        .map_err(|_| object_error())?
        .ok_or_else(object_error)?;
    if Sha256::digest(&content)[..] != file.sha256 {
        return Err(object_error());
    }
    Ok((
        [
            (CONTENT_TYPE, "application/octet-stream"),
            (CONTENT_DISPOSITION, "attachment"),
            (X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (CACHE_CONTROL, "no-store"),
        ],
        content,
    ))
}

pub(crate) async fn delete(
    State(pool): State<PgPool>,
    Extension(objects): Extension<SessionObjects>,
    scope: Scope,
    ResourceId(session): ResourceId,
    query: Result<Query<SessionFileQuery>, QueryRejection>,
) -> Result<StatusCode, ApiError> {
    let Query(query) = query.map_err(|_| ApiError::validation("path"))?;
    let store = objects.get()?;
    let write = begin_session_file_write(&pool, scope.as_store_scope(), SessionId(session))
        .await?
        .map_err(|reason| refused(reason, "The file was not found."))?;
    let key = write
        .remove(&query.path)
        .await?
        .map_err(|reason| refused(reason, "The file was not found."))?;
    discard(store, &key).await;
    Ok(StatusCode::NO_CONTENT)
}
