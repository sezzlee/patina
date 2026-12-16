use axum::{
    Json,
    extract::{
        Path, State,
        rejection::{JsonRejection, PathRejection},
    },
    http::StatusCode,
};
use patina_contracts::{
    ProfileId,
    admin::{
        AdminProfile, ListAdminProfilesResponse, ProfileLimits, PublishProfileRevisionRequest,
        valid_name,
    },
};
use patina_store::admin::profiles::{self, AdminProfileRecord, PublishProfileRevision};
use serde_json::Value;
use sqlx::PgPool;

use crate::{
    error::{ApiError, field_path},
    resources::timestamp,
};

admin_routes! {
    () {
        get "/profiles" => list;
        post "/profiles/{profile_id}/revisions" => publish;
    }
}

async fn list(State(pool): State<PgPool>) -> Result<Json<ListAdminProfilesResponse>, ApiError> {
    let mut profiles = Vec::new();
    for record in profiles::list_latest_profile_revisions(&pool).await? {
        let profile_id = record.revision.profile_id.clone();
        let revision = record.revision.revision;
        match to_admin_profile(record) {
            Ok(profile) => profiles.push(profile),
            Err(_) => {
                tracing::warn!(profile_id = %profile_id.0, revision, "invalid stored profile revision");
            }
        }
    }
    Ok(Json(ListAdminProfilesResponse { profiles }))
}

async fn publish(
    State(pool): State<PgPool>,
    path: Result<Path<String>, PathRejection>,
    body: Result<Json<Value>, JsonRejection>,
) -> Result<(StatusCode, Json<AdminProfile>), ApiError> {
    let Path(profile_id) = path?;
    if !valid_name(&profile_id) {
        return Err(ApiError::validation("request"));
    }
    let Json(body) = body?;
    let mut input = decode_publish(body)?;
    input
        .validate()
        .map_err(|field| ApiError::validation(&field))?;
    let published =
        profiles::publish_profile_revision(&pool, &ProfileId(profile_id), input).await?;
    let profile = match published {
        PublishProfileRevision::Published(record) => to_admin_profile(*record)?,
        PublishProfileRevision::UndiscoveredDefaultModel => {
            return Err(ApiError::validation("settings.model"));
        }
        PublishProfileRevision::UndiscoveredModel(index) => {
            return Err(ApiError::validation(&format!("allowedModels.{index}")));
        }
        PublishProfileRevision::UnsupportedEffort { field } => {
            return Err(ApiError::validation(&field));
        }
        PublishProfileRevision::OutputLimitExceeded { model, maximum } => {
            return Err(ApiError::validation(&format!(
                "limits.maxOutputTokens (model {model} supports at most {maximum})"
            )));
        }
    };
    tracing::info!(profile_id = %profile.id.0, revision = profile.revision, "published profile revision");
    Ok((StatusCode::CREATED, Json(profile)))
}

fn decode_publish(body: Value) -> Result<PublishProfileRevisionRequest, ApiError> {
    if !body.is_object() {
        return Err(ApiError::validation("request"));
    }
    for (pointer, path) in [
        ("/capabilities", "capabilities"),
        ("/settings", "settings"),
        ("/settings/toolPolicy", "settings.toolPolicy"),
        (
            "/settings/toolPolicy/webSearch",
            "settings.toolPolicy.webSearch",
        ),
        ("/limits", "limits"),
    ] {
        if body
            .pointer(pointer)
            .is_some_and(|value| !value.is_object())
        {
            return Err(ApiError::validation(path));
        }
    }
    serde_path_to_error::deserialize(body)
        .map_err(|error| ApiError::validation(&field_path(&error)))
}

fn to_admin_profile(record: AdminProfileRecord) -> Result<AdminProfile, ApiError> {
    let revision = record.revision;
    Ok(AdminProfile {
        id: revision.profile_id,
        display_name: record.display_name,
        revision: revision.revision,
        adapter_kind: serde_json::from_value(Value::String(revision.adapter_kind))?,
        adapter: revision.adapter,
        capabilities: serde_json::from_value(revision.capabilities)?,
        settings: serde_json::from_value(revision.settings)?,
        credential_ref: revision.credential_ref,
        allowed_models: revision.allowed_models,
        limits: ProfileLimits {
            deadline_ms: revision.deadline_ms,
            max_model_calls: revision.max_model_calls,
            max_output_tokens: revision.max_output_tokens,
        },
        created_at: timestamp(revision.created_at),
    })
}
