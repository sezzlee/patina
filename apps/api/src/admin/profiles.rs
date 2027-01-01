use axum::{
    Extension, Json,
    extract::{
        Path, State,
        rejection::{JsonRejection, PathRejection},
    },
    http::StatusCode,
};
use patina_contracts::{
    ProfileId,
    admin::{
        AdminProfile, ListAdminProfilesResponse, ListProfileRevisionsResponse, ProfileApplication,
        ProfileLimits, ProfileRevisionSummary, PublishProfileRevisionRequest, PublishSettings,
        valid_name,
    },
    v1::ErrorCode,
};
use patina_store::admin::profiles::{
    self, AdminProfileRecord, ListProfileRevisions, ProfileRevisionSummaryRecord,
    PublishProfileRevision,
};
use serde_json::Value;
use sqlx::PgPool;

use super::Source;
use crate::{
    error::{ApiError, field_path},
    resources::timestamp,
};

admin_routes! {
    () {
        get "/profiles" => list;
        get "/profiles/{profile_id}/revisions" => list_revisions;
        post "/profiles/{profile_id}/revisions" => publish;
    }
}

async fn list(
    Extension(source): Extension<Source>,
    State(pool): State<PgPool>,
) -> Result<Json<ListAdminProfilesResponse>, ApiError> {
    let mut profiles = Vec::new();
    for record in profiles::list_latest_profile_revisions(&pool).await? {
        let profile_id = record.revision.profile_id.clone();
        let revision = record.revision.revision;
        match to_admin_profile(record, source) {
            Ok(profile) => profiles.push(profile),
            Err(_) => {
                tracing::warn!(profile_id = %profile_id.0, revision, "invalid stored profile revision");
            }
        }
    }
    Ok(Json(ListAdminProfilesResponse { profiles }))
}

async fn list_revisions(
    State(pool): State<PgPool>,
    path: Result<Path<String>, PathRejection>,
) -> Result<Json<ListProfileRevisionsResponse>, ApiError> {
    let Path(profile_id) = path?;
    if !valid_name(&profile_id) {
        return Err(ApiError::validation("request"));
    }
    match profiles::list_profile_revisions(&pool, &ProfileId(profile_id)).await? {
        ListProfileRevisions::Found(records) => Ok(Json(ListProfileRevisionsResponse {
            revisions: records.into_iter().map(to_revision_summary).collect(),
        })),
        ListProfileRevisions::NotFound => Err(ApiError::not_found("The profile was not found.")),
    }
}

async fn publish(
    Extension(source): Extension<Source>,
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
    if source == Source::Mcp && !input.settings.restrict_for_mcp() {
        return Err(ApiError::forbidden(
            "Identity and custom adapter settings require the panel key.",
        ));
    }
    let profile_id = ProfileId(profile_id);
    let published = if source == Source::Mcp {
        profiles::publish_profile_revision_keeping_panel_settings(&pool, &profile_id, input).await?
    } else {
        profiles::publish_profile_revision(&pool, &profile_id, input).await?
    };
    let profile = match published {
        PublishProfileRevision::Published(record) => to_admin_profile(*record, source)?,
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
        PublishProfileRevision::ContextWindowRequired { field, model } => {
            return Err(ApiError::validation(&format!(
                "{field} (context window for model {model} must be set on the provider key)"
            )));
        }
        PublishProfileRevision::RevisionConflict { .. } => {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                ErrorCode::Conflict,
                "The profile changed since the expected revision.",
            ));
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

fn to_admin_profile(record: AdminProfileRecord, source: Source) -> Result<AdminProfile, ApiError> {
    let revision = record.revision;
    let mut settings = revision.settings;
    if let Some(settings) = settings.as_object_mut() {
        settings.remove("tools");
        settings.remove("rustBoxRequired");
    }
    if source == Source::Mcp {
        let mut known: PublishSettings = serde_json::from_value(settings)?;
        let _ = known.restrict_for_mcp();
        settings = serde_json::to_value(known)?;
    }
    Ok(AdminProfile {
        id: revision.profile_id,
        display_name: record.display_name,
        revision: revision.revision,
        adapter_kind: serde_json::from_value(Value::String(revision.adapter_kind))?,
        adapter: revision.adapter,
        capabilities: serde_json::from_value(revision.capabilities)?,
        settings: serde_json::from_value(settings)?,
        credential_ref: revision.credential_ref,
        allowed_models: revision.allowed_models,
        limits: ProfileLimits {
            deadline_ms: revision.deadline_ms,
            max_model_calls: revision.max_model_calls,
            max_output_tokens: revision.max_output_tokens,
        },
        created_at: timestamp(revision.created_at),
        applications: record
            .applications
            .0
            .into_iter()
            .map(|application| ProfileApplication {
                id: application.id,
                name: application.name,
            })
            .collect(),
    })
}

fn to_revision_summary(record: ProfileRevisionSummaryRecord) -> ProfileRevisionSummary {
    ProfileRevisionSummary {
        revision: record.revision,
        created_at: timestamp(record.created_at),
        model: record.model,
        credential_ref: record.credential_ref,
        allowed_models: record.allowed_models,
        limits: ProfileLimits {
            deadline_ms: record.deadline_ms,
            max_model_calls: record.max_model_calls,
            max_output_tokens: record.max_output_tokens,
        },
    }
}
