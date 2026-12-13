#[cfg(feature = "openapi")]
pub(super) mod openapi;

use axum::{Json, extract::State};
use patina_contracts::v1::{
    Availability, Enforcement, LimitEnforcement, ProfileList, ProfileModels, ProfileState,
    ProfileSummary,
};
use patina_store::execution::ADAPTER;
use patina_store::profiles::{effective_model, list_allowed_profiles, list_profile_worker_states};
use sqlx::PgPool;

use serde_json::Value;

use crate::{error::ApiError, extract::Application};

pub(crate) async fn list(
    State(pool): State<PgPool>,
    Application(application): Application,
) -> Result<Json<ProfileList>, ApiError> {
    let profiles = list_allowed_profiles(&pool, application).await?;
    let states = list_profile_worker_states(&pool, application, &profiles).await?;
    let profiles = profiles
        .into_iter()
        .map(|profile| {
            let state = states
                .get(&profile.id)
                .copied()
                .unwrap_or(ProfileState::Configured);
            let revision = profile.revision;
            Ok(ProfileSummary {
                id: profile.id,
                revision: revision.revision,
                kind: serde_json::from_value(Value::String(revision.adapter_kind))?,
                display_name: profile.display_name,
                state,
                availability: if matches!(state, ProfileState::Healthy) {
                    Availability::Available
                } else {
                    Availability::Unavailable
                },
                capabilities: serde_json::from_value(revision.capabilities)?,
                limit_enforcement: limit_enforcement(
                    &revision.adapter,
                    revision.credential_ref.as_deref(),
                ),
                models: ProfileModels {
                    default: effective_model(&revision.settings, None).map(str::to_owned),
                    allowed: revision.allowed_models,
                },
            })
        })
        .collect::<Result<Vec<_>, ApiError>>()?;
    Ok(Json(ProfileList { profiles }))
}

pub(crate) fn uses_chatgpt(credential: Option<&str>) -> bool {
    credential.is_some_and(|reference| reference.starts_with("chatgpt:"))
}

pub(crate) fn limit_enforcement(adapter: &str, credential: Option<&str>) -> LimitEnforcement {
    LimitEnforcement {
        deadline_ms: match adapter {
            ADAPTER | "codex" | "openai-responses" | "fake" => Enforcement::WorkerEnforcedBounded,
            _ => Enforcement::Unsupported,
        },
        max_output_tokens: if matches!(adapter, ADAPTER | "openai-responses")
            && !uses_chatgpt(credential)
        {
            Enforcement::ProviderEnforced
        } else {
            Enforcement::Unsupported
        },
    }
}
