use std::collections::BTreeMap;

use axum::{
    Extension, Json,
    extract::{Path, Request, State, rejection::PathRejection},
    http::StatusCode,
};
use patina_contracts::{
    admin::{
        CreateProviderKeyRequest, ListProviderKeysResponse, ProviderKey, ProviderKeyProvider,
        ProviderKeySecret, ProviderKeyStatus, ReplaceProviderKeySecretRequest,
        SetProviderKeyContextWindowsRequest, SubscriptionModel, valid_name,
    },
    v1::ErrorCode,
};
use patina_providers::{
    key_check::{ProviderKeyVerifier, Verification},
    normalize_openai_compatible_base_url,
    provider_key::ProviderKeySealer,
};
use patina_store::admin::provider_keys::{
    self, CreateProviderKey, ProviderKeyRecord, RequestCheck, VerifiedSecret,
};
use sqlx::PgPool;
use url::Url;

use super::routing::read_body;
use crate::{NoStore, error::ApiError, no_store, resources::timestamp};

#[cfg(test)]
mod tests;

const MAX_BASE_URL_BYTES: usize = 2048;

#[derive(Clone)]
pub struct ProviderKeysAdmin {
    sealer: ProviderKeySealer,
    verifier: ProviderKeyVerifier,
}

impl ProviderKeysAdmin {
    /// # Errors
    /// Returns an error if the verification HTTP client cannot be created.
    pub fn new(sealer: ProviderKeySealer, openai_base: Url) -> Result<Self, reqwest::Error> {
        Ok(Self {
            sealer,
            verifier: ProviderKeyVerifier::new(openai_base)?,
        })
    }

    async fn verify_and_seal(
        &self,
        name: &str,
        provider: ProviderKeyProvider,
        base_url: Option<&str>,
        secret: ProviderKeySecret,
    ) -> Result<VerifiedSecret<'_>, ApiError> {
        if name.contains(secret.expose())
            || base_url.is_some_and(|url| url.contains(secret.expose()))
        {
            return Err(ApiError::validation("secret"));
        }
        let models = match self.verifier.verify(provider, base_url, &secret).await {
            Verification::Valid(models) => models,
            Verification::AddressNotAllowed => {
                return Err(ApiError::validation("baseUrl"));
            }
            Verification::Rejected => {
                return Err(ApiError::new(
                    StatusCode::BAD_REQUEST,
                    ErrorCode::InvalidRequest,
                    "The provider rejected the key.",
                ));
            }
            Verification::Unavailable => {
                let message = if provider == ProviderKeyProvider::OpenAiCompatible {
                    "The server did not return a usable model list from <base URL>/models."
                } else {
                    "The provider could not be reached to verify the key."
                };
                return Err(ApiError::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    ErrorCode::Unavailable,
                    message,
                ));
            }
        };
        let secret = secret.expose();
        let sealed = self
            .sealer
            .seal(name, secret)
            .map_err(|_| ApiError::internal())?;
        Ok(VerifiedSecret {
            sealed,
            key_id: self.sealer.id(),
            hint: secret[secret.len() - 4..].to_owned(),
            models: serde_json::to_value(models).map_err(|_| ApiError::internal())?,
        })
    }
}

admin_routes! {
    (config: Option<ProviderKeysAdmin>) {
        get "/provider-keys" => list;
        post "/provider-keys" => create;
        put "/provider-keys/{name}/secret" => replace;
        put "/provider-keys/{name}/context-windows" => set_context_windows;
        post "/provider-keys/{name}/check" => check;
        delete "/provider-keys/{name}" => revoke;
    }
    layer Extension(config)
}

async fn list(
    State(pool): State<PgPool>,
    Extension(config): Extension<Option<ProviderKeysAdmin>>,
) -> Result<NoStore<Json<ListProviderKeysResponse>>, ApiError> {
    configured(config)?;
    let keys = provider_keys::list(&pool)
        .await?
        .into_iter()
        .filter_map(|record| {
            let id = record.id;
            project(record)
                .inspect_err(|_| tracing::warn!(%id, "invalid stored provider key"))
                .ok()
        })
        .collect();
    Ok(no_store(Json(ListProviderKeysResponse { keys })))
}

async fn create(
    State(pool): State<PgPool>,
    Extension(config): Extension<Option<ProviderKeysAdmin>>,
    request: Request,
) -> Result<NoStore<(StatusCode, Json<ProviderKey>)>, ApiError> {
    let config = configured(config)?;
    let input: CreateProviderKeyRequest = read_body(request).await?;
    if !valid_name(&input.name) {
        return Err(ApiError::validation("name"));
    }
    let base_url = match (input.provider, input.base_url) {
        (ProviderKeyProvider::OpenAiCompatible, Some(raw)) => {
            if raw.len() > MAX_BASE_URL_BYTES {
                return Err(ApiError::validation("baseUrl"));
            }
            if raw.contains(input.secret.expose()) {
                return Err(ApiError::validation("secret"));
            }
            let normalized = normalize_openai_compatible_base_url(&raw)
                .map_err(|_| ApiError::validation("baseUrl"))?;
            if normalized.len() > MAX_BASE_URL_BYTES {
                return Err(ApiError::validation("baseUrl"));
            }
            Some(normalized)
        }
        (ProviderKeyProvider::OpenAiCompatible, None) | (_, Some(_)) => {
            return Err(ApiError::validation("baseUrl"));
        }
        (_, None) => None,
    };
    let secret = config
        .verify_and_seal(
            &input.name,
            input.provider,
            base_url.as_deref(),
            input.secret,
        )
        .await?;
    match provider_keys::create(
        &pool,
        &input.name,
        input.provider.as_str(),
        base_url.as_deref(),
        secret,
    )
    .await?
    {
        CreateProviderKey::Created(record) => {
            Ok(no_store((StatusCode::CREATED, Json(project(*record)?))))
        }
        CreateProviderKey::NameTaken => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "A provider key with this name exists.",
        )),
    }
}

async fn replace(
    State(pool): State<PgPool>,
    Extension(config): Extension<Option<ProviderKeysAdmin>>,
    path: Result<Path<String>, PathRejection>,
    request: Request,
) -> Result<NoStore<Json<ProviderKey>>, ApiError> {
    let config = configured(config)?;
    let name = key_name(path)?;
    let input: ReplaceProviderKeySecretRequest = read_body(request).await?;
    let target = provider_keys::target(&pool, &name)
        .await?
        .ok_or_else(not_found)?;
    let provider =
        ProviderKeyProvider::from_storage(&target.provider).ok_or_else(ApiError::internal)?;
    let secret = config
        .verify_and_seal(&name, provider, target.base_url.as_deref(), input.secret)
        .await?;
    let record = provider_keys::replace(&pool, &name, secret)
        .await?
        .ok_or_else(not_found)?;
    Ok(no_store(Json(project(record)?)))
}

async fn set_context_windows(
    State(pool): State<PgPool>,
    Extension(config): Extension<Option<ProviderKeysAdmin>>,
    path: Result<Path<String>, PathRejection>,
    request: Request,
) -> Result<NoStore<Json<ProviderKey>>, ApiError> {
    configured(config)?;
    let name = key_name(path)?;
    let input: SetProviderKeyContextWindowsRequest = read_body(request).await?;
    let target = provider_keys::target(&pool, &name)
        .await?
        .ok_or_else(not_found)?;
    if target.provider != ProviderKeyProvider::OpenAiCompatible.as_str() {
        return Err(ApiError::validation("contextWindows"));
    }
    let record = provider_keys::set_context_windows(&pool, &name, &input.context_windows)
        .await?
        .ok_or_else(not_found)?;
    Ok(no_store(Json(project(record)?)))
}

async fn check(
    State(pool): State<PgPool>,
    Extension(config): Extension<Option<ProviderKeysAdmin>>,
    path: Result<Path<String>, PathRejection>,
) -> Result<NoStore<StatusCode>, ApiError> {
    configured(config)?;
    let name = key_name(path)?;
    match provider_keys::request_check(&pool, &name).await? {
        RequestCheck::Requested => Ok(no_store(StatusCode::NO_CONTENT)),
        RequestCheck::NotFound => Err(not_found()),
    }
}

async fn revoke(
    State(pool): State<PgPool>,
    Extension(config): Extension<Option<ProviderKeysAdmin>>,
    path: Result<Path<String>, PathRejection>,
) -> Result<StatusCode, ApiError> {
    configured(config)?;
    let name = key_name(path)?;
    provider_keys::revoke(&pool, &name).await?;
    Ok(StatusCode::NO_CONTENT)
}

fn configured(config: Option<ProviderKeysAdmin>) -> Result<ProviderKeysAdmin, ApiError> {
    config.ok_or_else(|| ApiError::unsupported("This instance cannot seal provider keys."))
}

fn not_found() -> ApiError {
    ApiError::not_found("The provider key was not found.")
}

fn key_name(path: Result<Path<String>, PathRejection>) -> Result<String, ApiError> {
    let Path(name) = path.map_err(|_| ApiError::validation("request"))?;
    if !valid_name(&name) {
        return Err(ApiError::validation("request"));
    }
    Ok(name)
}

fn project(record: ProviderKeyRecord) -> Result<ProviderKey, ApiError> {
    if !valid_name(&record.name) {
        return Err(ApiError::internal());
    }
    let provider =
        ProviderKeyProvider::from_storage(&record.provider).ok_or_else(ApiError::internal)?;
    let models = serde_json::from_value::<Vec<SubscriptionModel>>(record.models)
        .ok()
        .filter(|models| models.iter().all(|model| !model.id.is_empty()))
        .unwrap_or_default();
    let context_windows = serde_json::from_value::<BTreeMap<String, usize>>(record.context_windows)
        .unwrap_or_default();
    Ok(ProviderKey {
        credential_ref: format!("apikey:{}", record.name),
        name: record.name,
        provider,
        base_url: record.base_url,
        context_windows,
        hint: record.hint,
        status: if record.revoked_at.is_some() {
            ProviderKeyStatus::Revoked
        } else if record.rejected_at.is_some() {
            ProviderKeyStatus::Rejected
        } else {
            ProviderKeyStatus::Active
        },
        verified_at: record.verified_at.map(timestamp),
        checked_at: record.checked_at.map(timestamp),
        check_requested: record.check_requested_at.is_some(),
        last_used_at: record.last_used_at.map(timestamp),
        models,
        created_at: timestamp(record.created_at),
        updated_at: timestamp(record.updated_at),
    })
}
