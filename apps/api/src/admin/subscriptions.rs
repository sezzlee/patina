use axum::{
    Json,
    extract::{
        Path, State,
        rejection::{JsonRejection, PathRejection},
    },
    http::StatusCode,
};
use chrono::Utc;
use patina_contracts::{
    admin::{
        CreateSubscriptionAccountRequest, ListSubscriptionAccountsResponse,
        ListSubscriptionStatusesResponse, SubmitSubscriptionLoginCallbackRequest,
        SubscriptionAccount, SubscriptionAccountStatus, SubscriptionLogin, SubscriptionLoginKind,
        SubscriptionModel, SubscriptionStatus, valid_name,
    },
    v1::ErrorCode,
};
use patina_store::StoreError;
use patina_store::admin::subscriptions::{
    self, CreateSubscriptionAccount, RequestRefresh, SubmitLoginCallback, SubscriptionAccountRecord,
};
use serde_json::Value;
use sqlx::PgPool;

use crate::{
    NoStore,
    error::{ApiError, field_path},
    no_store,
    resources::timestamp,
};

admin_routes! {
    () {
        get "/subscriptions" => list;
        get "/subscription-statuses" => statuses;
        post "/subscriptions" => create;
        post "/subscriptions/{name}/login" => login;
        post "/subscriptions/{name}/login/callback" => login_callback;
        post "/subscriptions/{name}/refresh" => refresh;
        delete "/subscriptions/{name}" => revoke;
    }
}

async fn list(
    State(pool): State<PgPool>,
) -> Result<NoStore<Json<ListSubscriptionAccountsResponse>>, ApiError> {
    let accounts = subscriptions::list(&pool)
        .await
        .map_err(store_error)?
        .into_iter()
        .map(project)
        .collect::<Result<_, _>>()?;
    Ok(no_store(Json(ListSubscriptionAccountsResponse {
        accounts,
    })))
}

async fn statuses(
    State(pool): State<PgPool>,
) -> Result<NoStore<Json<ListSubscriptionStatusesResponse>>, ApiError> {
    let accounts = subscriptions::list(&pool)
        .await
        .map_err(store_error)?
        .into_iter()
        .map(|record| {
            let account = project(record)?;
            Ok::<_, ApiError>(SubscriptionStatus {
                name: account.name,
                provider: account.provider,
                credential_ref: account.credential_ref,
                status: account.status,
                plan_type: account.plan_type,
                rate_limits: account.rate_limits,
                models: account.models,
                refreshed_at: account.refreshed_at,
                refresh_requested: account.refresh_requested,
                last_used_at: account.last_used_at,
                created_at: account.created_at,
            })
        })
        .collect::<Result<_, _>>()?;
    Ok(no_store(Json(ListSubscriptionStatusesResponse {
        accounts,
    })))
}

async fn create(
    State(pool): State<PgPool>,
    body: Result<Json<Value>, JsonRejection>,
) -> Result<NoStore<(StatusCode, Json<SubscriptionAccount>)>, ApiError> {
    let Json(body) = body.map_err(|rejection| {
        if rejection.status() == StatusCode::UNSUPPORTED_MEDIA_TYPE {
            ApiError::malformed(StatusCode::BAD_REQUEST)
        } else {
            ApiError::from(rejection)
        }
    })?;
    if !body.is_object() {
        return Err(ApiError::validation("request"));
    }
    let input: CreateSubscriptionAccountRequest = serde_path_to_error::deserialize(body)
        .map_err(|error| ApiError::validation(&field_path(&error)))?;
    if !valid_name(&input.name) {
        return Err(ApiError::validation("name"));
    }
    match subscriptions::create(&pool, &input.name, input.provider)
        .await
        .map_err(store_error)?
    {
        CreateSubscriptionAccount::Created(record) => {
            tracing::info!(
                account = %record.name,
                provider = %record.provider,
                "created subscription account"
            );
            Ok(no_store((StatusCode::CREATED, Json(project(*record)?))))
        }
        CreateSubscriptionAccount::NameTaken => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "A subscription account with this name exists.",
        )),
    }
}

async fn login(
    State(pool): State<PgPool>,
    path: Result<Path<String>, PathRejection>,
) -> Result<NoStore<(StatusCode, Json<SubscriptionAccount>)>, ApiError> {
    let name = account_name(path)?;
    let record = subscriptions::request_login(&pool, &name)
        .await
        .map_err(store_error)?
        .ok_or_else(|| ApiError::not_found("The subscription account was not found."))?;
    Ok(no_store((StatusCode::CREATED, Json(project(record)?))))
}

async fn login_callback(
    State(pool): State<PgPool>,
    path: Result<Path<String>, PathRejection>,
    body: Result<Json<Value>, JsonRejection>,
) -> Result<NoStore<StatusCode>, ApiError> {
    let name = account_name(path)?;
    let Json(body) = body.map_err(|rejection| {
        if rejection.status() == StatusCode::UNSUPPORTED_MEDIA_TYPE {
            ApiError::malformed(StatusCode::BAD_REQUEST)
        } else {
            ApiError::from(rejection)
        }
    })?;
    if !body.is_object() {
        return Err(ApiError::validation("request"));
    }
    let input: SubmitSubscriptionLoginCallbackRequest = serde_path_to_error::deserialize(body)
        .map_err(|error| ApiError::validation(&field_path(&error)))?;
    match subscriptions::submit_login_callback(&pool, &name, &input.callback)
        .await
        .map_err(store_error)?
    {
        SubmitLoginCallback::Accepted => Ok(no_store(StatusCode::NO_CONTENT)),
        SubmitLoginCallback::NotFound => Err(ApiError::not_found(
            "The subscription account was not found.",
        )),
        SubmitLoginCallback::Conflict => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "The subscription account is not waiting for a pasted sign-in, or one was already sent and is being completed.",
        )),
        SubmitLoginCallback::Expired => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "The subscription login expired.",
        )),
        SubmitLoginCallback::Invalid => Err(ApiError::validation("callback")),
    }
}

async fn refresh(
    State(pool): State<PgPool>,
    path: Result<Path<String>, PathRejection>,
) -> Result<NoStore<StatusCode>, ApiError> {
    let name = account_name(path)?;
    match subscriptions::request_refresh(&pool, &name)
        .await
        .map_err(store_error)?
    {
        RequestRefresh::Requested => Ok(no_store(StatusCode::NO_CONTENT)),
        RequestRefresh::NotFound => Err(ApiError::not_found(
            "The subscription account was not found.",
        )),
        RequestRefresh::NotActive => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "The subscription account is not active.",
        )),
    }
}

async fn revoke(
    State(pool): State<PgPool>,
    path: Result<Path<String>, PathRejection>,
) -> Result<StatusCode, ApiError> {
    let name = account_name(path)?;
    if subscriptions::revoke(&pool, &name)
        .await
        .map_err(store_error)?
    {
        tracing::info!(account = %name, "revoked subscription account");
    }
    Ok(StatusCode::NO_CONTENT)
}

fn account_name(path: Result<Path<String>, PathRejection>) -> Result<String, ApiError> {
    let Path(name) = path?;
    if !valid_name(&name) {
        return Err(ApiError::validation("request"));
    }
    Ok(name)
}

fn project(record: SubscriptionAccountRecord) -> Result<SubscriptionAccount, ApiError> {
    let status =
        serde_json::from_value(Value::String(record.status)).map_err(|_| ApiError::internal())?;
    let login = match (
        status,
        record.login_kind.as_deref(),
        record.login_user_code,
        record.login_url,
        record.login_expires_at,
    ) {
        (
            SubscriptionAccountStatus::AwaitingLogin,
            kind,
            user_code,
            Some(verification_url),
            Some(expires_at),
        ) if expires_at > Utc::now() => {
            url::Url::parse(&verification_url).map_err(|_| ApiError::internal())?;
            let kind = match kind {
                Some("paste") => SubscriptionLoginKind::Paste,
                Some("device_code") | None => SubscriptionLoginKind::DeviceCode,
                _ => return Err(ApiError::internal()),
            };
            Some(SubscriptionLogin {
                kind,
                user_code,
                verification_url,
                expires_at: timestamp(expires_at),
            })
        }
        _ => None,
    };
    let models = serde_json::from_value::<Vec<SubscriptionModel>>(record.models)
        .ok()
        .filter(|models| models.iter().all(|model| !model.id.is_empty()))
        .unwrap_or_default();
    Ok(SubscriptionAccount {
        credential_ref: record.provider.credential_ref(&record.name),
        name: record.name,
        provider: record.provider,
        status,
        plan_type: record.plan_type,
        login,
        rate_limits: record
            .rate_limits
            .and_then(|value| serde_json::from_value(value).ok()),
        models,
        refreshed_at: record.refreshed_at.map(timestamp),
        refresh_requested: record.refresh_requested_at.is_some(),
        last_used_at: record.last_used_at.map(timestamp),
        created_at: timestamp(record.created_at),
    })
}

fn store_error(_: StoreError) -> ApiError {
    tracing::error!("subscription admin store operation failed");
    ApiError::internal()
}
