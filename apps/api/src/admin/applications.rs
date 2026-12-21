use axum::{
    Extension, Json,
    extract::{
        Path, State,
        rejection::{JsonRejection, PathRejection},
    },
    http::StatusCode,
};
use patina_contracts::{
    ApplicationId, ProfileId,
    admin::{
        ApiKey, Application, ApplicationDetail, ApplicationEnvelope, ApplicationLimits,
        ApplicationRetention, CreateApiKeyRequest, CreateApplicationRequest,
        CreateApplicationResponse, IssuedApiKey, ListApplicationsResponse, RunQuota, ToolGateway,
        UpdateApplicationRequest, valid_name,
    },
    v1::ErrorCode,
};
use patina_store::{
    StoreError,
    admin::applications::{
        self, ApiKeyRecord, ApplicationRecord, IssueApiKey, IssuedKey, ProfileAccess,
        RegisterApplication, RevokeApiKey, UpdateApplication,
    },
};
use sqlx::PgPool;

use crate::{NoStore, error::ApiError, extract::ResourceId, no_store, resources::timestamp};

mod gateway;
pub(crate) mod mcp_oauth;
pub(crate) mod mcp_servers;
use super::Source;
use gateway::{
    discover as discover_gateway, get as get_gateway, list as list_gateway_tools,
    patch as patch_gateway, patch_tool as patch_gateway_tool,
};
use mcp_oauth::{
    add_return_uri as add_mcp_oauth_return_uri, configure as configure_mcp_oauth,
    delete_return_uri as delete_mcp_oauth_return_uri, get as get_mcp_oauth,
    list_return_uris as list_mcp_oauth_return_uris, remove as remove_mcp_oauth,
};
use mcp_servers::{
    create as create_mcp_server, delete as delete_mcp_server,
    delete_secret_headers as delete_mcp_secret_headers, get as get_mcp_server,
    list as list_mcp_servers, patch as patch_mcp_server, probe as probe_mcp_server,
    put_secret_headers as put_mcp_secret_headers,
};

admin_routes! {
    () {
        get "/execution-readiness" => readiness;
        get "/applications" => list;
        post "/applications" => create;
        get "/applications/{application_id}" => detail;
        patch "/applications/{application_id}" => update;
        post "/applications/{application_id}/keys" => issue;
        post "/applications/{application_id}/keys/{key_id}/revoke" => revoke;
        put "/applications/{application_id}/profiles/{profile_id}" => allow_profile;
        delete "/applications/{application_id}/profiles/{profile_id}" => disallow_profile;
        post "/applications/{application_id}/profiles/{profile_id}/revoke" => disallow_profile;
        get "/applications/{application_id}/gateway" => get_gateway;
        patch "/applications/{application_id}/gateway" => patch_gateway;
        post "/applications/{application_id}/gateway/discover" => discover_gateway;
        get "/applications/{application_id}/gateway/tools" => list_gateway_tools;
        patch "/applications/{application_id}/gateway/tools/{tool_id}" => patch_gateway_tool;
        get "/applications/{application_id}/mcp-servers" => list_mcp_servers;
        post "/applications/{application_id}/mcp-servers" => create_mcp_server;
        post "/applications/{application_id}/mcp-servers/probe" => probe_mcp_server;
        get "/applications/{application_id}/mcp-servers/{server_id}" => get_mcp_server;
        patch "/applications/{application_id}/mcp-servers/{server_id}" => patch_mcp_server;
        delete "/applications/{application_id}/mcp-servers/{server_id}" => delete_mcp_server;
        put "/applications/{application_id}/mcp-servers/{server_id}/secret-headers" => put_mcp_secret_headers;
        delete "/applications/{application_id}/mcp-servers/{server_id}/secret-headers" => delete_mcp_secret_headers;
        get "/applications/{application_id}/mcp-servers/{server_id}/oauth" => get_mcp_oauth;
        put "/applications/{application_id}/mcp-servers/{server_id}/oauth" => configure_mcp_oauth;
        delete "/applications/{application_id}/mcp-servers/{server_id}/oauth" => remove_mcp_oauth;
        get "/applications/{application_id}/mcp-oauth/return-uris" => list_mcp_oauth_return_uris;
        post "/applications/{application_id}/mcp-oauth/return-uris" => add_mcp_oauth_return_uri;
        delete "/applications/{application_id}/mcp-oauth/return-uris/{return_uri_id}" => delete_mcp_oauth_return_uri;
    }
}

const APPLICATION_NOT_FOUND: &str = "The application was not found.";

async fn readiness(
    State(pool): State<PgPool>,
) -> Result<NoStore<Json<patina_contracts::admin::ExecutionReadiness>>, ApiError> {
    Ok(no_store(Json(
        patina_store::admin::readiness::check(&pool).await?,
    )))
}

async fn list(
    Extension(source): Extension<Source>,
    State(pool): State<PgPool>,
) -> Result<Json<ListApplicationsResponse>, ApiError> {
    let applications = applications::list_applications(&pool)
        .await?
        .into_iter()
        .map(|record| to_application(record, source))
        .collect::<Result<_, _>>()?;
    Ok(Json(ListApplicationsResponse { applications }))
}

async fn create(
    State(pool): State<PgPool>,
    body: Result<Json<CreateApplicationRequest>, JsonRejection>,
) -> Result<(StatusCode, NoStore<Json<CreateApplicationResponse>>), ApiError> {
    let Json(input) = body?;
    input
        .validate()
        .map_err(|field| ApiError::validation(field.0))?;
    match applications::register_application(&pool, &input.name).await? {
        RegisterApplication::Created(application, key) => {
            tracing::info!(application_id = %application.id.0, key_id = %key.api_key.id, "created application");
            Ok((
                StatusCode::CREATED,
                no_store(Json(CreateApplicationResponse {
                    key: to_issued_key(key),
                    application: to_application(*application, Source::Panel)?,
                })),
            ))
        }
        RegisterApplication::Unavailable => Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorCode::Unavailable,
            "Invalid root defaults.",
        )),
        RegisterApplication::NameTaken => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "An application with this name already exists.",
        )),
    }
}

async fn detail(
    Extension(source): Extension<Source>,
    State(pool): State<PgPool>,
    ResourceId(id): ResourceId,
) -> Result<Json<ApplicationDetail>, ApiError> {
    match applications::find_application_detail(&pool, ApplicationId(id)).await? {
        applications::ApplicationDetail::Found {
            application,
            api_keys,
            profile_ids,
        } => Ok(Json(ApplicationDetail {
            settings_version: application.settings_version()?,
            application: to_application(*application, source)?,
            api_keys: api_keys.into_iter().map(to_api_key).collect(),
            profile_ids,
        })),
        applications::ApplicationDetail::NotFound => {
            Err(ApiError::not_found(APPLICATION_NOT_FOUND))
        }
    }
}

async fn update(
    Extension(source): Extension<Source>,
    State(pool): State<PgPool>,
    ResourceId(id): ResourceId,
    body: Result<Json<UpdateApplicationRequest>, JsonRejection>,
) -> Result<Json<Application>, ApiError> {
    let Json(mut settings) = body?;
    if source == Source::Mcp && settings.tool_gateway.is_some() {
        return Err(ApiError::forbidden(
            "Gateway settings require the panel key.",
        ));
    }
    settings
        .validate()
        .map_err(|field| ApiError::validation(field.0))?;
    match applications::update_application(&pool, ApplicationId(id), settings).await? {
        UpdateApplication::Updated(application) => {
            tracing::info!(application_id = %id, "updated application");
            Ok(Json(to_application(*application, source)?))
        }
        UpdateApplication::Unavailable => Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorCode::Unavailable,
            "The worker fleet is not ready for this policy.",
        )),
        UpdateApplication::Conflict => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "Settings changed. Reload the application before saving.",
        )),
        UpdateApplication::NotFound => Err(ApiError::not_found(APPLICATION_NOT_FOUND)),
        UpdateApplication::Invalid(reason) => Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            ErrorCode::InvalidRequest,
            reason,
        )),
    }
}

async fn issue(
    State(pool): State<PgPool>,
    ResourceId(id): ResourceId,
    body: Result<Json<CreateApiKeyRequest>, JsonRejection>,
) -> Result<(StatusCode, NoStore<Json<IssuedApiKey>>), ApiError> {
    let Json(input) = body?;
    let label = input
        .into_label()
        .map_err(|field| ApiError::validation(field.0))?;
    match applications::issue_api_key(&pool, ApplicationId(id), &label).await? {
        IssueApiKey::Issued(key) => {
            tracing::info!(application_id = %id, key_id = %key.api_key.id, "issued application key");
            Ok((StatusCode::CREATED, no_store(Json(to_issued_key(key)))))
        }
        IssueApiKey::ApplicationNotFound => Err(ApiError::not_found(APPLICATION_NOT_FOUND)),
    }
}

async fn revoke(
    State(pool): State<PgPool>,
    path: Result<Path<(String, String)>, PathRejection>,
) -> Result<Json<ApiKey>, ApiError> {
    let Path((id, key_id)) = path?;
    let ResourceId(id) = ResourceId::parse(&id)?;
    let ResourceId(key_id) = ResourceId::parse(&key_id)?;
    match applications::revoke_api_key(&pool, ApplicationId(id), key_id).await? {
        RevokeApiKey::Revoked(key) => {
            tracing::info!(application_id = %id, %key_id, "revoked application key");
            Ok(Json(to_api_key(key)))
        }
        RevokeApiKey::NotFound => Err(ApiError::not_found("The API key was not found.")),
    }
}

async fn allow_profile(
    State(pool): State<PgPool>,
    path: Result<Path<(String, String)>, PathRejection>,
) -> Result<StatusCode, ApiError> {
    set_profile_access(&pool, path?, true).await
}

async fn disallow_profile(
    State(pool): State<PgPool>,
    path: Result<Path<(String, String)>, PathRejection>,
) -> Result<StatusCode, ApiError> {
    set_profile_access(&pool, path?, false).await
}

async fn set_profile_access(
    pool: &PgPool,
    Path((id, profile_id)): Path<(String, String)>,
    allowed: bool,
) -> Result<StatusCode, ApiError> {
    let ResourceId(id) = ResourceId::parse(&id)?;
    if !valid_name(&profile_id) {
        return Err(ApiError::validation("request"));
    }
    let profile = ProfileId(profile_id);
    match applications::set_profile_access(pool, ApplicationId(id), &profile, allowed).await? {
        ProfileAccess::Done => {
            let action = if allowed {
                "allow_profile"
            } else {
                "disallow_profile"
            };
            tracing::info!(application_id = %id, profile_id = %profile.0, action, "changed application profile access");
            Ok(StatusCode::NO_CONTENT)
        }
        ProfileAccess::ApplicationNotFound => Err(ApiError::not_found(APPLICATION_NOT_FOUND)),
        ProfileAccess::ProfileNotFound => Err(ApiError::not_found("The profile was not found.")),
    }
}

fn to_issued_key(key: IssuedKey) -> IssuedApiKey {
    IssuedApiKey {
        api_key: to_api_key(key.api_key),
        secret: key.secret,
    }
}

fn to_api_key(key: ApiKeyRecord) -> ApiKey {
    ApiKey {
        id: key.id,
        label: key.label,
        created_at: timestamp(key.created_at),
        revoked_at: key.revoked_at.map(timestamp),
    }
}

fn to_application(record: ApplicationRecord, source: Source) -> Result<Application, StoreError> {
    Ok(Application {
        root_defaults: record.root_defaults(),
        monthly_budget_usd: record.monthly_budget_usd,
        execution_policy_version: record.execution_policy_version,
        default_execution_policy_version: patina_store::execution::AUTHORITY.into(),
        id: record.id,
        name: record.name,
        created_at: timestamp(record.created_at),
        limits: ApplicationLimits {
            max_active_runs: record.max_active_runs,
            max_active_runs_per_tenant: record.max_active_runs_per_tenant,
            max_queued_runs: record.max_queued_runs,
            max_input_wait_ms: record.max_input_wait_ms,
            max_run_mcp_servers: record.max_run_mcp_servers,
            max_queued_runs_per_tenant: record.max_queued_runs_per_tenant,
            max_active_workflow_runs: record.max_active_workflow_runs,
            workflow_credit_limit: record.workflow_credit_limit,
            run_quota: record.run_quota.zip(record.run_quota_window_seconds).map(
                |(runs, window_seconds)| RunQuota {
                    runs,
                    window_seconds,
                },
            ),
            weight: record.weight,
        },
        retention: ApplicationRetention {
            event_retention_days: record.event_retention_days,
            run_retention_days: record.run_retention_days,
        },
        attention_timeout_hours: record.attention_timeout_hours,
        tool_gateway: record
            .tool_gateway_name
            .zip(record.tool_gateway_url)
            .filter(|_| source == Source::Panel)
            .map(|(name, url)| ToolGateway { name, url }),
        envelope: ApplicationEnvelope {
            max_native_tools: serde_json::from_value(record.max_native_tools.into())?,
            max_web_search: serde_json::from_value(record.max_web_search.into())?,
            max_gateway_tool_timeout_seconds: record.max_gateway_tool_timeout_seconds,
            allow_subscription: record.allow_subscription,
            allow_approval_forwarding: record.allow_approval_forwarding,
            gateway_owns_writes: record.gateway_owns_writes,
            catalog_management: record.catalog_management,
            box_network_hosts: record.box_network_hosts,
            box_network_package_sources: record.box_network_package_sources,
        },
    })
}
