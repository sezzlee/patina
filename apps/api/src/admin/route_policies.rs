use axum::{
    Json,
    extract::{
        Path, State,
        rejection::{JsonRejection, PathRejection},
    },
    http::StatusCode,
};
use patina_contracts::{
    ApplicationId,
    admin::{ConfigureDeploymentRequest, PublishRoutePolicyRequest, RoutePolicyRevision},
    v1::ErrorCode,
};
use patina_store::admin::route_policies::{self, ConfigureRouteDeployment, PublishRoutePolicy};
use serde::de::DeserializeOwned;
use serde_json::Value;
use sqlx::PgPool;
use uuid::{Uuid, Variant};

use crate::{
    NoStore,
    error::{ApiError, field_path},
    no_store,
};

admin_routes! {
    () {
        post "/profiles/route-policies/{application_id}" => publish;
        put "/profiles/deployment" => configure;
    }
}

async fn publish(
    State(pool): State<PgPool>,
    path: Result<Path<String>, PathRejection>,
    body: Result<Json<Value>, JsonRejection>,
) -> Result<NoStore<(StatusCode, Json<RoutePolicyRevision>)>, ApiError> {
    let Path(id) = path?;
    let application_id =
        parse_application_id(&id).ok_or_else(|| ApiError::validation("request"))?;
    let policy: PublishRoutePolicyRequest = decode(body?)?;
    policy.validate().map_err(ApiError::validation)?;

    match route_policies::publish_route_policy(&pool, application_id, &policy).await? {
        PublishRoutePolicy::Published(policy_revision) => Ok(no_store((
            StatusCode::CREATED,
            Json(RoutePolicyRevision {
                tenant_id: policy.tenant_id,
                route_id: policy.route_id,
                policy_revision,
            }),
        ))),
        PublishRoutePolicy::MissingApplicationOrApprovedDeployment => Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            ErrorCode::InvalidRequest,
            "The application or an approved deployment could not be found.",
        )),
    }
}

async fn configure(
    State(pool): State<PgPool>,
    body: Result<Json<Value>, JsonRejection>,
) -> Result<StatusCode, ApiError> {
    let input: ConfigureDeploymentRequest = decode(body?)?;
    input.validate().map_err(ApiError::validation)?;
    match route_policies::configure_route_deployment(&pool, input).await? {
        ConfigureRouteDeployment::Configured => Ok(StatusCode::NO_CONTENT),
        ConfigureRouteDeployment::InvalidDeploymentOrQualification => Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            ErrorCode::InvalidRequest,
            "The deployment or its qualification is invalid.",
        )),
    }
}

fn decode<T: DeserializeOwned>(Json(body): Json<Value>) -> Result<T, ApiError> {
    if !body.is_object() {
        return Err(ApiError::validation("request"));
    }
    serde_path_to_error::deserialize(body)
        .map_err(|error| ApiError::validation(&field_path(&error)))
}

fn parse_application_id(value: &str) -> Option<ApplicationId> {
    if value.len() != 36 {
        return None;
    }
    let id = Uuid::parse_str(value).ok()?;
    (id.is_nil()
        || value == "ffffffff-ffff-ffff-ffff-ffffffffffff"
        || (id.get_variant() == Variant::RFC4122 && (1..=8).contains(&id.get_version_num())))
    .then_some(ApplicationId(id))
}
