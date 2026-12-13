use axum::{
    body::{Body, to_bytes},
    extract::{FromRequestParts, Path, Request, State},
    http::{HeaderMap, Method, StatusCode, request::Parts},
    middleware::Next,
    response::Response,
};
use patina_contracts::{
    ApplicationId,
    v1::{ErrorCode, js_whitespace, visible_ascii},
};
use patina_store::{applications::find_application_id_by_api_key, sessions::ActorScope};
use serde::de::DeserializeOwned;
use serde_json::Value;
use sqlx::PgPool;
use uuid::Uuid;

use crate::error::ApiError;

pub(crate) async fn authenticate(
    State(pool): State<PgPool>,
    mut request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let invalid = || {
        ApiError::new(
            StatusCode::UNAUTHORIZED,
            ErrorCode::Unauthenticated,
            "A valid API key is required.",
        )
    };
    let bearer = bearer_token(request.headers())
        .filter(|key| !is_allocation_key(key))
        .ok_or_else(invalid)?;
    let application_id = find_application_id_by_api_key(&pool, bearer)
        .await?
        .ok_or_else(invalid)?;
    request.extensions_mut().insert(application_id);
    Ok(next.run(request).await)
}

pub(crate) fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    header_text(headers, "authorization")
        .and_then(|header| header.strip_prefix("Bearer "))
        .filter(|key| !key.is_empty() && !key.chars().any(js_whitespace))
}

fn is_allocation_key(key: &str) -> bool {
    key.strip_prefix("air_allocation_").is_some_and(|rest| {
        rest.len() == 43
            && rest
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    })
}

pub(crate) struct Application(pub ApplicationId);

impl<S: Sync> FromRequestParts<S> for Application {
    type Rejection = ApiError;

    fn from_request_parts(
        parts: &mut Parts,
        _: &S,
    ) -> impl Future<Output = Result<Self, ApiError>> {
        std::future::ready(
            parts
                .extensions
                .get::<ApplicationId>()
                .copied()
                .map(Self)
                .ok_or_else(ApiError::internal),
        )
    }
}

pub(crate) struct Scope {
    application_id: ApplicationId,
    tenant: String,
    actor: String,
}

impl Scope {
    pub(crate) fn as_store_scope(&self) -> ActorScope<'_> {
        ActorScope {
            application_id: self.application_id,
            tenant_id: &self.tenant,
            actor_id: &self.actor,
        }
    }
}

impl<S: Sync> FromRequestParts<S> for Scope {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, ApiError> {
        let Application(application_id) = Application::from_request_parts(parts, state).await?;
        let invalid = || {
            ApiError::new(
                StatusCode::BAD_REQUEST,
                ErrorCode::InvalidRequest,
                "The Patina-Tenant and Patina-Actor headers are required.",
            )
        };
        let tenant = scope_name(&parts.headers, "patina-tenant").ok_or_else(invalid)?;
        let actor = scope_name(&parts.headers, "patina-actor").ok_or_else(invalid)?;
        Ok(Self {
            application_id,
            tenant: tenant.into(),
            actor: actor.into(),
        })
    }
}

fn header_text<'a>(headers: &'a HeaderMap, header: &str) -> Option<&'a str> {
    std::str::from_utf8(headers.get(header)?.as_bytes()).ok()
}

fn scope_name<'a>(headers: &'a HeaderMap, header: &str) -> Option<&'a str> {
    let mut values = headers.get_all(header).iter();
    let value = values.next()?.to_str().ok()?;
    (values.next().is_none()
        && value.len() <= 128
        && value
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b)))
    .then_some(value)
}

pub(crate) fn idempotency_key(headers: &HeaderMap) -> Result<&str, ApiError> {
    let mut keys = headers.get_all("idempotency-key").iter();
    keys.next()
        .and_then(|value| value.to_str().ok())
        .filter(|key| keys.next().is_none() && visible_ascii(key, 1, 255))
        .ok_or_else(|| ApiError::validation("request"))
}

pub(crate) struct ResourceId(pub Uuid);

impl<S: Send + Sync> FromRequestParts<S> for ResourceId {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, ApiError> {
        let Path(value) = Path::<String>::from_request_parts(parts, state)
            .await
            .map_err(|_| ApiError::validation("request"))?;
        Self::parse(&value)
    }
}

impl ResourceId {
    pub(crate) fn parse(value: &str) -> Result<Self, ApiError> {
        if value.len() != 36 {
            return Err(ApiError::validation("request"));
        }
        let id: Uuid = value.parse().map_err(|_| ApiError::validation("request"))?;
        if id.is_nil()
            || id.is_max()
            || (id.get_variant() == uuid::Variant::RFC4122
                && (1..=8).contains(&id.get_version_num()))
        {
            Ok(Self(id))
        } else {
            Err(ApiError::validation("request"))
        }
    }
}

const BODY_LIMIT: usize = 1024 * 1024;
const SUBMISSION_BODY_LIMIT: usize = 17 * 1024 * 1024;

pub(crate) async fn parse_body(mut request: Request) -> Result<Request, ApiError> {
    // The lock import reads raw JSON to preserve entry order and measure the lock bytes.
    if request.method() == Method::POST && request.uri().path() == "/skills/import-lock" {
        return Ok(request);
    }
    let json = header_text(request.headers(), "content-type")
        .and_then(|value| value.split(';').next())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("application/json"));
    if !json {
        return Ok(request);
    }
    // Runs inside the nested /v1 router, whose URIs have lost that prefix.
    let mut path = request.uri().path().trim_end_matches('/').rsplitn(3, '/');
    let limit = if request.method() == Method::POST
        && path.next() == Some("runs")
        && path.next().is_some_and(|id| !id.is_empty())
        && path.next() == Some("/sessions")
    {
        SUBMISSION_BODY_LIMIT
    } else {
        BODY_LIMIT
    };
    let bytes = to_bytes(std::mem::replace(request.body_mut(), Body::empty()), limit)
        .await
        .map_err(|error| {
            use std::error::Error as _;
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
    if bytes.is_empty() {
        request
            .extensions_mut()
            .insert(Value::Object(serde_json::Map::new()));
        return Ok(request);
    }
    let value: Value =
        serde_json::from_slice(bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes))
            .map_err(|_| ApiError::malformed(StatusCode::BAD_REQUEST))?;
    if value.is_object() || value.is_array() {
        request.extensions_mut().insert(value);
        Ok(request)
    } else {
        Err(ApiError::malformed(StatusCode::BAD_REQUEST))
    }
}

pub(crate) fn decode<T: DeserializeOwned>(request: &mut Request) -> Result<T, ApiError> {
    let value = request
        .extensions_mut()
        .remove::<Value>()
        .unwrap_or_default();
    serde_path_to_error::deserialize(value).map_err(|error| {
        let path = error.path().to_string();
        // Serde may include submitted keys in a path. Only known schema fields are safe to echo.
        let known_path = !path.is_empty()
            && path.split('.').all(|field| {
                matches!(
                    field,
                    "profileId"
                        | "profileRevision"
                        | "policy"
                        | "version"
                        | "source"
                        | "skill"
                        | "makeDefault"
                        | "identity"
                        | "tools"
                        | "native"
                        | "gateway"
                        | "webSearch"
                        | "mode"
                        | "domains"
                        | "gatewayToolTimeoutSeconds"
                        | "approvals"
                        | "network"
                        | "allow"
                        | "packageSources"
                        | "input"
                        | "kind"
                        | "text"
                        | "images"
                        | "mediaType"
                        | "detail"
                        | "url"
                        | "reasoningEffort"
                        | "retention"
                        | "feature"
                        | "tags"
                        | "data"
                        | "instructions"
                        | "system"
                        | "developer"
                        | "outputSchema"
                        | "toolGateway"
                        | "token"
                        | "productFence"
                        | "grantGeneration"
                        | "limits"
                        | "deadlineMs"
                        | "maxOutputTokens"
                        | "maxSteps"
                        | "model"
                        | "weight"
                        | "digest"
                        | "service"
                        | "unit"
                        | "quantity"
                        | "costUsd"
                        | "occurredAt"
                        | "value"
                )
            });
        ApiError::validation(if known_path { &path } else { "request" })
    })
}

pub(crate) fn query_flag(query: Option<&str>, name: &str) -> bool {
    let mut fields = url::form_urlencoded::parse(query.unwrap_or_default().as_bytes())
        .filter(|(key, _)| key == name);
    fields.next().is_some_and(|(_, value)| value == "true") && fields.next().is_none()
}
