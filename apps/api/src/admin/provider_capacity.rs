use std::collections::{BTreeMap, HashMap};

use axum::{
    Json,
    extract::{Path, Request, State, rejection::PathRejection},
    http::StatusCode,
    middleware::Next,
    response::{IntoResponse as _, Response},
};
use patina_contracts::{
    admin::{
        CapacityCooldown, CapacityCooldownReason, CapacityCredentialKind, CapacityCredentialRef,
        CapacityScopeSettings, CapacityUsage, CredentialCapacity, ListProviderCapacityResponse,
        SetCapacityScopeRequest, SetCredentialCapacityRequest, SharedCapacityScope, valid_name,
    },
    v1::ErrorCode,
};
use patina_store::admin::provider_capacity::{
    self, CapacitySnapshot, ScopeRecord, SetCredentialCapacity,
};
use sqlx::PgPool;
use uuid::Uuid;

use super::routing::read_body;
use crate::{error::ApiError, no_store, resources::timestamp};

const ROOT: &str = "/provider-capacity";
const SCOPE_NOT_FOUND: &str = "The shared provider capacity scope was not found.";

admin_routes! {
    () {
        get ROOT => list;
        put "/provider-capacity/credentials/{kind}/{name}" => set_credential;
        post "/provider-capacity/scopes" => create_scope;
        patch "/provider-capacity/scopes/{scopeId}" => set_scope;
    }
}

pub(super) async fn prevent_caching(request: Request, next: Next) -> Response {
    let capacity = request
        .uri()
        .path()
        .strip_prefix(ROOT)
        .is_some_and(|suffix| suffix.is_empty() || suffix.starts_with('/'));
    let response = next.run(request).await;
    if capacity {
        no_store(response).into_response()
    } else {
        response
    }
}

async fn list(State(pool): State<PgPool>) -> Result<Json<ListProviderCapacityResponse>, ApiError> {
    Ok(Json(project(provider_capacity::list(&pool).await?)))
}

async fn set_credential(
    State(pool): State<PgPool>,
    path: Result<Path<(String, String)>, PathRejection>,
    request: Request,
) -> Result<StatusCode, ApiError> {
    let Path((kind, name)) = path.map_err(|_| ApiError::validation("request"))?;
    let Some(kind) = CapacityCredentialKind::parse(&kind) else {
        return Err(ApiError::validation("kind"));
    };
    if !valid_name(&name) {
        return Err(ApiError::validation("name"));
    }
    let input: SetCredentialCapacityRequest = read_body(request).await?;
    match provider_capacity::set_credential(
        &pool,
        kind,
        &name,
        input.max_concurrent,
        input.shared_scope_id,
        input.clear_credit_exhaustion,
    )
    .await?
    {
        SetCredentialCapacity::Updated => Ok(StatusCode::NO_CONTENT),
        SetCredentialCapacity::CredentialNotFound => Err(ApiError::not_found(
            "The provider credential was not found.",
        )),
        SetCredentialCapacity::ScopeNotFound => Err(ApiError::not_found(SCOPE_NOT_FOUND)),
        SetCredentialCapacity::ScopeIsCredentialOwned => Err(ApiError::validation("sharedScopeId")),
        SetCredentialCapacity::CapacityChanged => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "Reload the current capacity settings before clearing credit exhaustion.",
        )),
        SetCredentialCapacity::LivePermits => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "Shared scope membership cannot change while the credential holds live permits.",
        )),
    }
}

async fn create_scope(
    State(pool): State<PgPool>,
    request: Request,
) -> Result<(StatusCode, Json<CapacityScopeSettings>), ApiError> {
    let input: SetCapacityScopeRequest = read_body(request).await?;
    let scope = provider_capacity::create_scope(&pool, input.max_concurrent).await?;
    Ok((StatusCode::CREATED, Json(scope)))
}

async fn set_scope(
    State(pool): State<PgPool>,
    path: Result<Path<Uuid>, PathRejection>,
    request: Request,
) -> Result<Json<CapacityScopeSettings>, ApiError> {
    let Path(id) = path.map_err(|_| ApiError::validation("scopeId"))?;
    let input: SetCapacityScopeRequest = read_body(request).await?;
    let scope = provider_capacity::set_scope(&pool, id, input.max_concurrent)
        .await?
        .ok_or_else(|| ApiError::not_found(SCOPE_NOT_FOUND))?;
    Ok(Json(scope))
}

fn project(snapshot: CapacitySnapshot) -> ListProviderCapacityResponse {
    let scopes: BTreeMap<_, _> = snapshot
        .scopes
        .into_iter()
        .map(|row| (row.id, row))
        .collect();
    let mut members: HashMap<_, Vec<_>> = HashMap::new();
    let credentials = snapshot
        .credentials
        .into_iter()
        .map(|row| {
            let credential = CapacityCredentialRef {
                kind: row.kind,
                name: row.name,
            };
            if let Some(id) = row.shared_scope_id {
                members.entry(id).or_default().push(credential.clone());
            }
            let own = row.scope_id.and_then(|id| scopes.get(&id));
            let shared = row.shared_scope_id.and_then(|id| scopes.get(&id));
            let effective_cooldown = own
                .into_iter()
                .chain(shared)
                .filter(|scope| scope.cooling)
                .max_by_key(|scope| scope.cooldown_until)
                .and_then(cooldown);
            CredentialCapacity {
                credential,
                scope_id: row.scope_id,
                credit_exhausted: own.is_some_and(|scope| scope.credit_exhausted),
                usage: usage(own),
                shared_scope_id: row.shared_scope_id,
                effective_cooldown,
            }
        })
        .collect();
    let shared_scopes = scopes
        .values()
        .filter(|scope| scope.is_shared)
        .map(|scope| SharedCapacityScope {
            id: scope.id,
            usage: usage(Some(scope)),
            members: members.remove(&scope.id).unwrap_or_default(),
        })
        .collect();
    ListProviderCapacityResponse {
        credentials,
        shared_scopes,
    }
}

fn usage(scope: Option<&ScopeRecord>) -> CapacityUsage {
    CapacityUsage {
        max_concurrent: scope.and_then(|row| row.max_concurrent),
        live_permits: scope.map_or(0, |row| row.live_permits),
        cooldown: scope.and_then(cooldown),
    }
}

fn cooldown(scope: &ScopeRecord) -> Option<CapacityCooldown> {
    Some(CapacityCooldown {
        until: timestamp(scope.cooldown_until?),
        reason: match scope.cooldown_reason.as_deref() {
            Some("provider_rate_limited" | "transient") => {
                Some(CapacityCooldownReason::ProviderRateLimited)
            }
            Some("subscription_window") => Some(CapacityCooldownReason::SubscriptionWindow),
            _ => None,
        },
    })
}
