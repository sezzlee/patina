mod cursor;
#[cfg(feature = "openapi")]
pub(super) mod openapi;

use axum::{
    Extension, Json, Router,
    extract::{Path, Query, Request, State, rejection::QueryRejection},
    http::StatusCode,
    middleware::{self, Next},
    response::Response,
};
use chrono::{DateTime, Utc};
use patina_contracts::{
    ApplicationId, RunId,
    v1::{
        AllocationPolicy, ErrorCode, ReconcileAttemptUsage, SettlementPage, SettlementSnapshotPage,
        WorkspaceAllocation,
    },
};
use patina_store::{
    credits::{
        AllocationWrite, ReconciliationWrite, find_credit_write_application, publish_allocation,
        reconcile_attempt_usage,
    },
    settlements::{SettlementOffset, SettlementRows, read_settlements, settlement_cursor_key},
};
use serde::Deserialize;
use sqlx::PgPool;

use crate::{
    NoStore,
    error::ApiError,
    extract::{Application, ResourceId, bearer_token, decode},
    no_store,
    resources::timestamp,
};

use self::cursor::{Cursor, SnapshotKey};

macro_rules! accounting_v1_routes {
    ($register:ident, $pool:expr) => {
        $register! {
            put "/workspaces/{tenant_id}/allocation" => allocate,
                layer middleware::from_fn_with_state($pool.clone(), authenticate_allocation);
            put "/workspaces/{tenant_id}/runs/{run_id}/accounting" => reconcile,
                layer middleware::from_fn_with_state($pool, authenticate_evidence);
        }
    };
}

pub(super) fn write_routes(pool: PgPool) -> Router<PgPool> {
    accounting_v1_routes!(mount_v1_routes, pool)
}

#[cfg(all(test, feature = "openapi"))]
pub(super) fn v1_write_route_inventory() -> [(&'static str, &'static str); 2] {
    accounting_v1_routes!(v1_route_keys, ())
}

async fn authenticate_allocation(
    State(pool): State<PgPool>,
    Path(tenant): Path<String>,
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    authenticate(&pool, &tenant, true, request, next).await
}

async fn authenticate_evidence(
    State(pool): State<PgPool>,
    Path((tenant, _)): Path<(String, String)>,
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    authenticate(&pool, &tenant, false, request, next).await
}

async fn authenticate(
    pool: &PgPool,
    tenant: &str,
    allow_allocation_key: bool,
    mut request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let unauthenticated = || {
        ApiError::new(
            StatusCode::UNAUTHORIZED,
            ErrorCode::Unauthenticated,
            if allow_allocation_key {
                "A valid allocation or workspace accounting key is required."
            } else {
                "A valid workspace accounting key is required."
            },
        )
    };
    let bearer = bearer_token(request.headers()).ok_or_else(unauthenticated)?;
    let allocation_key = allow_allocation_key && key_has_prefix(bearer, "air_allocation_");
    if !(valid_tenant(tenant) && (allocation_key || key_has_prefix(bearer, "air_accounting_"))) {
        return Err(unauthenticated());
    }
    let application = find_credit_write_application(pool, bearer, tenant, allocation_key)
        .await?
        .ok_or_else(unauthenticated)?;
    request.extensions_mut().insert(application);
    Ok(next.run(crate::extract::parse_body(request).await?).await)
}

fn valid_tenant(tenant: &str) -> bool {
    tenant.len() <= 128
        && tenant
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        && tenant
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._:-".contains(&byte))
}

fn key_has_prefix(key: &str, prefix: &str) -> bool {
    key.strip_prefix(prefix)
        .is_some_and(|suffix| suffix.len() == 43 && suffix.bytes().all(base64url_byte))
}

fn base64url_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_')
}

async fn allocate(
    State(pool): State<PgPool>,
    Extension(application): Extension<ApplicationId>,
    Path(tenant_id): Path<String>,
    mut request: Request,
) -> Result<NoStore<Json<WorkspaceAllocation>>, ApiError> {
    let policy: AllocationPolicy = decode(&mut request)?;
    let message = match publish_allocation(&pool, application, &tenant_id, &policy).await? {
        AllocationWrite::Accepted(resets_at) => {
            return Ok(no_store(Json(WorkspaceAllocation {
                tenant_id,
                policy,
                resets_at: timestamp(resets_at),
            })));
        }
        AllocationWrite::RevisionConflict => {
            "The allocation revision conflicts with the current revision."
        }
        AllocationWrite::BelowLiability => "The allocation is below existing workspace liability.",
    };
    Err(ApiError::new(
        StatusCode::CONFLICT,
        ErrorCode::Conflict,
        message,
    ))
}

async fn reconcile(
    State(pool): State<PgPool>,
    Extension(application): Extension<ApplicationId>,
    Path((tenant, run_id)): Path<(String, String)>,
    mut request: Request,
) -> Result<StatusCode, ApiError> {
    let run_id = RunId(ResourceId::parse(&run_id)?.0);
    let evidence: ReconcileAttemptUsage = decode(&mut request)?;
    if !evidence.is_valid() {
        return Err(ApiError::validation("request"));
    }
    match reconcile_attempt_usage(&pool, application, &tenant, run_id, &evidence).await? {
        ReconciliationWrite::Accepted => Ok(StatusCode::NO_CONTENT),
        ReconciliationWrite::Conflict => Err(ApiError::new(
            StatusCode::CONFLICT,
            ErrorCode::Conflict,
            "The evidence conflicts with attempt accounting.",
        )),
        ReconciliationWrite::NotFound => {
            Err(ApiError::not_found("Attempt accounting was not found."))
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SettlementQuery {
    cursor: Option<String>,
    limit: Option<String>,
}

impl SettlementQuery {
    fn parse(
        query: Result<Query<Self>, QueryRejection>,
    ) -> Result<(Option<String>, u32), ApiError> {
        let Query(query) = query.map_err(|_| ApiError::validation("request"))?;
        if query.cursor.as_ref().is_some_and(|cursor| {
            !(24..=512).contains(&cursor.len()) || !cursor.bytes().all(base64url_byte)
        }) {
            return Err(ApiError::validation("cursor"));
        }
        let limit = query.limit.as_deref().map_or(Some(50), |limit| {
            (limit.len() <= 3 && limit.bytes().all(|byte| byte.is_ascii_digit()))
                .then(|| limit.parse::<u32>().ok())
                .flatten()
        });
        let limit = limit
            .filter(|limit| (1..=100).contains(limit))
            .ok_or_else(|| ApiError::validation("limit"))?;
        Ok((query.cursor, limit))
    }
}

pub(super) async fn feed(
    State(pool): State<PgPool>,
    Application(application): Application,
    query: Result<Query<SettlementQuery>, QueryRejection>,
) -> Result<NoStore<Json<SettlementPage>>, ApiError> {
    let (previous, limit) = SettlementQuery::parse(query)?;
    let key = settlement_cursor_key(&pool, application).await?;
    let (expires, after, upper) = match cursor::decode_optional(key, previous.as_deref())? {
        Some(Cursor::Feed {
            expires,
            after,
            upper,
        }) => (
            Some(expires),
            cursor::position(&after)?,
            upper.as_deref().map(cursor::position).transpose()?,
        ),
        Some(Cursor::Snapshot { .. }) => return Err(expired()),
        None => (None, 0, None),
    };
    let page = load_page(
        &pool,
        application,
        SettlementOffset::Feed(after),
        upper,
        limit,
        expires,
    )
    .await?;
    let renewed = page.now.timestamp_millis() + 3_600_000;
    let expires = if page.has_more && upper.is_some() {
        expires.unwrap_or(renewed)
    } else {
        renewed
    };
    let after = if page.has_more {
        page.rows.last().map_or(page.upper, |row| row.position)
    } else {
        page.upper
    };
    let next_cursor = cursor::encode(
        key,
        &Cursor::Feed {
            expires,
            after: after.to_string(),
            upper: page.has_more.then(|| page.upper.to_string()),
        },
    )?;
    Ok(no_store(Json(SettlementPage {
        records: page.rows.into_iter().map(|row| row.record.0).collect(),
        next_cursor,
        has_more: page.has_more,
        cursor_expires_at: expiry_timestamp(expires)?,
    })))
}

pub(super) async fn snapshot(
    State(pool): State<PgPool>,
    Application(application): Application,
    query: Result<Query<SettlementQuery>, QueryRejection>,
) -> Result<NoStore<Json<SettlementSnapshotPage>>, ApiError> {
    let (previous, limit) = SettlementQuery::parse(query)?;
    let key = settlement_cursor_key(&pool, application).await?;
    let (expires, after, upper) = match cursor::decode_optional(key, previous.as_deref())? {
        Some(Cursor::Snapshot {
            expires,
            after,
            upper,
        }) => (Some(expires), Some(after), Some(cursor::position(&upper)?)),
        Some(Cursor::Feed { .. }) => return Err(expired()),
        None => (None, None, None),
    };
    let offset = SettlementOffset::Snapshot(after.as_ref().map(|key| (key.kind.as_str(), key.id)));
    let page = load_page(&pool, application, offset, upper, limit, expires).await?;
    let expires = expires.unwrap_or_else(|| page.now.timestamp_millis() + 3_600_000);
    let feed_cursor = cursor::encode(
        key,
        &Cursor::Feed {
            expires,
            after: page.upper.to_string(),
            upper: None,
        },
    )?;
    let next_cursor = page
        .rows
        .last()
        .filter(|_| page.has_more)
        .map(|last| {
            cursor::encode(
                key,
                &Cursor::Snapshot {
                    expires,
                    upper: page.upper.to_string(),
                    after: SnapshotKey {
                        kind: last.kind.clone(),
                        id: last.subject_id,
                    },
                },
            )
        })
        .transpose()?;
    Ok(no_store(Json(SettlementSnapshotPage {
        records: page.rows.into_iter().map(|row| row.record.0).collect(),
        next_cursor,
        feed_cursor,
        cursor_expires_at: expiry_timestamp(expires)?,
    })))
}

async fn load_page(
    pool: &PgPool,
    application: ApplicationId,
    offset: SettlementOffset<'_>,
    upper: Option<i64>,
    limit: u32,
    expires: Option<i64>,
) -> Result<SettlementRows, ApiError> {
    let page = read_settlements(pool, application, offset, upper, limit)
        .await?
        .ok_or_else(expired)?;
    if expires.is_some_and(|expires| expires <= page.now.timestamp_millis()) {
        return Err(expired());
    }
    Ok(page)
}

fn expiry_timestamp(expires: i64) -> Result<String, ApiError> {
    DateTime::<Utc>::from_timestamp_millis(expires)
        .map(timestamp)
        .ok_or_else(expired)
}

fn expired() -> ApiError {
    ApiError::new(
        StatusCode::GONE,
        ErrorCode::CursorExpired,
        "Start a new settlement snapshot.",
    )
}
