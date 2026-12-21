mod cursor;
#[cfg(feature = "openapi")]
pub(super) mod openapi;

use axum::{
    Json,
    extract::{Query, State, rejection::QueryRejection},
    http::StatusCode,
};
use chrono::{DateTime, Utc};
use patina_contracts::{
    ApplicationId,
    v1::{ErrorCode, SettlementPage, SettlementSnapshotPage},
};
use patina_store::settlements::{
    SettlementOffset, SettlementRows, read_settlements, settlement_cursor_key,
};
use serde::Deserialize;
use sqlx::PgPool;

use crate::{NoStore, error::ApiError, extract::Application, no_store, resources::timestamp};

use self::cursor::{Cursor, SnapshotKey};

fn base64url_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_')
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
