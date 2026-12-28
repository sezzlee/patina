use chrono::{DateTime, Utc};
use patina_contracts::ApplicationId;
use serde::Serialize;
use sqlx::{FromRow, PgPool, query, query_as};
use uuid::Uuid;

use crate::StoreError;

#[derive(Debug, FromRow, Serialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ReturnUri {
    pub id: Uuid,
    pub uri: String,
    #[cfg_attr(feature = "utoipa", schema(value_type = String, format = DateTime))]
    pub created_at: DateTime<Utc>,
}

/// An exact address without a fragment: `https://…`, or an app scheme such as `myapp:/done`.
#[must_use]
pub fn valid_return_uri(uri: &str) -> bool {
    let Ok(url) = url::Url::parse(uri) else {
        return false;
    };
    let scheme_ok = match url.scheme() {
        "https" => url.host().is_some(),
        "http" | "javascript" | "data" | "file" | "blob" | "about" => false,
        _ => true,
    };
    scheme_ok
        && url.fragment().is_none()
        && url.username().is_empty()
        && url.password().is_none()
        && uri.len() <= 2048
        && url.as_str() == uri
}

/// # Errors
/// Returns an error if the database fails.
pub async fn list_return_uris(
    pool: &PgPool,
    app: ApplicationId,
) -> Result<Vec<ReturnUri>, StoreError> {
    Ok(query_as(
        "SELECT id, uri, created_at FROM mcp_oauth_return_uri
          WHERE application_id = $1 ORDER BY created_at, id",
    )
    .bind(app.0)
    .fetch_all(pool)
    .await?)
}

/// Adds an address; adding one that is already listed returns the existing entry.
/// `None` if the application does not exist.
///
/// # Errors
/// Returns an error if the database fails.
pub async fn add_return_uri(
    pool: &PgPool,
    app: ApplicationId,
    uri: &str,
) -> Result<Option<ReturnUri>, StoreError> {
    Ok(query_as(
        "INSERT INTO mcp_oauth_return_uri (application_id, uri)
         SELECT id, $2 FROM application WHERE id = $1
         ON CONFLICT (application_id, uri) DO UPDATE SET uri = EXCLUDED.uri
         RETURNING id, uri, created_at",
    )
    .bind(app.0)
    .bind(uri)
    .fetch_optional(pool)
    .await?)
}

/// # Errors
/// Returns an error if the database fails.
pub async fn delete_return_uri(
    pool: &PgPool,
    app: ApplicationId,
    id: Uuid,
) -> Result<bool, StoreError> {
    let deleted = query("DELETE FROM mcp_oauth_return_uri WHERE application_id = $1 AND id = $2")
        .bind(app.0)
        .bind(id)
        .execute(pool)
        .await?;
    Ok(deleted.rows_affected() == 1)
}
