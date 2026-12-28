use patina_contracts::ApplicationId;
use patina_tools::mcp::{HeaderValidationError, SecretHeader, validate_secret_headers};
use serde::Serialize;
use sqlx::{FromRow, PgPool, query, query_as, query_scalar};
use uuid::Uuid;

use crate::{StoreError, gateway::oauth::KeyRing};

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "utoipa", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct SecretHeadersStatus {
    pub configured: bool,
    pub header_names: Vec<String>,
}

#[derive(Debug)]
pub enum SecretHeadersWrite {
    Saved(SecretHeadersStatus),
    NotFound,
    NoKey,
    Invalid(HeaderValidationError),
}

#[derive(Debug, PartialEq, Eq)]
pub enum SecretHeadersRemoval {
    Removed,
    NotFound,
    OnlyMode,
}

fn secret_header_aad(
    app: ApplicationId,
    server: Uuid,
    generation: i32,
    name_lower: &str,
) -> String {
    format!(
        "patina/mcp/secret-header/v1\n{}\n{server}\n{generation}\n{name_lower}",
        app.0
    )
}

/// Replaces the write-only secret headers stored for an external MCP server and enables
/// `application_secret` in its auth modes.
///
/// # Errors
/// Returns an error if sealing or the database fails.
pub async fn put_secret_headers(
    pool: &PgPool,
    app: ApplicationId,
    server: Uuid,
    headers: &[SecretHeader],
) -> Result<SecretHeadersWrite, StoreError> {
    if let Err(error) = validate_secret_headers(headers, true) {
        return Ok(SecretHeadersWrite::Invalid(error));
    }
    let Some(keys) = KeyRing::configured()? else {
        return Ok(SecretHeadersWrite::NoKey);
    };
    let mut tx = pool.begin().await?;
    let generation: Option<i32> = query_scalar(
        "UPDATE mcp_server
            SET secret_headers_generation = secret_headers_generation + 1,
                auth_modes = CASE WHEN 'application_secret' = ANY (auth_modes) THEN auth_modes
                                  ELSE auth_modes || 'application_secret'::text END,
                updated_at = clock_timestamp()
          WHERE application_id = $1 AND id = $2
      RETURNING secret_headers_generation",
    )
    .bind(app.0)
    .bind(server)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(generation) = generation else {
        return Ok(SecretHeadersWrite::NotFound);
    };
    query("DELETE FROM mcp_server_secret_header WHERE application_id = $1 AND server_id = $2")
        .bind(app.0)
        .bind(server)
        .execute(&mut *tx)
        .await?;
    let mut names = Vec::with_capacity(headers.len());
    for header in headers {
        let lower = header.name.to_ascii_lowercase();
        let sealed = keys.seal(
            header.value.as_str(),
            &secret_header_aad(app, server, generation, &lower),
        )?;
        query(
            "INSERT INTO mcp_server_secret_header
                 (application_id, server_id, name, sealed_value, key_id, generation)
             VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(app.0)
        .bind(server)
        .bind(&header.name)
        .bind(&sealed)
        .bind(keys.key_id())
        .bind(generation)
        .execute(&mut *tx)
        .await?;
        names.push((lower, header.name.clone()));
    }
    tx.commit().await?;
    names.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(SecretHeadersWrite::Saved(SecretHeadersStatus {
        configured: true,
        header_names: names.into_iter().map(|(_, name)| name).collect(),
    }))
}

/// Removes all secret headers for an external MCP server and disables `application_secret`,
/// unless it is the server's only enabled auth mode.
///
/// # Errors
/// Returns an error if the database fails.
pub async fn delete_secret_headers(
    pool: &PgPool,
    app: ApplicationId,
    server: Uuid,
) -> Result<SecretHeadersRemoval, StoreError> {
    let mut tx = pool.begin().await?;
    let modes: Option<Vec<String>> = query_scalar(
        "SELECT auth_modes FROM mcp_server WHERE application_id = $1 AND id = $2 FOR NO KEY UPDATE",
    )
    .bind(app.0)
    .bind(server)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(modes) = modes else {
        return Ok(SecretHeadersRemoval::NotFound);
    };
    if !modes.iter().any(|mode| mode != "application_secret") {
        return Ok(SecretHeadersRemoval::OnlyMode);
    }
    query("DELETE FROM mcp_server_secret_header WHERE application_id = $1 AND server_id = $2")
        .bind(app.0)
        .bind(server)
        .execute(&mut *tx)
        .await?;
    query(
        "UPDATE mcp_server
            SET auth_modes = array_remove(auth_modes, 'application_secret'),
                secret_headers_generation = secret_headers_generation + 1,
                updated_at = clock_timestamp()
          WHERE application_id = $1 AND id = $2",
    )
    .bind(app.0)
    .bind(server)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(SecretHeadersRemoval::Removed)
}

#[derive(FromRow)]
struct SealedHeaderRow {
    name: String,
    name_lower: String,
    sealed_value: String,
    key_id: String,
    generation: i32,
}

pub(crate) async fn open_secret_headers(
    pool: &PgPool,
    app: ApplicationId,
    server: Uuid,
    url: &str,
) -> Result<Option<(i32, Vec<SecretHeader>)>, StoreError> {
    let rows: Vec<SealedHeaderRow> = query_as(
        "SELECT h.name, h.name_lower, h.sealed_value, h.key_id, h.generation
           FROM mcp_server_secret_header h
           JOIN mcp_server s ON (s.application_id, s.id) = (h.application_id, h.server_id)
          WHERE h.application_id = $1 AND h.server_id = $2
            AND s.enabled AND s.url = $3 AND 'application_secret' = ANY(s.auth_modes)
            AND h.generation = s.secret_headers_generation
          ORDER BY h.name_lower",
    )
    .bind(app.0)
    .bind(server)
    .bind(url)
    .fetch_all(pool)
    .await?;
    let Some(generation) = rows.first().map(|row| row.generation) else {
        return Ok(None);
    };
    let keys = KeyRing::required()?;
    let mut headers = Vec::with_capacity(rows.len());
    for row in rows {
        let value = keys.open(
            &row.key_id,
            &row.sealed_value,
            &secret_header_aad(app, server, row.generation, &row.name_lower),
        )?;
        headers.push(SecretHeader {
            name: row.name,
            value,
        });
    }
    Ok(Some((generation, headers)))
}
