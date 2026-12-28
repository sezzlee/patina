use chrono::{DateTime, Utc};
use sqlx::{FromRow, PgPool, query_as};
use uuid::Uuid;

use super::TaskClaim;
use crate::StoreError;
use crate::waits::checkpoint::key;

/// Where and how a supervisor reaches a claimed task's server.
pub struct TaskServer {
    pub url: String,
    pub credential: crate::gateway::external::LiveCredential,
    /// The operator's limit on concurrent requests to the server, which task requests share
    /// with tool calls.
    pub max_concurrent_calls: i16,
}

/// Outcome of resolving a claimed task's server and credential.
pub enum TaskServerLookup {
    Available(TaskServer),
    /// The claim expired, was taken over, or the task left the claimed phase.
    Stale,
    /// The claim holds, but the server or its credential is no longer available to this run.
    Unavailable,
}

#[derive(FromRow)]
struct TaskServerRow {
    url: Option<String>,
    available: bool,
    auth_mode: Option<String>,
    sealed_bearer: Option<String>,
    bearer_expires_at: Option<DateTime<Utc>>,
    connection_id: Option<Uuid>,
    max_concurrent_calls: Option<i16>,
}

/// The claimed task's server, distinguishing a lost claim from a server or credential that is no
/// longer available to the run.
///
/// # Errors
/// Returns an error when the database fails or a sealed bearer does not open.
pub async fn task_server(
    pool: &PgPool,
    claim: &TaskClaim,
    owner: &str,
) -> Result<TaskServerLookup, StoreError> {
    let mut tx = pool.begin().await?;
    if !claim.cancel
        && let Some(guard) =
            crate::ledger::Guard::lock(&mut tx, claim.application_id, claim.run_id).await?
        && guard.deadline(&mut tx).await?.is_none()
    {
        return Ok(TaskServerLookup::Stale);
    }
    let row: Option<TaskServerRow> = query_as(
        "SELECT s.url,
                COALESCE(
                    m.server_id IS NOT NULL
                    AND s.id IS NOT NULL
                    AND s.enabled
                    AND s.url = t.server_url
                    AND (m.bearer_expires_at IS NULL OR m.bearer_expires_at > clock_timestamp())
                    AND m.auth_mode = ANY(s.auth_modes)
                    AND CASE m.auth_mode
                        WHEN 'oauth_connection' THEN EXISTS (
                            SELECT FROM mcp_oauth_connection c
                             WHERE (c.application_id, c.id) = (m.application_id, m.connection_id)
                               AND c.status = 'active'
                               AND (t.grant_generation IS NULL OR c.grant_generation = t.grant_generation)
                               AND (c.issuer, c.resource) = (s.oauth_issuer, s.oauth_resource))
                        ELSE true
                    END,
                    false
                ) AS available,
                m.auth_mode, m.sealed_bearer, m.bearer_expires_at, m.connection_id,
                s.max_concurrent_calls
         FROM run_mcp_task t
         LEFT JOIN run_mcp_server m ON (m.application_id, m.run_id, m.server_id)
                                     = (t.application_id, t.run_id, t.server_id)
         LEFT JOIN mcp_server s ON (s.application_id, s.id) = (t.application_id, t.server_id)
         WHERE (t.application_id, t.run_id) = ($1, $2)
           AND t.claim_owner = $3 AND t.claim_generation = $4
           AND t.claim_until > clock_timestamp()
           AND ($5 OR EXISTS(SELECT FROM run r WHERE (r.application_id,r.id)=(t.application_id,t.run_id) AND execution_external_allowed(r,s,m,false)))
           AND t.phase = CASE WHEN $5 THEN 'cancelling' ELSE 'working' END",
    )
    .bind(claim.application_id.0)
    .bind(claim.run_id.0)
    .bind(owner)
    .bind(claim.generation)
    .bind(claim.cancel)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        return Ok(TaskServerLookup::Stale);
    };
    let Some(url) = row.url.filter(|_| row.available) else {
        return Ok(TaskServerLookup::Unavailable);
    };
    let credential = match (
        row.auth_mode.as_deref(),
        row.connection_id,
        row.sealed_bearer,
    ) {
        (Some("oauth_connection"), Some(connection), None) => {
            crate::gateway::external::LiveCredential::Connection(connection)
        }
        (Some("caller_bearer"), None, Some(sealed)) => {
            crate::gateway::external::LiveCredential::Bearer {
                token: crate::gateway::external::open_bearer(
                    &key()?,
                    claim.application_id,
                    claim.run_id,
                    claim.server_id,
                    &sealed,
                )?,
                expires_at: row.bearer_expires_at,
            }
        }
        (Some("none"), None, None) => crate::gateway::external::LiveCredential::None,
        (Some("application_secret"), None, None) => {
            let Some((generation, headers)) = crate::gateway::external::open_secret_headers(
                pool,
                claim.application_id,
                claim.server_id,
                &url,
            )
            .await?
            else {
                return Ok(TaskServerLookup::Unavailable);
            };
            crate::gateway::external::LiveCredential::SecretHeaders {
                generation,
                headers,
            }
        }
        _ => return Ok(TaskServerLookup::Unavailable),
    };
    Ok(TaskServerLookup::Available(TaskServer {
        url,
        credential,
        max_concurrent_calls: row.max_concurrent_calls.unwrap_or(1),
    }))
}
