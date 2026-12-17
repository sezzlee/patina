//! Revokes retired OAuth grants at their authorization server (RFC 7009), from the queue
//! that retiring a grant fills, until the server confirms or the attempts run out.

use patina_contracts::ApplicationId;
use patina_tools::mcp::oauth::{
    self as client, Issuer, OAuthError, OAuthHttp, RevokeOutcome, TokenHint,
};
use sqlx::PgPool;

use super::oauth::{self, DueRevocation};
use crate::StoreError;

/// Tries each grant that is due once. Returns how many were tried.
///
/// # Errors
/// Returns an error if the database fails.
pub async fn sweep(
    pool: &PgPool,
    application: Option<ApplicationId>,
    limit: u32,
) -> Result<usize, StoreError> {
    let due = oauth::due_revocations(pool, application, limit).await?;
    let http = OAuthHttp::default();
    for grant in &due {
        let revoked = match revoke(&http, grant).await {
            Ok(RevokeOutcome::Revoked) => {
                tracing::info!(connection_id = %grant.connection_id, "revoked a retired MCP grant");
                true
            }
            Ok(RevokeOutcome::NoEndpoint) => {
                tracing::info!(connection_id = %grant.connection_id, "the provider offers no revocation for a retired MCP grant");
                true
            }
            Ok(RevokeOutcome::StillAlive) => false,
            Err(error) => {
                tracing::warn!(connection_id = %grant.connection_id, %error, "revoking a retired MCP grant failed");
                false
            }
        };
        if oauth::settle_revocation(pool, grant, revoked).await? {
            tracing::warn!(connection_id = %grant.connection_id, "gave up revoking a retired MCP grant");
        }
    }
    Ok(due.len())
}

async fn revoke(http: &OAuthHttp, grant: &DueRevocation) -> Result<RevokeOutcome, OAuthError> {
    let issuer = Issuer::parse(&grant.issuer)?;
    let server = client::discover_authorization_server(http, &issuer).await?;
    let identity = client::stored_identity(
        &grant.client.kind,
        &grant.client.client_id,
        grant.client.client_secret.clone(),
        grant.client.token_endpoint_auth_method,
        &server,
    )?;
    let hint = if grant.is_refresh_token {
        TokenHint::RefreshToken
    } else {
        TokenHint::AccessToken
    };
    client::revoke(http, &server, &identity, &grant.token, Some(hint)).await
}
