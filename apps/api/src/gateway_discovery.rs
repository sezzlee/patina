use std::{
    collections::HashMap,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use axum::http::StatusCode;
use patina_contracts::{
    ApplicationId,
    v1::{ErrorCode, FencedGrant},
};
use patina_store::gateway::catalog::{self, PendingDiscovery};
use patina_tools::mcp::{DISCOVERY_BYTES, Endpoint, GatewayError, Session};
use serde_json::Value;
use sqlx::PgPool;
use tokio::time::{Instant, timeout, timeout_at};

use crate::error::ApiError;

const BUDGET: Duration = Duration::from_secs(10);

#[derive(Clone, Default)]
pub(crate) struct GatewayDiscoveries {
    turns: Arc<Mutex<HashMap<ApplicationId, Arc<tokio::sync::Mutex<()>>>>>,
    pub user_catalogs: Arc<patina_tools::mcp::user_catalog::CatalogCache>,
}

impl GatewayDiscoveries {
    fn turn(&self, app: ApplicationId) -> Arc<tokio::sync::Mutex<()>> {
        self.turns
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(app)
            .or_default()
            .clone()
    }

    pub(crate) async fn refresh(
        &self,
        pool: &PgPool,
        app: ApplicationId,
        grant: &FencedGrant,
    ) -> Result<(), ApiError> {
        let deadline = Instant::now() + BUDGET;
        let turn = self.turn(app);
        let _turn = timeout_at(deadline, turn.lock())
            .await
            .map_err(|_| unavailable())?;
        let Some(pending) = catalog::pending_discovery(pool, app).await? else {
            return Ok(());
        };
        let discovered = timeout_at(deadline, discover(&pending, grant.token()))
            .await
            .unwrap_or(Err(GatewayError::Transport));
        catalog::record_discovery(
            pool,
            app,
            pending.registration,
            pending.revision,
            discovered.as_deref().ok(),
        )
        .await?;
        discovered.map(drop).map_err(|error| {
            tracing::warn!(application_id = %app.0, %error, "tool gateway discovery failed");
            unavailable()
        })
    }
}

async fn discover(
    pending: &PendingDiscovery,
    token: &str,
) -> Result<Vec<(String, Value)>, GatewayError> {
    let mut session = Session::connect(
        Endpoint::ApplicationGateway,
        &pending.url,
        token,
        DISCOVERY_BYTES,
    )
    .await?;
    session.initialize().await?;
    let discovered = session.discover(&pending.name).await;
    let _ = timeout(Duration::from_millis(100), session.close()).await;
    discovered
}

pub(crate) fn unavailable() -> ApiError {
    ApiError::new(
        StatusCode::SERVICE_UNAVAILABLE,
        ErrorCode::Unavailable,
        "The application tool gateway is unavailable.",
    )
}

pub(crate) fn catalog_error(error: patina_tools::mcp::user_catalog::Refusal) -> ApiError {
    use patina_tools::mcp::user_catalog::Refusal;
    let code = match error {
        Refusal::Disabled => ErrorCode::GatewayCatalogDisabled,
        Refusal::MissingDigest => ErrorCode::GatewayCatalogDigestMissing,
        Refusal::InvalidDigest => ErrorCode::GatewayCatalogDigestInvalid,
        Refusal::Mismatch => ErrorCode::GatewayCatalogMismatch,
        Refusal::ListingFailed => ErrorCode::GatewayCatalogListingFailed,
        Refusal::LimitExceeded => ErrorCode::GatewayCatalogLimitExceeded,
        Refusal::Unsupported => ErrorCode::GatewayCatalogUnsupported,
    };
    let status = match error {
        Refusal::ListingFailed => StatusCode::SERVICE_UNAVAILABLE,
        Refusal::Mismatch => StatusCode::CONFLICT,
        _ => StatusCode::UNPROCESSABLE_ENTITY,
    };
    tracing::info!(?code, "gateway catalog refused");
    ApiError::new(status, code, error.to_string())
}
