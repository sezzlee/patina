macro_rules! admin_routes {
    (($($arg:ident: $ty:ty),*) { $($method:ident $path:expr => $handler:ident;)+ } $(layer $layer:expr)?) => {
        pub(super) fn routes($($arg: $ty),*) -> axum::Router<sqlx::PgPool> {
            let routes = axum::Router::new();
            $(let routes = routes.route($path, axum::routing::$method($handler));)+
            $(let routes = routes.layer($layer);)?
            routes
        }

        #[cfg(test)]
        pub(super) const ROUTE_KEYS: &[(&str, &str)] = &[$((stringify!($method), $path)),+];
    };
}

mod applications;
mod catalog;
mod costs;
mod executions;
mod live;
mod mcp;
mod models;
#[cfg(feature = "openapi")]
pub(super) mod openapi;
pub(crate) mod plugins;
mod profiles;
mod provider_capacity;
mod provider_keys;
mod routing;
mod runs;
mod skills;
mod subscriptions;

use axum::{
    Router,
    extract::{MatchedPath, Request, State},
    http::StatusCode,
    middleware::{self, Next},
    response::{IntoResponse as _, Response},
};
use patina_contracts::v1::ErrorCode;
use sha2::{Digest as _, Sha256};
use sqlx::PgPool;
use subtle::ConstantTimeEq as _;

use crate::{error::ApiError, extract::bearer_token, not_found};

pub use provider_keys::ProviderKeysAdmin;

pub(super) const PREFIX: &str = "/admin/v1";

pub(super) fn router(
    key: AdminKeys<'_>,
    provider_keys: Option<ProviderKeysAdmin>,
) -> Router<PgPool> {
    protect(
        applications::routes()
            .merge(catalog::routes())
            .merge(costs::routes())
            .merge(live::routes())
            .merge(models::routes())
            .merge(plugins::routes())
            .merge(profiles::routes())
            .merge(executions::routes())
            .merge(runs::routes())
            .merge(skills::routes())
            .merge(subscriptions::routes())
            .merge(provider_capacity::routes())
            .merge(provider_keys::routes(provider_keys)),
        key,
    )
    .layer(middleware::from_fn(provider_capacity::prevent_caching))
    .layer(middleware::from_fn(costs::prevent_caching))
}

#[derive(Clone, Copy)]
pub struct AdminKeys<'a> {
    pub panel: &'a str,
    pub mcp: Option<&'a str>,
}

impl<'a> AdminKeys<'a> {
    #[must_use]
    pub fn panel(panel: &'a str) -> Self {
        Self { panel, mcp: None }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Source {
    Panel,
    Mcp,
}

impl Source {
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::Panel => "panel",
            Self::Mcp => "mcp",
        }
    }
}

#[derive(Clone)]
struct Digests {
    panel: [u8; 32],
    mcp: Option<[u8; 32]>,
}

fn protect<S: Clone + Send + Sync + 'static>(routes: Router<S>, keys: AdminKeys<'_>) -> Router<S> {
    let digests = Digests {
        panel: Sha256::digest(keys.panel).into(),
        mcp: keys.mcp.map(|key| Sha256::digest(key).into()),
    };
    routes
        .fallback(not_found)
        .method_not_allowed_fallback(not_found)
        .layer(middleware::from_fn_with_state(digests, authenticate))
}

async fn authenticate(
    State(expected): State<Digests>,
    mut request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let source = bearer_token(request.headers())
        .and_then(|key| {
            let given = Sha256::digest(key);
            if expected
                .mcp
                .is_some_and(|mcp| bool::from(given[..].ct_eq(&mcp)))
            {
                Some(Source::Mcp)
            } else if bool::from(given[..].ct_eq(&expected.panel)) {
                Some(Source::Panel)
            } else {
                None
            }
        })
        .ok_or_else(|| {
            ApiError::new(
                StatusCode::UNAUTHORIZED,
                ErrorCode::Unauthenticated,
                "A valid admin key is required.",
            )
        })?;

    let path = request
        .extensions()
        .get::<MatchedPath>()
        .and_then(|path| path.as_str().strip_prefix(PREFIX))
        .unwrap_or_default();
    let mut response = if source == Source::Mcp
        && let Some(message) = mcp::refusal(request.method(), path)
    {
        ApiError::forbidden(message).into_response()
    } else {
        request.extensions_mut().insert(source);
        next.run(request).await
    };
    response.extensions_mut().insert(source);
    Ok(response)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
fn route_keys() -> impl Iterator<Item = &'static (&'static str, &'static str)> {
    [
        applications::ROUTE_KEYS,
        catalog::ROUTE_KEYS,
        costs::ROUTE_KEYS,
        live::ROUTE_KEYS,
        models::ROUTE_KEYS,
        plugins::ROUTE_KEYS,
        profiles::ROUTE_KEYS,
        provider_capacity::ROUTE_KEYS,
        provider_keys::ROUTE_KEYS,
        executions::ROUTE_KEYS,
        runs::ROUTE_KEYS,
        skills::ROUTE_KEYS,
        subscriptions::ROUTE_KEYS,
    ]
    .into_iter()
    .flatten()
}
