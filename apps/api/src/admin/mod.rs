macro_rules! admin_routes {
    (($($arg:ident: $ty:ty),*) { $($method:ident $path:expr => $handler:ident;)+ } $(layer $layer:expr)?) => {
        pub(super) fn routes($($arg: $ty),*) -> axum::Router<sqlx::PgPool> {
            let routes = axum::Router::new();
            $(let routes = routes.route($path, axum::routing::$method($handler));)+
            $(let routes = routes.layer($layer);)?
            routes
        }

        #[cfg(all(test, feature = "openapi"))]
        pub(super) const ROUTE_KEYS: &[(&str, &str)] = &[$((stringify!($method), $path)),+];
    };
}

mod applications;
mod costs;
mod live;
mod models;
#[cfg(feature = "openapi")]
pub(super) mod openapi;
mod profiles;
mod provider_capacity;
mod provider_key_verifier;
mod provider_keys;
mod route_policies;
mod routing;
mod runs;
mod skills;
mod subscriptions;

use axum::{
    Router,
    extract::{Request, State},
    http::StatusCode,
    middleware::{self, Next},
    response::Response,
};
use patina_contracts::v1::ErrorCode;
use sha2::{Digest as _, Sha256};
use sqlx::PgPool;
use subtle::ConstantTimeEq as _;

use crate::{error::ApiError, extract::bearer_token, not_found};

pub use provider_keys::ProviderKeysAdmin;

pub(super) const PREFIX: &str = "/admin/v1";

pub(super) fn router(key: &str, provider_keys: Option<ProviderKeysAdmin>) -> Router<PgPool> {
    protect(
        applications::routes()
            .merge(costs::routes())
            .merge(live::routes())
            .merge(models::routes())
            .merge(profiles::routes())
            .merge(route_policies::routes())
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

fn protect<S: Clone + Send + Sync + 'static>(routes: Router<S>, key: &str) -> Router<S> {
    let digest: [u8; 32] = Sha256::digest(key).into();
    routes
        .fallback(not_found)
        .method_not_allowed_fallback(not_found)
        .layer(middleware::from_fn_with_state(digest, authenticate))
}

async fn authenticate(
    State(expected): State<[u8; 32]>,
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let valid = bearer_token(request.headers()).is_some_and(|key| {
        let given = Sha256::digest(key);
        bool::from(given[..].ct_eq(&expected))
    });
    if !valid {
        return Err(ApiError::new(
            StatusCode::UNAUTHORIZED,
            ErrorCode::Unauthenticated,
            "A valid admin key is required.",
        ));
    }
    Ok(next.run(request).await)
}

#[cfg(test)]
mod tests;
