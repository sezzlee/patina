macro_rules! mount_v1_routes {
    ($($method:ident $path:literal => $handler:expr $(, layer $layer:expr)?;)*) => {{
        let routes = axum::Router::new();
        $(let routes = routes.route(
            $path,
            axum::routing::$method($handler)$(.layer($layer))?,
        );)*
        routes
    }};
}

macro_rules! application_v1_routes {
    ($register:ident) => {
        $register! {
            post "/teams" => teams::create;
            get "/teams/{id}" => teams::get;
            post "/teams/{id}/shares" => teams::share;
            get "/teams/{id}/shares/{share_id}" => teams::get_share;
            get "/teams/{id}/files/{share_id}" => teams::file;
            delete "/teams/{id}/members/{session_id}" => teams::revoke;
            get "/catalog" => catalog::list;
            post "/catalog" => catalog::create;
            post "/catalog/validate" => catalog::validate;
            get "/catalog/{id}" => catalog::get;
            delete "/catalog/{id}" => catalog::archive;
            get "/catalog/{id}/versions" => catalog::history;
            post "/catalog/{id}/versions" => catalog::publish;
            post "/catalog/{id}/rollback" => catalog::rollback;
            get "/catalog/{id}/versions/{version}" => catalog::version;
            get "/profiles" => profiles::list;
            post "/usage" => usage::record;
            post "/sessions" => sessions::create;
            post "/workflows" => workflows::submit;
            get "/workflows/by-idempotency-key" => workflows::by_key;
            get "/workflows/{id}" => workflows::get;
            get "/workflows/{id}/gateway-grant" => runs::gateway_grant::get_workflow;
            post "/workflows/{id}/gateway-grant" => runs::gateway_grant::rotate_workflow;
            get "/workflows/{id}/events" => workflows::events;
            get "/workflows/{id}/invocations" => workflows::invocations;
            post "/workflows/{id}/cancel" => workflows::cancel;
            delete "/workflows/{id}" => workflows::delete;
            delete "/sessions/{session_id}" => sessions::delete;
            get "/sessions/{session_id}/files" => session_files::list;
            put "/sessions/{session_id}/files" => session_files::put;
            delete "/sessions/{session_id}/files" => session_files::delete;
            get "/sessions/{session_id}/files/content" => session_files::content;
            get "/skills" => skills::list;
            post "/skills" => skills::upload;
            post "/skills/import" => skills::import;
            post "/skills/import-lock" => skills::lock::import;
            post "/skills/{skill_id}/sync" => skills::sync;
            get "/skills/{skill_id}/versions" => skills::versions;
            put "/skills/{skill_id}/default" => skills::set_default;
            delete "/skills/{skill_id}" => skills::delete;
            get "/sessions/{session_id}/deletion-receipt" => sessions::deletion_receipt;
            post "/sessions/{session_id}/runs" => runs::submit;
            get "/sessions/{session_id}/runs/by-idempotency-key" => runs::by_key;
            post "/sessions/{session_id}/runs/reconcile" => runs::reconcile;
            post "/executions/{root_id}/plans/{plan_id}/publication" => plans::publish;
            get "/executions/{root_id}/plans/{plan_id}/publications/{receipt_id}" => plans::receipt;
            post "/executions/{root_id}/plans/{plan_id}/publication/preview" => plans::preview;
            get "/executions/{root_id}/plans" => plans::list;
            get "/executions/{root_id}/plans/{plan_id}" => plans::detail;
            get "/executions/{root_id}/plans/{plan_id}/revisions" => plans::revisions;
            get "/executions/{root_id}/plans/{plan_id}/revisions/{revision}" => plans::revision;
            get "/executions" => runs::roots;
            get "/executions/{root_id}" => runs::tree;
post "/executions/{root_id}/resume" => runs::resume_execution;
            get "/executions/{root_id}/resources" => runs::execution_resources;
            get "/runs/{run_id}" => runs::get_run;
             get "/runs/{run_id}/gateway-grant" => runs::gateway_grant::get;
             post "/runs/{run_id}/gateway-grant" => runs::gateway_grant::rotate;
            get "/runs/{run_id}/inputs/{input_id}" => runs::inputs::get;
            post "/runs/{run_id}/inputs/{input_id}" => runs::inputs::decide;
            get "/runs/{run_id}/events" => events::events;
            get "/runs/{run_id}/ui-stream" => events::ui_stream;
            post "/runs/{run_id}/resume" => runs::resume;
            post "/runs/{run_id}/cancel" => runs::cancel;
            post "/runs/{run_id}/messages" => runs::send_message;
            get "/settlements" => accounting::feed;
            get "/settlements/snapshot" => accounting::snapshot;
            post "/mcp-servers/{server_id}/connections" => mcp_connections::connect;
            get "/mcp-servers/{server_id}/prompts" => mcp_connections::prompts;
            get "/mcp-connections" => mcp_connections::list;
            delete "/mcp-connections/{connection_id}" => mcp_connections::disconnect;
            post "/mcp-connections/{connection_id}/confirm" => mcp_connections::confirm;
            get "/mcp-connections/{connection_id}/tools" => mcp_connections::tools;
            put "/mcp-connections/{connection_id}/tools/{tool_name}" => mcp_connections::set_tool_permission;
        }
    };
}

#[cfg(all(test, feature = "openapi"))]
macro_rules! v1_route_keys {
    ($($method:ident $path:literal => $handler:expr $(, layer $layer:expr)?;)*) => {
        [$( (stringify!($method), concat!("/v1", $path)) ),*]
    };
}

mod accounting;
mod admin;
mod catalog;
mod error;
mod events;
mod extract;
mod gateway_discovery;
mod jwks;
mod live_stream;
mod mcp_connections;
#[cfg(feature = "openapi")]
mod openapi;
mod plans;
mod profiles;
mod resources;
mod runs;
mod session_files;
mod sessions;
mod skills;
mod teams;
mod ui_projection;
mod usage;
mod workflows;

use std::time::Duration;

use axum::{
    Extension, Json, Router,
    extract::{Request, State},
    http::{
        HeaderValue, StatusCode,
        header::{CACHE_CONTROL, HeaderName},
    },
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
};
use patina_object_store::SharedObjectStore;
use patina_store::notifications::RunWakeups;
use serde::Serialize;
use sqlx::PgPool;

#[cfg(feature = "openapi")]
pub use admin::openapi::document as admin_openapi_document;
pub use admin::plugins::{PluginMarketplace, PluginProbeFn};
pub use admin::{AdminKeys, ProviderKeysAdmin};
pub use live_stream::LiveBoardHub;
#[cfg(feature = "openapi")]
pub use openapi::{ExportError as OpenApiExportError, document as openapi_document};
pub use skills::github::GitHubBases;
use uuid::Uuid;

use error::ApiError;

pub const EVENT_POLL: Duration = Duration::from_millis(500);

pub fn router(pool: PgPool) -> Router {
    router_with_event_poll(pool, EVENT_POLL)
}

pub fn router_with_event_poll(pool: PgPool, event_poll: Duration) -> Router {
    router_with_admin(pool, event_poll, None)
}

pub fn router_with_admin(
    pool: PgPool,
    event_poll: Duration,
    admin_api_key: Option<&str>,
) -> Router {
    router_with_admin_provider_keys(pool, event_poll, admin_api_key, None)
}

pub fn router_with_admin_provider_keys(
    pool: PgPool,
    event_poll: Duration,
    admin_api_key: Option<&str>,
    provider_keys: Option<ProviderKeysAdmin>,
) -> Router {
    router_with_object_store(pool, event_poll, admin_api_key, provider_keys, None)
}

pub fn router_with_object_store(
    pool: PgPool,
    event_poll: Duration,
    admin_api_key: Option<&str>,
    provider_keys: Option<ProviderKeysAdmin>,
    objects: Option<SharedObjectStore>,
) -> Router {
    router_with_run_event_wakeups(
        pool,
        event_poll,
        admin_api_key,
        provider_keys,
        objects,
        RunWakeups::default(),
    )
}

pub fn router_with_run_event_wakeups(
    pool: PgPool,
    event_poll: Duration,
    admin_api_key: Option<&str>,
    provider_keys: Option<ProviderKeysAdmin>,
    objects: Option<SharedObjectStore>,
    wakeups: RunWakeups,
) -> Router {
    router_with_live_board(
        pool,
        event_poll,
        admin_api_key.map(AdminKeys::panel),
        provider_keys,
        objects,
        wakeups,
        LiveBoardHub::default(),
    )
}

pub fn router_with_live_board(
    pool: PgPool,
    event_poll: Duration,
    admin_keys: Option<AdminKeys<'_>>,
    provider_keys: Option<ProviderKeysAdmin>,
    objects: Option<SharedObjectStore>,
    wakeups: RunWakeups,
    live_board: LiveBoardHub,
) -> Router {
    build_router(
        pool,
        event_poll,
        admin_keys,
        provider_keys,
        objects,
        Wakeups {
            run: wakeups,
            live_board,
        },
        GitHubBases::default(),
    )
}

pub fn router_with_github_bases(
    pool: PgPool,
    event_poll: Duration,
    admin_api_key: Option<&str>,
    provider_keys: Option<ProviderKeysAdmin>,
    objects: Option<SharedObjectStore>,
    github_bases: GitHubBases,
) -> Router {
    build_router(
        pool,
        event_poll,
        admin_api_key.map(AdminKeys::panel),
        provider_keys,
        objects,
        Wakeups::default(),
        github_bases,
    )
}

#[derive(Default)]
struct Wakeups {
    run: RunWakeups,
    live_board: LiveBoardHub,
}

fn build_router(
    pool: PgPool,
    event_poll: Duration,
    admin_keys: Option<AdminKeys<'_>>,
    provider_keys: Option<ProviderKeysAdmin>,
    objects: Option<SharedObjectStore>,
    wakeups: Wakeups,
    github_bases: GitHubBases,
) -> Router {
    let v1 = application_v1_routes!(mount_v1_routes)
        .route_layer(middleware::from_fn(parse_body))
        .route_layer(middleware::from_fn_with_state(
            pool.clone(),
            extract::authenticate,
        ));

    let mut routes = Router::new()
        .nest("/v1", v1)
        .route("/.well-known/patina-jwks.json", get(jwks::get))
        .route(
            mcp_connections::CLIENT_PATH,
            get(mcp_connections::client_document),
        )
        .route(
            mcp_connections::AUTHORIZE_PATH,
            get(mcp_connections::authorize),
        )
        .route(
            mcp_connections::CALLBACK_PATH,
            get(mcp_connections::callback),
        )
        .route(
            mcp_connections::CALLBACK_ISSUER_PATH,
            get(mcp_connections::callback_for_issuer),
        )
        .route("/health/live", get(live))
        .route("/health/ready", get(ready));
    if let Some(key) = admin_keys {
        routes = routes.nest(admin::PREFIX, admin::router(key, provider_keys));
    }
    routes
        .fallback(not_found)
        .method_not_allowed_fallback(not_found)
        .with_state(pool)
        .layer(Extension(session_files::SessionObjects(objects)))
        .layer(Extension(github_bases))
        .layer(Extension(events::StreamPermits::default()))
        .layer(Extension(gateway_discovery::GatewayDiscoveries::default()))
        .layer(Extension(events::StreamWakeups(event_poll, wakeups.run)))
        .layer(Extension(wakeups.live_board))
        .layer(middleware::from_fn(request_metadata))
}

#[cfg(all(test, feature = "openapi"))]
fn v1_route_inventory() -> Vec<(&'static str, &'static str)> {
    application_v1_routes!(v1_route_keys).to_vec()
}

pub(crate) type NoStore<T> = ([(HeaderName, &'static str); 1], T);

pub(crate) fn no_store<T>(body: T) -> NoStore<T> {
    ([(CACHE_CONTROL, "no-store")], body)
}

async fn not_found() -> ApiError {
    ApiError::not_found("The resource was not found.")
}

async fn request_metadata(request: Request, next: Next) -> Response {
    let method = request.method().clone();
    let start = std::time::Instant::now();
    let mut response = next.run(request).await;
    let id = response
        .extensions_mut()
        .remove::<Uuid>()
        .unwrap_or_else(Uuid::new_v4);
    if let Ok(value) = HeaderValue::from_str(&id.to_string()) {
        response.headers_mut().insert("x-request-id", value);
    }
    let status = response.status();
    let source = response
        .extensions_mut()
        .remove::<admin::Source>()
        .map(admin::Source::label);
    let elapsed_ms = start.elapsed().as_millis();
    if status.is_server_error() {
        tracing::error!(request_id = %id, %method, status = status.as_u16(), elapsed_ms, source, "http request");
    } else {
        tracing::info!(request_id = %id, %method, status = status.as_u16(), elapsed_ms, source, "http request");
    }
    response
}

// Runs inside the authentication layer, so an unauthenticated or unmatched request is
// never buffered.
async fn parse_body(request: Request, next: Next) -> Response {
    match extract::parse_body(request).await {
        Ok(request) => next.run(request).await,
        Err(error) => error.into_response(),
    }
}

#[derive(Serialize)]
struct Health {
    status: &'static str,
}

async fn live() -> Json<Health> {
    Json(Health { status: "ok" })
}

async fn ready(
    State(pool): State<PgPool>,
    Extension(objects): Extension<session_files::SessionObjects>,
) -> Result<Json<Health>, ApiError> {
    if !database_ready(&pool).await {
        return Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            patina_contracts::v1::ErrorCode::Unavailable,
            "The database is not reachable.",
        ));
    }
    if let Some(store) = objects.0
        && store.probe().await.is_err()
    {
        return Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            patina_contracts::v1::ErrorCode::Unavailable,
            "The object store is not reachable.",
        ));
    }
    Ok(live().await)
}

pub async fn database_ready(pool: &PgPool) -> bool {
    sqlx::query_scalar::<_, i32>("SELECT 1")
        .fetch_one(pool)
        .await
        .is_ok()
}
