pub(super) mod accounting;
mod executions;
pub(super) mod mcp_connections;
pub(super) mod profiles;
pub(super) mod runs;
pub(super) mod session_files;
pub(super) mod sessions;
pub(super) mod teams;
pub(super) mod usage;
pub(super) mod workflows;

use crate::{catalog, events, plans, skills};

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
            get "/executions" => executions::roots;
            get "/executions/{root_id}" => executions::tree;
            post "/executions/{root_id}/resume" => executions::resume_execution;
            get "/executions/{root_id}/resources" => executions::execution_resources;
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

pub(super) fn router() -> axum::Router<sqlx::PgPool> {
    application_v1_routes!(mount_v1_routes)
}

#[cfg(all(test, feature = "openapi"))]
pub(super) fn v1_route_inventory() -> Vec<(&'static str, &'static str)> {
    application_v1_routes!(v1_route_keys).to_vec()
}
