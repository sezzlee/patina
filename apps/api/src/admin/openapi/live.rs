use patina_contracts::{
    ApplicationId,
    admin::{AdminLiveSnapshot, LiveBoard, LiveHeldReason, LiveStreamEvent},
};
use utoipa::{
    ToSchema,
    openapi::{
        header::HeaderBuilder,
        path::{HttpMethod, ParameterIn},
    },
};

use crate::openapi::operations::{
    Route, errors, json, parameter, reference, response, sse, string,
};

use super::{operation, route, schema_roots, uncached_route, validate};

schema_roots!(AdminLiveSnapshot, LiveBoard, LiveStreamEvent);

pub(super) fn operations() -> Vec<Route> {
    vec![
        uncached_route(
        "/live",
        HttpMethod::Get,
        validate(operation("getAdminLive", "Live"))
            .parameter(parameter("applicationId", ParameterIn::Query, false, reference::<ApplicationId>())
                .description(Some("Filter both run tables to this application before sampling. Summary counts are global.")))
            .parameter(parameter("reason", ParameterIn::Query, false, reference::<LiveHeldReason>())
                .description(Some("Filter queued runs by hold reason before sampling. The running table is empty when set.")))
            .response(
                "200",
                json::<AdminLiveSnapshot>("Current runs and recorded capacity across applications."),
            ),
    ),
        uncached_route(
            "/live/board",
            HttpMethod::Get,
            operation("getLiveBoard", "Live").response(
                "200",
                json::<LiveBoard>(
                    "Every unfinished run and the runs finished in the last 30 seconds, with workers and provider limit scopes.",
                ),
            ),
        ),
        route(
            "/live/stream",
            HttpMethod::Get,
            errors(
                operation("streamLiveBoard", "Live").response(
                    "200",
                    response("Live board stream.")
                        .header(
                            "Cache-Control",
                            HeaderBuilder::new()
                                .schema(Some(string().enum_values(Some(["no-store, no-transform"]))))
                                .build(),
                        )
                        .content(
                            "text/event-stream",
                            sse(
                                &LiveStreamEvent::name(),
                                "The first frame is a board event with the full LiveBoard. Later frames are runs events with the runs that changed or left the board, and capacity events with workers and provider scopes. Each SSE data field is a LiveStreamEvent and the event field repeats its type. There are no ids; reconnect to receive a fresh board.",
                            ),
                        ),
                ),
                &[("429", "Too many live streams are open.")],
            ),
        ),
    ]
}
