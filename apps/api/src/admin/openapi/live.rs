use patina_contracts::{
    ApplicationId,
    admin::{AdminLiveSnapshot, LiveHeldReason},
};
use utoipa::openapi::path::{HttpMethod, ParameterIn};

use crate::openapi::operations::{Route, json, parameter, reference};

use super::{operation, schema_roots, uncached_route, validate};

schema_roots!(AdminLiveSnapshot);

pub(super) fn operations() -> Vec<Route> {
    vec![uncached_route(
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
    )]
}
