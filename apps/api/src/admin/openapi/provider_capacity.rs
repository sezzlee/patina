use patina_contracts::admin::{
    CapacityCredentialKind, CapacityScopeSettings, ListProviderCapacityResponse,
    SetCapacityScopeRequest, SetCredentialCapacityRequest,
};
use utoipa::openapi::{
    path::{HttpMethod, ParameterIn},
    schema::KnownFormat,
};

use crate::openapi::operations::{Route, errors, json, parameter, reference, response};

use super::{formatted_string, name, operation, schema_roots, uncached_route, write};

const TAG: &str = "Provider capacity";

schema_roots!(
    ListProviderCapacityResponse,
    SetCredentialCapacityRequest,
    SetCapacityScopeRequest,
    CapacityScopeSettings
);

pub(super) fn operations() -> Vec<Route> {
    vec![
        uncached_route(
            "/provider-capacity",
            HttpMethod::Get,
            operation("listProviderCapacity", TAG).response(
                "200",
                json::<ListProviderCapacityResponse>("Credential capacity and shared scopes."),
            ),
        ),
        set_credential(),
        uncached_route(
            "/provider-capacity/scopes",
            HttpMethod::Post,
            write::<SetCapacityScopeRequest>("createProviderCapacityScope", TAG).response(
                "201",
                json::<CapacityScopeSettings>("Shared scope created."),
            ),
        ),
        uncached_route(
            "/provider-capacity/scopes/{scopeId}",
            HttpMethod::Patch,
            errors(
                write::<SetCapacityScopeRequest>("setProviderCapacityScope", TAG)
                    .parameter(parameter(
                        "scopeId",
                        ParameterIn::Path,
                        true,
                        formatted_string(KnownFormat::Uuid),
                    ))
                    .response(
                        "200",
                        json::<CapacityScopeSettings>("Shared scope updated."),
                    ),
                &[("404", "The shared provider capacity scope was not found.")],
            ),
        ),
    ]
}

fn set_credential() -> Route {
    uncached_route(
        "/provider-capacity/credentials/{kind}/{name}",
        HttpMethod::Put,
        errors(
            write::<SetCredentialCapacityRequest>("setProviderCredentialCapacity", TAG)
                .parameter(parameter(
                    "kind",
                    ParameterIn::Path,
                    true,
                    reference::<CapacityCredentialKind>(),
                ))
                .parameter(name())
                .response("204", response("Credential capacity updated.")),
            &[
                ("404", "The credential or shared scope was not found."),
                (
                    "409",
                    "Live permits block a membership change or capacity settings changed before recovery.",
                ),
            ],
        ),
    )
}
