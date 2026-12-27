use patina_contracts::admin::ListAdminModelsResponse;
use utoipa::openapi::path::{HttpMethod, ParameterIn};

use crate::openapi::operations::{Route, errors, json, parameter, string};

use super::{operation, schema_roots, uncached_route, validate};

schema_roots!(ListAdminModelsResponse);

pub(super) fn operations() -> [Route; 1] {
    [uncached_route(
        "/models",
        HttpMethod::Get,
        errors(
            validate(operation("listAdminModels", "Models"))
                .parameter(parameter(
                    "credentialRef",
                    ParameterIn::Query,
                    true,
                    string(),
                ))
                .parameter(parameter("modelId", ParameterIn::Query, false, string()))
                .response(
                    "200",
                    json::<ListAdminModelsResponse>("Models discovered for the credential."),
                ),
            &[("404", "The credential was not found.")],
        ),
    )]
}
