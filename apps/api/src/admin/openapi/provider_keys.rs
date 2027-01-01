use patina_contracts::admin::{
    CreateProviderKeyRequest, ListProviderKeysResponse, ProviderKey,
    ReplaceProviderKeySecretRequest, SetProviderKeyContextWindowsRequest,
};
use utoipa::openapi::path::HttpMethod;

use crate::openapi::operations::{Route, errors, json, response};

use super::{name, no_store, operation, route, schema_roots, validate, write};

const TAG: &str = "Provider keys";
const ROOT: &str = "/provider-keys";
const SEALING: (&str, &str) = (
    "422",
    "Provider key sealing is unavailable on this instance.",
);
const VERIFY: (&str, &str) = ("503", "The provider is unavailable for verification.");
const NOT_FOUND: (&str, &str) = ("404", "The provider key was not found.");

schema_roots!(
    ListProviderKeysResponse,
    CreateProviderKeyRequest,
    ReplaceProviderKeySecretRequest,
    SetProviderKeyContextWindowsRequest,
    ProviderKey
);

pub(super) fn operations() -> Vec<Route> {
    vec![
        route(
            ROOT,
            HttpMethod::Get,
            errors(
                operation("listProviderKeys", TAG).response(
                    "200",
                    no_store(json::<ListProviderKeysResponse>("Provider key metadata.")),
                ),
                &[SEALING],
            ),
        ),
        route(
            ROOT,
            HttpMethod::Post,
            errors(
                write::<CreateProviderKeyRequest>("createProviderKey", TAG).response(
                    "201",
                    no_store(json::<ProviderKey>("Provider key verified and created.")),
                ),
                &[("409", "The provider key name is taken."), SEALING, VERIFY],
            ),
        ),
        route(
            "/provider-keys/{name}/secret",
            HttpMethod::Put,
            errors(
                write::<ReplaceProviderKeySecretRequest>("replaceProviderKeySecret", TAG)
                    .parameter(name())
                    .response(
                        "200",
                        no_store(json::<ProviderKey>("Metadata for the newly verified key.")),
                    ),
                &[NOT_FOUND, SEALING, VERIFY],
            ),
        ),
        route(
            "/provider-keys/{name}/context-windows",
            HttpMethod::Put,
            errors(
                write::<SetProviderKeyContextWindowsRequest>("setProviderKeyContextWindows", TAG)
                    .parameter(name())
                    .response(
                        "200",
                        no_store(json::<ProviderKey>(
                            "Metadata for the key with updated context windows.",
                        )),
                    ),
                &[NOT_FOUND, SEALING],
            ),
        ),
        route(
            "/provider-keys/{name}/check",
            HttpMethod::Post,
            errors(
                validate(operation("checkProviderKey", TAG))
                    .parameter(name())
                    .response(
                        "204",
                        no_store(response("A check of the key was queued for a worker.")),
                    ),
                &[NOT_FOUND, SEALING],
            ),
        ),
        route(
            "/provider-keys/{name}",
            HttpMethod::Delete,
            errors(
                validate(operation("revokeProviderKey", TAG))
                    .parameter(name())
                    .response("204", response("Provider key revoked or already absent.")),
                &[SEALING],
            ),
        ),
    ]
}
