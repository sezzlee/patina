use patina_contracts::admin::{
    CreateSubscriptionAccountRequest, ListSubscriptionAccountsResponse,
    ListSubscriptionStatusesResponse, SubmitSubscriptionLoginCallbackRequest, SubscriptionAccount,
};
use utoipa::openapi::path::HttpMethod;

use crate::openapi::operations::{Route, errors, json, response};

use super::{name, no_store, operation, route, schema_roots, validate, write};

const TAG: &str = "Subscriptions";
const ROOT: &str = "/subscriptions";

schema_roots!(
    ListSubscriptionAccountsResponse,
    ListSubscriptionStatusesResponse,
    CreateSubscriptionAccountRequest,
    SubmitSubscriptionLoginCallbackRequest,
    SubscriptionAccount
);

pub(super) fn operations() -> Vec<Route> {
    vec![
        route(
            "/subscription-statuses",
            HttpMethod::Get,
            operation("listSubscriptionStatuses", TAG).response(
                "200",
                no_store(json::<ListSubscriptionStatusesResponse>(
                    "Subscription status without sign-in details.",
                )),
            ),
        ),
        route(
            ROOT,
            HttpMethod::Get,
            operation("listSubscriptionAccounts", TAG).response(
                "200",
                no_store(json::<ListSubscriptionAccountsResponse>(
                    "Subscription accounts.",
                )),
            ),
        ),
        route(
            ROOT,
            HttpMethod::Post,
            errors(
                write::<CreateSubscriptionAccountRequest>("createSubscriptionAccount", TAG)
                    .response(
                        "201",
                        no_store(json::<SubscriptionAccount>("Subscription account created.")),
                    ),
                &[
                    ("409", "The subscription account name is taken."),
                    ("422", "The subscription provider is not available."),
                ],
            ),
        ),
        route(
            "/subscriptions/{name}/login",
            HttpMethod::Post,
            errors(
                validate(operation("requestSubscriptionLogin", TAG))
                    .parameter(name())
                    .response(
                        "201",
                        no_store(json::<SubscriptionAccount>("Subscription login requested.")),
                    ),
                &[("404", "The subscription account was not found.")],
            ),
        ),
        route(
            "/subscriptions/{name}/login/callback",
            HttpMethod::Post,
            errors(
                write::<SubmitSubscriptionLoginCallbackRequest>(
                    "submitSubscriptionLoginCallback",
                    TAG,
                )
                .parameter(name())
                .response("204", no_store(response("Login callback accepted."))),
                &[
                    ("404", "Subscription account was not found."),
                    ("409", "The login is expired or cannot accept a callback."),
                ],
            ),
        ),
        route(
            "/subscriptions/{name}/refresh",
            HttpMethod::Post,
            errors(
                validate(operation("refreshSubscriptionAccount", TAG))
                    .parameter(name())
                    .response(
                        "204",
                        no_store(response(
                            "A refresh of the account was queued for a worker.",
                        )),
                    ),
                &[
                    ("404", "The subscription account was not found."),
                    ("409", "The subscription account is not active."),
                ],
            ),
        ),
        route(
            "/subscriptions/{name}",
            HttpMethod::Delete,
            validate(operation("revokeSubscriptionAccount", TAG))
                .parameter(name())
                .response(
                    "204",
                    response("Subscription account revoked or already absent."),
                ),
        ),
    ]
}
