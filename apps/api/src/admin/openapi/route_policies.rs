use patina_contracts::admin::{
    ConfigureDeploymentRequest, PublishRoutePolicyRequest, RoutePolicyRevision,
};
use utoipa::openapi::path::HttpMethod;

use crate::openapi::operations::{Route, json, response};

use super::{application_id, json_extractor, no_store, route, schema_roots};

const TAG: &str = "Route policies";

schema_roots!(
    PublishRoutePolicyRequest,
    RoutePolicyRevision,
    ConfigureDeploymentRequest
);

pub(super) fn operations() -> Vec<Route> {
    vec![
        route("/profiles/route-policies/{application_id}", HttpMethod::Post,
            json_extractor::<PublishRoutePolicyRequest>("publishRoutePolicy", TAG)
                .parameter(application_id())
                .description(Some("Publishes a policy for the selected application and tenant. All deployments must already be approved."))
                .response("201", no_store(json::<RoutePolicyRevision>("Route policy revision published.")))),
        route("/profiles/deployment", HttpMethod::Put,
            json_extractor::<ConfigureDeploymentRequest>("configureRouteDeployment", TAG)
                .response("204", response("Route deployment configured."))),
    ]
}
