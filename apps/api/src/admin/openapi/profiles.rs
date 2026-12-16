use patina_contracts::admin::{
    AdminProfile, ListAdminProfilesResponse, ListProfileRevisionsResponse,
    PublishProfileRevisionRequest,
};
use utoipa::openapi::path::HttpMethod;

use crate::openapi::operations::{Route, json};

use crate::openapi::operations::errors;

use super::{json_extractor, operation, profile_id, route, schema_roots, validate};

const TAG: &str = "Profiles";
const NOT_FOUND: (&str, &str) = ("404", "The profile was not found.");

schema_roots!(
    ListAdminProfilesResponse,
    ListProfileRevisionsResponse,
    AdminProfile,
    PublishProfileRevisionRequest
);

pub(super) fn operations() -> Vec<Route> {
    vec![
        route(
            "/profiles",
            HttpMethod::Get,
            operation("listAdminProfiles", TAG)
                .response("200", json::<ListAdminProfilesResponse>("Admin profiles.")),
        ),
        route(
            "/profiles/{profile_id}/revisions",
            HttpMethod::Get,
            errors(
                validate(operation("listProfileRevisions", TAG))
                    .parameter(profile_id())
                    .response(
                        "200",
                        json::<ListProfileRevisionsResponse>("Profile revisions, newest first."),
                    ),
                &[NOT_FOUND],
            ),
        ),
        route(
            "/profiles/{profile_id}/revisions",
            HttpMethod::Post,
            errors(
                json_extractor::<PublishProfileRevisionRequest>("publishProfileRevision", TAG)
                    .parameter(profile_id())
                    .response("201", json::<AdminProfile>("Published profile revision.")),
                &[(
                    "409",
                    "The latest revision is not the expected revision. Nothing was written.",
                )],
            ),
        ),
    ]
}
