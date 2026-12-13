use patina_contracts::admin::{
    AdminProfile, ListAdminProfilesResponse, PublishProfileRevisionRequest,
};
use utoipa::openapi::path::HttpMethod;

use crate::openapi::operations::{Route, json};

use super::{json_extractor, operation, profile_id, route, schema_roots};

const TAG: &str = "Profiles";

schema_roots!(
    ListAdminProfilesResponse,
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
            HttpMethod::Post,
            json_extractor::<PublishProfileRevisionRequest>("publishProfileRevision", TAG)
                .parameter(profile_id())
                .response("201", json::<AdminProfile>("Published profile revision.")),
        ),
    ]
}
