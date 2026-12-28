use patina_contracts::v1::ProfileList;
use utoipa::openapi::path::{HttpMethod, PathItem};

use crate::openapi::operations::{APPLICATION_KEY, Route, base, json};

pub(crate) fn operations() -> Vec<Route> {
    vec![(
        "/v1/profiles",
        PathItem::new(
            HttpMethod::Get,
            base("listProfiles", APPLICATION_KEY).response(
                "200",
                json::<ProfileList>("Profiles available to the application."),
            ),
        ),
    )]
}
