use patina_contracts::v1::{SettlementPage, SettlementSnapshotPage};
use utoipa::{
    ToSchema,
    openapi::path::{HttpMethod, OperationBuilder, ParameterIn, PathItem},
};

use crate::openapi::operations::{
    APPLICATION_KEY, Route, base, errors, integer, json, parameter, string,
};

pub(crate) fn operations() -> Vec<Route> {
    vec![
        (
            "/v1/settlements",
            PathItem::new(
                HttpMethod::Get,
                settlement::<SettlementPage>("listSettlements"),
            ),
        ),
        (
            "/v1/settlements/snapshot",
            PathItem::new(
                HttpMethod::Get,
                settlement::<SettlementSnapshotPage>("getSettlementSnapshot"),
            ),
        ),
    ]
}

fn settlement<T: ToSchema>(id: &str) -> OperationBuilder {
    errors(
        base(id, APPLICATION_KEY)
            .parameter(parameter(
                "cursor",
                ParameterIn::Query,
                false,
                string().pattern(Some("^[A-Za-z0-9_-]{24,512}$")),
            ))
            .parameter(parameter(
                "limit",
                ParameterIn::Query,
                false,
                integer()
                    .minimum(Some(1))
                    .maximum(Some(100))
                    .default(Some(50.into())),
            ))
            .response("200", json::<T>("Settlement page.")),
        &[
            ("400", "Invalid query."),
            ("410", "The cursor has expired or is unavailable."),
        ],
    )
}
