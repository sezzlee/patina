use patina_contracts::v1::{
    AllocationPolicy, ReconcileAttemptUsage, SettlementPage, SettlementSnapshotPage,
    WorkspaceAllocation,
};
use utoipa::{
    ToSchema,
    openapi::path::{HttpMethod, OperationBuilder, ParameterBuilder, ParameterIn, PathItem},
};

use crate::openapi::operations::{
    ACCOUNTING_KEY, ALLOCATION_KEY, APPLICATION_KEY, Route, base, bearer, errors, integer, json,
    json_body, parameter, response, run_id, scope_name, string,
};

pub(crate) fn operations() -> Vec<Route> {
    vec![
        allocation(),
        reconciliation(),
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

fn allocation() -> Route {
    (
        "/v1/workspaces/{tenant_id}/allocation",
        PathItem::new(
            HttpMethod::Put,
            errors(
                base("publishAllocation", ACCOUNTING_KEY)
                    .security(bearer(ALLOCATION_KEY))
                    .parameter(tenant_id())
                    .request_body(Some(json_body::<AllocationPolicy>()))
                    .response("200", json::<WorkspaceAllocation>("Allocation published.")),
                &[
                    ("400", "Invalid allocation policy."),
                    (
                        "409",
                        "The allocation revision conflicts or is below existing liability.",
                    ),
                    ("413", "Request body too large."),
                ],
            ),
        ),
    )
}

fn reconciliation() -> Route {
    (
        "/v1/workspaces/{tenant_id}/runs/{run_id}/accounting",
        PathItem::new(
            HttpMethod::Put,
            errors(
                base("reconcileAttemptUsage", ACCOUNTING_KEY)
                    .parameter(tenant_id())
                    .parameter(run_id())
                    .request_body(Some(json_body::<ReconcileAttemptUsage>()))
                    .response("204", response("Attempt usage evidence accepted.")),
                &[
                    ("400", "Invalid run ID or attempt usage evidence."),
                    ("404", "Attempt accounting was not found."),
                    ("409", "The evidence conflicts with attempt accounting."),
                    ("413", "Request body too large."),
                ],
            ),
        ),
    )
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

fn tenant_id() -> ParameterBuilder {
    parameter("tenant_id", ParameterIn::Path, true, scope_name())
}
