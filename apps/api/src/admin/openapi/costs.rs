use patina_contracts::{
    ApplicationId, ProfileId,
    admin::{
        CostBudgets, CostPeriod, CostProvider, CostReport, CostReportQuery,
        CreateModelPriceRevision, CreateSubscriptionFeeRevision, ModelPriceList,
        ModelPriceRevision, RunCostReport, SubscriptionFeeList, SubscriptionFeeRevision,
        TopCostRuns,
    },
    v1::UsageSlug,
};
use utoipa::openapi::{
    path::{HttpMethod, OperationBuilder, ParameterBuilder, ParameterIn},
    schema::KnownFormat,
};

use crate::openapi::operations::{Route, errors, json, parameter, reference, run_id, string};

use super::{formatted_string, operation, schema_roots, uncached_route, validate, write};

const TAG: &str = "Operator costs";
const PRICES: &str = "/costs/prices";
const FEES: &str = "/costs/subscription-fees";

schema_roots!(
    ModelPriceList,
    CreateModelPriceRevision,
    ModelPriceRevision,
    SubscriptionFeeList,
    CreateSubscriptionFeeRevision,
    SubscriptionFeeRevision,
    CostBudgets,
    CostReportQuery,
    CostReport,
    TopCostRuns,
    RunCostReport,
);

pub(super) fn operations() -> Vec<Route> {
    vec![
        prices(),
        create_price(),
        fees(),
        create_fee(),
        uncached_route(
            "/costs/budgets",
            HttpMethod::Get,
            operation("getCostBudgets", TAG).response(
                "200",
                json::<CostBudgets>("Application budgets and spend this UTC month."),
            ),
        ),
        report(),
        top_runs(),
        run_report(),
    ]
}

fn prices() -> Route {
    uncached_route(
        PRICES,
        HttpMethod::Get,
        validate(operation("listModelPrices", TAG))
            .parameter(provider())
            .parameter(model())
            .response(
                "200",
                json::<ModelPriceList>("Operator-entered model price revisions."),
            ),
    )
}

fn create_price() -> Route {
    uncached_route(
        PRICES,
        HttpMethod::Post,
        errors(
            write::<CreateModelPriceRevision>("createModelPriceRevision", TAG).response(
                "201",
                json::<ModelPriceRevision>("Model price revision appended."),
            ),
            &[("409", "A price revision already starts at that time.")],
        ),
    )
}

fn fees() -> Route {
    uncached_route(
        FEES,
        HttpMethod::Get,
        validate(operation("listSubscriptionFees", TAG))
            .parameter(parameter(
                "accountId",
                ParameterIn::Query,
                false,
                formatted_string(KnownFormat::Uuid),
            ))
            .response(
                "200",
                json::<SubscriptionFeeList>("Subscription fee revisions."),
            ),
    )
}

fn create_fee() -> Route {
    uncached_route(
        FEES,
        HttpMethod::Post,
        errors(
            write::<CreateSubscriptionFeeRevision>("createSubscriptionFeeRevision", TAG).response(
                "201",
                json::<SubscriptionFeeRevision>("Subscription fee revision appended."),
            ),
            &[
                ("404", "The subscription account was not found."),
                (
                    "409",
                    "A subscription fee revision already starts that month.",
                ),
            ],
        ),
    )
}

fn report() -> Route {
    uncached_route(
        "/costs/report",
        HttpMethod::Get,
        report_operation("getCostReport").response(
            "200",
            json::<CostReport>(
                "Grouped model-call costs, subscription fees, application-reported usage and full-run cache warnings for matching runs.",
            ),
        ),
    )
}

fn top_runs() -> Route {
    uncached_route(
        "/costs/top-runs",
        HttpMethod::Get,
        report_operation("getTopCostRuns").response(
            "200",
            json::<TopCostRuns>(
                "Up to 10 retained runs ranked by positive known model-call cost in the filtered period. Model and provider are from the most expensive matching call. A service filter returns an empty list.",
            ),
        ),
    )
}

fn report_operation(id: &str) -> OperationBuilder {
    validate(operation(id, TAG))
        .parameter(date("from", "First UTC date to include."))
        .parameter(date("to", "Exclusive end date, after from."))
        .parameter(parameter(
            "period",
            ParameterIn::Query,
            true,
            reference::<CostPeriod>(),
        ))
        .parameter(parameter(
            "applicationId",
            ParameterIn::Query,
            false,
            reference::<ApplicationId>(),
        ))
        .parameter(parameter(
            "profileId",
            ParameterIn::Query,
            false,
            reference::<ProfileId>(),
        ))
        .parameter(parameter("tenantId", ParameterIn::Query, false, string()))
        .parameter(parameter("feature", ParameterIn::Query, false, string()))
        .parameter(
            parameter(
                "service",
                ParameterIn::Query,
                false,
                reference::<UsageSlug>(),
            )
            .description(Some(
                "Limit the report to application-reported usage for this service.",
            )),
        )
        .parameter(provider())
        .parameter(model())
        .parameter(parameter(
            "credentialId",
            ParameterIn::Query,
            false,
            formatted_string(KnownFormat::Uuid),
        ))
}

fn run_report() -> Route {
    uncached_route(
        "/costs/runs/{run_id}",
        HttpMethod::Get,
        errors(
            validate(operation("getRunCostReport", TAG))
                .parameter(run_id())
                .response(
                    "200",
                    json::<RunCostReport>("Model-call costs, cache shares, warning status and reported usage for the run."),
                ),
            &[("404", "The run was not found.")],
        ),
    )
}

fn date(name: &str, description: &str) -> ParameterBuilder {
    parameter(
        name,
        ParameterIn::Query,
        true,
        formatted_string(KnownFormat::Date),
    )
    .description(Some(description))
}

fn provider() -> ParameterBuilder {
    parameter(
        "provider",
        ParameterIn::Query,
        false,
        reference::<CostProvider>(),
    )
}

fn model() -> ParameterBuilder {
    parameter(
        "model",
        ParameterIn::Query,
        false,
        string().pattern(Some("^[!-~]{1,200}$")),
    )
}
