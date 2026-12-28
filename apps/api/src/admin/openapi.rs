mod applications;
mod costs;
mod live;
mod models;
mod plugins;
mod profiles;
mod provider_capacity;
mod provider_keys;
mod runs;
mod skills;
mod subscriptions;

use patina_contracts::{ApplicationId, ProfileId, v1::ErrorResponse};
use utoipa::{
    ToSchema,
    openapi::{
        ComponentsBuilder, Header, HeaderBuilder, InfoBuilder, OpenApi, OpenApiBuilder, RefOr,
        ResponseBuilder,
        path::{
            HttpMethod, OperationBuilder, ParameterBuilder, ParameterIn, PathItem, PathsBuilder,
        },
        schema::{KnownFormat, ObjectBuilder, SchemaFormat},
        security::{Http, HttpAuthScheme, SecurityScheme},
    },
};

use crate::openapi::{
    operations::{Route, base, errors, json_body, parameter, reference, string},
    schemas::collect,
};

pub(crate) const ADMIN_KEY: &str = "adminKey";

/// Exports the operator API, including the shared catalog definitions.
///
/// # Errors
/// Returns an error if a derived workflow union has an unexpected shape.
pub fn document() -> Result<OpenApi, crate::openapi::ExportError> {
    let mut schemas = Vec::new();
    collect::<ErrorResponse>(&mut schemas);
    applications::schemas(&mut schemas);
    crate::catalog::schemas(&mut schemas);
    costs::schemas(&mut schemas);
    live::schemas(&mut schemas);
    models::schemas(&mut schemas);
    plugins::schemas(&mut schemas);
    profiles::schemas(&mut schemas);
    provider_capacity::schemas(&mut schemas);
    provider_keys::schemas(&mut schemas);
    runs::schemas(&mut schemas);
    skills::schemas(&mut schemas);
    subscriptions::schemas(&mut schemas);
    let mut bearer = Http::new(HttpAuthScheme::Bearer);
    bearer.description =
        Some("Panel key or restricted operator MCP key. Both span applications. Panel-only operations return 403 for the MCP key.".into());
    let mut components = ComponentsBuilder::new()
        .schemas_from_iter(schemas)
        .security_scheme(ADMIN_KEY, SecurityScheme::Http(bearer))
        .build();
    crate::openapi::schemas::flatten_workflow_nodes(&mut components)?;
    let paths = applications::operations()
        .into_iter()
        .chain(crate::catalog::operations(true))
        .chain(costs::operations())
        .chain(live::operations())
        .chain(models::operations())
        .chain(plugins::operations())
        .chain(profiles::operations())
        .chain(provider_capacity::operations())
        .chain(provider_keys::operations())
        .chain(runs::operations())
        .chain(skills::operations())
        .chain(subscriptions::operations())
        .fold(PathsBuilder::new(), |paths, (path, item)| {
            paths.path(format!("{}{path}", super::PREFIX), item)
        });
    Ok(OpenApiBuilder::new()
        .info(
            InfoBuilder::new()
                .title("Patina Admin API")
                .version("1.0.0")
                .description(Some(
                    "Operator endpoints for the admin panel and local MCP clients.",
                )),
        )
        .paths(paths)
        .components(Some(components))
        .build())
}

type Schemas = Vec<(String, utoipa::openapi::RefOr<utoipa::openapi::Schema>)>;

macro_rules! schema_roots {
    ($($wire:ty),+ $(,)?) => {
        pub(super) fn schemas(schemas: &mut super::Schemas) {
            $(crate::openapi::schemas::collect::<$wire>(schemas);)+
        }
    };
}

use schema_roots;

pub(crate) fn operator_operation(id: &str) -> OperationBuilder {
    let operation = errors(
        base(id, ADMIN_KEY),
        &[(
            "403",
            "The operator credential does not permit this action.",
        )],
    );
    let summary = match id {
        "getLiveBoard" => {
            "Snapshot queued, running and recently finished runs with worker and provider capacity. Check truncated for omitted runs."
        }
        "getAdminLive" => {
            "Inspect global capacity and queue delays. Filters narrow the sampled run tables only."
        }
        "listAdminProblems" => "List merged problem reports with sample messages. Panel only.",
        "listAdminRuns" => {
            "Filter runs by status, application, profile or time. MCP includes failure codes without free-text errors."
        }
        "getAdminRun" => "Inspect a run including its input, instructions and result. Panel only.",
        "resumeAdminRun" => {
            "Raise a USD ceiling, add model calls or retry a provider wait. Patina rechecks application budgets and pending usage automatically."
        }
        "cancelAdminRun" => "Request cancellation and return the current run status.",
        "listAdminExecutionPlans" => "List execution plans without task text.",
        "previewAdminPlanPublication" => {
            "Review a mapped workflow without approval or publication."
        }
        "getAdminPlanPublication" => "Read a workflow publication receipt.",
        "getAdminExecutionPlan" => "Inspect plan history, attempts and capacity without task text.",
        "getAdminExecutionTree" => "Trace an application's execution spans without payloads.",
        "getCostReport" => {
            "Group costs and usage by UTC day or month. Subscription estimates are separate from metered spend."
        }
        "getRunCostReport" => "Inspect model calls and reported costs for one run.",
        "getTopCostRuns" => "Rank runs by cost in the selected UTC date range.",
        "getCostBudgets" => {
            "Compare this UTC month's spend with application budgets. Budgets do not stop runs."
        }
        "listSubscriptionFees" => "List monthly subscription fee revisions.",
        "listModelPrices" => "List operator model price revisions.",
        "getExecutionReadiness" => "Check fleet, limits and call permissions for root-ledger-v2.",
        "listApplications" => "List applications with limits, retention and monthly budgets.",
        "getApplication" => {
            "Read application settings, settingsVersion and profile access. MCP hides the gateway URL."
        }
        "createApplication" => "Create an application and issue its first API key. Panel only.",
        "updateApplication" => {
            "Update settings or limits with expectedSettingsVersion. Omit monthlyBudgetUsd to keep it or send null to clear it. MCP cannot change toolGateway."
        }
        "allowApplicationProfile" => "Grant an application access to a profile.",
        "disallowApplicationProfile" | "revokeApplicationProfileAccess" => {
            "Revoke an application's access to a profile."
        }
        "listCatalogEntries" => "List an application's catalog entries without definitions.",
        "getCatalogEntry" => "Inspect catalog entry metadata and latest version number.",
        "getApplicationGateway" => "Read gateway discovery state and tool policy.",
        "listApplicationMcpServers" => "List MCP servers registered for an application.",
        "getApplicationMcpServer" => {
            "Read an MCP server's authentication modes, tool limits and write policy."
        }
        "listAdminProfiles" => {
            "List latest profile revisions and application grants. MCP omits identity and custom adapter settings."
        }
        "listProfileRevisions" => "List up to 100 revision summaries, newest first.",
        "publishProfileRevision" => {
            "Publish a complete revision. Use expectedRevision to check the current revision or zero for a new profile. Identity and custom settings require the panel."
        }
        "listAdminModels" => {
            "List discovered models and reasoning options for a credential reference."
        }
        "listProviderCapacity" => {
            "Inspect credential concurrency, shared scopes, credit exhaustion and cooldowns."
        }
        "setProviderCredentialCapacity" => {
            "Update capacity or set clearCreditExhaustion to true with unchanged settings after restoring provider credit. This releases queued work without resuming parked runs."
        }
        "checkProviderKey" => "Queue a worker check of a stored provider key by name.",
        "listSubscriptionAccounts" => {
            "List accounts including active sign-in instructions. Panel only."
        }
        "listSubscriptionStatuses" => {
            "Read subscription status, quotas, models and refresh times without login details."
        }
        "refreshSubscriptionAccount" => "Queue a worker refresh of an active subscription.",
        "listAdminSharedSkills" => "List shared skills and their default versions.",
        "listAdminApplicationSkills" => "List skills owned by an application.",
        "listAdminEnabledSharedSkills" => "List shared skills enabled for an application.",
        "enableAdminSharedSkill" => "Enable a shared skill for an application.",
        "setAdminApplicationSkillDefault" | "setAdminSharedSkillDefault" => {
            "Select an existing skill version as the default."
        }
        "getAdminApplicationSkillUsage" | "getAdminSharedSkillUsage" => {
            "Count skill pins and loads over the last 30 days."
        }
        "listAdminApplicationSkillVersions" | "listAdminSharedSkillVersions" => {
            "List skill version metadata without file contents."
        }
        _ => return operation,
    };
    operation.summary(Some(summary))
}

fn operation(id: &str, tag: &str) -> OperationBuilder {
    operator_operation(id).tag(tag)
}

fn route(path: &'static str, method: HttpMethod, operation: OperationBuilder) -> Route {
    (path, PathItem::new(method, operation))
}

fn uncached_route(path: &'static str, method: HttpMethod, operation: OperationBuilder) -> Route {
    let mut operation = operation.build();
    for response in operation.responses.responses.values_mut() {
        if let RefOr::T(response) = response {
            response
                .headers
                .insert("Cache-Control".into(), no_store_header().into());
        }
    }
    (path, PathItem::new(method, operation))
}

fn validate(operation: OperationBuilder) -> OperationBuilder {
    errors(operation, &[("400", "Invalid parameters or request.")])
}

fn write<B: ToSchema>(id: &str, tag: &str) -> OperationBuilder {
    errors(
        validate(operation(id, tag)).request_body(Some(json_body::<B>())),
        &[("413", "Request body too large.")],
    )
}

fn json_extractor<B: ToSchema>(id: &str, tag: &str) -> OperationBuilder {
    errors(
        write::<B>(id, tag),
        &[("415", "Content type must be application/json.")],
    )
}

fn application_id() -> ParameterBuilder {
    parameter(
        "application_id",
        ParameterIn::Path,
        true,
        reference::<ApplicationId>(),
    )
}

fn profile_id() -> ParameterBuilder {
    parameter(
        "profile_id",
        ParameterIn::Path,
        true,
        reference::<ProfileId>(),
    )
}

fn name() -> ParameterBuilder {
    parameter(
        "name",
        ParameterIn::Path,
        true,
        string().pattern(Some("^[a-z0-9][a-z0-9-]{0,62}$")),
    )
}

fn formatted_string(format: KnownFormat) -> ObjectBuilder {
    string().format(Some(SchemaFormat::KnownFormat(format)))
}

fn no_store(response: ResponseBuilder) -> ResponseBuilder {
    response.header("Cache-Control", no_store_header())
}

fn no_store_header() -> Header {
    HeaderBuilder::new()
        .schema(Some(string().enum_values(Some(["no-store"]))))
        .build()
}

#[cfg(test)]
mod tests;
