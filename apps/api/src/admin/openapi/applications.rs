use patina_contracts::admin::{
    ApiKey, Application, ApplicationDetail, CreateApiKeyRequest, CreateApplicationRequest,
    CreateApplicationResponse, ExecutionReadiness, IssuedApiKey, ListApplicationsResponse,
    UpdateApplicationRequest,
};
use utoipa::openapi::{
    path::{HttpMethod, ParameterIn},
    schema::KnownFormat,
};

use crate::openapi::operations::{Route, errors, json, parameter, response};
use patina_store::gateway::{
    catalog::{PatchServer, PatchTool, ServerPolicy, ToolPolicies, ToolPolicy},
    external::{
        ExternalServer, ExternalServers, NewExternalServer, PatchExternalServer,
        SecretHeadersStatus,
    },
    oauth::{ReturnUri, ServerOAuth},
    user_catalog::{GatewayCatalogSettings, UpdateCatalogPolicy},
};

use crate::admin::applications::{
    mcp_oauth::{ConfigureServerOAuth, NewReturnUri, ReturnUris},
    mcp_servers::{
        ProbeMcpServerAuth, ProbeMcpServerOAuth, ProbeMcpServerRequest, ProbeMcpServerResponse,
        ProbeMcpServerTool, PutSecretHeadersRequest, SecretHeaderInput,
    },
};

use super::{
    application_id, formatted_string, json_extractor, no_store, operation, profile_id, route,
    schema_roots, validate,
};

const TAG: &str = "Applications";
const ROOT: &str = "/applications";
const BY_ID: &str = "/applications/{application_id}";
const ACCESS: &str = "/applications/{application_id}/profiles/{profile_id}";
const NOT_FOUND: (&str, &str) = ("404", "The application was not found.");
const MCP_SERVERS: &str = "/applications/{application_id}/mcp-servers";
const MCP_PROBE: &str = "/applications/{application_id}/mcp-servers/probe";
const MCP_SERVER: &str = "/applications/{application_id}/mcp-servers/{server_id}";
const MCP_SECRET_HEADERS: &str =
    "/applications/{application_id}/mcp-servers/{server_id}/secret-headers";
const MCP_OAUTH: &str = "/applications/{application_id}/mcp-servers/{server_id}/oauth";
const RETURN_URIS: &str = "/applications/{application_id}/mcp-oauth/return-uris";
const RETURN_URI: &str = "/applications/{application_id}/mcp-oauth/return-uris/{return_uri_id}";
const OAUTH_NOT_FOUND: (&str, &str) = ("404", "The MCP server has no OAuth configuration.");
const MCP_NOT_FOUND: (&str, &str) = ("404", "The application or MCP server was not found.");
const MCP_CONFLICT: (&str, &str) = (
    "409",
    "The name is taken, a plugin owns the name and URL, or an auth mode lacks its OAuth configuration or secret headers.",
);

schema_roots!(
    ExecutionReadiness,
    ListApplicationsResponse,
    CreateApplicationRequest,
    CreateApplicationResponse,
    ApplicationDetail,
    UpdateApplicationRequest,
    Application,
    CreateApiKeyRequest,
    IssuedApiKey,
    ApiKey,
    GatewayCatalogSettings,
    UpdateCatalogPolicy,
    PatchServer,
    PatchTool,
    ServerPolicy,
    ToolPolicies,
    ToolPolicy,
    ExternalServer,
    ExternalServers,
    NewExternalServer,
    PatchExternalServer,
    SecretHeaderInput,
    PutSecretHeadersRequest,
    SecretHeadersStatus,
    ProbeMcpServerRequest,
    ProbeMcpServerAuth,
    ProbeMcpServerOAuth,
    ProbeMcpServerTool,
    ProbeMcpServerResponse,
    ServerOAuth,
    ConfigureServerOAuth,
    ReturnUri,
    ReturnUris,
    NewReturnUri,
);

#[expect(
    clippy::too_many_lines,
    reason = "Keep application routes and their response schemas together"
)]
pub(super) fn operations() -> Vec<Route> {
    vec![
        route(
            "/applications/{application_id}/gateway/catalog",
            HttpMethod::Get,
            errors(
                validate(operation("getGatewayCatalogSettings", TAG))
                    .parameter(application_id())
                    .response(
                        "200",
                        json::<GatewayCatalogSettings>(
                            "Catalog policy, fleet readiness and recent run counts.",
                        ),
                    ),
                &[NOT_FOUND],
            ),
        ),
        route(
            "/applications/{application_id}/gateway/catalog",
            HttpMethod::Put,
            errors(
                json_extractor::<UpdateCatalogPolicy>("updateGatewayCatalogSettings", TAG)
                    .parameter(application_id())
                    .response(
                        "200",
                        json::<GatewayCatalogSettings>("Updated catalog policy."),
                    ),
                &[NOT_FOUND, ("409", "The gateway configuration changed.")],
            ),
        ),
        route(
            "/execution-readiness",
            HttpMethod::Get,
            operation("getExecutionReadiness", TAG).response(
                "200",
                no_store(json::<ExecutionReadiness>(
                    "Fleet and application blockers for root-ledger-v2.",
                )),
            ),
        ),
        route(
            "/applications/{application_id}/gateway",
            HttpMethod::Get,
            errors(
                validate(operation("getApplicationGateway", TAG))
                    .parameter(application_id())
                    .response(
                        "200",
                        json::<ServerPolicy>("Gateway policy and discovery state."),
                    ),
                &[NOT_FOUND],
            ),
        ),
        route(
            "/applications/{application_id}/gateway",
            HttpMethod::Patch,
            errors(
                json_extractor::<PatchServer>("updateApplicationGateway", TAG)
                    .parameter(application_id())
                    .response("200", json::<ServerPolicy>("Updated gateway policy.")),
                &[NOT_FOUND],
            ),
        ),
        route(
            "/applications/{application_id}/gateway/discover",
            HttpMethod::Post,
            errors(
                validate(operation("discoverApplicationGateway", TAG))
                    .parameter(application_id())
                    .response("202", json::<ServerPolicy>("Gateway discovery scheduled.")),
                &[NOT_FOUND],
            ),
        ),
        route(
            "/applications/{application_id}/gateway/tools",
            HttpMethod::Get,
            errors(
                validate(operation("listApplicationGatewayTools", TAG))
                    .parameter(application_id())
                    .response("200", json::<ToolPolicies>("Discovered tools.")),
                &[NOT_FOUND],
            ),
        ),
        route(
            "/applications/{application_id}/gateway/tools/{tool_id}",
            HttpMethod::Patch,
            errors(
                json_extractor::<PatchTool>("updateApplicationGatewayTool", TAG)
                    .parameter(application_id())
                    .parameter(parameter(
                        "tool_id",
                        ParameterIn::Path,
                        true,
                        formatted_string(KnownFormat::Uuid),
                    ))
                    .response("200", json::<ToolPolicy>("Updated tool policy.")),
                &[NOT_FOUND],
            ),
        ),
        route(
            MCP_SERVERS,
            HttpMethod::Get,
            errors(
                validate(operation("listApplicationMcpServers", TAG))
                    .parameter(application_id())
                    .response("200", json::<ExternalServers>("Registered MCP servers.")),
                &[NOT_FOUND],
            ),
        ),
        route(
            MCP_SERVERS,
            HttpMethod::Post,
            errors(
                json_extractor::<NewExternalServer>("createApplicationMcpServer", TAG)
                    .parameter(application_id())
                    .response("201", json::<ExternalServer>("Registered MCP server.")),
                &[NOT_FOUND, MCP_CONFLICT],
            ),
        ),
        route(
            MCP_PROBE,
            HttpMethod::Post,
            errors(
                json_extractor::<ProbeMcpServerRequest>("probeApplicationMcpServer", TAG)
                    .parameter(application_id())
                    .response(
                        "200",
                        json::<ProbeMcpServerResponse>(
                            "Probe result with auth classification, OAuth metadata and tools.",
                        ),
                    ),
                &[NOT_FOUND],
            ),
        ),
        route(
            MCP_SERVER,
            HttpMethod::Get,
            errors(
                validate(operation("getApplicationMcpServer", TAG))
                    .parameter(application_id())
                    .parameter(server_id())
                    .response("200", json::<ExternalServer>("MCP server.")),
                &[MCP_NOT_FOUND],
            ),
        ),
        route(
            MCP_SERVER,
            HttpMethod::Patch,
            errors(
                json_extractor::<PatchExternalServer>("updateApplicationMcpServer", TAG)
                    .parameter(application_id())
                    .parameter(server_id())
                    .response("200", json::<ExternalServer>("Updated MCP server.")),
                &[MCP_NOT_FOUND, MCP_CONFLICT],
            ),
        ),
        route(
            MCP_SERVER,
            HttpMethod::Delete,
            errors(
                validate(operation("deleteApplicationMcpServer", TAG))
                    .parameter(application_id())
                    .parameter(server_id())
                    .response("204", response("MCP server removed.")),
                &[
                    MCP_NOT_FOUND,
                    ("409", "This MCP server belongs to a plugin."),
                ],
            ),
        ),
        route(
            MCP_SECRET_HEADERS,
            HttpMethod::Put,
            errors(
                json_extractor::<PutSecretHeadersRequest>(
                    "putApplicationMcpServerSecretHeaders",
                    TAG,
                )
                .parameter(application_id())
                .parameter(server_id())
                .response(
                    "200",
                    json::<SecretHeadersStatus>("Stored secret header names without values."),
                ),
                &[
                    MCP_NOT_FOUND,
                    ("503", "Secret header storage is not configured."),
                ],
            ),
        ),
        route(
            MCP_SECRET_HEADERS,
            HttpMethod::Delete,
            errors(
                validate(operation("deleteApplicationMcpServerSecretHeaders", TAG))
                    .parameter(application_id())
                    .parameter(server_id())
                    .response("204", response("Secret headers removed.")),
                &[
                    MCP_NOT_FOUND,
                    ("409", "Application secret is the server's only auth mode."),
                ],
            ),
        ),
        route(
            MCP_OAUTH,
            HttpMethod::Get,
            errors(
                validate(operation("getApplicationMcpServerOAuth", TAG))
                    .parameter(application_id())
                    .parameter(server_id())
                    .response(
                        "200",
                        json::<ServerOAuth>("OAuth configuration of the MCP server."),
                    ),
                &[OAUTH_NOT_FOUND],
            ),
        ),
        route(
            MCP_OAUTH,
            HttpMethod::Put,
            errors(
                json_extractor::<ConfigureServerOAuth>("configureApplicationMcpServerOAuth", TAG)
                    .description(Some(
                        "Discover the server's authorization server and let end users connect \
                         their own accounts. A changed client or target retires existing grants.",
                    ))
                    .parameter(application_id())
                    .parameter(server_id())
                    .response("200", json::<ServerOAuth>("Saved OAuth configuration.")),
                &[
                    MCP_NOT_FOUND,
                    (
                        "409",
                        "The authorization server needs a registered client ID.",
                    ),
                    ("502", "The server's OAuth metadata could not be used."),
                    ("503", "Account connections are not configured."),
                ],
            ),
        ),
        route(
            MCP_OAUTH,
            HttpMethod::Delete,
            errors(
                validate(operation("removeApplicationMcpServerOAuth", TAG))
                    .parameter(application_id())
                    .parameter(server_id())
                    .response(
                        "204",
                        response("OAuth removed and its connections disconnected."),
                    ),
                &[
                    OAUTH_NOT_FOUND,
                    ("409", "OAuth is the server's only auth mode."),
                ],
            ),
        ),
        route(
            RETURN_URIS,
            HttpMethod::Get,
            errors(
                validate(operation("listApplicationMcpOAuthReturnUris", TAG))
                    .parameter(application_id())
                    .response("200", json::<ReturnUris>("Registered return addresses.")),
                &[],
            ),
        ),
        route(
            RETURN_URIS,
            HttpMethod::Post,
            errors(
                json_extractor::<NewReturnUri>("addApplicationMcpOAuthReturnUri", TAG)
                    .parameter(application_id())
                    .response("201", json::<ReturnUri>("Registered return address.")),
                &[NOT_FOUND],
            ),
        ),
        route(
            RETURN_URI,
            HttpMethod::Delete,
            errors(
                validate(operation("deleteApplicationMcpOAuthReturnUri", TAG))
                    .parameter(application_id())
                    .parameter(parameter(
                        "return_uri_id",
                        ParameterIn::Path,
                        true,
                        formatted_string(KnownFormat::Uuid),
                    ))
                    .response("204", response("Return address removed.")),
                &[("404", "The application or return address was not found.")],
            ),
        ),
        route(
            ROOT,
            HttpMethod::Get,
            operation("listApplications", TAG)
                .response("200", json::<ListApplicationsResponse>("Applications.")),
        ),
        route(
            ROOT,
            HttpMethod::Post,
            errors(
                json_extractor::<CreateApplicationRequest>("createApplication", TAG).response(
                    "201",
                    no_store(json::<CreateApplicationResponse>(
                        "Application and initial key.",
                    )),
                ),
                &[
                    ("409", "The application name is taken."),
                    ("503", "Invalid root defaults."),
                ],
            ),
        ),
        route(
            BY_ID,
            HttpMethod::Get,
            errors(
                validate(operation("getApplication", TAG))
                    .parameter(application_id())
                    .response("200", json::<ApplicationDetail>("Application details.")),
                &[NOT_FOUND],
            ),
        ),
        route(
            BY_ID,
            HttpMethod::Patch,
            errors(
                json_extractor::<UpdateApplicationRequest>("updateApplication", TAG)
                    .parameter(application_id())
                    .response("200", json::<Application>("Updated application.")),
                &[
                    NOT_FOUND,
                    ("409", "Application settings changed."),
                    ("503", "The worker fleet is not ready for the policy."),
                ],
            ),
        ),
        route(
            "/applications/{application_id}/keys",
            HttpMethod::Post,
            errors(
                json_extractor::<CreateApiKeyRequest>("issueApplicationKey", TAG)
                    .parameter(application_id())
                    .response(
                        "201",
                        no_store(json::<IssuedApiKey>("New key and one-time secret.")),
                    ),
                &[NOT_FOUND],
            ),
        ),
        route(
            "/applications/{application_id}/keys/{key_id}/revoke",
            HttpMethod::Post,
            errors(
                validate(operation("revokeApplicationKey", TAG))
                    .parameter(application_id())
                    .parameter(parameter(
                        "key_id",
                        ParameterIn::Path,
                        true,
                        formatted_string(KnownFormat::Uuid),
                    ))
                    .response("200", json::<ApiKey>("Revoked key metadata.")),
                &[("404", "The API key was not found in this application.")],
            ),
        ),
        profile_access(ACCESS, HttpMethod::Put, "allowApplicationProfile"),
        profile_access(ACCESS, HttpMethod::Delete, "disallowApplicationProfile"),
        profile_access(
            "/applications/{application_id}/profiles/{profile_id}/revoke",
            HttpMethod::Post,
            "revokeApplicationProfileAccess",
        ),
    ]
}

fn server_id() -> utoipa::openapi::path::ParameterBuilder {
    parameter(
        "server_id",
        ParameterIn::Path,
        true,
        formatted_string(KnownFormat::Uuid),
    )
}

fn profile_access(path: &'static str, method: HttpMethod, id: &str) -> Route {
    route(
        path,
        method,
        errors(
            validate(operation(id, TAG))
                .parameter(application_id())
                .parameter(profile_id())
                .response("204", response("Application profile access updated.")),
            &[("404", "The application or profile was not found.")],
        ),
    )
}
