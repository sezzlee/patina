use patina_contracts::v1::{
    ConfirmMcpConnectionRequest, ConnectMcpServerRequest, McpConnection, McpConnectionList,
    McpConnectionStarted, McpConnectionTool, McpConnectionToolList, McpPromptList,
    SetMcpToolPermissionRequest,
};
use utoipa::openapi::path::{HttpMethod, ParameterIn, PathItem};

use crate::openapi::operations::{
    Route, errors, json, json_body, parameter, response, scoped, string,
};

fn id(name: &str) -> utoipa::openapi::path::ParameterBuilder {
    parameter(
        name,
        ParameterIn::Path,
        true,
        string().format(Some(utoipa::openapi::schema::SchemaFormat::KnownFormat(
            utoipa::openapi::schema::KnownFormat::Uuid,
        ))),
    )
}

pub(crate) fn operations() -> Vec<Route> {
    vec![
        (
            "/v1/mcp-servers/{server_id}/connections",
            PathItem::new(
                HttpMethod::Post,
                errors(
                    scoped("connectMcpServer")
                        .description(Some(
                            "Start connecting the end user's own account on an external MCP server. \
                             Open authorizeUrl once in that user's browser.",
                        ))
                        .parameter(id("server_id"))
                        .request_body(Some(json_body::<ConnectMcpServerRequest>()))
                        .response(
                            "201",
                            json::<McpConnectionStarted>("The consent attempt started."),
                        ),
                    &[
                        ("404", "The MCP server was not found."),
                        ("409", "The MCP server does not accept account connections."),
                        ("503", "Account connections are not configured."),
                    ],
                ),
            ),
        ),
        (
            "/v1/mcp-connections",
            PathItem::new(
                HttpMethod::Get,
                scoped("listMcpConnections").response(
                    "200",
                    json::<McpConnectionList>("The end user's MCP account connections."),
                ),
            ),
        ),
        (
            "/v1/mcp-connections/{connection_id}",
            PathItem::new(
                HttpMethod::Delete,
                errors(
                    scoped("disconnectMcpConnection")
                        .parameter(id("connection_id"))
                        .response("204", response("The connection was removed and its grant revoked.")),
                    &[("404", "The MCP connection was not found.")],
                ),
            ),
        ),
        (
            "/v1/mcp-connections/{connection_id}/confirm",
            PathItem::new(
                HttpMethod::Post,
                errors(
                    scoped("confirmMcpConnection")
                        .description(Some(
                            "Activate a connection the end user authorized. Call it from the \
                             application's own session for that end user with the confirmation \
                             the return address received; it expires after two minutes.",
                        ))
                        .parameter(id("connection_id"))
                        .request_body(Some(json_body::<ConfirmMcpConnectionRequest>()))
                        .response("200", json::<McpConnection>("The connection is active.")),
                    &[
                        ("404", "The confirmation was not found, was used, or has expired."),
                        ("409", "The connection changed while it was being authorized."),
                        ("502", "The authorization server did not issue a token."),
                        ("503", "Account connections are not configured."),
                    ],
                ),
            ),
        ),
    ]
    .into_iter()
    .chain(tool_operations())
    .collect()
}

/// What the end user's connection reaches on the server: its prompts and tools.
fn tool_operations() -> Vec<Route> {
    vec![
        (
            "/v1/mcp-servers/{server_id}/prompts",
            PathItem::new(
                HttpMethod::Get,
                errors(
                    scoped("listMcpServerPrompts")
                        .description(Some(
                            "List the prompts an external MCP server offers, read with the end \
                             user's connection. Pass a chosen prompt to a run as mcpServers[].prompt.",
                        ))
                        .parameter(id("server_id"))
                        .parameter(
                            parameter("connectionId", ParameterIn::Query, true, string().format(Some(
                                utoipa::openapi::schema::SchemaFormat::KnownFormat(
                                    utoipa::openapi::schema::KnownFormat::Uuid,
                                ),
                            ))),
                        )
                        .response("200", json::<McpPromptList>("The server's prompts.")),
                    &[
                        ("404", "The active MCP connection was not found."),
                        ("409", "The connection needs the end user to authorize it again."),
                        ("502", "The external MCP server is unavailable."),
                    ],
                ),
            ),
        ),
        (
            "/v1/mcp-connections/{connection_id}/tools",
            PathItem::new(
                HttpMethod::Get,
                errors(
                    scoped("listMcpConnectionTools")
                        .description(Some(
                            "List the tools a run could reach through the end user's connection \
                             and their standing choice for each, read live from the server.",
                        ))
                        .parameter(id("connection_id"))
                        .response(
                            "200",
                            json::<McpConnectionToolList>("The tools and their permissions."),
                        ),
                    &[
                        ("404", "The active MCP connection was not found."),
                        (
                            "409",
                            "The connection needs the end user to authorize it again.",
                        ),
                        ("502", "The external MCP server is unavailable."),
                    ],
                ),
            ),
        ),
        (
            "/v1/mcp-connections/{connection_id}/tools/{tool_name}",
            PathItem::new(
                HttpMethod::Put,
                errors(
                    scoped("setMcpToolPermission")
                        .description(Some(
                            "Set the end user's standing choice for one tool. always_allow on a \
                             tool that is not read-only holds only for its current definition; \
                             never keeps the tool from runs. Read-only tools cannot ask.",
                        ))
                        .parameter(id("connection_id"))
                        .parameter(parameter("tool_name", ParameterIn::Path, true, string()))
                        .request_body(Some(json_body::<SetMcpToolPermissionRequest>()))
                        .response(
                            "200",
                            json::<McpConnectionTool>("The tool's new permission."),
                        ),
                    &[
                        (
                            "404",
                            "The active MCP connection or the tool was not found.",
                        ),
                        (
                            "409",
                            "The connection needs the end user to authorize it again.",
                        ),
                        ("502", "The external MCP server is unavailable."),
                    ],
                ),
            ),
        ),
    ]
}
