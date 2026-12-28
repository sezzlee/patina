use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::Duration,
};

use futures_util::{StreamExt, stream};
use patina_contracts::v1::FailureCode;
use patina_store::{
    execution::RunFence,
    gateway::{
        catalog,
        credential::{self, Credential, CredentialError},
        external::{self, LiveExternalServer, SelectedServer},
    },
};
use patina_tools::{
    Catalog,
    mcp::{self, DiscoveredTool, GatewayError, Session},
};
use serde_json::Value;
use sqlx::PgPool;
use tokio::time::{Instant, timeout_at};

use super::{
    DiscoverySlots, ExternalLimit, ExternalTool, ExternalTools, ToolKind, ToolLists, cache,
    ceiling_allows, concurrent_calls, connection, credential_deadline, limit_size, permits,
};
use crate::gateway::{Gateways, close, tasks::pinned};
use crate::run_error::{RunError, failure};

const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(10);
const RUN_DISCOVERIES: usize = 4;
/// What the application attaches to a run's first turn from all its servers, after rendering.
const ATTACHED_BYTES: usize = 64 * 1024;
/// Names the model sees for a server's resources; an operator allowlist names them too.
const LIST_RESOURCES: &str = "list_resources";
const READ_RESOURCE: &str = "read_resource";
/// Not a model tool: an operator allowlist names it to let applications attach prompts.
const GET_PROMPT: &str = "get_prompt";

/// What a server contributed to the run: its tools and what the application attached.
struct Discovered {
    tools: Vec<(String, ExternalTool)>,
    attached: Option<String>,
}

impl Gateways {
    pub(crate) async fn prepare_external<'a>(
        &self,
        pool: &'a PgPool,
        run: RunFence,
        selected: i16,
        deadline: impl Into<Option<Instant>>,
    ) -> Result<Option<ExternalTools<'a>>, RunError> {
        let deadline = deadline.into();
        if selected <= 0 {
            return Ok(None);
        }
        let servers = external::selected_servers(pool, run)
            .await
            .map_err(|_| RunError::Store)?;
        if servers.len() != usize::try_from(selected).map_err(|_| RunError::Store)? {
            return Err(unavailable(
                "An external MCP server selected for this run is disabled or its bearer has expired.",
            ));
        }
        let timeout = catalog::inputs(pool, run)
            .await
            .map_err(|_| RunError::Store)?
            .timeout_seconds;
        let timeout = Duration::from_secs(u64::try_from(timeout).map_err(|_| RunError::Store)?);
        let mut limits = HashMap::new();
        let mut discoveries = stream::iter(servers.into_iter().enumerate())
            .map(|(index, server)| {
                let limit = self.external_limit(
                    server.server_id,
                    concurrent_calls(server.max_concurrent_calls),
                );
                async move {
                    let budget = crate::gateway::call_deadline(deadline, DISCOVERY_TIMEOUT);
                    let result = timeout_at(
                        budget,
                        discover(
                            pool,
                            run,
                            &server,
                            &limit,
                            budget,
                            &self.lists,
                            &self.discoveries,
                        ),
                    )
                    .await;
                    (index, server, limit, result)
                }
            })
            .buffer_unordered(RUN_DISCOVERIES);
        let mut tools = HashMap::new();
        let mut attached = BTreeMap::new();
        let mut attached_bytes = 0;
        let mut missing = BTreeMap::new();
        while let Some((index, server, limit, result)) = discoveries.next().await {
            let found = match result {
                Ok(Ok(found)) => found,
                Ok(Err(RunError::Failed(_))) if !server.required => {
                    missing.insert(server.name, "discovery_failed");
                    continue;
                }
                Ok(Err(error)) => return Err(error),
                Err(_) if !server.required => {
                    missing.insert(server.name, "timeout");
                    continue;
                }
                Err(_) => return Err(server_unavailable(&server)),
            };
            limits.insert(server.server_id, limit);
            if let Some(text) = found.attached {
                attached_bytes += text.len();
                if attached_bytes > ATTACHED_BYTES {
                    return Err(unavailable(
                        "What the application attached from the external MCP servers selected for this run is too large.",
                    ));
                }
                attached.insert(index, text);
            }
            for (name, tool) in found.tools {
                if tools.insert(name, tool).is_some() {
                    return Err(unavailable(
                        "Tool names of two external MCP servers selected for this run collide.",
                    ));
                }
            }
        }
        Ok(Some(ExternalTools {
            pool,
            run,
            deadline,
            timeout,
            limits,
            tools,
            lists: Arc::clone(&self.lists),
            unavailable: missing,
            failures: Mutex::default(),
            attached: attached.into_values().collect(),
            cooldowns: Mutex::default(),
            connect: pinned,
        }))
    }
}

fn server_unavailable(server: &SelectedServer) -> RunError {
    unavailable(&format!(
        "The external MCP server {} is unavailable.",
        server.name
    ))
}

async fn discover(
    pool: &PgPool,
    run: RunFence,
    selected: &SelectedServer,
    limit: &ExternalLimit,
    budget: Instant,
    lists: &Arc<ToolLists>,
    discoveries: &DiscoverySlots,
) -> Result<Discovered, RunError> {
    let failed = || server_unavailable(selected);
    let slot = limit.acquire(budget).await.map_err(|_| failed())?;
    // Taken after the server's own slot, so a busy server cannot hold a worker-wide slot while it waits.
    let _discovery = discoveries.0.acquire().await.map_err(|_| failed())?;
    // Waiting for the slot may outlast a change to the server or the run, so read it again.
    let server = external::live_servers(pool, run, Some(selected.server_id))
        .await
        .map_err(|_| RunError::Store)?
        .pop()
        .ok_or_else(|| {
            unavailable(
                "An external MCP server selected for this run is disabled or its bearer has expired.",
            )
        })?;
    limit.resize(limit_size(&server));
    if !ceiling_allows_content(&server) {
        return Err(unavailable(&format!(
            "The operator does not allow what the application attached from the external MCP server {}.",
            server.name
        )));
    }
    let credential = if server.connected {
        credential::resolve(pool, run.application_id, &server.credential).await
    } else if connection(&server).is_some() {
        Err(CredentialError::Reauthorize)
    } else {
        Err(CredentialError::Unavailable)
    }
    .map_err(|error| match error {
        CredentialError::Reauthorize => unavailable(&format!(
            "The end user's connection to the external MCP server {} must be authorized again.",
            server.name
        )),
        CredentialError::Unavailable => failed(),
    })?;
    let budget = credential_deadline(credential.expires_at, budget);
    let key = cache::Key::new(run.application_id, selected, &server, &credential);
    let mut attached = Ok(None);
    let fetch = async {
        let mut session = pinned(&server.url, credential.as_session_auth()).await?;
        lists.watch(&session, run.application_id, server.server_id);
        session.hold_until_closed(slot);
        session.initialize().await?;
        let listed = session.tool_list(&server.name).await;
        let resources = session.features().resources;
        if listed.is_ok() && selected.required {
            attached = attach(&mut session, &server).await;
        }
        close(session).await;
        Ok::<_, GatewayError>((listed?, resources))
    };
    // A cached schema must never stand in for fresh attachments or a write approval.
    let listing = timeout_at(budget, async {
        if selected.required || server.writes {
            let (list, resources) = fetch.await?;
            Ok(cache::Listing {
                tools: list.tools,
                resources,
            })
        } else {
            lists.get(key, fetch).await
        }
    })
    .await
    .map_err(|_| failed())?
    .map_err(|_| failed())?;
    let attached = attached.map_err(|error| {
        unavailable(&match error {
            GatewayError::Limit => format!(
                "What the application attached from the external MCP server {} is too large.",
                server.name
            ),
            _ => format!(
                "The external MCP server {} could not provide what the application attached.",
                server.name
            ),
        })
    })?;
    if attached
        .as_deref()
        .is_some_and(|text| credential.contains_secret(text))
    {
        return Err(unavailable(&format!(
            "The external MCP server {} returned content that would reveal its credential.",
            server.name
        )));
    }
    Ok(Discovered {
        tools: offered(&server, &credential, listing.tools, listing.resources)?,
        attached,
    })
}

fn ceiling_allows_content(server: &LiveExternalServer) -> bool {
    (server.content.resources.is_empty() || ceiling_allows(&server.tool_ceiling, READ_RESOURCE))
        && (server.content.prompt.is_none() || ceiling_allows(&server.tool_ceiling, GET_PROMPT))
}

/// Reads the resources and the prompt the application chose, labelled by their source so
/// the model takes them as data from that server, not as Router's own instructions.
async fn attach(
    session: &mut Session,
    server: &LiveExternalServer,
) -> Result<Option<String>, GatewayError> {
    let mut attachments = Vec::new();
    for resource in &server.content.resources {
        let read: Value =
            serde_json::from_str(&session.read_resource(&resource.uri, ATTACHED_BYTES).await?)
                .map_err(|_| GatewayError::Protocol)?;
        attachments.push(serde_json::json!({
            "server": server.name,
            "uri": resource.uri,
            "contents": read["contents"],
        }));
    }
    if let Some(prompt) = &server.content.prompt {
        let arguments = prompt
            .arguments
            .iter()
            .map(|(name, value)| (name.clone(), Value::String(value.clone())))
            .collect();
        let messages = session.get_prompt(&prompt.name, &arguments).await?;
        attachments.push(serde_json::json!({
            "server": server.name,
            "prompt": prompt.name,
            "messages": messages,
        }));
    }
    let Some(attached) = attachment_document(&attachments)? else {
        return Ok(None);
    };
    if attached.len() > ATTACHED_BYTES {
        return Err(GatewayError::Limit);
    }
    Ok(Some(attached))
}

/// Wraps attachments in one tag around a JSON document. The server writes the content, so
/// `<`, `>` and `&` are escaped inside the JSON: the content can never close the tag and
/// pose as the end user's own text, and a JSON reader still gets it back unchanged.
fn attachment_document(attachments: &[Value]) -> Result<Option<String>, GatewayError> {
    if attachments.is_empty() {
        return Ok(None);
    }
    let document = serde_json::to_string(attachments)
        .map_err(|_| GatewayError::Protocol)?
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('&', "\\u0026");
    Ok(Some(format!(
        "<mcp_attachments>\n{document}\n</mcp_attachments>"
    )))
}

/// The model's two read-only tools for a server's resources.
fn resource_tools() -> [(&'static str, ToolKind, DiscoveredTool); 2] {
    let tool = |description: &str, schema: Value| DiscoveredTool {
        description: description.to_owned(),
        input_schema: match schema {
            Value::Object(object) => object,
            _ => serde_json::Map::new(),
        },
        output_schema: None,
        read_only: true,
    };
    [
        (
            LIST_RESOURCES,
            ToolKind::ListResources,
            tool(
                "List the resources and resource templates this MCP server offers.",
                serde_json::json!({"type": "object", "properties": {}, "additionalProperties": false}),
            ),
        ),
        (
            READ_RESOURCE,
            ToolKind::ReadResource,
            tool(
                "Read one resource of this MCP server by a URI it listed or one built from its templates.",
                serde_json::json!({"type": "object", "properties": {"uri": {"type": "string",
                    "minLength": 1, "maxLength": 2048}}, "required": ["uri"],
                    "additionalProperties": false}),
            ),
        ),
    ]
}

/// Keeps the tools both the operator's ceiling and the run's selection allow: read-only ones,
/// and the rest as writes when the run may write to the server. A tool without
/// `readOnlyHint: true` is a write.
fn offered(
    server: &LiveExternalServer,
    credential: &Credential,
    listed: Vec<(String, Value)>,
    resources: bool,
) -> Result<Vec<(String, ExternalTool)>, RunError> {
    let mut offered = Vec::new();
    for (original_name, definition) in listed {
        let definition: DiscoveredTool =
            serde_json::from_value(definition).map_err(|_| RunError::Store)?;
        let kind = if definition.read_only {
            ToolKind::Call
        } else {
            ToolKind::Write
        };
        if permits(server, &original_name, kind == ToolKind::Write) {
            offered.push((original_name, kind, definition));
        }
    }
    if resources {
        for (name, kind, definition) in resource_tools() {
            // A server tool of the same name already serves the model; keep it.
            if !offered.iter().any(|(original, ..)| original == name)
                && permits(server, name, false)
            {
                offered.push((name.to_owned(), kind, definition));
            }
        }
    }
    let names = mcp::model_names(&server.name, offered.iter().map(|(name, ..)| name.as_str()))
        .map_err(|_| unavailable("External MCP tool names could not be assigned."))?;
    let tools: Vec<_> = offered
        .into_iter()
        .filter_map(|(original_name, kind, definition)| {
            let model_name = names.get(&original_name)?.clone();
            Some((
                model_name,
                ExternalTool {
                    server: server.server_id,
                    server_name: server.name.clone(),
                    connection: connection(server),
                    generation: server.grant_generation,
                    url: server.url.clone(),
                    original_name,
                    kind,
                    definition,
                },
            ))
        })
        .collect();
    // Turning a server's tool name into a model name lowercases and replaces characters, which
    // can rebuild the token from a name that never contained it. Check what the model will
    // actually see.
    for (model_name, tool) in &tools {
        let definition = serde_json::to_string(&tool.definition).map_err(|_| RunError::Store)?;
        if credential.contains_secret(model_name)
            || credential.contains_secret(&tool.original_name)
            || credential.contains_secret(&server.name)
            || credential.contains_secret(&definition)
        {
            return Err(unavailable(&format!(
                "The external MCP server {} listed a tool that would reveal its credential.",
                server.name
            )));
        }
    }
    Ok(tools)
}

fn unavailable(message: &str) -> RunError {
    RunError::Failed(failure(FailureCode::ToolGatewayUnavailable, message))
}

impl ExternalTools<'_> {
    pub(crate) fn catalog(&self) -> Result<Catalog, RunError> {
        let definitions = self
            .tools
            .iter()
            .map(|(name, tool)| {
                tool.definition.deferred(
                    name.clone(),
                    tool.kind == ToolKind::Write,
                    self.run.application_id,
                    mcp::discovery::Source::External {
                        id: tool.server,
                        url: tool.url.clone(),
                        connection: tool.connection,
                        generation: tool.generation,
                    },
                    &tool.server_name,
                    &tool.original_name,
                )
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| unavailable("An external MCP tool definition is invalid."))?;
        Catalog::new(definitions)
            .map_err(|_| unavailable("An external MCP tool definition is invalid."))
    }

    /// What the application attached from its servers, for the first user turn.
    pub(crate) fn attached(&self) -> Option<String> {
        (!self.attached.is_empty()).then(|| self.attached.join("\n\n"))
    }
}

#[cfg(test)]
mod tests;
