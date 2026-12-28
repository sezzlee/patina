mod endpoint;
mod notices;
mod response;
mod transport;

use std::{
    collections::HashMap,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use base64::{Engine as _, prelude::BASE64_STANDARD};
#[cfg(any(test, feature = "test-support"))]
use reqwest::Client;
use reqwest::{
    Method,
    header::{HeaderName, HeaderValue},
};
use rmcp::{
    model::{ClientJsonRpcMessage, ProtocolVersion},
    transport::streamable_http_client::{
        StreamableHttpClient, StreamableHttpError, StreamableHttpPostResponse,
    },
};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::sync::OwnedSemaphorePermit;
#[cfg(any(test, feature = "test-support"))]
use url::Url;

use super::{CallSigner, Features, GatewayError, headers::SecretHeader, tasks};
pub(super) use endpoint::{client_builder, validate_addresses};
pub use endpoint::{http_domain_host, parse_platform_url};
pub use notices::Progress;
pub(super) use notices::short_progress_message;
use response::{read_response, response_result};
use transport::PinnedClient;

const ABANDONED_CLOSE: Duration = Duration::from_secs(2);
const PROTOCOL: &str = "mcp-protocol-version";
const METHOD: &str = "mcp-method";
const NAME: &str = "mcp-name";
const MODERN: &str = "2026-07-28";
const LEGACY: [&str; 3] = ["2025-11-25", "2025-06-18", "2025-03-26"];
const DISCOVER: &str = "server/discover";

#[cfg(test)]
mod tests;

/// Who the session talks to, which decides what Router may send and where it may connect.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Endpoint {
    /// The application's own gateway: fenced-v1 HMAC, Router metadata, and private
    /// addresses an operator registered.
    ApplicationGateway,
    /// A third-party server: public HTTPS and only the selected credentials.
    External,
    /// An operator-configured platform server: loopback, private, or public HTTPS
    /// addresses, optional bearer auth, no signing, no tasks, and no elicitation.
    Platform,
}

pub struct Session {
    transport: PinnedClient,
    protocol: Option<HeaderValue>,
    remote_id: Option<Arc<str>>,
    modern: bool,
    features: Features,
    sequence: u32,
    slot: Option<OwnedSemaphorePermit>,
    elicits: bool,
    tasks_enabled: bool,
}

#[derive(Clone, Copy)]
enum ResponseMode {
    Standard,
    ToolCall,
    Round { elicits: bool, tasks: bool },
    TaskRpc,
}

impl ResponseMode {
    fn advertises_tasks(self) -> bool {
        matches!(self, Self::Round { tasks: true, .. } | Self::TaskRpc)
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Era {
    Modern(Features),
    Legacy,
}

/// How a session authenticates requests to an MCP endpoint.
#[derive(Clone, Copy)]
pub enum SessionAuth<'a> {
    None,
    Bearer(&'a str),
    Headers(&'a [SecretHeader]),
}

impl Session {
    /// # Errors
    /// Returns an error if the registered URL or any of its resolved addresses is unsafe.
    pub async fn connect(
        endpoint: Endpoint,
        url: &str,
        token: &str,
        response_budget: usize,
    ) -> Result<Self, GatewayError> {
        Self::connect_with_auth(endpoint, url, SessionAuth::Bearer(token), response_budget).await
    }

    /// Connects to an MCP endpoint where bearer authentication is optional.
    ///
    /// # Errors
    /// Returns an error if the URL or any resolved address is disallowed, or if an endpoint
    /// that requires bearer authentication is given no token.
    pub async fn connect_with_optional_token(
        endpoint: Endpoint,
        url: &str,
        token: Option<&str>,
        response_budget: usize,
    ) -> Result<Self, GatewayError> {
        let auth = match token {
            Some(token) if endpoint != Endpoint::Platform || !token.is_empty() => {
                SessionAuth::Bearer(token)
            }
            _ => SessionAuth::None,
        };
        Self::connect_with_auth(endpoint, url, auth, response_budget).await
    }

    /// A session to `url` without the address checks, using any authentication mode.
    ///
    /// # Errors
    /// Returns an error for an invalid URL or auth headers.
    #[cfg(feature = "test-support")]
    pub fn unpinned_with_auth(
        endpoint: Endpoint,
        url: &str,
        auth: SessionAuth<'_>,
    ) -> Result<Self, GatewayError> {
        Self::with_auth(
            endpoint,
            Client::new(),
            Url::parse(url).map_err(|_| GatewayError::Address)?,
            auth,
            super::DISCOVERY_BYTES,
        )
    }

    #[cfg(test)]
    fn new(
        endpoint: Endpoint,
        client: Client,
        url: Url,
        token: &str,
        remaining: usize,
    ) -> Result<Self, GatewayError> {
        Self::with_auth(endpoint, client, url, SessionAuth::Bearer(token), remaining)
    }

    pub(super) fn protocol_version_str(&self) -> Option<&str> {
        self.protocol.as_ref().and_then(|value| value.to_str().ok())
    }

    /// Keeps a server slot until the server session is gone, including an abandoned close.
    pub fn hold_until_closed(&mut self, slot: OwnedSemaphorePermit) {
        self.slot = Some(slot);
    }

    pub(super) fn endpoint(&self) -> Endpoint {
        self.transport.endpoint
    }

    pub(super) fn is_modern(&self) -> bool {
        self.modern
    }

    /// Tells a 2026-07-28 server that Router can put its form and URL requests to the end
    /// user. Set it only when the run's end user can answer them.
    pub fn answer_elicitation(&mut self) {
        self.elicits = true;
    }

    pub(super) fn elicits(&self) -> bool {
        self.elicits && self.modern && self.endpoint() != Endpoint::Platform
    }

    /// Opts in to Tasks for tool rounds and task RPCs after modern discovery confirms support.
    pub fn enable_tasks(&mut self) {
        self.tasks_enabled = true;
    }

    fn uses_tasks(&self) -> bool {
        self.tasks_enabled
            && self.modern
            && self.features.tasks
            && self.endpoint() == Endpoint::External
    }

    /// What the server advertised when the session was agreed.
    #[must_use]
    pub fn features(&self) -> Features {
        self.features
    }

    pub(super) fn set_features(&mut self, features: Features) {
        self.features = features;
    }

    pub(super) fn set_response_limit(&mut self, bytes: usize) {
        self.transport.remaining.store(bytes, Ordering::Relaxed);
    }

    pub(super) fn set_protocol(&mut self, version: &ProtocolVersion) -> Result<(), GatewayError> {
        self.protocol =
            Some(HeaderValue::from_str(&version.to_string()).map_err(|_| GatewayError::Protocol)?);
        Ok(())
    }

    /// Asks the server for its protocol era with `server/discover`. A modern answer
    /// leaves the session on 2026-07-28; `false` means a legacy server, which takes
    /// `initialize` next.
    pub(super) async fn agree_modern(&mut self) -> Result<bool, GatewayError> {
        self.sequence += 1;
        let id = json!(self.sequence);
        let params = modern_params(json!({}), false, ResponseMode::Standard)?;
        let headers = modern_headers(DISCOVER, &params)?;
        let body = request_body(&id, DISCOVER, &params)?;
        let response = self
            .transport
            .send_raw(Method::POST, Some(body), false, None, headers)
            .await?;
        let status = response.status();
        if !status.is_success() && !status.is_client_error() {
            return Err(GatewayError::Transport);
        }
        let mut remaining = self.transport.remaining.load(Ordering::Relaxed);
        let reply = read_response(
            response,
            &id,
            &mut remaining,
            &self.transport.notices,
            ResponseMode::Standard,
        )
        .await;
        self.transport.remaining.store(remaining, Ordering::Relaxed);
        let Era::Modern(features) = discovered_era(reply, status.is_client_error())? else {
            return Ok(false);
        };
        self.features = features;
        self.modern = true;
        self.protocol = Some(HeaderValue::from_static(MODERN));
        Ok(true)
    }

    pub(super) async fn notify_initialized(&mut self) -> Result<(), GatewayError> {
        let notice =
            serde_json::from_value(json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
                .map_err(|_| GatewayError::Protocol)?;
        if !matches!(
            self.post(notice).await?,
            StreamableHttpPostResponse::Accepted
        ) {
            return Err(GatewayError::Protocol);
        }
        Ok(())
    }

    /// Ends a stateful MCP session. Stateless sessions need no cleanup.
    ///
    /// # Errors
    /// Returns a transport error if the server cannot be reached.
    pub async fn close(mut self) -> Result<(), GatewayError> {
        // Forget the server session only once it is gone, so a failed or abandoned
        // close leaves the retry to `Drop`.
        if let Some(remote_id) = self.remote_id.clone() {
            self.transport
                .delete_session(
                    self.transport.url.as_str().into(),
                    remote_id,
                    None,
                    self.headers(),
                )
                .await
                .map_err(gateway_error)?;
            self.remote_id = None;
        }
        Ok(())
    }

    pub(super) async fn rpc<T: DeserializeOwned>(
        &mut self,
        method: &str,
        params: Value,
    ) -> Result<T, GatewayError> {
        let mode = if method == "tools/call" {
            ResponseMode::ToolCall
        } else {
            ResponseMode::Standard
        };
        self.rpc_request(method, params, None, mode).await
    }

    pub(super) async fn rpc_round(&mut self, params: Value) -> Result<Value, GatewayError> {
        let mode = ResponseMode::Round {
            elicits: self.elicits(),
            tasks: self.uses_tasks(),
        };
        self.rpc_request("tools/call", params, None, mode).await
    }

    pub(super) async fn rpc_task(
        &mut self,
        method: &str,
        params: Value,
        response_limit: usize,
    ) -> Result<Value, GatewayError> {
        if !self.uses_tasks() {
            return Err(GatewayError::Policy);
        }
        self.set_response_limit(response_limit);
        self.rpc_request(method, params, None, ResponseMode::TaskRpc)
            .await
    }

    pub(super) async fn rpc_signed<T: DeserializeOwned>(
        &mut self,
        params: Value,
        signer: &CallSigner,
        claims: Value,
    ) -> Result<T, GatewayError> {
        self.rpc_request(
            "tools/call",
            params,
            Some((signer, claims)),
            ResponseMode::Standard,
        )
        .await
    }

    async fn rpc_request<T: DeserializeOwned>(
        &mut self,
        method: &str,
        params: Value,
        signing: Option<(&CallSigner, Value)>,
        mode: ResponseMode,
    ) -> Result<T, GatewayError> {
        if signing.is_some() && self.transport.endpoint != Endpoint::ApplicationGateway {
            return Err(GatewayError::Policy);
        }
        self.sequence += 1;
        let id = self.sequence;
        if self.modern {
            // Built from the JSON value, not rmcp's request types, so the per-request
            // `_meta` that 2026-07-28 requires reaches the wire intact.
            let params = modern_params(params, self.elicits, mode)?;
            let headers = modern_headers(method, &params)?;
            let body = request_body(&json!(id), method, &params)?;
            let reply = self
                .transport
                .post_body(body, false, Some(json!(id)), None, headers, mode)
                .await
                .map_err(gateway_error)?;
            return response_result(reply, mode);
        }
        let message = serde_json::from_value(
            json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}),
        )
        .map_err(|_| GatewayError::Protocol)?;
        let reply = if let Some((signer, claims)) = signing {
            let body = serde_json::to_vec(&message).map_err(|_| GatewayError::Protocol)?;
            let mut header = HeaderValue::from_str(&signer.sign(claims, &body)?)
                .map_err(|_| GatewayError::Signing)?;
            header.set_sensitive(true);
            let mut headers = self.headers();
            headers.insert(HeaderName::from_static("x-patina-call"), header);
            self.transport
                .post_body(
                    body,
                    true,
                    Some(json!(id)),
                    self.remote_id.clone(),
                    headers,
                    mode,
                )
                .await
                .map_err(gateway_error)?
        } else {
            self.post(message).await?
        };
        if method == "initialize"
            && let StreamableHttpPostResponse::Json(_, session) = &reply
        {
            self.remote_id = session.clone().map(Arc::from);
        }
        response_result(reply, mode)
    }

    fn headers(&self) -> HashMap<HeaderName, HeaderValue> {
        self.protocol
            .iter()
            .cloned()
            .map(|value| (HeaderName::from_static(PROTOCOL), value))
            .collect()
    }

    async fn post(
        &self,
        message: ClientJsonRpcMessage,
    ) -> Result<StreamableHttpPostResponse, GatewayError> {
        // Drive one rmcp transport request at a time. Dropping its future stops
        // the HTTP request, without a reconnect task or transparent retry.
        self.transport
            .post_message(
                self.transport.url.as_str().into(),
                message,
                self.remote_id.clone(),
                None,
                self.headers(),
            )
            .await
            .map_err(gateway_error)
    }
}

impl Drop for Session {
    /// A session dropped on an error or cancellation path still ends its server session.
    fn drop(&mut self) {
        let Some(remote_id) = self.remote_id.take() else {
            return;
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let transport = self.transport.clone();
        let headers = self.headers();
        let slot = self.slot.take();
        runtime.spawn(async move {
            let _slot = slot;
            let url = transport.url.as_str().into();
            let _ = tokio::time::timeout(
                ABANDONED_CLOSE,
                transport.delete_session(url, remote_id, None, headers),
            )
            .await;
        });
    }
}

fn request_body(id: &Value, method: &str, params: &Value) -> Result<Vec<u8>, GatewayError> {
    serde_json::to_vec(&json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}))
        .map_err(|_| GatewayError::Protocol)
}

pub(super) fn client_info() -> Value {
    json!({"name": "patina", "version": env!("CARGO_PKG_VERSION")})
}

/// Adds the per-request context that 2026-07-28 carries in `_meta` instead of a session.
fn modern_params(
    mut params: Value,
    elicits: bool,
    mode: ResponseMode,
) -> Result<Value, GatewayError> {
    let meta = params
        .as_object_mut()
        .ok_or(GatewayError::Protocol)?
        .entry("_meta")
        .or_insert_with(|| json!({}))
        .as_object_mut()
        .ok_or(GatewayError::Protocol)?;
    meta.insert(
        "io.modelcontextprotocol/protocolVersion".into(),
        MODERN.into(),
    );
    let mut capabilities = if elicits {
        json!({"elicitation": {"form": {}, "url": {}}})
    } else {
        json!({})
    };
    if mode.advertises_tasks() {
        capabilities["extensions"] = json!({tasks::EXTENSION: {}});
        // A task-capable call can become a durable task; its progress is polled by ID.
        meta.remove("progressToken");
    }
    meta.insert(
        "io.modelcontextprotocol/clientCapabilities".into(),
        capabilities,
    );
    meta.insert("io.modelcontextprotocol/clientInfo".into(), client_info());
    Ok(params)
}

fn modern_headers(
    method: &str,
    params: &Value,
) -> Result<HashMap<HeaderName, HeaderValue>, GatewayError> {
    let mut headers = HashMap::from([
        (
            HeaderName::from_static(PROTOCOL),
            HeaderValue::from_static(MODERN),
        ),
        (
            HeaderName::from_static(METHOD),
            HeaderValue::from_str(method).map_err(|_| GatewayError::Protocol)?,
        ),
    ]);
    let name = match method {
        "tools/call" | "prompts/get" => params.get("name"),
        tasks::GET | tasks::UPDATE | tasks::CANCEL => params.get("taskId"),
        "resources/read" | "resources/subscribe" | "resources/unsubscribe" => params.get("uri"),
        _ => None,
    };
    if let Some(name) = name {
        let name = name.as_str().ok_or(GatewayError::Protocol)?;
        headers.insert(HeaderName::from_static(NAME), header_text(name)?);
    }
    Ok(headers)
}

/// A header value as 2026-07-28 writes it: plain when it survives as visible ASCII,
/// otherwise wrapped in the `=?base64?…?=` sentinel.
fn header_text(value: &str) -> Result<HeaderValue, GatewayError> {
    let sentinel = value.starts_with("=?base64?") && value.ends_with("?=");
    let padded = value.starts_with([' ', '\t']) || value.ends_with([' ', '\t']);
    let plain = value.bytes().all(|byte| (0x20..=0x7e).contains(&byte)) && !padded && !sentinel;
    let text = if plain {
        value.to_owned()
    } else {
        format!("=?base64?{}?=", BASE64_STANDARD.encode(value))
    };
    HeaderValue::from_str(&text).map_err(|_| GatewayError::Protocol)
}

/// Classifies the answer to `server/discover`. Only a result that lists 2026-07-28
/// keeps the session modern. A modern error that names no version in common, or a
/// header the server refused, stops the session; anything else is a legacy server,
/// which takes `initialize` next.
fn discovered_era(
    reply: Result<Value, GatewayError>,
    client_error: bool,
) -> Result<Era, GatewayError> {
    let value = match reply {
        Ok(value) => value,
        Err(GatewayError::ResponseWithheld) => return Err(GatewayError::ResponseWithheld),
        Err(_) if client_error => return Ok(Era::Legacy),
        Err(error) => return Err(error),
    };
    if let Some(error) = value.get("error") {
        return match error["code"].as_i64() {
            Some(-32022) if offers_legacy(&error["data"]["supported"]) => Ok(Era::Legacy),
            Some(-32022..=-32020) => Err(GatewayError::Protocol),
            _ => Ok(Era::Legacy),
        };
    }
    let result = &value["result"];
    let modern = !client_error
        && result["supportedVersions"]
            .as_array()
            .is_some_and(|versions| versions.iter().any(|version| version == MODERN));
    let features = Features::advertised(&result["capabilities"]);
    match (modern, features.any()) {
        (true, true) => Ok(Era::Modern(features)),
        (true, false) => Err(GatewayError::Protocol),
        (false, _) => Ok(Era::Legacy),
    }
}

fn offers_legacy(versions: &Value) -> bool {
    versions.as_array().is_some_and(|versions| {
        versions
            .iter()
            .filter_map(Value::as_str)
            .any(|version| LEGACY.contains(&version))
    })
}

fn gateway_error(error: StreamableHttpError<GatewayError>) -> GatewayError {
    match error {
        StreamableHttpError::Client(error) => error,
        _ => GatewayError::Transport,
    }
}
