use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{
        Arc, Mutex, OnceLock, PoisonError,
        atomic::{AtomicU16, AtomicU32, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime},
};

use base64::{Engine as _, prelude::BASE64_STANDARD};
use futures_util::stream::BoxStream;
use hmac::{Hmac, KeyInit, Mac};
use patina_execution::network::{private_unicast, public_unicast};
use reqwest::{
    Client, Method, Response, StatusCode,
    header::{
        ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderName, HeaderValue, RETRY_AFTER, WWW_AUTHENTICATE,
    },
};
use rmcp::{
    model::{ClientJsonRpcMessage, ClientRequest, JsonRpcMessage, ProtocolVersion},
    transport::streamable_http_client::{
        SseError, StreamableHttpClient, StreamableHttpError, StreamableHttpPostResponse,
    },
};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::sync::{OwnedSemaphorePermit, watch};
use url::{Host, Url};
use zeroize::Zeroizing;

use super::{
    CallSigner, Features, GatewayError,
    headers::{SecretHeader, redacted_secrets, validate_secret_headers},
    tasks,
};

const DOMAIN: &[u8] = b"patina/gateway/fenced-v1\n";
const ABANDONED_CLOSE: Duration = Duration::from_secs(2);
const SIGNATURE: &str = "x-patina-signature";
const SESSION: &str = "mcp-session-id";
const PROTOCOL: &str = "mcp-protocol-version";
const METHOD: &str = "mcp-method";
const NAME: &str = "mcp-name";
const MODERN: &str = "2026-07-28";
const LEGACY: [&str; 3] = ["2025-11-25", "2025-06-18", "2025-03-26"];
const DISCOVER: &str = "server/discover";

#[cfg(test)]
#[path = "../../../../apps/worker/tests/fixtures/mcp-gateway/mod.rs"]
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

#[derive(Clone)]
struct PinnedClient {
    endpoint: Endpoint,
    client: Client,
    url: Url,
    signing_token: Option<Arc<Zeroizing<String>>>,
    auth_headers: Arc<Vec<(HeaderName, HeaderValue)>>,
    remaining: Arc<AtomicUsize>,
    notices: Arc<Notices>,
    last_status: Arc<AtomicU16>,
    last_www_authenticate: Arc<Mutex<Vec<String>>>,
}

impl PinnedClient {
    fn signing_token_str(&self) -> Option<&str> {
        self.signing_token
            .as_deref()
            .map(std::ops::Deref::deref)
            .map(String::as_str)
    }

    fn secrets(&self) -> &[Zeroizing<String>] {
        self.notices.secrets.as_slice()
    }
}

/// A server's progress on the request in flight.
#[derive(Clone, Debug, PartialEq)]
pub struct Progress {
    pub progress: f64,
    pub total: Option<f64>,
    pub message: Option<String>,
}

const PROGRESS_MESSAGE_CHARS: usize = 256;
const LOG_LEVELS: [&str; 8] = [
    "debug",
    "info",
    "notice",
    "warning",
    "error",
    "critical",
    "alert",
    "emergency",
];

/// What a server says between a request and its response. Progress for this session's
/// token is kept for the caller; a log message is only counted by its level, never kept.
struct Notices {
    header_auth: bool,
    secrets: Vec<Zeroizing<String>>,
    tools_changed: OnceLock<Box<dyn Fn() + Send + Sync>>,
    progress_token: String,
    progress: watch::Sender<Option<Progress>>,
    logs: [AtomicU32; LOG_LEVELS.len()],
}

impl Notices {
    fn new(secrets: Vec<Zeroizing<String>>, header_auth: bool) -> Self {
        Self {
            header_auth,
            secrets,
            tools_changed: OnceLock::new(),
            progress_token: uuid::Uuid::now_v7().to_string(),
            progress: watch::Sender::new(None),
            logs: Default::default(),
        }
    }

    fn record(&self, notification: &Value) {
        let params = &notification["params"];
        match notification["method"].as_str() {
            Some("notifications/progress")
                if params["progressToken"].as_str() == Some(&self.progress_token) =>
            {
                if let Some(update) = progress_update(params, &self.secrets) {
                    self.progress.send_if_modified(|current| {
                        let advances = current
                            .as_ref()
                            .is_none_or(|current| update.progress > current.progress);
                        if advances {
                            *current = Some(update);
                        }
                        advances
                    });
                }
            }
            Some("notifications/tools/list_changed") => {
                if let Some(invalidate) = self.tools_changed.get() {
                    invalidate();
                }
            }
            Some("notifications/message") => {
                if let Some(level) = LOG_LEVELS
                    .iter()
                    .position(|level| params["level"].as_str() == Some(level))
                {
                    self.logs[level].fetch_add(1, Ordering::Relaxed);
                }
            }
            _ => {}
        }
    }
}

/// A valid progress report, with its message cut to a short line and dropped when it
/// carries any session secret.
fn progress_update(params: &Value, secrets: &[Zeroizing<String>]) -> Option<Progress> {
    let progress = params["progress"].as_f64().filter(|value| *value >= 0.0)?;
    let total = match params.get("total") {
        None | Some(Value::Null) => None,
        Some(total) => Some(total.as_f64().filter(|total| *total >= 0.0)?),
    };
    let message = params["message"]
        .as_str()
        .filter(|message| {
            !secrets
                .iter()
                .any(|secret| !secret.is_empty() && message.contains(secret.as_str()))
        })
        .and_then(short_progress_message);
    Some(Progress {
        progress,
        total,
        message,
    })
}

pub(super) fn short_progress_message(message: &str) -> Option<String> {
    let line = message
        .chars()
        .map(|c| if shown_as_text(c) { c } else { ' ' })
        .take(PROGRESS_MESSAGE_CHARS)
        .collect::<String>();
    let line = line.trim();
    (!line.is_empty()).then(|| line.to_owned())
}

/// Leaves out control, bidirectional-override, zero-width and line-separator characters,
/// which could reorder or hide what a UI shows beside the message.
fn shown_as_text(c: char) -> bool {
    !c.is_control()
        && !matches!(
            c,
            '\u{200B}'..='\u{200F}'
                | '\u{2028}'..='\u{202E}'
                | '\u{2060}'..='\u{206F}'
                | '\u{FEFF}'
                | '\u{FFF9}'..='\u{FFFB}'
        )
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

    /// Connects to an MCP endpoint with the given authentication mode, pinning DNS resolution
    /// against SSRF rules.
    ///
    /// # Errors
    /// Returns an error if the URL or any resolved address is disallowed, or if the
    /// authentication configuration is invalid for the endpoint.
    pub async fn connect_with_auth(
        endpoint: Endpoint,
        url: &str,
        auth: SessionAuth<'_>,
        response_budget: usize,
    ) -> Result<Self, GatewayError> {
        let url = parse_http_url(url)?;
        let port = url.port_or_known_default().ok_or(GatewayError::Address)?;
        let addresses: Vec<SocketAddr> = match url.host().ok_or(GatewayError::Address)? {
            Host::Ipv4(ip) => vec![(ip, port).into()],
            Host::Ipv6(ip) => vec![(ip, port).into()],
            Host::Domain(host) => tokio::net::lookup_host((host, port))
                .await
                .map_err(|_| GatewayError::Transport)?
                .collect(),
        };
        #[cfg(test)]
        let loopback_test = endpoint == Endpoint::External
            && url.scheme() == "http"
            && url.host_str() == Some("127.0.0.1");
        #[cfg(not(test))]
        let loopback_test = false;
        if !loopback_test {
            validate_addresses(endpoint, url.scheme(), &addresses)?;
        }
        let mut builder = client_builder();
        if let Some(Host::Domain(host)) = url.host() {
            builder = builder.resolve_to_addrs(host, &addresses);
        }
        Self::with_auth(
            endpoint,
            builder.build().map_err(|_| GatewayError::Transport)?,
            url,
            auth,
            response_budget,
        )
    }

    /// A session to `url` without the address checks, for tests against a loopback server.
    ///
    /// # Errors
    /// Returns an error for an invalid URL or token.
    #[cfg(feature = "test-support")]
    pub fn unpinned(endpoint: Endpoint, url: &str, token: &str) -> Result<Self, GatewayError> {
        Self::unpinned_with_auth(endpoint, url, SessionAuth::Bearer(token))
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

    fn with_auth(
        endpoint: Endpoint,
        client: Client,
        url: Url,
        auth: SessionAuth<'_>,
        remaining: usize,
    ) -> Result<Self, GatewayError> {
        let (signing_token, auth_headers, secrets) = match auth {
            SessionAuth::Bearer(token) => {
                if endpoint == Endpoint::Platform && token.is_empty() {
                    (None, Vec::new(), Vec::new())
                } else {
                    let mut bearer =
                        HeaderValue::from_str(&Zeroizing::new(format!("Bearer {token}")))
                            .map_err(|_| GatewayError::Identity)?;
                    bearer.set_sensitive(true);
                    let secret = Zeroizing::new(token.to_owned());
                    let signing = (endpoint == Endpoint::ApplicationGateway)
                        .then(|| Arc::new(secret.clone()));
                    (signing, vec![(AUTHORIZATION, bearer)], vec![secret])
                }
            }
            SessionAuth::None => {
                if endpoint == Endpoint::ApplicationGateway {
                    return Err(GatewayError::Identity);
                }
                (None, Vec::new(), Vec::new())
            }
            SessionAuth::Headers(headers) => {
                if endpoint != Endpoint::External {
                    return Err(GatewayError::Identity);
                }
                let parsed =
                    validate_secret_headers(headers, true).map_err(|_| GatewayError::Identity)?;
                let secrets = redacted_secrets(headers);
                (None, parsed, secrets)
            }
        };
        Ok(Self {
            transport: PinnedClient {
                endpoint,
                client,
                url,
                signing_token,
                auth_headers: Arc::new(auth_headers),
                remaining: Arc::new(AtomicUsize::new(remaining)),
                notices: Arc::new(Notices::new(
                    secrets,
                    matches!(auth, SessionAuth::Headers(_)),
                )),
                last_status: Arc::new(AtomicU16::new(0)),
                last_www_authenticate: Arc::new(Mutex::new(Vec::new())),
            },
            protocol: None,
            remote_id: None,
            features: Features::default(),
            modern: false,
            sequence: 0,
            slot: None,
            elicits: false,
            tasks_enabled: false,
        })
    }

    pub(super) fn protocol_version_str(&self) -> Option<&str> {
        self.protocol.as_ref().and_then(|value| value.to_str().ok())
    }

    pub(super) fn last_http_reply(&self) -> (Option<u16>, Vec<String>) {
        let status = self.transport.last_status.load(Ordering::Relaxed);
        let www = self
            .transport
            .last_www_authenticate
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        ((status != 0).then_some(status), www)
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

    /// The server's latest progress on this session's tool calls.
    #[must_use]
    pub fn progress(&self) -> watch::Receiver<Option<Progress>> {
        self.transport.notices.progress.subscribe()
    }

    pub fn on_tools_changed(&self, invalidate: impl Fn() + Send + Sync + 'static) {
        self.transport
            .notices
            .tools_changed
            .get_or_init(|| Box::new(invalidate));
    }

    pub(super) fn progress_token(&self) -> &str {
        &self.transport.notices.progress_token
    }

    /// How many log messages the server sent at each level; only the counts are kept.
    #[must_use]
    pub fn logged(&self) -> Vec<(&'static str, u32)> {
        LOG_LEVELS
            .iter()
            .zip(&self.transport.notices.logs)
            .map(|(level, count)| (*level, count.load(Ordering::Relaxed)))
            .filter(|(_, count)| *count > 0)
            .collect()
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

impl PinnedClient {
    async fn post_body(
        &self,
        body: Vec<u8>,
        sign: bool,
        id: Option<Value>,
        session: Option<Arc<str>>,
        headers: HashMap<HeaderName, HeaderValue>,
        mode: ResponseMode,
    ) -> Result<StreamableHttpPostResponse, StreamableHttpError<GatewayError>> {
        let previous_status = self.last_status.load(Ordering::Relaxed);
        let response = self
            .send_raw(Method::POST, Some(body), sign, session, headers)
            .await
            .map_err(StreamableHttpError::Client)?;
        let Some(id) = id else {
            return match response.status() {
                StatusCode::ACCEPTED | StatusCode::NO_CONTENT => {
                    // A successful notification does not replace the handshake status.
                    self.last_status.store(previous_status, Ordering::Relaxed);
                    Ok(StreamableHttpPostResponse::Accepted)
                }
                _ => Err(StreamableHttpError::Client(GatewayError::Protocol)),
            };
        };
        let status = response.status();
        let task_client_error = matches!(mode, ResponseMode::TaskRpc) && status.is_client_error();
        if !status.is_success() && !task_client_error {
            return Err(StreamableHttpError::Client(GatewayError::Transport));
        }
        let session = response
            .headers()
            .get(SESSION)
            .map(|value| {
                if value.is_empty() || !value.as_bytes().iter().all(u8::is_ascii_graphic) {
                    return Err(StreamableHttpError::Client(GatewayError::Protocol));
                }
                value
                    .to_str()
                    .map(str::to_owned)
                    .map_err(|_| StreamableHttpError::Client(GatewayError::Protocol))
            })
            .transpose()?;
        let mut remaining = self.remaining.load(Ordering::Relaxed);
        let message = read_response(response, &id, &mut remaining, &self.notices, mode)
            .await
            .and_then(|value| serde_json::from_value(value).map_err(|_| GatewayError::Protocol))
            .map_err(StreamableHttpError::Client)?;
        if task_client_error && !matches!(message, JsonRpcMessage::Error(_)) {
            return Err(StreamableHttpError::Client(GatewayError::Protocol));
        }
        self.remaining.store(remaining, Ordering::Relaxed);
        Ok(StreamableHttpPostResponse::Json(message, session))
    }
}

impl StreamableHttpClient for PinnedClient {
    type Error = GatewayError;

    async fn post_message(
        &self,
        _uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session: Option<Arc<str>>,
        _auth_header: Option<String>,
        headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<StreamableHttpPostResponse, StreamableHttpError<Self::Error>> {
        let sign = matches!(&message, JsonRpcMessage::Request(request) if matches!(request.request, ClientRequest::CallToolRequest(_)));
        let id = match &message {
            JsonRpcMessage::Request(request) => Some(request.id.clone().into_json_value()),
            _ => None,
        };
        let body = serde_json::to_vec(&message)
            .map_err(|_| StreamableHttpError::Client(GatewayError::Protocol))?;
        let mode = if sign {
            ResponseMode::ToolCall
        } else {
            ResponseMode::Standard
        };
        self.post_body(body, sign, id, session, headers, mode).await
    }

    async fn delete_session(
        &self,
        _uri: Arc<str>,
        session: Arc<str>,
        _auth_header: Option<String>,
        headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<(), StreamableHttpError<Self::Error>> {
        self.send(Method::DELETE, None, false, Some(session), headers)
            .await
            .map(|_| ())
            .map_err(StreamableHttpError::Client)
    }

    fn get_stream(
        &self,
        _uri: Arc<str>,
        _session: Option<Arc<str>>,
        _last_event_id: Option<String>,
        _auth_header: Option<String>,
        _headers: HashMap<HeaderName, HeaderValue>,
    ) -> impl Future<
        Output = Result<
            BoxStream<'static, Result<sse_stream::Sse, SseError>>,
            StreamableHttpError<Self::Error>,
        >,
    > + Send {
        std::future::ready(Err(StreamableHttpError::ServerDoesNotSupportSse))
    }
}

impl PinnedClient {
    async fn send(
        &self,
        method: Method,
        body: Option<Vec<u8>>,
        sign: bool,
        session: Option<Arc<str>>,
        headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<Response, GatewayError> {
        let response = self.send_raw(method, body, sign, session, headers).await?;
        if response.status().is_success() {
            Ok(response)
        } else {
            Err(GatewayError::Transport)
        }
    }

    fn build_request(
        &self,
        method: Method,
        body: Option<Vec<u8>>,
        sign: bool,
        session: Option<Arc<str>>,
        headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<reqwest::Request, GatewayError> {
        let mut request = self
            .client
            .request(method, self.url.clone())
            .header(ACCEPT, "application/json, text/event-stream");
        for (name, value) in self.auth_headers.iter() {
            request = request.header(name.clone(), value.clone());
        }
        if let Some(session) = session {
            request = request.header(SESSION, session.as_ref());
        }
        for (name, value) in headers {
            request = request.header(name, value);
        }
        if let Some(body) = body {
            if sign && self.endpoint == Endpoint::ApplicationGateway {
                let token = self.signing_token_str().ok_or(GatewayError::Identity)?;
                let mut value = HeaderValue::from_str(&signature(token, &body)?)
                    .map_err(|_| GatewayError::Protocol)?;
                value.set_sensitive(true);
                request = request.header(SIGNATURE, value);
            }
            request = request.header(CONTENT_TYPE, "application/json").body(body);
        }
        request.build().map_err(|_| GatewayError::Transport)
    }

    /// Sends one request and refuses only rate limits and credential failures, so the
    /// caller can read the body of any other status.
    async fn send_raw(
        &self,
        method: Method,
        body: Option<Vec<u8>>,
        sign: bool,
        session: Option<Arc<str>>,
        headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<Response, GatewayError> {
        let request = self.build_request(method, body, sign, session, headers)?;
        let response = self
            .client
            .execute(request)
            .await
            .map_err(|_| GatewayError::Transport)?;
        self.last_status
            .store(response.status().as_u16(), Ordering::Relaxed);
        let www: Vec<String> = response
            .headers()
            .get_all(WWW_AUTHENTICATE)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .filter(|value| {
                !self
                    .secrets()
                    .iter()
                    .any(|secret| value.contains(secret.as_str()))
            })
            .map(str::to_owned)
            .collect();
        *self
            .last_www_authenticate
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = www;
        match response.status() {
            StatusCode::TOO_MANY_REQUESTS => Err(GatewayError::RateLimited(retry_after(&response))),
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Err(GatewayError::Identity),
            _ => Ok(response),
        }
    }
}

fn response_result<T: DeserializeOwned>(
    reply: StreamableHttpPostResponse,
    mode: ResponseMode,
) -> Result<T, GatewayError> {
    let StreamableHttpPostResponse::Json(message, _) = reply else {
        return Err(GatewayError::Protocol);
    };
    match message {
        JsonRpcMessage::Response(response) => serde_json::to_value(response.result)
            .and_then(serde_json::from_value)
            .map_err(|_| GatewayError::Protocol),
        JsonRpcMessage::Error(error) if matches!(mode, ResponseMode::TaskRpc) => {
            match error.error.code.0 {
                -32602 => Err(GatewayError::TaskNotFound),
                code => Err(GatewayError::TaskRpc(code)),
            }
        }
        JsonRpcMessage::Error(_) => Err(GatewayError::Rpc),
        _ => Err(GatewayError::Protocol),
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

pub(super) fn client_builder() -> reqwest::ClientBuilder {
    Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
}

fn parse_http_url(raw: &str) -> Result<Url, GatewayError> {
    let url = Url::parse(raw).map_err(|_| GatewayError::Address)?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || url.host().is_none()
    {
        return Err(GatewayError::Address);
    }
    Ok(url)
}

/// Validates an operator-configured platform MCP endpoint URL (`http` or `https`,
/// without userinfo or fragment) and returns its canonical string form.
pub fn parse_platform_url(raw: &str) -> Result<String, GatewayError> {
    parse_http_url(raw).map(String::from)
}

/// Parses an `http` or `https` URL with no userinfo and a DNS domain host (never an IP
/// literal), returning the lowercase host with a single trailing dot removed.
#[must_use]
pub fn http_domain_host(raw: &str) -> Option<String> {
    let url = Url::parse(raw).ok()?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return None;
    }
    let Host::Domain(host) = url.host()? else {
        return None;
    };
    let normalized = host.to_ascii_lowercase();
    let trimmed = normalized.strip_suffix('.').unwrap_or(&normalized);
    Some(trimmed.to_owned())
}

fn loopback(address: std::net::IpAddr) -> bool {
    match address {
        std::net::IpAddr::V4(ip) => ip.is_loopback(),
        std::net::IpAddr::V6(ip) => {
            ip.is_loopback() || ip.to_ipv4_mapped().is_some_and(|ip| ip.is_loopback())
        }
    }
}

pub(super) fn validate_addresses(
    endpoint: Endpoint,
    scheme: &str,
    addresses: &[SocketAddr],
) -> Result<(), GatewayError> {
    let all_private = addresses
        .iter()
        .all(|address| private_unicast(address.ip()));
    let all_private_or_loopback = addresses
        .iter()
        .all(|address| private_unicast(address.ip()) || loopback(address.ip()));
    let all_public = addresses.iter().all(|address| public_unicast(address.ip()));
    let public_https = scheme == "https" && all_public;
    let allowed = match endpoint {
        Endpoint::ApplicationGateway => all_private || public_https,
        Endpoint::External => public_https,
        Endpoint::Platform => {
            (matches!(scheme, "http" | "https") && all_private_or_loopback) || public_https
        }
    };
    if addresses.is_empty() || !allowed {
        return Err(GatewayError::Address);
    }
    Ok(())
}

fn signature(token: &str, body: &[u8]) -> Result<String, GatewayError> {
    let mut hmac =
        Hmac::<Sha256>::new_from_slice(token.as_bytes()).map_err(|_| GatewayError::Identity)?;
    hmac.update(DOMAIN);
    hmac.update(body);
    Ok(hex::encode(hmac.finalize().into_bytes()))
}

// A server's Retry-After holds back every run that shares its limit, so one bad value must
// not stall them for longer than a few minutes.
const MAX_RETRY_AFTER: Duration = Duration::from_mins(5);

fn retry_after(response: &Response) -> Option<Duration> {
    let value = response.headers().get(RETRY_AFTER)?.to_str().ok()?;
    let delay = value
        .parse::<u64>()
        .ok()
        .map(Duration::from_secs)
        .or_else(|| {
            let date = httpdate::parse_http_date(value).ok()?;
            Some(date.duration_since(SystemTime::now()).unwrap_or_default())
        })?;
    Some(delay.min(MAX_RETRY_AFTER))
}

async fn read_response(
    mut response: Response,
    id: &Value,
    remaining: &mut usize,
    notices: &Notices,
    mode: ResponseMode,
) -> Result<Value, GatewayError> {
    let content_type = response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .ok_or(GatewayError::Protocol)?;
    let sse = match content_type.trim() {
        "text/event-stream" => true,
        "application/json" => false,
        _ => return Err(GatewayError::Protocol),
    };
    let mut body = Vec::new();
    let mut event = Vec::new();
    let mut skip_lf = false;
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| GatewayError::Transport)?
    {
        *remaining = remaining
            .checked_sub(chunk.len())
            .ok_or(GatewayError::Limit)?;
        if !sse {
            body.extend_from_slice(&chunk);
            continue;
        }
        for &byte in &chunk {
            if byte == b'\n' && std::mem::take(&mut skip_lf) {
                continue;
            }
            skip_lf = byte == b'\r';
            if matches!(byte, b'\r' | b'\n') {
                if body.is_empty() && !event.is_empty() {
                    let parsed = parse_value(&event, id, notices, mode)?;
                    event.clear();
                    if let Some(message) = parsed {
                        return Ok(message);
                    }
                } else if let Some(data) = body.strip_prefix(b"data:") {
                    event.extend_from_slice(data.strip_prefix(b" ").unwrap_or(data));
                    event.push(b'\n');
                }
                body.clear();
            } else {
                body.push(byte);
            }
        }
    }
    if sse {
        return Err(GatewayError::Transport);
    }
    parse_value(&body, id, notices, mode)?.ok_or(GatewayError::Protocol)
}

fn withhold_echoes(value: &Value, secrets: &[Zeroizing<String>]) -> Result<(), GatewayError> {
    let normalized =
        Zeroizing::new(serde_json::to_string(value).map_err(|_| GatewayError::Protocol)?);
    for secret in secrets.iter().filter(|secret| !secret.is_empty()) {
        let escaped = Zeroizing::new(
            serde_json::to_string(secret.as_str()).map_err(|_| GatewayError::Protocol)?,
        );
        if normalized.contains(&escaped[1..escaped.len() - 1]) {
            return Err(GatewayError::ResponseWithheld);
        }
    }
    Ok(())
}

/// One validated JSON-RPC response for `id`, or `None` for a notification or blank event.
fn parse_value(
    body: &[u8],
    id: &Value,
    notices: &Notices,
    mode: ResponseMode,
) -> Result<Option<Value>, GatewayError> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(None);
    }
    let value: Value = serde_json::from_slice(body).map_err(|_| GatewayError::Protocol)?;
    if value["jsonrpc"] != "2.0" {
        return Err(GatewayError::Protocol);
    }
    if value.get("id").is_none() && value["method"].is_string() {
        if !mode.advertises_tasks() || value["method"] != "notifications/progress" {
            notices.record(&value);
        }
        return Ok(None);
    }
    if &value["id"] != id {
        return Err(GatewayError::Protocol);
    }
    if value.get("error").is_some() == value.get("result").is_some() {
        return Err(GatewayError::Protocol);
    }
    if notices.secrets.iter().any(|secret| !secret.is_empty()) {
        // Keep bearer checks unchanged. Header credentials protect discovery,
        // task metadata and elicitation, but do not scan completed tool output.
        let result = &value["result"];
        let checked = match mode {
            ResponseMode::ToolCall | ResponseMode::Round { .. }
                if notices.header_auth
                    && !matches!(
                        result["resultType"].as_str(),
                        Some("task" | "input_required")
                    ) =>
            {
                &Value::Null
            }
            ResponseMode::TaskRpc if notices.header_auth && result["status"] == "completed" => {
                &result["statusMessage"]
            }
            _ => &value,
        };
        if !checked.is_null() {
            withhold_echoes(checked, &notices.secrets)?;
        }
    }
    match value
        .get("result")
        .and_then(|result| result.get("resultType"))
    {
        None => Ok(Some(value)),
        Some(kind) if kind == "complete" => Ok(Some(value)),
        Some(kind)
            if kind == "input_required"
                && matches!(mode, ResponseMode::Round { elicits: true, .. }) =>
        {
            Ok(Some(value))
        }
        Some(kind) if kind == "task" && matches!(mode, ResponseMode::Round { tasks: true, .. }) => {
            Ok(Some(value))
        }
        Some(_) => Err(GatewayError::Protocol),
    }
}

#[cfg(test)]
mod response_tests {
    use super::*;

    fn secrets_of(values: &[&str]) -> Vec<Zeroizing<String>> {
        values
            .iter()
            .map(|value| Zeroizing::new((*value).to_owned()))
            .collect()
    }

    #[test]
    fn gateway_token_echo_is_not_an_identity_refusal() {
        let body = br#"{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"test\u002dtoken"}]}}"#;
        let error = parse_value(
            body,
            &Value::from(1),
            &Notices::new(secrets_of(&["test-token"]), false),
            ResponseMode::Standard,
        )
        .unwrap_err();
        assert!(matches!(error, GatewayError::ResponseWithheld));
        assert!(!format!("{error:?} {error}").contains("test-token"));
    }

    fn notify(notices: &Notices, method: &str, params: &Value) {
        let body =
            serde_json::to_vec(&json!({"jsonrpc":"2.0","method":method,"params":params})).unwrap();
        assert_eq!(
            parse_value(&body, &Value::from(1), notices, ResponseMode::Standard).unwrap(),
            None
        );
    }

    #[test]
    fn progress_counts_only_for_this_session_and_only_forward() {
        let notices = Notices::new(secrets_of(&["test-token"]), false);
        let latest = notices.progress.subscribe();
        let token = notices.progress_token.clone();
        let progress = |value: Value| json!({"progressToken": token, "progress": value});

        notify(
            &notices,
            "notifications/progress",
            &json!({"progressToken": "other", "progress": 5}),
        );
        assert_eq!(*latest.borrow(), None);
        notify(&notices, "notifications/progress", &progress(json!(-1)));
        assert_eq!(*latest.borrow(), None);
        let mut first = progress(json!(2));
        first["total"] = json!(10);
        first["message"] = json!("step\n\u{202E}two");
        notify(&notices, "notifications/progress", &first);
        notify(&notices, "notifications/progress", &progress(json!(1)));
        assert_eq!(
            *latest.borrow(),
            Some(Progress {
                progress: 2.0,
                total: Some(10.0),
                message: Some("step  two".into())
            })
        );
        let mut leak = progress(json!(3));
        leak["message"] = json!(format!("{} test-token", "x".repeat(300)));
        notify(&notices, "notifications/progress", &leak);
        assert_eq!(latest.borrow().as_ref().unwrap().message, None);
        let mut long = progress(json!(4));
        long["message"] = json!("é".repeat(300));
        notify(&notices, "notifications/progress", &long);
        let message = latest.borrow().as_ref().unwrap().message.clone().unwrap();
        assert_eq!(message.chars().count(), PROGRESS_MESSAGE_CHARS);
    }

    #[test]
    fn log_messages_are_counted_by_level_and_never_kept() {
        let notices = Notices::new(secrets_of(&["test-token"]), false);
        for level in ["error", "error", "info", "loud"] {
            notify(
                &notices,
                "notifications/message",
                &json!({"level": level, "logger": "db", "data": "test-token secret"}),
            );
        }
        let counts: Vec<_> = LOG_LEVELS
            .iter()
            .zip(&notices.logs)
            .map(|(level, count)| (*level, count.load(Ordering::Relaxed)))
            .filter(|(_, count)| *count > 0)
            .collect();
        assert_eq!(counts, [("info", 1), ("error", 2)]);
    }

    #[test]
    fn platform_endpoint_allows_private_and_public_https() {
        let loopback_v4: SocketAddr = "127.0.0.1:3000".parse().unwrap();
        let loopback_v6: SocketAddr = "[::1]:3000".parse().unwrap();
        let mapped_loopback: SocketAddr = "[::ffff:127.0.0.1]:3000".parse().unwrap();
        let private_v4: SocketAddr = "10.42.0.10:3000".parse().unwrap();
        let private_172: SocketAddr = "172.16.0.5:3000".parse().unwrap();
        let private_192: SocketAddr = "192.168.1.5:3000".parse().unwrap();
        let private_ula: SocketAddr = "[fd01::5]:3000".parse().unwrap();
        let public: SocketAddr = "8.8.8.8:443".parse().unwrap();

        for address in [
            loopback_v4,
            loopback_v6,
            mapped_loopback,
            private_v4,
            private_172,
            private_192,
            private_ula,
        ] {
            assert!(validate_addresses(Endpoint::Platform, "http", &[address]).is_ok());
            assert!(validate_addresses(Endpoint::Platform, "https", &[address]).is_ok());
            assert!(validate_addresses(Endpoint::Platform, "ftp", &[address]).is_err());
        }

        assert!(validate_addresses(Endpoint::Platform, "https", &[public]).is_ok());
        assert!(validate_addresses(Endpoint::Platform, "http", &[public]).is_err());
        assert!(validate_addresses(Endpoint::Platform, "https", &[]).is_err());
        assert!(validate_addresses(Endpoint::Platform, "https", &[private_v4, public]).is_err());
        assert!(validate_addresses(Endpoint::Platform, "https", &[loopback_v4, public]).is_err());

        for disallowed in [
            "169.254.169.254:80",
            "[fd00:ec2::254]:80",
            "0.0.0.0:3000",
            "[::]:3000",
        ] {
            let address: SocketAddr = disallowed.parse().unwrap();
            assert!(validate_addresses(Endpoint::Platform, "http", &[address]).is_err());
            assert!(validate_addresses(Endpoint::Platform, "https", &[address]).is_err());
        }

        assert!(validate_addresses(Endpoint::ApplicationGateway, "http", &[loopback_v4]).is_err());
        assert!(validate_addresses(Endpoint::External, "https", &[loopback_v4]).is_err());
    }

    #[test]
    fn optional_auth_omits_bearer_and_does_not_withhold_response() {
        let url = Url::parse("http://127.0.0.1:3000/mcp").unwrap();
        let build_post = |session: &Session| {
            session
                .transport
                .build_request(
                    Method::POST,
                    Some(b"{}".to_vec()),
                    true,
                    None,
                    HashMap::new(),
                )
                .unwrap()
        };

        for auth in [SessionAuth::None, SessionAuth::Bearer("")] {
            let session =
                Session::with_auth(Endpoint::Platform, Client::new(), url.clone(), auth, 1024)
                    .unwrap();
            let request = build_post(&session);
            assert!(request.headers().get(AUTHORIZATION).is_none());
            assert!(request.headers().get(SIGNATURE).is_none());
        }

        let authed = Session::with_auth(
            Endpoint::Platform,
            Client::new(),
            url.clone(),
            SessionAuth::Bearer("platform-secret"),
            1024,
        )
        .unwrap();
        let authed_request = build_post(&authed);
        assert_eq!(
            authed_request.headers().get(AUTHORIZATION).unwrap(),
            "Bearer platform-secret"
        );
        assert!(authed_request.headers().get(SIGNATURE).is_none());

        assert!(matches!(
            Session::with_auth(
                Endpoint::ApplicationGateway,
                Client::new(),
                url,
                SessionAuth::None,
                1024
            ),
            Err(GatewayError::Identity)
        ));

        let body =
            br#"{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"hello"}]}}"#;
        let notices = Notices::new(Vec::new(), false);
        for secrets in [Vec::new(), secrets_of(&[""])] {
            let parsed = parse_value(
                body,
                &Value::from(1),
                &Notices::new(secrets, false),
                ResponseMode::Standard,
            );
            assert!(parsed.unwrap().is_some());
        }
        let echo = br#"{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"platform-secret"}]}}"#;
        let err = parse_value(
            echo,
            &Value::from(1),
            &Notices::new(secrets_of(&["platform-secret"]), false),
            ResponseMode::Standard,
        );
        assert!(matches!(err, Err(GatewayError::ResponseWithheld)));
        let progress_body = serde_json::to_vec(&json!({
            "jsonrpc": "2.0", "method": "notifications/progress",
            "params": {"progressToken": notices.progress_token, "progress": 1, "message": "scraping"}
        }))
        .unwrap();
        assert_eq!(
            parse_value(
                &progress_body,
                &Value::from(1),
                &notices,
                ResponseMode::Standard
            )
            .unwrap(),
            None
        );
        assert_eq!(
            notices
                .progress
                .borrow()
                .as_ref()
                .unwrap()
                .message
                .as_deref(),
            Some("scraping")
        );
    }

    #[test]
    fn external_none_and_secret_headers_auth_and_withholding() {
        let url = Url::parse("https://mcp.example/mcp").unwrap();
        let build_post = |session: &Session| {
            session
                .transport
                .build_request(
                    Method::POST,
                    Some(b"{}".to_vec()),
                    true,
                    None,
                    HashMap::new(),
                )
                .unwrap()
        };
        let external_none = Session::with_auth(
            Endpoint::External,
            Client::new(),
            url.clone(),
            SessionAuth::None,
            1024,
        )
        .unwrap();
        assert!(
            build_post(&external_none)
                .headers()
                .get(AUTHORIZATION)
                .is_none()
        );

        let custom_headers = [
            SecretHeader {
                name: "X-API-Key".into(),
                value: Zeroizing::new("secret-api-key-99".into()),
            },
            SecretHeader {
                name: "Authorization".into(),
                value: Zeroizing::new("Bearer shared-key-42".into()),
            },
        ];
        let external_headers = Session::with_auth(
            Endpoint::External,
            Client::new(),
            url,
            SessionAuth::Headers(&custom_headers),
            1024,
        )
        .unwrap();
        let headers_request = build_post(&external_headers);
        assert_eq!(
            headers_request.headers().get("x-api-key").unwrap(),
            "secret-api-key-99"
        );
        assert_eq!(
            headers_request.headers().get(AUTHORIZATION).unwrap(),
            "Bearer shared-key-42"
        );
        let notices = &external_headers.transport.notices;
        let progress = notices.progress.subscribe();
        notify(
            notices,
            "notifications/progress",
            &json!({"progressToken": notices.progress_token, "progress": 1, "message": "secret-api-key-99"}),
        );
        assert_eq!(progress.borrow().as_ref().unwrap().message, None);
        let task = br#"{"jsonrpc":"2.0","id":1,"result":{"status":"completed","statusMessage":"shared-key-42"}}"#;
        assert!(matches!(
            parse_value(task, &Value::from(1), notices, ResponseMode::TaskRpc),
            Err(GatewayError::ResponseWithheld)
        ));
        for leaked in [
            br#"{"jsonrpc":"2.0","id":1,"result":{"tools":[{"name":"leaked secret-api-key-99"}]}}"#
                .as_slice(),
            br#"{"jsonrpc":"2.0","id":1,"result":{"tools":[{"name":"leaked shared-key-42"}]}}"#
                .as_slice(),
        ] {
            assert!(matches!(
                parse_value(
                    leaked,
                    &Value::from(1),
                    &external_headers.transport.notices,
                    ResponseMode::Standard
                ),
                Err(GatewayError::ResponseWithheld)
            ));
        }
    }

    #[tokio::test]
    async fn platform_endpoint_refuses_signing_tasks_and_elicitation() {
        let url = Url::parse("http://127.0.0.1:3000/mcp").unwrap();
        let mut session = Session::with_auth(
            Endpoint::Platform,
            Client::new(),
            url,
            SessionAuth::None,
            1024,
        )
        .unwrap();
        session.enable_tasks();
        session.answer_elicitation();
        session.modern = true;
        session.features = Features {
            tools: true,
            resources: false,
            prompts: false,
            tasks: true,
        };
        assert!(!session.uses_tasks());
        assert!(!session.elicits());
        assert!(matches!(
            session
                .rpc_signed::<Value>(json!({}), &CallSigner::fixture(), json!({}))
                .await,
            Err(GatewayError::Policy)
        ));
    }
}
