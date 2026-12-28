use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicU16, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime},
};

use futures_util::stream::BoxStream;
use hmac::{Hmac, KeyInit, Mac};
use reqwest::{
    Client, Method, Response, StatusCode,
    header::{
        ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderName, HeaderValue, RETRY_AFTER, WWW_AUTHENTICATE,
    },
};
use rmcp::{
    model::{ClientJsonRpcMessage, ClientRequest, JsonRpcMessage},
    transport::streamable_http_client::{
        SseError, StreamableHttpClient, StreamableHttpError, StreamableHttpPostResponse,
    },
};
use serde_json::Value;
use sha2::Sha256;
use url::Url;
use zeroize::Zeroizing;

use super::{
    Endpoint, Features, GatewayError, ResponseMode, Session, SessionAuth, notices::Notices,
    response::read_response,
};
use crate::mcp::headers::{redacted_secrets, validate_secret_headers};

pub(super) const DOMAIN: &[u8] = b"patina/gateway/fenced-v1\n";
pub(super) const SIGNATURE: &str = "x-patina-signature";
pub(super) const SESSION: &str = "mcp-session-id";

#[derive(Clone)]
pub(super) struct PinnedClient {
    pub(super) endpoint: Endpoint,
    client: Client,
    pub(super) url: Url,
    signing_token: Option<Arc<Zeroizing<String>>>,
    auth_headers: Arc<Vec<(HeaderName, HeaderValue)>>,
    pub(super) remaining: Arc<AtomicUsize>,
    pub(super) notices: Arc<Notices>,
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

impl Session {
    pub(super) fn with_auth(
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
                notices: Arc::new(Notices::new(secrets)),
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

    pub(in crate::mcp) fn last_http_reply(&self) -> (Option<u16>, Vec<String>) {
        let status = self.transport.last_status.load(Ordering::Relaxed);
        let www = self
            .transport
            .last_www_authenticate
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        ((status != 0).then_some(status), www)
    }
}

impl PinnedClient {
    pub(super) async fn post_body(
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

    pub(super) fn build_request(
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
    pub(super) async fn send_raw(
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

pub(super) fn signature(token: &str, body: &[u8]) -> Result<String, GatewayError> {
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
