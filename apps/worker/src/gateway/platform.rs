// file-length-exemption: Firecrawl text and screenshot paths enforce the same URL policy for web_fetch.
use std::{
    fmt::{self, Write as _},
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use patina_contracts::is_model_provider_host;
use patina_execution::{MAX_RUN_RESULT_BYTES, network::public_unicast};
use patina_tools::{
    CatalogError, Definition, DispatchContext, DispatchOutcome, ResultBudget, ToolOutput,
    mcp::{self, DiscoveredTool, Endpoint, GatewayError, Session},
};
use rmcp::model::CallToolResult;
use serde_json::{Map, Value, json};
use thiserror::Error;
use tokio::{
    sync::Mutex as AsyncMutex,
    time::{Instant, timeout_at},
};
use zeroize::Zeroizing;

use self::validated_image::ValidatedImage;
use super::{ServerLimit, close, fit_result, gateway_failure};

pub(crate) const SERVER_NAME: &str = "firecrawl";
pub(crate) const DEFAULT_MAX_CONCURRENCY: usize = 4;
pub(crate) const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);

const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(10);
const PRIMARY_TOOL: &str = "firecrawl_scrape";
const FALLBACK_TOOL: &str = "scrape";
// Without the `mcp_` prefix every gateway and external MCP tool name carries, so an
// application server named `firecrawl` can never collide with it.
pub(crate) const MODEL_TOOL_NAME: &str = "web_fetch";
const SCREENSHOT_RESPONSE_LIMIT: usize = 4 * 1024 * 1024;
const MIN_VISIBLE_TEXT_CHARS: usize = 40;
const MIN_PDF_VISIBLE_CHARS_PER_PAGE: u64 = 20;
const REDIRECT_BLOCKED_MESSAGE: &str = "Scraped page redirected outside allowed domains.";
const PRIVATE_ADDRESS_MESSAGE: &str = "The URL does not resolve to a public internet address.";
const NO_VISION_MESSAGE: &str = "This page or file has no extractable text (it appears to be an \
    image or scanned document), and the active model does not support image input.";
const FALLBACK_FAILED_MESSAGE: &str =
    "The page has no extractable text and could not be rendered as an image.";
const INTERNAL_SUFFIXES: [&str; 8] = [
    ".localhost",
    ".local",
    ".internal",
    ".lan",
    ".home.arpa",
    ".intranet",
    ".corp",
    ".private",
];

#[derive(Debug, Error, PartialEq, Eq)]
pub(crate) enum PlatformConfigError {
    #[error("platform MCP URL must be an http or https URL without userinfo or fragment")]
    Url,
    #[error("platform MCP bearer token is not a valid HTTP header value")]
    Token,
    #[error("platform MCP max concurrency must be at least 1")]
    MaxConcurrency,
    #[error("platform MCP timeout must be greater than zero")]
    Timeout,
}

/// Operator configuration for the platform Firecrawl MCP server.
///
/// Populated from worker environment variables: `WORKER_FIRECRAWL_MCP_URL`,
/// `WORKER_FIRECRAWL_MCP_TOKEN`, `WORKER_FIRECRAWL_MCP_MAX_CONCURRENCY`, and
/// `WORKER_FIRECRAWL_MCP_TIMEOUT_SECONDS`.
#[derive(Clone)]
pub(crate) struct PlatformMcpConfig {
    url: String,
    token: Option<Zeroizing<String>>,
    max_concurrency: usize,
    timeout: Duration,
}

impl fmt::Debug for PlatformMcpConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PlatformMcpConfig")
            .field("url", &self.url)
            .field("has_token", &self.token.is_some())
            .field("max_concurrency", &self.max_concurrency)
            .field("timeout", &self.timeout)
            .finish()
    }
}

impl PlatformMcpConfig {
    pub(crate) fn new(
        url: &str,
        token: Option<Zeroizing<String>>,
        max_concurrency: Option<usize>,
        timeout: Option<Duration>,
    ) -> Result<Self, PlatformConfigError> {
        let url = mcp::parse_platform_url(url).map_err(|_| PlatformConfigError::Url)?;
        let token = token
            .filter(|value| !value.is_empty())
            .map(|token| {
                if token.bytes().all(|byte| (0x21..=0x7e).contains(&byte)) {
                    Ok(token)
                } else {
                    Err(PlatformConfigError::Token)
                }
            })
            .transpose()?;
        let max_concurrency = max_concurrency.unwrap_or(DEFAULT_MAX_CONCURRENCY);
        if max_concurrency == 0 {
            return Err(PlatformConfigError::MaxConcurrency);
        }
        let timeout = timeout.unwrap_or(DEFAULT_TIMEOUT);
        if timeout.is_zero() {
            return Err(PlatformConfigError::Timeout);
        }
        Ok(Self {
            url,
            token,
            max_concurrency,
            timeout,
        })
    }

    #[must_use]
    pub(crate) fn url(&self) -> &str {
        &self.url
    }

    #[must_use]
    pub(crate) fn token(&self) -> Option<&str> {
        self.token.as_deref().map(String::as_str)
    }

    #[must_use]
    pub(crate) fn max_concurrency(&self) -> usize {
        self.max_concurrency
    }

    #[must_use]
    pub(crate) fn timeout(&self) -> Duration {
        self.timeout
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PlatformUnavailable {
    DiscoveryFailed,
    ScrapeToolAbsent,
}

impl fmt::Display for PlatformUnavailable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DiscoveryFailed => f.write_str("platform MCP discovery failed"),
            Self::ScrapeToolAbsent => f.write_str("platform MCP server did not expose scrape tool"),
        }
    }
}

pub(crate) enum PlatformPreparation<'a> {
    Unavailable(PlatformUnavailable),
    Ready(PlatformTools<'a>),
}

struct DiscoveredScrape {
    model_name: String,
    original_name: String,
    definition: DiscoveredTool,
}

/// Worker-scoped client state for the operator-configured platform Firecrawl MCP server.
pub(crate) struct PlatformServer {
    config: PlatformMcpConfig,
    limit: Arc<ServerLimit>,
    cached: Mutex<Option<Arc<DiscoveredScrape>>>,
    discovering: AsyncMutex<()>,
}

impl PlatformServer {
    #[must_use]
    pub(crate) fn new(config: PlatformMcpConfig) -> Self {
        let limit = Arc::new(ServerLimit::new(config.max_concurrency()));
        Self {
            config,
            limit,
            cached: Mutex::new(None),
            discovering: AsyncMutex::new(()),
        }
    }

    /// Prepares the platform scrape tool for one run. Fails open when discovery fails or the
    /// scrape tool is absent, returning `PlatformPreparation::Unavailable`.
    pub(crate) async fn prepare<'a>(
        &'a self,
        allowed_domains: &'a [String],
        deadline: impl Into<Option<Instant>>,
        image_input: bool,
    ) -> PlatformPreparation<'a> {
        let deadline = deadline.into();
        if let Some(tool) = self.cached_tool() {
            return PlatformPreparation::Ready(PlatformTools {
                server: self,
                allowed_domains,
                deadline,
                tool,
                image_input,
            });
        }
        let budget = crate::gateway::call_deadline(deadline, DISCOVERY_TIMEOUT);
        let Ok(_guard) = timeout_at(budget, self.discovering.lock()).await else {
            return PlatformPreparation::Unavailable(PlatformUnavailable::DiscoveryFailed);
        };
        if let Some(tool) = self.cached_tool() {
            return PlatformPreparation::Ready(PlatformTools {
                server: self,
                allowed_domains,
                deadline,
                tool,
                image_input,
            });
        }
        match self.limit.run(budget, discover_scrape(&self.config)).await {
            Ok(Some(scrape)) => {
                let tool = Arc::new(scrape);
                *self.cached.lock().unwrap_or_else(PoisonError::into_inner) =
                    Some(Arc::clone(&tool));
                PlatformPreparation::Ready(PlatformTools {
                    server: self,
                    allowed_domains,
                    deadline,
                    tool,
                    image_input,
                })
            }
            Ok(None) => PlatformPreparation::Unavailable(PlatformUnavailable::ScrapeToolAbsent),
            Err(_) => PlatformPreparation::Unavailable(PlatformUnavailable::DiscoveryFailed),
        }
    }

    fn cached_tool(&self) -> Option<Arc<DiscoveredScrape>> {
        self.cached
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn invalidate(&self, stale: &Arc<DiscoveredScrape>) {
        let mut cached = self.cached.lock().unwrap_or_else(PoisonError::into_inner);
        if cached
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, stale))
        {
            *cached = None;
        }
    }
}

/// Per-run handle exposing the platform Firecrawl scrape tool with URL and redirect enforcement.
pub(crate) struct PlatformTools<'a> {
    server: &'a PlatformServer,
    allowed_domains: &'a [String],
    deadline: Option<Instant>,
    tool: Arc<DiscoveredScrape>,
    image_input: bool,
}

enum ScrapeCallOutcome {
    Rendered(String),
    ToolError(CallToolResult),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FallbackReason {
    DirectImage,
    ScannedPdf,
    EmptyPage,
}

impl FallbackReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::DirectImage => "direct_image",
            Self::ScannedPdf => "scanned_pdf",
            Self::EmptyPage => "empty_page",
        }
    }
}

pub(crate) fn definition() -> Result<Definition, CatalogError> {
    Definition::new(
        MODEL_TOOL_NAME.into(),
        "Read a public web page or document at an HTTP or HTTPS URL. Returns extracted content when available.".into(),
        scrape_input_schema(),
        false,
        ResultBudget::new(mcp::MODEL_BYTES, 128)?,
    )
}

impl PlatformTools<'_> {
    #[must_use]
    pub(crate) fn offers(&self, name: &str) -> bool {
        name == self.tool.model_name
    }

    #[must_use]
    pub(crate) fn permits(&self, name: &str, input: &Value) -> bool {
        self.offers(name)
            && input
                .get("url")
                .and_then(Value::as_str)
                .is_some_and(|url| url_allowed(url, self.allowed_domains))
    }

    pub(crate) async fn dispatch(
        &self,
        name: &str,
        input: &Value,
        context: &DispatchContext<'_>,
        workspace: Option<&patina_worker::box_tools::BoxTools<'_>>,
    ) -> DispatchOutcome {
        if !self.permits(name, input) {
            return DispatchOutcome::Rejected;
        }
        let url = input.get("url").and_then(Value::as_str).unwrap_or_default();
        if !resolves_publicly(url).await {
            return DispatchOutcome::Failed(ToolOutput::text(
                PRIVATE_ADDRESS_MESSAGE.to_owned(),
                None,
            ));
        }
        let Some(arguments) = scrape_arguments(input) else {
            return gateway_failure(&GatewayError::Protocol);
        };
        let deadline = crate::gateway::call_deadline(self.deadline, self.server.config.timeout());
        let response_limit = if workspace.is_some() {
            MAX_RUN_RESULT_BYTES + mcp::RESULT_BYTES
        } else {
            mcp::RESULT_BYTES
        };
        let result = tokio::select! {
            biased;
            () = context.cancellation().cancelled() => return DispatchOutcome::Rejected,
            result = Box::pin(self.server.limit.run(
                deadline,
                self.call_firecrawl(&arguments, context, response_limit, true),
            )) => result,
        };
        if context.cancellation().is_cancelled() {
            return DispatchOutcome::Rejected;
        }
        match result {
            Ok(ScrapeCallOutcome::Rendered(rendered)) => {
                if !rendered_response_allowed(&rendered, self.allowed_domains) {
                    return DispatchOutcome::Failed(ToolOutput::text(
                        REDIRECT_BLOCKED_MESSAGE.to_owned(),
                        None,
                    ));
                }
                if let Some(doc) = extract_firecrawl_document(&rendered)
                    && let Some(reason) = detect_document_fallback(&doc)
                {
                    if !self.image_input {
                        return DispatchOutcome::Succeeded(ToolOutput::text(
                            NO_VISION_MESSAGE.to_owned(),
                            None,
                        ));
                    }
                    return self
                        .run_visual_fallback(url, input, reason, Some(&doc), deadline, context)
                        .await;
                }
                fit_result(rendered, context, workspace).await
            }
            Ok(ScrapeCallOutcome::ToolError(error_result)) => {
                if let Some(reason) = detect_error_fallback(&error_result) {
                    if !self.image_input {
                        return DispatchOutcome::Failed(ToolOutput::text(
                            NO_VISION_MESSAGE.to_owned(),
                            None,
                        ));
                    }
                    return self
                        .run_visual_fallback(url, input, reason, None, deadline, context)
                        .await;
                }
                gateway_failure(&GatewayError::Tool)
            }
            Err(error) => gateway_failure(&error),
        }
    }

    async fn run_visual_fallback(
        &self,
        url: &str,
        input: &Value,
        reason: FallbackReason,
        primary_doc: Option<&ScrapeDocument>,
        deadline: Instant,
        context: &DispatchContext<'_>,
    ) -> DispatchOutcome {
        let Some(arguments) = screenshot_arguments(input) else {
            return degraded_fallback(reason, "invalid_arguments", primary_doc.is_some());
        };
        let result = tokio::select! {
            biased;
            () = context.cancellation().cancelled() => return DispatchOutcome::Rejected,
            result = Box::pin(self.server.limit.run(
                deadline,
                self.call_firecrawl(&arguments, context, SCREENSHOT_RESPONSE_LIMIT, false),
            )) => result,
        };
        if context.cancellation().is_cancelled() {
            return DispatchOutcome::Rejected;
        }
        let rendered = match result {
            Ok(ScrapeCallOutcome::Rendered(rendered)) => rendered,
            Ok(ScrapeCallOutcome::ToolError(_)) => {
                return degraded_fallback(reason, "firecrawl_tool_error", primary_doc.is_some());
            }
            Err(_) => {
                return degraded_fallback(
                    reason,
                    "firecrawl_request_failed",
                    primary_doc.is_some(),
                );
            }
        };
        self.finish_visual_fallback(
            url,
            &rendered,
            reason,
            primary_doc,
            mcp::MODEL_BYTES.min(context.output_limit()),
        )
    }

    fn finish_visual_fallback(
        &self,
        url: &str,
        rendered: &str,
        reason: FallbackReason,
        primary_doc: Option<&ScrapeDocument>,
        caption_limit: usize,
    ) -> DispatchOutcome {
        let had_primary_success = primary_doc.is_some();
        if !rendered_response_allowed(rendered, self.allowed_domains) {
            tracing::debug!(
                reason = reason.as_str(),
                outcome = "redirect_blocked",
                "web_fetch visual fallback withheld off-domain redirect"
            );
            return DispatchOutcome::Failed(ToolOutput::text(
                REDIRECT_BLOCKED_MESSAGE.to_owned(),
                None,
            ));
        }
        let Some(screenshot_doc) = extract_firecrawl_document(rendered) else {
            return degraded_fallback(reason, "unparseable_response", had_primary_success);
        };
        if !self.allowed_domains.is_empty() && !screenshot_doc.has_allowed_url(self.allowed_domains)
        {
            tracing::debug!(
                reason = reason.as_str(),
                outcome = "missing_domain_metadata",
                "web_fetch visual fallback withheld response without domain metadata"
            );
            return DispatchOutcome::Failed(ToolOutput::text(
                REDIRECT_BLOCKED_MESSAGE.to_owned(),
                None,
            ));
        }
        if let Some(status) = screenshot_doc.status_code
            && !(200..300).contains(&status)
            && status != 304
        {
            return degraded_fallback(reason, "non_ok_status", had_primary_success);
        }
        let Some(raw_screenshot) = screenshot_doc.screenshot.as_deref() else {
            return degraded_fallback(reason, "missing_screenshot", had_primary_success);
        };
        let validated = match ValidatedImage::parse(raw_screenshot) {
            Ok(image) => image,
            Err(rejection) => {
                return degraded_fallback(reason, rejection.as_str(), had_primary_success);
            }
        };
        tracing::debug!(
            reason = reason.as_str(),
            outcome = "attached",
            "web_fetch visual fallback attached image"
        );
        let caption =
            build_visual_caption(url, reason, primary_doc, &screenshot_doc, caption_limit);
        DispatchOutcome::Succeeded(ToolOutput {
            model: caption,
            public_summary: None,
            images: vec![validated.into_tool_image()],
        })
    }

    async fn call_firecrawl(
        &self,
        arguments: &Value,
        context: &DispatchContext<'_>,
        response_limit: usize,
        mark_sent: bool,
    ) -> Result<ScrapeCallOutcome, GatewayError> {
        let mut session = Session::connect_with_optional_token(
            Endpoint::Platform,
            self.server.config.url(),
            self.server.config.token(),
            mcp::DISCOVERY_BYTES,
        )
        .await?;
        session.initialize().await?;
        // Only the first call calls `mark_sent()`; its AtomicBool flips once per dispatch.
        if mark_sent {
            if !context.mark_sent() {
                close(session).await;
                return Err(GatewayError::Transport);
            }
        } else if context.cancellation().is_cancelled() {
            close(session).await;
            return Err(GatewayError::Transport);
        }
        let raw = session
            .call_tool(
                &self.tool.original_name,
                arguments,
                Value::Null,
                response_limit,
            )
            .await;
        close(session).await;
        let result = match raw {
            Ok(result) => result,
            Err(error) => {
                if matches!(error, GatewayError::Protocol | GatewayError::Rpc) {
                    self.server.invalidate(&self.tool);
                }
                return Err(error);
            }
        };
        if result.is_error == Some(true) {
            return Ok(ScrapeCallOutcome::ToolError(result));
        }
        match mcp::render_result(result, self.tool.definition.output_schema.as_ref()) {
            Ok(rendered) => Ok(ScrapeCallOutcome::Rendered(rendered)),
            Err(error) => {
                if matches!(error, GatewayError::Schema | GatewayError::Protocol) {
                    self.server.invalidate(&self.tool);
                }
                Err(error)
            }
        }
    }
}

fn degraded_fallback(
    reason: FallbackReason,
    outcome_label: &'static str,
    had_primary_success: bool,
) -> DispatchOutcome {
    tracing::debug!(
        reason = reason.as_str(),
        outcome = outcome_label,
        "web_fetch visual fallback degraded to text"
    );
    let output = ToolOutput::text(FALLBACK_FAILED_MESSAGE.to_owned(), None);
    if had_primary_success {
        DispatchOutcome::Succeeded(output)
    } else {
        DispatchOutcome::Failed(output)
    }
}

async fn discover_scrape(
    config: &PlatformMcpConfig,
) -> Result<Option<DiscoveredScrape>, GatewayError> {
    let mut session = Session::connect_with_optional_token(
        Endpoint::Platform,
        config.url(),
        config.token(),
        mcp::DISCOVERY_BYTES,
    )
    .await?;
    session.initialize().await?;
    let discovered = session.discover(SERVER_NAME).await;
    close(session).await;
    select_scrape_tool(discovered?)
}

fn select_scrape_tool(
    discovered: Vec<(String, Value)>,
) -> Result<Option<DiscoveredScrape>, GatewayError> {
    let mut fallback = None;
    let mut selected = None;
    for (name, value) in discovered {
        if name == PRIMARY_TOOL {
            selected = Some((name, value));
            break;
        }
        if name == FALLBACK_TOOL && fallback.is_none() {
            fallback = Some((name, value));
        }
    }
    let Some((original_name, value)) = selected.or(fallback) else {
        return Ok(None);
    };
    let definition: DiscoveredTool =
        serde_json::from_value(value).map_err(|_| GatewayError::Schema)?;
    let model_name = MODEL_TOOL_NAME.to_owned();
    Ok(Some(DiscoveredScrape {
        model_name,
        original_name,
        definition,
    }))
}

// Firecrawl resolves the name again, so this cannot stop DNS rebinding; the
// boundary is deploy/firecrawl/egress.nft. It turns away names that already
// point inside before a page fetch is spent on them.
async fn resolves_publicly(raw: &str) -> bool {
    let Some(host) = mcp::http_domain_host(raw) else {
        return false;
    };
    let Ok(addresses) = tokio::net::lookup_host((host.as_str(), 443)).await else {
        return false;
    };
    let mut any = false;
    for address in addresses {
        if !public_unicast(address.ip()) {
            return false;
        }
        any = true;
    }
    any
}

#[must_use]
pub(crate) fn url_allowed(raw: &str, allowed_domains: &[String]) -> bool {
    let Some(host) = mcp::http_domain_host(raw) else {
        return false;
    };
    if host.is_empty() || host.split('.').any(str::is_empty) {
        return false;
    }
    if host == "localhost"
        || INTERNAL_SUFFIXES
            .iter()
            .any(|suffix| host.ends_with(suffix) || host == suffix[1..])
    {
        return false;
    }
    if !host.contains('.') {
        return false;
    }
    if is_model_provider_host(&host) {
        return false;
    }
    if allowed_domains.is_empty() {
        return true;
    }
    allowed_domains.iter().any(|domain| {
        normalize_domain(domain).is_some_and(|allowed| domain_matches(&host, &allowed))
    })
}

fn normalize_domain(domain: &str) -> Option<String> {
    let normalized = domain.trim().to_ascii_lowercase();
    let trimmed = normalized.strip_suffix('.').unwrap_or(&normalized);
    if trimmed.is_empty() || trimmed.split('.').any(str::is_empty) {
        return None;
    }
    Some(trimmed.to_owned())
}

fn domain_matches(host: &str, allowed: &str) -> bool {
    host == allowed
        || host
            .strip_suffix(allowed)
            .is_some_and(|prefix| prefix.ends_with('.'))
}

// Firecrawl's own scrape options can run page actions (clicks, scripts) and set
// headers, so the model only ever chooses the URL.
fn scrape_input_schema() -> Map<String, Value> {
    let Value::Object(schema) = json!({
        "type": "object",
        "properties": {
            "url": {"type": "string", "description": "The http or https URL of the page to read."}
        },
        "required": ["url"],
        "additionalProperties": false
    }) else {
        return Map::new();
    };
    schema
}

fn scrape_arguments(input: &Value) -> Option<Value> {
    let url = input.get("url")?.as_str()?;
    Some(json!({"url": url, "formats": ["markdown"], "onlyMainContent": true}))
}

fn screenshot_arguments(input: &Value) -> Option<Value> {
    let url = input.get("url")?.as_str()?;
    Some(json!({
        "url": url,
        "formats": ["screenshot"],
        "screenshotOptions": {
            "fullPage": true,
            "quality": 80,
            "viewport": { "width": 1280, "height": 1600 }
        }
    }))
}

struct ScrapeDocument {
    markdown: Option<String>,
    screenshot: Option<String>,
    status_code: Option<u64>,
    content_type: Option<String>,
    source_url: Option<String>,
    final_url: Option<String>,
    num_pages: Option<u64>,
    total_pages: Option<u64>,
}

impl ScrapeDocument {
    fn has_allowed_url(&self, allowed_domains: &[String]) -> bool {
        [self.final_url.as_deref(), self.source_url.as_deref()]
            .into_iter()
            .flatten()
            .any(|url| !url.is_empty() && url_allowed(url, allowed_domains))
    }
}

fn extract_firecrawl_document(rendered: &str) -> Option<ScrapeDocument> {
    let parsed: Value = serde_json::from_str(rendered).ok()?;
    match &parsed {
        Value::Object(map) => {
            let doc = map.get("data").and_then(Value::as_object).unwrap_or(map);
            Some(document_from_object(doc))
        }
        Value::Array(items) => {
            for item in items {
                if let Some(text) = item.get("text").and_then(Value::as_str)
                    && let Ok(Value::Object(map)) = serde_json::from_str::<Value>(text)
                {
                    let doc = map.get("data").and_then(Value::as_object).unwrap_or(&map);
                    return Some(document_from_object(doc));
                }
            }
            let mut joined = String::new();
            for item in items {
                if let Some(text) = item.get("text").and_then(Value::as_str) {
                    if !joined.is_empty() {
                        joined.push('\n');
                    }
                    joined.push_str(text);
                }
            }
            Some(ScrapeDocument {
                markdown: Some(joined),
                screenshot: None,
                status_code: None,
                content_type: None,
                source_url: None,
                final_url: None,
                num_pages: None,
                total_pages: None,
            })
        }
        _ => None,
    }
}

fn document_from_object(doc: &Map<String, Value>) -> ScrapeDocument {
    let metadata = doc.get("metadata").and_then(Value::as_object);
    let pdf_metadata = metadata
        .and_then(|meta| meta.get("pdfMetadata"))
        .and_then(Value::as_object)
        .or_else(|| doc.get("pdfMetadata").and_then(Value::as_object));
    let meta_str = |key: &str| {
        metadata
            .and_then(|meta| meta.get(key))
            .and_then(Value::as_str)
            .map(str::to_owned)
    };
    let meta_u64 = |key: &str| {
        metadata
            .and_then(|meta| meta.get(key))
            .and_then(Value::as_u64)
            .or_else(|| {
                pdf_metadata
                    .and_then(|meta| meta.get(key))
                    .and_then(Value::as_u64)
            })
    };
    ScrapeDocument {
        markdown: doc
            .get("markdown")
            .and_then(Value::as_str)
            .map(str::to_owned),
        screenshot: doc
            .get("screenshot")
            .and_then(Value::as_str)
            .map(str::to_owned),
        status_code: metadata
            .and_then(|meta| meta.get("statusCode"))
            .and_then(Value::as_u64),
        content_type: meta_str("contentType").or_else(|| {
            doc.get("contentType")
                .and_then(Value::as_str)
                .map(str::to_owned)
        }),
        source_url: meta_str("sourceURL"),
        final_url: meta_str("url"),
        num_pages: meta_u64("numPages"),
        total_pages: meta_u64("totalPages"),
    }
}

fn error_haystack(result: &CallToolResult) -> String {
    let mut out = String::new();
    for block in &result.content {
        if let Some(text) = block.as_text() {
            if !out.is_empty() {
                out.push('\n');
            }
            out.push_str(&text.text);
        }
    }
    if let Some(structured) = &result.structured_content {
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str(&structured.to_string());
    }
    out
}

fn detect_error_fallback(result: &CallToolResult) -> Option<FallbackReason> {
    let text = error_haystack(result);
    if text.contains("SCRAPE_UNSUPPORTED_FILE_ERROR")
        && text.to_ascii_lowercase().contains("image/")
    {
        return Some(FallbackReason::DirectImage);
    }
    if text.contains("SCRAPE_PDF_OCR_REQUIRED") {
        return Some(FallbackReason::ScannedPdf);
    }
    if text.contains("SCRAPE_ALL_ENGINES_FAILED")
        && (text.contains("Engines tried: [pdf]")
            || text.contains("Engines tried: [playwright, fetch]"))
    {
        return Some(FallbackReason::EmptyPage);
    }
    None
}

fn detect_document_fallback(doc: &ScrapeDocument) -> Option<FallbackReason> {
    if let Some(status) = doc.status_code
        && !(200..300).contains(&status)
        && status != 304
    {
        return None;
    }
    let content_type = doc.content_type.as_deref().map(|ct| {
        ct.split(';')
            .next()
            .unwrap_or(ct)
            .trim()
            .to_ascii_lowercase()
    });
    if matches!(
        content_type.as_deref(),
        Some("application/json" | "text/plain" | "text/csv" | "application/xml" | "text/xml")
    ) {
        return None;
    }
    if content_type
        .as_deref()
        .is_some_and(|ct| ct.starts_with("image/"))
    {
        return Some(FallbackReason::DirectImage);
    }
    let markdown = doc.markdown.as_deref().unwrap_or_default();
    let visible_chars = count_visible_text_chars(markdown);
    if content_type.as_deref() == Some("application/pdf") {
        let num_pages = doc.num_pages.or(doc.total_pages);
        let sparse_pages = num_pages.is_some_and(|pages| {
            pages >= 1
                && u64::try_from(visible_chars).unwrap_or(u64::MAX) / pages
                    < MIN_PDF_VISIBLE_CHARS_PER_PAGE
        });
        if visible_chars < MIN_VISIBLE_TEXT_CHARS || sparse_pages {
            return Some(FallbackReason::ScannedPdf);
        }
    }
    if markdown.trim().is_empty()
        || (visible_chars < MIN_VISIBLE_TEXT_CHARS && markdown.contains("!["))
    {
        return Some(FallbackReason::EmptyPage);
    }
    None
}

fn count_visible_text_chars(markdown: &str) -> usize {
    let without_images = strip_markdown_images(markdown);
    let without_urls = strip_bare_urls(&without_images);
    without_urls.chars().filter(|c| !c.is_whitespace()).count()
}

fn strip_markdown_images(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    let mut copy_from = 0;
    while i < bytes.len() {
        if bytes[i] == b'!'
            && bytes.get(i + 1) == Some(&b'[')
            && let Some(end) = markdown_image_end(bytes, i)
        {
            if let Some(prefix) = input.get(copy_from..i) {
                out.push_str(prefix);
            }
            i = end;
            copy_from = end;
            continue;
        }
        i += 1;
    }
    if let Some(tail) = input.get(copy_from..) {
        out.push_str(tail);
    }
    out
}

fn markdown_image_end(bytes: &[u8], start: usize) -> Option<usize> {
    let mut i = start + 2;
    let mut bracket_depth: usize = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => i += 2,
            b'[' => {
                bracket_depth += 1;
                i += 1;
            }
            b']' => {
                if bracket_depth == 0 {
                    break;
                }
                bracket_depth -= 1;
                i += 1;
            }
            _ => i += 1,
        }
    }
    if bytes.get(i) != Some(&b']') || bytes.get(i + 1) != Some(&b'(') {
        return None;
    }
    i += 2;
    let mut paren_depth: usize = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => i += 2,
            b'\n' | b'\r' => return None,
            b'(' => {
                paren_depth += 1;
                i += 1;
            }
            b')' => {
                if paren_depth == 0 {
                    return Some(i + 1);
                }
                paren_depth -= 1;
                i += 1;
            }
            _ => i += 1,
        }
    }
    None
}

fn strip_bare_urls(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while !rest.is_empty() {
        if rest.starts_with("http://") || rest.starts_with("https://") {
            let url_end = rest
                .find(|c: char| {
                    c.is_whitespace() || matches!(c, ')' | ']' | '>' | '"' | '\'' | '`')
                })
                .unwrap_or(rest.len());
            rest = &rest[url_end..];
            continue;
        }
        let next = [rest.find("http://"), rest.find("https://")]
            .into_iter()
            .flatten()
            .min();
        if let Some(offset) = next {
            out.push_str(&rest[..offset]);
            rest = &rest[offset..];
        } else {
            out.push_str(rest);
            break;
        }
    }
    out
}

fn build_visual_caption(
    requested_url: &str,
    reason: FallbackReason,
    primary_doc: Option<&ScrapeDocument>,
    screenshot_doc: &ScrapeDocument,
    limit: usize,
) -> String {
    let source_url = screenshot_doc
        .final_url
        .as_deref()
        .filter(|s| !s.is_empty())
        .or_else(|| {
            screenshot_doc
                .source_url
                .as_deref()
                .filter(|s| !s.is_empty())
        })
        .or_else(|| {
            primary_doc.and_then(|doc| {
                doc.final_url
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .or_else(|| doc.source_url.as_deref().filter(|s| !s.is_empty()))
            })
        })
        .unwrap_or(requested_url);
    let content_type = screenshot_doc
        .content_type
        .as_deref()
        .filter(|s| !s.is_empty())
        .or_else(|| {
            primary_doc.and_then(|doc| doc.content_type.as_deref().filter(|s| !s.is_empty()))
        });

    let mut caption = format!(
        "Rendered page image for {source_url} (no usable text layer; fallback: {}).",
        reason.as_str()
    );
    if let Some(ct) = content_type {
        let _ = write!(caption, "\nContent-Type: {ct}");
    }
    if let Some(rendered_pages) = screenshot_doc.num_pages.filter(|&n| n >= 1) {
        let total_pages = screenshot_doc
            .total_pages
            .or_else(|| primary_doc.and_then(|doc| doc.total_pages.or(doc.num_pages)))
            .unwrap_or(rendered_pages)
            .max(rendered_pages);
        let _ = write!(
            caption,
            "\nRendered pages 1..={rendered_pages} of {total_pages}."
        );
    }
    if let Some(partial) = primary_doc
        .and_then(|doc| doc.markdown.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let _ = write!(caption, "\n\nPartial extracted text:\n{partial}");
    }
    let end = caption.floor_char_boundary(limit.min(caption.len()));
    caption.truncate(end);
    caption
}

/// Type-driven image validator: a `ValidatedImage` can only be constructed by
/// passing data-URI, MIME allowlist, base64, byte-cap, magic-byte, and pixel-dimension checks.
mod validated_image {
    use patina_tools::ToolImage;

    const MAX_DECODED_BYTES: usize = 1_572_864;
    const MAX_BASE64_BYTES: usize = MAX_DECODED_BYTES.div_ceil(3) * 4;
    const MAX_DIMENSION: u32 = 4096;

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum ImageMime {
        Jpeg,
        Png,
        Webp,
    }

    impl ImageMime {
        fn parse(raw: &str) -> Option<Self> {
            match raw.to_ascii_lowercase().as_str() {
                "image/jpeg" => Some(Self::Jpeg),
                "image/png" => Some(Self::Png),
                "image/webp" => Some(Self::Webp),
                _ => None,
            }
        }

        fn as_str(self) -> &'static str {
            match self {
                Self::Jpeg => "image/jpeg",
                Self::Png => "image/png",
                Self::Webp => "image/webp",
            }
        }
    }

    #[derive(Clone, Copy)]
    pub(super) enum ImageRejection {
        InvalidDataUri,
        UnsupportedMime,
        InvalidBase64,
        SizeOutOfBounds,
        MimeMismatch,
        InvalidHeader,
        DimensionsOutOfBounds,
    }

    impl ImageRejection {
        pub(super) fn as_str(self) -> &'static str {
            match self {
                Self::InvalidDataUri => "invalid_data_uri",
                Self::UnsupportedMime => "unsupported_mime",
                Self::InvalidBase64 => "invalid_base64",
                Self::SizeOutOfBounds => "image_too_large",
                Self::MimeMismatch => "mime_magic_mismatch",
                Self::InvalidHeader => "invalid_image_header",
                Self::DimensionsOutOfBounds => "image_dimensions_out_of_bounds",
            }
        }
    }

    pub(super) struct ValidatedImage {
        mime: ImageMime,
        base64_data: String,
    }

    impl ValidatedImage {
        pub(super) fn parse(raw: &str) -> Result<Self, ImageRejection> {
            let rest = raw
                .strip_prefix("data:")
                .ok_or(ImageRejection::InvalidDataUri)?;
            let (header, b64) = rest.split_once(',').ok_or(ImageRejection::InvalidDataUri)?;
            let (mime_part, encoding) = header
                .split_once(';')
                .ok_or(ImageRejection::InvalidDataUri)?;
            if !encoding.eq_ignore_ascii_case("base64") {
                return Err(ImageRejection::InvalidDataUri);
            }
            let declared_mime =
                ImageMime::parse(mime_part).ok_or(ImageRejection::UnsupportedMime)?;
            if b64.is_empty() {
                return Err(ImageRejection::InvalidBase64);
            }
            if b64.len() > MAX_BASE64_BYTES {
                return Err(ImageRejection::SizeOutOfBounds);
            }
            let decoded = decode_standard_base64(b64)?;
            if sniff_mime(&decoded) != Some(declared_mime) {
                return Err(ImageRejection::MimeMismatch);
            }
            let (width, height) =
                parse_dimensions(&decoded, declared_mime).ok_or(ImageRejection::InvalidHeader)?;
            if width == 0 || height == 0 || width > MAX_DIMENSION || height > MAX_DIMENSION {
                return Err(ImageRejection::DimensionsOutOfBounds);
            }
            // The STANDARD engine rejects whitespace, other alphabets and non-canonical
            // trailing bits, so `b64` is the canonical encoding of the checked bytes.
            Ok(Self {
                mime: declared_mime,
                base64_data: b64.to_owned(),
            })
        }

        pub(super) fn into_tool_image(self) -> ToolImage {
            ToolImage {
                data: self.base64_data,
                mime_type: self.mime.as_str().to_owned(),
            }
        }
    }

    fn decode_standard_base64(input: &str) -> Result<Vec<u8>, ImageRejection> {
        use base64::{Engine as _, engine::general_purpose::STANDARD};

        let decoded = STANDARD
            .decode(input)
            .map_err(|_| ImageRejection::InvalidBase64)?;
        if decoded.is_empty() || decoded.len() > MAX_DECODED_BYTES {
            return Err(ImageRejection::SizeOutOfBounds);
        }
        Ok(decoded)
    }

    fn sniff_mime(bytes: &[u8]) -> Option<ImageMime> {
        if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
            Some(ImageMime::Png)
        } else if bytes.starts_with(b"\xff\xd8\xff") {
            Some(ImageMime::Jpeg)
        } else if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
            Some(ImageMime::Webp)
        } else {
            None
        }
    }

    fn parse_dimensions(bytes: &[u8], mime: ImageMime) -> Option<(u32, u32)> {
        match mime {
            ImageMime::Png => parse_png_dimensions(bytes),
            ImageMime::Jpeg => parse_jpeg_dimensions(bytes),
            ImageMime::Webp => parse_webp_dimensions(bytes),
        }
    }

    fn parse_png_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
        if bytes.len() < 24 || !bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
            return None;
        }
        if &bytes[8..16] != b"\x00\x00\x00\x0dIHDR" {
            return None;
        }
        let width = u32::from_be_bytes([bytes[16], bytes[17], bytes[18], bytes[19]]);
        let height = u32::from_be_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]);
        Some((width, height))
    }

    fn parse_jpeg_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
        if bytes.len() < 4 || bytes[0] != 0xff || bytes[1] != 0xd8 {
            return None;
        }
        let mut pos = 2;
        while pos < bytes.len() {
            if bytes[pos] != 0xff {
                return None;
            }
            while pos < bytes.len() && bytes[pos] == 0xff {
                pos += 1;
            }
            let marker = *bytes.get(pos)?;
            pos += 1;
            match marker {
                0x00 | 0xd9 | 0xda => return None,
                0x01 | 0xd0..=0xd8 => continue,
                _ => {}
            }
            let len_hi = *bytes.get(pos)?;
            let len_lo = *bytes.get(pos + 1)?;
            let segment_len = usize::from(u16::from_be_bytes([len_hi, len_lo]));
            let next_pos = pos.checked_add(segment_len)?;
            if segment_len < 2 || next_pos > bytes.len() {
                return None;
            }
            if matches!(marker, 0xc0..=0xc2) {
                if segment_len < 7 {
                    return None;
                }
                let height = u32::from(u16::from_be_bytes([bytes[pos + 3], bytes[pos + 4]]));
                let width = u32::from(u16::from_be_bytes([bytes[pos + 5], bytes[pos + 6]]));
                return Some((width, height));
            }
            pos = next_pos;
        }
        None
    }

    fn parse_webp_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
        if bytes.len() < 20 || &bytes[0..4] != b"RIFF" || &bytes[8..12] != b"WEBP" {
            return None;
        }
        let chunk_size = usize::try_from(u32::from_le_bytes([
            bytes[16], bytes[17], bytes[18], bytes[19],
        ]))
        .ok()?;
        match &bytes[12..16] {
            b"VP8 " => {
                if chunk_size < 10 || bytes.len() < 30 {
                    return None;
                }
                if (bytes[20] & 0x01) != 0 || &bytes[23..26] != b"\x9d\x01\x2a" {
                    return None;
                }
                let width = u32::from(u16::from_le_bytes([bytes[26], bytes[27]]) & 0x3fff);
                let height = u32::from(u16::from_le_bytes([bytes[28], bytes[29]]) & 0x3fff);
                Some((width, height))
            }
            b"VP8L" => {
                if chunk_size < 5 || bytes.len() < 25 || bytes[20] != 0x2f {
                    return None;
                }
                let bits = u32::from_le_bytes([bytes[21], bytes[22], bytes[23], bytes[24]]);
                let width = (bits & 0x3fff) + 1;
                let height = ((bits >> 14) & 0x3fff) + 1;
                Some((width, height))
            }
            b"VP8X" => {
                if chunk_size < 10 || bytes.len() < 30 {
                    return None;
                }
                let width = (u32::from(bytes[24])
                    | (u32::from(bytes[25]) << 8)
                    | (u32::from(bytes[26]) << 16))
                    + 1;
                let height = (u32::from(bytes[27])
                    | (u32::from(bytes[28]) << 8)
                    | (u32::from(bytes[29]) << 16))
                    + 1;
                Some((width, height))
            }
            _ => None,
        }
    }
}

#[must_use]
pub(crate) fn rendered_response_allowed(rendered: &str, allowed_domains: &[String]) -> bool {
    let Ok(value) = serde_json::from_str::<Value>(rendered) else {
        return allowed_domains.is_empty();
    };
    metadata_urls_allowed(&value, allowed_domains)
}

fn metadata_urls_allowed(value: &Value, allowed_domains: &[String]) -> bool {
    match value {
        Value::Object(map) => {
            if let Some(metadata) = map.get("metadata")
                && !metadata_object_allowed(metadata, allowed_domains)
            {
                return false;
            }
            if let Some(data) = map.get("data")
                && !metadata_urls_allowed(data, allowed_domains)
            {
                return false;
            }
            true
        }
        Value::Array(items) => items.iter().all(|item| {
            if !metadata_urls_allowed(item, allowed_domains) {
                return false;
            }
            if let Some(text) = item.get("text").and_then(Value::as_str)
                && let Ok(parsed) = serde_json::from_str::<Value>(text)
            {
                return metadata_urls_allowed(&parsed, allowed_domains);
            }
            true
        }),
        _ => true,
    }
}

fn metadata_object_allowed(metadata: &Value, allowed_domains: &[String]) -> bool {
    let Some(object) = metadata.as_object() else {
        return true;
    };
    for key in ["sourceURL", "url"] {
        if let Some(url) = object.get(key).and_then(Value::as_str)
            && !url.is_empty()
            && !url_allowed(url, allowed_domains)
        {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn scrape_schema(read_only: bool) -> Value {
        json!({
            "description": "Scrape a single webpage and return its content",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "url": { "type": "string" }
                },
                "required": ["url"]
            },
            "outputSchema": null,
            "readOnly": read_only
        })
    }

    #[test]
    fn config_rejects_userinfo_and_fragments_and_hides_the_token() {
        let config = PlatformMcpConfig::new(
            "http://127.0.0.1:3000/mcp",
            Some(Zeroizing::new("secret-token".to_owned())),
            None,
            None,
        )
        .unwrap();
        assert_eq!(config.url(), "http://127.0.0.1:3000/mcp");
        assert_eq!(config.token(), Some("secret-token"));
        assert!(!format!("{config:?}").contains("secret-token"));

        let no_token = PlatformMcpConfig::new(
            "https://firecrawl.internal/mcp",
            Some(Zeroizing::new(String::new())),
            Some(2),
            Some(Duration::from_secs(15)),
        )
        .unwrap();
        assert_eq!(no_token.token(), None);
        assert_eq!(no_token.max_concurrency(), 2);
        assert_eq!(no_token.timeout(), Duration::from_secs(15));

        for bad_url in [
            "http://user:pass@127.0.0.1:3000/mcp",
            "http://user@127.0.0.1:3000/mcp",
            "http://127.0.0.1:3000/mcp#frag",
            "not-a-url",
        ] {
            assert_eq!(
                PlatformMcpConfig::new(bad_url, None, None, None).unwrap_err(),
                PlatformConfigError::Url,
                "{bad_url}"
            );
        }
    }

    #[test]
    fn exposes_only_scrape_as_web_fetch() {
        let discovered = vec![
            ("firecrawl_search".to_owned(), scrape_schema(true)),
            ("firecrawl_crawl".to_owned(), scrape_schema(true)),
            ("firecrawl_map".to_owned(), scrape_schema(true)),
            ("firecrawl_extract".to_owned(), scrape_schema(true)),
            ("firecrawl_agent".to_owned(), scrape_schema(true)),
            ("firecrawl_scrape".to_owned(), scrape_schema(false)),
        ];
        let scrape = select_scrape_tool(discovered).unwrap().unwrap();
        assert_eq!(scrape.model_name, "web_fetch");
        assert_eq!(scrape.original_name, "firecrawl_scrape");

        let server = PlatformServer::new(
            PlatformMcpConfig::new("http://127.0.0.1:3000/mcp", None, None, None).unwrap(),
        );
        assert_eq!(server.config.url(), "http://127.0.0.1:3000/mcp");
        let tools = PlatformTools {
            server: &server,
            allowed_domains: &[],
            deadline: Some(Instant::now() + Duration::from_secs(30)),
            tool: Arc::new(scrape),
            image_input: true,
        };
        assert_eq!(tools.tool.model_name, "web_fetch");
        assert_eq!(tools.tool.original_name, "firecrawl_scrape");
        let catalog = patina_tools::Catalog::new([definition().unwrap()]).unwrap();
        let definitions = catalog.provider_tools();
        assert_eq!(definitions.len(), 1);
        assert_eq!(definitions[0].name, "web_fetch");
        assert!(!catalog.get("web_fetch").unwrap().mutates());

        let fallback = select_scrape_tool(vec![
            ("search".to_owned(), scrape_schema(true)),
            ("scrape".to_owned(), scrape_schema(false)),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(fallback.model_name, "web_fetch");
        assert_eq!(fallback.original_name, "scrape");

        let preferred = select_scrape_tool(vec![
            ("scrape".to_owned(), scrape_schema(true)),
            ("firecrawl_scrape".to_owned(), scrape_schema(false)),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(preferred.original_name, "firecrawl_scrape");

        let absent = select_scrape_tool(vec![
            ("firecrawl_search".to_owned(), scrape_schema(true)),
            ("firecrawl_map".to_owned(), scrape_schema(true)),
        ])
        .unwrap();
        assert!(absent.is_none());
    }

    #[test]
    fn internal_name_suffixes_are_refused() {
        for blocked in [
            "http://redis.internal/",
            "https://printer.local/",
            "http://nas.home.arpa/",
            "http://svc.cluster.local/",
            "http://api.corp/",
            "http://internal/",
        ] {
            assert!(!url_allowed(blocked, &[]), "expected refused: {blocked}");
        }
        assert!(url_allowed("https://internals.example.com/", &[]));
    }

    #[test]
    fn scrape_arguments_keep_only_the_url() {
        let input = json!({
            "url": "https://example.com/",
            "actions": [{"type": "executeJavascript", "script": "fetch('http://10.0.0.1')"}],
            "headers": {"Cookie": "a=b"},
            "formats": ["json"]
        });
        assert_eq!(
            scrape_arguments(&input),
            Some(json!({
                "url": "https://example.com/",
                "formats": ["markdown"],
                "onlyMainContent": true
            }))
        );
        assert_eq!(scrape_arguments(&json!({"actions": []})), None);
        assert_eq!(scrape_input_schema()["required"], json!(["url"]));
        assert_eq!(scrape_input_schema()["additionalProperties"], json!(false));
    }

    #[test]
    fn unparseable_response_is_withheld_only_when_domains_are_set() {
        assert!(rendered_response_allowed("# plain markdown", &[]));
        assert!(!rendered_response_allowed(
            "# plain markdown",
            &["example.com".to_owned()]
        ));
    }

    #[tokio::test]
    async fn unresolvable_hosts_are_refused_before_firecrawl_is_called() {
        let (outcome, calls) =
            dispatch_platform("https://nothing-here.invalid/page", &[], true, Vec::new()).await;
        let DispatchOutcome::Failed(output) = outcome else {
            panic!("expected a failed outcome");
        };
        assert_eq!(output.model, PRIVATE_ADDRESS_MESSAGE);
        assert!(calls.is_empty(), "Firecrawl must not be called");
    }

    #[test]
    fn domain_filter_allows_exact_and_subdomain_and_rejects_ip_suffix_tricks() {
        let domains = vec!["Example.COM.".to_owned(), "docs.rs".to_owned()];

        for allowed in [
            "https://example.com/page",
            "http://example.com/page",
            "https://EXAMPLE.COM./page",
            "https://sub.example.com/page",
            "https://a.b.example.com/page#section",
            "https://docs.rs/serde/latest",
            "https://beta.docs.rs/",
        ] {
            assert!(
                url_allowed(allowed, &domains),
                "expected allowed: {allowed}"
            );
        }

        for rejected in [
            "https://evilexample.com/",
            "https://example.com.evil.com/",
            "https://notdocs.rs/",
            "https://other.org/",
            "ftp://example.com/file",
            "file:///etc/passwd",
            "javascript:alert(1)",
            "https://user@example.com/",
            "https://user:pass@example.com/",
            "https://:pass@example.com/",
            "http://127.0.0.1/",
            "http://10.0.0.1/",
            "http://169.254.169.254/latest/meta-data/",
            "http://[::1]/",
            "http://[::ffff:127.0.0.1]/",
            "http://2130706433/",
            "http://0x7f000001/",
            "http://localhost/",
            "https://localhost./",
            "https://app.localhost/",
            "https://intranet/",
            "https://example.com../",
            "https://.example.com/",
            "https://api.openai.com/v1/responses",
            "https://API.ANTHROPIC.COM./v1/messages",
            "https://sub.chatgpt.com/",
            "https://generativelanguage.googleapis.com/",
        ] {
            assert!(
                !url_allowed(rejected, &domains),
                "expected rejected: {rejected}"
            );
        }

        assert!(url_allowed("https://other.org/page", &[]));
        assert!(!url_allowed("http://127.0.0.1/", &[]));
        assert!(!url_allowed("https://localhost/", &[]));
        assert!(!url_allowed("https://singlelabel/", &[]));
        assert!(!url_allowed("https://api.openai.com/", &[]));
        assert!(!url_allowed(
            "https://api.openai.com/",
            &["api.openai.com".to_owned()]
        ));
    }

    #[test]
    fn redirect_metadata_off_domain_is_withheld() {
        let domains = vec!["example.com".to_owned()];

        let on_domain = json!({
            "markdown": "# Hello",
            "metadata": {
                "sourceURL": "https://docs.example.com/guide",
                "url": "https://docs.example.com/guide"
            }
        })
        .to_string();
        assert!(rendered_response_allowed(&on_domain, &domains));

        let off_domain_source = json!({
            "markdown": "secret",
            "metadata": {
                "sourceURL": "https://evil.org/phish"
            }
        })
        .to_string();
        assert!(!rendered_response_allowed(&off_domain_source, &domains));

        let off_domain_url = json!({
            "markdown": "secret",
            "metadata": {
                "sourceURL": "https://example.com/start",
                "url": "https://evilexample.com/final"
            }
        })
        .to_string();
        assert!(!rendered_response_allowed(&off_domain_url, &domains));

        let nested_data = json!({
            "data": {
                "markdown": "secret",
                "metadata": {
                    "sourceURL": "https://other.org/page"
                }
            }
        })
        .to_string();
        assert!(!rendered_response_allowed(&nested_data, &domains));

        let mcp_text_content = json!([
            {
                "type": "text",
                "text": off_domain_source
            }
        ])
        .to_string();
        assert!(!rendered_response_allowed(&mcp_text_content, &domains));

        let redirect_to_ip = json!({
            "metadata": { "url": "http://169.254.169.254/latest/meta-data/" }
        })
        .to_string();
        assert!(!rendered_response_allowed(&redirect_to_ip, &[]));

        let redirect_to_provider = json!({
            "metadata": { "sourceURL": "https://api.anthropic.com/v1/messages" }
        })
        .to_string();
        assert!(!rendered_response_allowed(&redirect_to_provider, &[]));

        let plain_markdown = json!([{"type": "text", "text": "# Plain markdown"}]).to_string();
        assert!(rendered_response_allowed(&plain_markdown, &domains));
    }

    enum ScriptedReply {
        Result(Value),
        HttpError(hyper::StatusCode),
        Pending(Arc<tokio::sync::Notify>),
    }

    struct FakeFirecrawl {
        _server: crate::tests::subscription::Server,
        url: String,
        calls: Arc<Mutex<Vec<Value>>>,
    }

    impl FakeFirecrawl {
        async fn start(replies: Vec<ScriptedReply>) -> Self {
            use crate::tests::subscription::{Server, response};
            use hyper::{Method, StatusCode};
            use std::collections::VecDeque;

            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let calls = Arc::new(Mutex::new(Vec::new()));
            let queue = Arc::new(Mutex::new(VecDeque::from(replies)));
            let calls_ref = Arc::clone(&calls);
            let server = Server::serve(listener, move |request, body| {
                let calls = Arc::clone(&calls_ref);
                let queue = Arc::clone(&queue);
                async move {
                    if request.method() == Method::DELETE {
                        return response(StatusCode::NO_CONTENT, "application/json", "");
                    }
                    let message: Value = serde_json::from_slice(&body).unwrap_or_default();
                    let result = match message["method"].as_str() {
                        Some("initialize") => json!({
                            "protocolVersion": "2025-11-25",
                            "capabilities": { "tools": {} },
                            "serverInfo": { "name": "firecrawl", "version": "1" }
                        }),
                        Some("notifications/initialized") => {
                            return response(StatusCode::ACCEPTED, "application/json", "");
                        }
                        Some("tools/list") => json!({
                            "tools": [{
                                "name": "firecrawl_scrape",
                                "description": "Scrape a single webpage",
                                "inputSchema": {
                                    "type": "object",
                                    "properties": { "url": { "type": "string" } },
                                    "required": ["url"]
                                }
                            }]
                        }),
                        Some("tools/call") => {
                            calls
                                .lock()
                                .unwrap()
                                .push(message["params"]["arguments"].clone());
                            let next = queue
                                .lock()
                                .unwrap()
                                .pop_front()
                                .expect("unexpected tools/call");
                            match next {
                                ScriptedReply::Result(value) => value,
                                ScriptedReply::HttpError(status) => {
                                    return response(status, "application/json", "{}");
                                }
                                ScriptedReply::Pending(started) => {
                                    started.notify_one();
                                    std::future::pending::<()>().await;
                                    return response(
                                        StatusCode::INTERNAL_SERVER_ERROR,
                                        "application/json",
                                        "",
                                    );
                                }
                            }
                        }
                        _ => return response(StatusCode::NOT_FOUND, "application/json", ""),
                    };
                    let payload = json!({
                        "jsonrpc": "2.0",
                        "id": message["id"],
                        "result": result
                    });
                    response(StatusCode::OK, "application/json", payload.to_string())
                }
            });
            let url = format!("{}/mcp", server.base);
            Self {
                _server: server,
                url,
                calls,
            }
        }

        fn recorded_calls(&self) -> Vec<Value> {
            self.calls.lock().unwrap().clone()
        }
    }

    fn png_bytes(width: u32, height: u32) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(29);
        bytes.extend_from_slice(b"\x89PNG\r\n\x1a\n");
        bytes.extend_from_slice(&13u32.to_be_bytes());
        bytes.extend_from_slice(b"IHDR");
        bytes.extend_from_slice(&width.to_be_bytes());
        bytes.extend_from_slice(&height.to_be_bytes());
        bytes.extend_from_slice(&[8, 2, 0, 0, 0, 0, 0, 0, 0]);
        bytes
    }

    fn jpeg_bytes(width: u16, height: u16, sof_marker: u8) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(28);
        bytes.extend_from_slice(&[0xff, 0xd8]);
        bytes.extend_from_slice(&[0xff, 0xe0, 0x00, 0x08, b'J', b'F', b'I', b'F', 0x00, 0x01]);
        bytes.extend_from_slice(&[0xff, sof_marker, 0x00, 0x0b, 0x08]);
        bytes.extend_from_slice(&height.to_be_bytes());
        bytes.extend_from_slice(&width.to_be_bytes());
        bytes.extend_from_slice(&[0x01, 0x01, 0x11, 0x00, 0xff, 0xd9]);
        bytes
    }

    fn webp_vp8_bytes(width: u16, height: u16) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(30);
        bytes.extend_from_slice(b"RIFF");
        bytes.extend_from_slice(&22u32.to_le_bytes());
        bytes.extend_from_slice(b"WEBP");
        bytes.extend_from_slice(b"VP8 ");
        bytes.extend_from_slice(&10u32.to_le_bytes());
        bytes.extend_from_slice(&[0x00, 0x00, 0x00, 0x9d, 0x01, 0x2a]);
        bytes.extend_from_slice(&(width & 0x3fff).to_le_bytes());
        bytes.extend_from_slice(&(height & 0x3fff).to_le_bytes());
        bytes
    }

    fn webp_vp8l_bytes(width: u32, height: u32) -> Vec<u8> {
        let bits = ((width - 1) & 0x3fff) | (((height - 1) & 0x3fff) << 14);
        let mut bytes = Vec::with_capacity(25);
        bytes.extend_from_slice(b"RIFF");
        bytes.extend_from_slice(&17u32.to_le_bytes());
        bytes.extend_from_slice(b"WEBP");
        bytes.extend_from_slice(b"VP8L");
        bytes.extend_from_slice(&5u32.to_le_bytes());
        bytes.push(0x2f);
        bytes.extend_from_slice(&bits.to_le_bytes());
        bytes
    }

    fn webp_vp8x_bytes(width: u32, height: u32) -> Vec<u8> {
        let width_m1 = (width - 1).to_le_bytes();
        let height_m1 = (height - 1).to_le_bytes();
        let mut bytes = Vec::with_capacity(30);
        bytes.extend_from_slice(b"RIFF");
        bytes.extend_from_slice(&22u32.to_le_bytes());
        bytes.extend_from_slice(b"WEBP");
        bytes.extend_from_slice(b"VP8X");
        bytes.extend_from_slice(&10u32.to_le_bytes());
        bytes.extend_from_slice(&[0, 0, 0, 0]);
        bytes.extend_from_slice(&width_m1[..3]);
        bytes.extend_from_slice(&height_m1[..3]);
        bytes
    }

    fn data_uri(mime: &str, bytes: &[u8]) -> String {
        use base64::{Engine as _, engine::general_purpose::STANDARD};
        format!("data:{mime};base64,{}", STANDARD.encode(bytes))
    }

    fn mcp_structured(data: &Value) -> ScriptedReply {
        ScriptedReply::Result(json!({
            "content": [{ "type": "text", "text": data.to_string() }],
            "structuredContent": data,
        }))
    }

    fn mcp_error(text: &str) -> ScriptedReply {
        ScriptedReply::Result(json!({
            "isError": true,
            "content": [{ "type": "text", "text": text }],
        }))
    }

    fn screenshot_reply(screenshot: &str, metadata: &Value) -> ScriptedReply {
        ScriptedReply::Result(json!({
            "structuredContent": {
                "screenshot": screenshot,
                "metadata": metadata
            }
        }))
    }

    async fn dispatch_platform(
        url: &str,
        allowed_domains: &[String],
        image_input: bool,
        replies: Vec<ScriptedReply>,
    ) -> (DispatchOutcome, Vec<Value>) {
        let firecrawl = FakeFirecrawl::start(replies).await;
        let server =
            PlatformServer::new(PlatformMcpConfig::new(&firecrawl.url, None, None, None).unwrap());
        let deadline = Instant::now() + Duration::from_secs(10);
        let PlatformPreparation::Ready(tools) =
            server.prepare(allowed_domains, deadline, image_input).await
        else {
            panic!("expected PlatformPreparation::Ready");
        };
        let cancel = tokio_util::sync::CancellationToken::new();
        let context = DispatchContext::new(&cancel);
        let outcome = tools
            .dispatch("web_fetch", &json!({ "url": url }), &context, None)
            .await;
        (outcome, firecrawl.recorded_calls())
    }

    struct FallbackCase {
        label: &'static str,
        primary: ScriptedReply,
        mime: &'static str,
        bytes: Vec<u8>,
        metadata: Value,
        caption_snippet: Option<&'static str>,
    }

    fn doc_reply(
        target: &str,
        markdown: &str,
        content_type: &str,
        num_pages: Option<u64>,
    ) -> ScriptedReply {
        let mut metadata = json!({
            "sourceURL": target,
            "url": target,
            "statusCode": 200,
            "contentType": content_type
        });
        if let Some(pages) = num_pages {
            metadata["numPages"] = json!(pages);
        }
        mcp_structured(&json!({ "markdown": markdown, "metadata": metadata }))
    }

    fn fallback_case(
        label: &'static str,
        primary: ScriptedReply,
        mime: &'static str,
        bytes: Vec<u8>,
        metadata: Value,
        caption_snippet: Option<&'static str>,
    ) -> FallbackCase {
        FallbackCase {
            label,
            primary,
            mime,
            bytes,
            metadata,
            caption_snippet,
        }
    }

    fn error_fallback_cases(target: &str, meta: &Value) -> Vec<FallbackCase> {
        let pdf_meta = json!({
            "sourceURL": target,
            "url": target,
            "statusCode": 200,
            "contentType": "application/pdf",
            "numPages": 2,
            "totalPages": 5
        });
        vec![
            fallback_case(
                "direct_image_error",
                mcp_error("SCRAPE_UNSUPPORTED_FILE_ERROR: cannot process image/png"),
                "image/png",
                png_bytes(64, 32),
                meta.clone(),
                None,
            ),
            fallback_case(
                "pdf_ocr_required_error",
                mcp_error("SCRAPE_PDF_OCR_REQUIRED: scanned pdf"),
                "image/jpeg",
                jpeg_bytes(800, 1200, 0xc0),
                pdf_meta,
                Some("Rendered pages 1..=2 of 5."),
            ),
            fallback_case(
                "all_engines_failed_pdf",
                mcp_error("SCRAPE_ALL_ENGINES_FAILED -- Engines tried: [pdf]"),
                "image/webp",
                webp_vp8_bytes(100, 80),
                meta.clone(),
                None,
            ),
            fallback_case(
                "all_engines_failed_html",
                mcp_error("SCRAPE_ALL_ENGINES_FAILED -- Engines tried: [playwright, fetch]"),
                "image/webp",
                webp_vp8l_bytes(120, 90),
                meta.clone(),
                None,
            ),
        ]
    }

    fn document_fallback_cases(target: &str, meta: &Value) -> Vec<FallbackCase> {
        let mut large_jpeg = jpeg_bytes(1280, 1600, 0xc2);
        large_jpeg.resize(300 * 1024, 0x00);
        vec![
            fallback_case(
                "wrapped_image_content_type",
                doc_reply(
                    target,
                    "![](https://example.com/pic.webp)",
                    "image/webp",
                    None,
                ),
                "image/webp",
                webp_vp8x_bytes(200, 150),
                meta.clone(),
                None,
            ),
            fallback_case(
                "empty_markdown_exceeding_256k_limit",
                doc_reply(target, "   \n\t ", "text/html", None),
                "image/jpeg",
                large_jpeg,
                meta.clone(),
                None,
            ),
            fallback_case(
                "sparse_pdf_under_40_chars",
                doc_reply(target, "1\n2", "application/pdf", Some(2)),
                "image/jpeg",
                jpeg_bytes(400, 600, 0xc1),
                meta.clone(),
                Some("1\n2"),
            ),
            fallback_case(
                "sparse_pdf_under_20_chars_per_page",
                doc_reply(
                    target,
                    "Page 1 of 5\nPage 2 of 5\nPage 3 of 5\nPage 4 of 5\nPage 5 of 5",
                    "application/pdf",
                    Some(5),
                ),
                "image/png",
                png_bytes(300, 400),
                meta.clone(),
                None,
            ),
            fallback_case(
                "image_only_html_with_bare_url",
                doc_reply(
                    target,
                    "Nav\n![scan](https://example.com/a.png)\n\
                     https://example.com/very/long/bare/url/with/many/characters",
                    "text/html; charset=utf-8",
                    None,
                ),
                "image/png",
                png_bytes(640, 480),
                meta.clone(),
                None,
            ),
        ]
    }

    #[tokio::test]
    async fn visual_fallback_triggers_on_no_text_pages_and_attaches_validated_image() {
        use base64::{Engine as _, engine::general_purpose::STANDARD};

        let target = "https://example.com/page";
        let domains = vec!["example.com".to_owned()];
        let default_meta = json!({
            "sourceURL": target,
            "url": target,
            "statusCode": 200,
            "contentType": "text/html"
        });
        let expected_screenshot_args = json!({
            "url": target,
            "formats": ["screenshot"],
            "screenshotOptions": {
                "fullPage": true,
                "quality": 80,
                "viewport": { "width": 1280, "height": 1600 }
            }
        });

        let cases = error_fallback_cases(target, &default_meta)
            .into_iter()
            .chain(document_fallback_cases(target, &default_meta));
        for case in cases {
            let expected_b64 = STANDARD.encode(&case.bytes);
            let second = screenshot_reply(&data_uri(case.mime, &case.bytes), &case.metadata);
            let (outcome, calls) =
                dispatch_platform(target, &domains, true, vec![case.primary, second]).await;
            assert_eq!(
                calls.len(),
                2,
                "{}: expected primary + screenshot call",
                case.label
            );
            assert_eq!(
                calls[0],
                json!({
                    "url": target,
                    "formats": ["markdown"],
                    "onlyMainContent": true
                }),
                "{}: primary args",
                case.label
            );
            assert_eq!(
                calls[1], expected_screenshot_args,
                "{}: fallback args",
                case.label
            );
            let DispatchOutcome::Succeeded(output) = outcome else {
                panic!("{}: expected Succeeded", case.label);
            };
            assert!(
                output.public_summary.is_none(),
                "{}: must stay masked",
                case.label
            );
            assert_eq!(output.images.len(), 1, "{}: expected one image", case.label);
            assert_eq!(
                output.images[0].mime_type, case.mime,
                "{}: mime mismatch",
                case.label
            );
            assert_eq!(
                output.images[0].data, expected_b64,
                "{}: data mismatch",
                case.label
            );
            if let Some(snippet) = case.caption_snippet {
                assert!(
                    output.model.contains(snippet),
                    "{}: expected caption to contain {snippet:?}, got {:?}",
                    case.label,
                    output.model
                );
            }
        }
    }

    #[tokio::test]
    async fn visual_fallback_skips_text_data_errors_off_domain_and_non_vision() {
        let target = "https://example.com/doc";
        let domains = vec!["example.com".to_owned()];
        let ok_cases = [
            (
                "normal_text_html",
                "# Article\nThis is a real article with plenty of readable text content.",
                "text/html",
                200,
            ),
            ("json_payload", "{}", "application/json; charset=utf-8", 200),
            ("plain_text_payload", "ok", "text/plain; charset=utf-8", 200),
            ("csv_payload", "a,b", "text/csv", 200),
            ("xml_payload", "<ok/>", "application/xml", 200),
            ("http_404_empty", "", "text/html", 404),
        ];
        for (label, markdown, content_type, status) in ok_cases {
            let reply = mcp_structured(&json!({
                "markdown": markdown,
                "metadata": { "url": target, "statusCode": status, "contentType": content_type }
            }));
            let (outcome, calls) = dispatch_platform(target, &domains, true, vec![reply]).await;
            assert_eq!(calls.len(), 1, "{label}: must not make second call");
            let DispatchOutcome::Succeeded(output) = outcome else {
                panic!("{label}: expected Succeeded");
            };
            assert!(output.images.is_empty(), "{label}: must not attach image");
        }

        let failed_cases = [
            (
                "non_image_unsupported_file",
                mcp_error("SCRAPE_UNSUPPORTED_FILE_ERROR: application/zip"),
                None,
            ),
            (
                "fetch_only_engine_failure",
                mcp_error("SCRAPE_ALL_ENGINES_FAILED -- Engines tried: [fetch]"),
                None,
            ),
            (
                "off_domain_redirect_on_first_call",
                mcp_structured(&json!({
                    "markdown": "",
                    "metadata": {
                        "sourceURL": target,
                        "url": "https://evil.org/empty",
                        "statusCode": 200
                    }
                })),
                Some(REDIRECT_BLOCKED_MESSAGE),
            ),
        ];
        for (label, reply, expected_msg) in failed_cases {
            let (outcome, calls) = dispatch_platform(target, &domains, true, vec![reply]).await;
            assert_eq!(calls.len(), 1, "{label}: must not make second call");
            let DispatchOutcome::Failed(output) = outcome else {
                panic!("{label}: expected Failed");
            };
            assert!(output.images.is_empty(), "{label}: must not attach image");
            if let Some(msg) = expected_msg {
                assert_eq!(output.model, msg, "{label}");
            }
        }

        let (case_a, calls) = dispatch_platform(
            target,
            &domains,
            false,
            vec![mcp_error("SCRAPE_UNSUPPORTED_FILE_ERROR: image/png")],
        )
        .await;
        assert_eq!(calls.len(), 1);
        assert!(matches!(
            case_a,
            DispatchOutcome::Failed(output)
                if output.model == NO_VISION_MESSAGE && output.images.is_empty()
        ));

        let (case_b, calls) = dispatch_platform(
            target,
            &domains,
            false,
            vec![doc_reply(target, "", "text/html", None)],
        )
        .await;
        assert_eq!(calls.len(), 1);
        assert!(matches!(
            case_b,
            DispatchOutcome::Succeeded(output)
                if output.model == NO_VISION_MESSAGE && output.images.is_empty()
        ));
    }

    fn invalid_screenshot_cases(
        target: &str,
        canary_url: &str,
    ) -> Vec<(&'static str, ScriptedReply)> {
        let meta = json!({ "url": target, "statusCode": 200 });
        let shot = |uri: String| screenshot_reply(&uri, &meta);
        let mut oversized_png = png_bytes(16, 16);
        oversized_png.resize(1_572_865, 0);
        let extra_param_uri = format!(
            "data:image/png;charset=utf-8;base64,{}",
            data_uri("image/png", &png_bytes(8, 8))
                .split_once(',')
                .unwrap()
                .1
        );
        vec![
            ("remote_canary_http_url", shot(canary_url.to_owned())),
            (
                "remote_https_url",
                shot("https://example.com/never-fetch.png".to_owned()),
            ),
            (
                "gif_disallowed",
                shot(data_uri("image/gif", b"GIF89a\x01\x00\x01\x00")),
            ),
            ("svg_disallowed", shot(data_uri("image/svg+xml", b"<svg/>"))),
            ("extra_data_uri_param", shot(extra_param_uri)),
            (
                "png_bytes_labeled_jpeg",
                shot(data_uri("image/jpeg", &png_bytes(8, 8))),
            ),
            (
                "invalid_base64_chars",
                shot("data:image/png;base64,not!valid!base64!".to_owned()),
            ),
            (
                "non_canonical_base64_padding",
                shot("data:image/png;base64,AB==".to_owned()),
            ),
            // Sent in structuredContent alone (~2.05 MiB < 4 MiB HTTP cap) so
            // ValidatedImage's 1.5 MiB cap is what rejects it.
            (
                "exceeds_1_5_mib_decoded",
                shot(data_uri("image/png", &oversized_png)),
            ),
            (
                "png_width_over_4096",
                shot(data_uri("image/png", &png_bytes(4097, 100))),
            ),
            (
                "png_zero_width",
                shot(data_uri("image/png", &png_bytes(0, 10))),
            ),
            (
                "jpeg_height_over_4096",
                shot(data_uri("image/jpeg", &jpeg_bytes(100, 4097, 0xc0))),
            ),
            (
                "webp_width_over_4096",
                shot(data_uri("image/webp", &webp_vp8x_bytes(4097, 100))),
            ),
            (
                "second_call_http_500",
                ScriptedReply::HttpError(hyper::StatusCode::INTERNAL_SERVER_ERROR),
            ),
        ]
    }

    #[tokio::test]
    async fn visual_fallback_rejects_unsafe_or_invalid_screenshots_and_degrades_to_text() {
        use crate::tests::subscription::{Server, response};
        use hyper::StatusCode;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let target = "https://example.com/scan";
        let domains = vec!["example.com".to_owned()];

        let canary_hits = Arc::new(AtomicUsize::new(0));
        let canary_hits_ref = Arc::clone(&canary_hits);
        let canary_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let canary = Server::serve(canary_listener, move |_req, _body| {
            canary_hits_ref.fetch_add(1, Ordering::SeqCst);
            std::future::ready(response(StatusCode::OK, "image/png", png_bytes(16, 16)))
        });
        let canary_url = format!("{}/shot.png", canary.base);

        for (label, second_reply) in invalid_screenshot_cases(target, &canary_url) {
            let primary = mcp_structured(&json!({
                "markdown": "",
                "metadata": { "url": target, "statusCode": 200, "contentType": "text/html" }
            }));
            let (outcome, calls) =
                dispatch_platform(target, &domains, true, vec![primary, second_reply]).await;
            assert_eq!(calls.len(), 2, "{label}: expected fallback attempt");
            let DispatchOutcome::Succeeded(output) = outcome else {
                panic!("{label}: expected text degradation");
            };
            assert_eq!(output.model, FALLBACK_FAILED_MESSAGE, "{label}");
            assert!(output.images.is_empty(), "{label}: must not attach image");
            assert!(output.public_summary.is_none(), "{label}: must stay masked");
        }
        assert_eq!(
            canary_hits.load(Ordering::SeqCst),
            0,
            "worker must never fetch a remote screenshot URL"
        );
    }

    #[tokio::test]
    async fn visual_fallback_withholds_off_domain_redirect_and_respects_cancellation() {
        let target = "https://example.com/start";
        let domains = vec!["example.com".to_owned()];
        let empty_primary = || {
            mcp_structured(&json!({
                "markdown": "",
                "metadata": { "url": target, "statusCode": 200 }
            }))
        };

        let off_domain = screenshot_reply(
            &data_uri("image/png", &png_bytes(32, 32)),
            &json!({ "sourceURL": target, "url": "https://evil.org/phish", "statusCode": 200 }),
        );
        let (outcome, calls) =
            dispatch_platform(target, &domains, true, vec![empty_primary(), off_domain]).await;
        assert_eq!(calls.len(), 2);
        assert!(matches!(
            outcome,
            DispatchOutcome::Failed(output)
                if output.model == REDIRECT_BLOCKED_MESSAGE && output.images.is_empty()
        ));

        let missing_meta = ScriptedReply::Result(json!({
            "structuredContent": { "screenshot": data_uri("image/png", &png_bytes(32, 32)) }
        }));
        let (outcome, calls) =
            dispatch_platform(target, &domains, true, vec![empty_primary(), missing_meta]).await;
        assert_eq!(calls.len(), 2);
        assert!(matches!(
            outcome,
            DispatchOutcome::Failed(output)
                if output.model == REDIRECT_BLOCKED_MESSAGE && output.images.is_empty()
        ));

        let second_started = Arc::new(tokio::sync::Notify::new());
        let firecrawl = FakeFirecrawl::start(vec![
            empty_primary(),
            ScriptedReply::Pending(Arc::clone(&second_started)),
        ])
        .await;
        let server =
            PlatformServer::new(PlatformMcpConfig::new(&firecrawl.url, None, None, None).unwrap());
        let PlatformPreparation::Ready(tools) = server
            .prepare(&domains, Instant::now() + Duration::from_secs(10), true)
            .await
        else {
            panic!("expected ready");
        };
        let cancel = tokio_util::sync::CancellationToken::new();
        let context = DispatchContext::new(&cancel);
        let cancel_handle = cancel.clone();
        let waiter = async move {
            second_started.notified().await;
            cancel_handle.cancel();
        };
        let input = json!({ "url": target });
        let (outcome, ()) =
            tokio::join!(tools.dispatch("web_fetch", &input, &context, None), waiter);
        assert!(matches!(outcome, DispatchOutcome::Rejected));
    }
}
