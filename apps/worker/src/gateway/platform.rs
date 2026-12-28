use std::{
    fmt,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use patina_execution::MAX_RUN_RESULT_BYTES;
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

use self::document::{
    FallbackReason, ScrapeDocument, build_visual_caption, detect_document_fallback,
    detect_error_fallback, extract_firecrawl_document,
};
use self::policy::resolves_publicly;
pub(crate) use self::policy::{rendered_response_allowed, url_allowed};
use self::validated_image::ValidatedImage;
use super::{ServerLimit, close, fit_result, gateway_failure};

mod document;
mod policy;
/// Type-driven image validator: a `ValidatedImage` can only be constructed by
/// passing data-URI, MIME allowlist, base64, byte-cap, magic-byte, and pixel-dimension checks.
mod validated_image;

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
const REDIRECT_BLOCKED_MESSAGE: &str = "Scraped page redirected outside allowed domains.";
const PRIVATE_ADDRESS_MESSAGE: &str = "The URL does not resolve to a public internet address.";
const NO_VISION_MESSAGE: &str = "This page or file has no extractable text (it appears to be an \
    image or scanned document), and the active model does not support image input.";
const FALLBACK_FAILED_MESSAGE: &str =
    "The page has no extractable text and could not be rendered as an image.";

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

#[cfg(test)]
mod tests;
