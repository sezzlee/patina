use std::{collections::HashSet, sync::Arc, time::Duration};

use patina_contracts::{
    ApplicationId, SessionId,
    v1::{
        GatewayCatalogTool, GatewayEffect, encode_gateway_catalog, gateway_catalog_digest,
        validate_workflow_output_schema,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use thiserror::Error;

use super::{DISCOVERY_BYTES, EXTERNAL_TOOL_BYTES, Endpoint, GatewayError, Session};

#[derive(Debug, Clone, Copy, Error, Eq, PartialEq)]
pub enum Refusal {
    #[error("Per-user gateway catalogs are disabled.")]
    Disabled,
    #[error("This gateway requires toolGateway.catalogDigest.")]
    MissingDigest,
    #[error("toolGateway.catalogDigest must be 64 lowercase hexadecimal digits.")]
    InvalidDigest,
    #[error("The gateway catalog or registration changed.")]
    Mismatch,
    #[error("The gateway catalog could not be verified.")]
    ListingFailed,
    #[error("The gateway catalog exceeded a discovery limit.")]
    LimitExceeded,
}

mod cache;
pub use cache::CatalogCache;

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
pub enum CatalogScope {
    #[serde(rename = "sessionId")]
    Session(SessionId),
    #[serde(rename = "gatewayScopeId")]
    Workflow(uuid::Uuid),
}

#[derive(Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogKey {
    pub application_id: ApplicationId,
    pub registration: i64,
    pub tenant_id: String,
    pub actor_id: String,
    #[serde(flatten)]
    pub scope: CatalogScope,
    // The gateway computes this independently for the supplied subject and bearer.
    #[serde(skip)]
    pub digest: String,
}

#[derive(Clone)]
pub struct Definition {
    pub name: String,
    pub write: bool,
    pub digest: String,
}

#[derive(Deserialize)]
struct Projection {
    format: String,
    tools: Vec<GatewayCatalogTool>,
}

pub struct CatalogTools(Vec<GatewayCatalogTool>);

impl CatalogTools {
    pub fn decode(encoded: &str, digest: &str) -> Result<Self, Refusal> {
        if encoded.len() > DISCOVERY_BYTES {
            return Err(Refusal::LimitExceeded);
        }
        if hex::encode(Sha256::digest(encoded)) != digest {
            return Err(Refusal::Mismatch);
        }
        let pin: Projection = serde_json::from_str(encoded).map_err(|_| Refusal::ListingFailed)?;
        if pin.format != "gateway-catalog-v1" {
            return Err(Refusal::ListingFailed);
        }
        Ok(Self(pin.tools))
    }

    #[must_use]
    pub fn find(&self, source: &str, name: &str) -> Option<&GatewayCatalogTool> {
        self.0
            .iter()
            .find(|t| t.source_id == source && t.name == name)
    }

    #[must_use]
    pub fn as_slice(&self) -> &[GatewayCatalogTool] {
        &self.0
    }

    #[must_use]
    pub fn into_tools(self) -> Vec<GatewayCatalogTool> {
        self.0
    }
}

pub struct VerifiedCatalog {
    encoded: String,
    definitions: Vec<Definition>,
}

impl VerifiedCatalog {
    #[must_use]
    pub fn encoded(&self) -> &str {
        &self.encoded
    }

    #[must_use]
    pub fn definitions(&self) -> &[Definition] {
        &self.definitions
    }

    fn bytes(&self) -> usize {
        self.encoded.capacity()
            + self.definitions.capacity() * size_of::<Definition>()
            + self
                .definitions
                .iter()
                .map(|d| d.name.capacity() + d.digest.capacity())
                .sum::<usize>()
    }
}

impl From<GatewayError> for Refusal {
    fn from(error: GatewayError) -> Self {
        match error {
            GatewayError::Limit => Self::LimitExceeded,
            GatewayError::CatalogChanged => Self::Mismatch,
            _ => Self::ListingFailed,
        }
    }
}

impl From<Refusal> for GatewayError {
    fn from(error: Refusal) -> Self {
        match error {
            Refusal::LimitExceeded => Self::Limit,
            Refusal::Mismatch => Self::CatalogChanged,
            _ => Self::Protocol,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    #[serde(default, rename = "_meta")]
    meta: Value,
    tools: Vec<Value>,
    next_cursor: Option<String>,
    ttl_ms: Option<u64>,
}

fn project(mut raw: Value) -> Result<GatewayCatalogTool, Refusal> {
    let mut projection = raw
        .get_mut("_meta")
        .and_then(|meta| meta.get_mut("patina/gateway"))
        .ok_or(Refusal::ListingFailed)?
        .take();
    let fields = projection.as_object_mut().ok_or(Refusal::ListingFailed)?;
    for key in ["name", "description", "inputSchema", "outputSchema"] {
        if fields.contains_key(key) {
            return Err(Refusal::ListingFailed);
        }
        if let Some(value) = raw.get_mut(key) {
            fields.insert(key.into(), value.take());
        }
    }
    serde_json::from_value(projection).map_err(|_| Refusal::ListingFailed)
}

fn safe_number(n: &serde_json::Number) -> bool {
    n.as_f64()
        .is_some_and(|f| f.fract() != 0.0 || f.abs() < 9_007_199_254_740_992.0)
}

#[must_use]
pub fn safe_numbers(value: &Value) -> bool {
    match value {
        Value::Number(n) => safe_number(n),
        Value::Array(items) => items.iter().all(safe_numbers),
        Value::Object(map) => map.values().all(safe_numbers),
        _ => true,
    }
}

fn bounded(value: &Value, depth: usize) -> bool {
    depth <= 32
        && match value {
            Value::Array(items) => items.iter().all(|v| bounded(v, depth + 1)),
            Value::Object(map) => map.values().all(|v| bounded(v, depth + 1)),
            Value::String(text) => !text.contains('\0'),
            Value::Number(n) => safe_number(n),
            _ => true,
        }
}

fn verify(tools: Vec<GatewayCatalogTool>, expected: &str) -> Result<Arc<VerifiedCatalog>, Refusal> {
    let encoded = encode_gateway_catalog(&tools).map_err(|_| Refusal::ListingFailed)?;
    if encoded.len() > DISCOVERY_BYTES {
        return Err(Refusal::LimitExceeded);
    }
    if hex::encode(Sha256::digest(&encoded)) != expected {
        return Err(Refusal::Mismatch);
    }
    let mut definitions = Vec::with_capacity(tools.len());
    for tool in tools {
        if [
            &tool.name,
            &tool.source_id,
            &tool.connection_id,
            &tool.authorization_revision,
        ]
        .iter()
        .any(|id| id.trim().is_empty() || id.len() > 512 || id.contains('\0'))
            || tool.description.contains('\0')
            || tool.input_schema.get("type") != Some(&json!("object"))
        {
            return Err(Refusal::ListingFailed);
        }
        for schema in std::iter::once(&tool.input_schema).chain(&tool.output_schema) {
            validate_workflow_output_schema(schema).map_err(|_| Refusal::ListingFailed)?;
            jsonschema::validator_for(&Value::Object(schema.clone()))
                .map_err(|_| Refusal::ListingFailed)?;
        }
        let digest = gateway_catalog_digest(std::slice::from_ref(&tool))
            .map_err(|_| Refusal::ListingFailed)?;
        definitions.push(Definition {
            name: tool.name,
            write: tool.effect != GatewayEffect::Read,
            digest,
        });
    }
    Ok(Arc::new(VerifiedCatalog {
        encoded,
        definitions,
    }))
}

const MAX_AGE: Duration = Duration::from_secs(300);

struct Listing {
    tools: Vec<GatewayCatalogTool>,
    cursors: HashSet<String>,
    names: HashSet<String>,
    ttl: Duration,
}

impl Default for Listing {
    fn default() -> Self {
        Self {
            tools: Vec::new(),
            cursors: HashSet::new(),
            names: HashSet::new(),
            ttl: MAX_AGE,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ListingMode {
    Admission,
    Confirm,
    Refresh,
}

impl Listing {
    fn append(
        &mut self,
        page: Page,
        expected: &str,
        mode: ListingMode,
    ) -> Result<Option<String>, Refusal> {
        if mode == ListingMode::Refresh && page.digest().is_none() {
            return Err(Refusal::ListingFailed);
        }
        if page.meta["patina/gateway"]["catalogDigest"].as_str() != Some(expected) {
            return Err(Refusal::Mismatch);
        }
        if let Some(ms) = page.ttl_ms {
            self.ttl = self.ttl.min(Duration::from_millis(ms));
        }
        if mode == ListingMode::Confirm && page.confirmed_digest().is_err() {
            return Err(Refusal::Mismatch);
        }
        if self.tools.len() + page.tools.len() > 128 {
            return Err(Refusal::LimitExceeded);
        }
        for raw in page.tools {
            if raw.to_string().len() > EXTERNAL_TOOL_BYTES {
                return Err(Refusal::LimitExceeded);
            }
            if !bounded(&raw, 0) {
                return Err(Refusal::ListingFailed);
            }
            let tool = project(raw)?;
            if !self.names.insert(tool.name.clone()) {
                return Err(Refusal::ListingFailed);
            }
            self.tools.push(tool);
        }
        if let Some(next) = &page.next_cursor {
            if next.is_empty() || next.len() > 512 || !self.cursors.insert(next.clone()) {
                return Err(Refusal::ListingFailed);
            }
            if self.cursors.len() >= 8 {
                return Err(Refusal::LimitExceeded);
            }
        }
        Ok(page.next_cursor)
    }
}

fn params(key: &CatalogKey, confirm: bool) -> Value {
    json!({"_meta": {"patina/gateway": {
        "format": "gateway-catalog-v1", "scope": key, "confirmOnly": confirm
    }}})
}

pub struct Confirmation {
    pub digest: String,
    pub current: Option<Arc<VerifiedCatalog>>,
}

impl Page {
    fn confirmed_digest(&self) -> Result<&str, GatewayError> {
        if self.meta["patina/gateway"]["confirmed"] != true
            || !self.tools.is_empty()
            || self.next_cursor.is_some()
        {
            return Err(GatewayError::CatalogChanged);
        }
        self.digest().ok_or(GatewayError::CatalogChanged)
    }

    fn digest(&self) -> Option<&str> {
        self.meta["patina/gateway"]["catalogDigest"]
            .as_str()
            .filter(|s| {
                s.len() == 64
                    && s.bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
    }
}

pub async fn confirm(
    session: &mut Session,
    pin: &CatalogKey,
    cache: &CatalogCache,
) -> Result<Confirmation, GatewayError> {
    for _ in 0..3 {
        let page: Page = session.rpc("tools/list", params(pin, true)).await?;
        let digest = page.confirmed_digest()?.to_owned();
        if digest == pin.digest {
            return Ok(Confirmation {
                digest,
                current: None,
            });
        }
        let key = CatalogKey {
            digest,
            ..pin.clone()
        };
        let ttl = page.ttl_ms.map_or(MAX_AGE, Duration::from_millis);
        let result = cache
            .get(&key, async |hit| {
                if let Some(hit) = hit {
                    return Ok((hit, ttl));
                }
                let listing = list_pages(session, &key, ListingMode::Refresh).await?;
                let expected = key.digest.clone();
                // Only a changed page digest can race confirmation. Incorrect content is final.
                let catalog = validate(move || verify(listing.tools, &expected))
                    .await
                    .map_err(|e| {
                        if e == Refusal::Mismatch {
                            GatewayError::Protocol
                        } else {
                            e.into()
                        }
                    })?;
                Ok((catalog, ttl.min(listing.ttl)))
            })
            .await;
        match result {
            Err(GatewayError::CatalogChanged) => {}
            other => {
                return Ok(Confirmation {
                    digest: key.digest,
                    current: Some(other?),
                });
            }
        }
    }
    Err(GatewayError::Transport)
}

static VALIDATIONS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);

async fn validate<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, Refusal> + Send + 'static,
) -> Result<T, Refusal> {
    let permit = VALIDATIONS
        .acquire()
        .await
        .map_err(|_| Refusal::LimitExceeded)?;
    tokio::task::spawn_blocking(move || {
        // A cancelled caller cannot stop a running schema compiler.
        let _permit = permit;
        work()
    })
    .await
    .map_err(|_| Refusal::ListingFailed)?
}

async fn list_pages(
    session: &mut Session,
    key: &CatalogKey,
    mode: ListingMode,
) -> Result<Listing, GatewayError> {
    let mut listing = Listing::default();
    let mut params = params(key, mode == ListingMode::Confirm);
    loop {
        let page: Page = session.rpc("tools/list", params.clone()).await?;
        let Some(cursor) = listing.append(page, &key.digest, mode)? else {
            return Ok(listing);
        };
        params["cursor"] = Value::String(cursor);
    }
}

async fn discover(
    key: &CatalogKey,
    url: &str,
    token: &str,
    cached: Option<Arc<VerifiedCatalog>>,
) -> Result<(Arc<VerifiedCatalog>, Duration), Refusal> {
    let mut session =
        Session::connect(Endpoint::ApplicationGateway, url, token, DISCOVERY_BYTES).await?;
    session.initialize().await?;
    let mode = if cached.is_some() {
        ListingMode::Confirm
    } else {
        ListingMode::Admission
    };
    let listing = list_pages(&mut session, key, mode).await?;
    let _ = tokio::time::timeout(Duration::from_millis(100), session.close()).await;
    let catalog = if let Some(hit) = cached {
        hit
    } else {
        let digest = key.digest.clone();
        validate(move || verify(listing.tools, &digest)).await?
    };
    Ok((catalog, listing.ttl))
}

#[cfg(test)]
mod tests;
