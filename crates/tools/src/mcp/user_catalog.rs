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
    #[error("Workflows do not support per-user gateway catalogs.")]
    Unsupported,
}

mod cache;
pub use cache::CatalogCache;

#[derive(Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CatalogKey {
    pub application_id: ApplicationId,
    pub registration: i64,
    pub tenant_id: String,
    pub actor_id: String,
    pub session_id: SessionId,
    // The gateway computes this independently for the supplied subject and bearer.
    #[serde(skip)]
    pub digest: String,
}

pub struct Definition {
    pub name: String,
    pub write: bool,
    pub digest: String,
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
            _ => Self::ListingFailed,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    #[serde(rename = "_meta")]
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

impl Listing {
    fn append(
        &mut self,
        page: Page,
        expected: &str,
        confirm: bool,
    ) -> Result<Option<String>, Refusal> {
        if page.meta["patina/gateway"]["catalogDigest"].as_str() != Some(expected) {
            return Err(Refusal::Mismatch);
        }
        if let Some(ms) = page.ttl_ms {
            self.ttl = self.ttl.min(Duration::from_millis(ms));
        }
        if confirm
            && (page.meta["patina/gateway"]["confirmed"] != true
                || !page.tools.is_empty()
                || page.next_cursor.is_some())
        {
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

/// A confirmation belongs to this authenticated session only. Never reuse it
/// across searches, attempts or grant rotations.
pub async fn confirm(session: &mut Session, key: &CatalogKey) -> Result<(), GatewayError> {
    let page = session.rpc("tools/list", params(key, true)).await?;
    Listing::default()
        .append(page, &key.digest, true)
        .map_err(|_| GatewayError::CatalogChanged)?;
    Ok(())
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

async fn discover(
    key: &CatalogKey,
    url: &str,
    token: &str,
    cached: Option<Arc<VerifiedCatalog>>,
) -> Result<(Arc<VerifiedCatalog>, Duration), Refusal> {
    let mut session =
        Session::connect(Endpoint::ApplicationGateway, url, token, DISCOVERY_BYTES).await?;
    session.initialize().await?;
    let mut listing = Listing::default();
    let mut params = params(key, cached.is_some());
    loop {
        let page = session.rpc("tools/list", params.clone()).await?;
        let Some(cursor) = listing.append(page, &key.digest, cached.is_some())? else {
            break;
        };
        params["cursor"] = Value::String(cursor);
    }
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
