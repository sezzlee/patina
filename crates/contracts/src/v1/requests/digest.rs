use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest as _, Sha256};

use super::{InvalidField, McpServerSelection, SubmitRunRequest, gateway::FencedMode};
use crate::ProfileId;

impl SubmitRunRequest {
    pub fn digest(
        &self,
        profile: &ProfileId,
        revision: i32,
    ) -> Result<[u8; 32], serde_json::Error> {
        let mut object = Map::from_iter([
            ("profileId".into(), serde_json::to_value(profile)?),
            ("profileRevision".into(), Value::from(revision)),
            (
                "toolGateway".into(),
                match self.tool_gateway.as_ref().map(|grant| &grant.mode) {
                    None => Value::Bool(false),
                    Some(FencedMode::FencedV1) => Value::String("fenced-v1".into()),
                },
            ),
        ]);
        if let Some(digest) = self
            .tool_gateway
            .as_ref()
            .and_then(|g| g.catalog_digest.as_ref())
        {
            object.insert("catalogDigest".into(), Value::String(digest.clone()));
        }
        if let Some(required) = self.require_gateway_tools {
            object.insert("requireGatewayTools".into(), Value::Bool(required));
        }
        // Preserve limit-aware-v1 receipts for submissions without an instruction override.
        object.insert("instructions".into(), Value::Null);
        object.insert("input".into(), serde_json::to_value(&self.input)?);
        for (key, value) in [
            (
                "resourceLimits",
                serde_json::to_value(self.resource_limits)?,
            ),
            ("context", serde_json::to_value(&self.context)?),
            (
                "experimentVariantId",
                serde_json::to_value(&self.experiment_variant_id)?,
            ),
            ("feature", serde_json::to_value(&self.feature)?),
            ("tags", serde_json::to_value(&self.tags)?),
            ("tools", serde_json::to_value(&self.tools)?),
        ] {
            if !value.is_null() {
                object.insert(key.into(), value);
            }
        }
        if let Some(schema) = &self.output_schema {
            object.insert("outputSchema".into(), Value::Object(schema.clone()));
        }
        if let Some(weight) = self.weight {
            object.insert("weight".into(), Value::from(weight.get()));
        }
        if let Some(limits) = self.limits {
            object.insert("limits".into(), serde_json::to_value(limits)?);
        }
        if let Some(servers) = &self.mcp_servers {
            let servers = servers
                .iter()
                .map(McpServerSelection::digest_value)
                .collect::<Result<Vec<_>, _>>()?;
            object.insert("mcpServers".into(), Value::Array(servers));
        }
        if let Some(skills) = &self.skills {
            let mut skills = skills.clone();
            skills.sort_unstable();
            object.insert("skills".into(), serde_json::to_value(skills)?);
        }
        hash_object(&object)
    }
}

impl McpServerSelection {
    /// What identifies the selection in the idempotency digest; the bearer never does.
    fn digest_value(&self) -> Result<Value, serde_json::Error> {
        let mut value = serde_json::json!({
            "serverId": self.server_id,
            "authMode": self.auth_mode,
            "tools": serde_json::to_value(&self.tools)?,
        });
        if let Some(connection) = self.connection_id {
            value["connectionId"] = serde_json::to_value(connection)?;
        }
        if !self.resources.is_empty() {
            value["resources"] = serde_json::to_value(&self.resources)?;
        }
        if let Some(prompt) = &self.prompt {
            value["prompt"] = serde_json::to_value(prompt)?;
        }
        Ok(value)
    }
}

fn hash_object(value: &Map<String, Value>) -> Result<[u8; 32], serde_json::Error> {
    let mut serialized = String::new();
    write_object(&mut serialized, value)?;
    Ok(Sha256::digest(serialized.as_bytes()).into())
}

fn object_index(key: &str) -> Option<u32> {
    if key.len() > 1 && key.starts_with('0') || !key.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    key.parse::<u32>().ok().filter(|i| *i < u32::MAX)
}

pub(super) fn write_object(
    out: &mut String,
    object: &Map<String, Value>,
) -> Result<(), serde_json::Error> {
    let mut entries: Vec<_> = object.iter().collect();
    // JSON.stringify enumerates array indices first, then keys sorted by UTF-16.
    entries.sort_unstable_by(|(a, _), (b, _)| match (object_index(a), object_index(b)) {
        (Some(a), Some(b)) => a.cmp(&b),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => a.encode_utf16().cmp(b.encode_utf16()),
    });
    out.push('{');
    for (i, (key, value)) in entries.into_iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&serde_json::to_string(key)?);
        out.push(':');
        write_value(out, value)?;
    }
    out.push('}');
    Ok(())
}

pub(in crate::v1) fn write_value(out: &mut String, value: &Value) -> Result<(), serde_json::Error> {
    match value {
        Value::Object(object) => write_object(out, object)?,
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_value(out, item)?;
            }
            out.push(']');
        }
        Value::Number(n) => {
            if let Some(n) = n.as_f64() {
                out.push_str(ryu_js::Buffer::new().format(n));
            }
        }
        _ => out.push_str(&serde_json::to_string(value)?),
    }
    Ok(())
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct SubmissionDigest {
    pub version: DigestVersion,
    #[cfg_attr(feature = "openapi", schema(pattern = "^[a-f0-9]{64}$"))]
    pub value: String,
}

impl SubmissionDigest {
    pub fn bytes(&self) -> Result<[u8; 32], InvalidField> {
        let mut decoded = [0; 32];
        let invalid = InvalidField("digest.value");
        if !self
            .value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || self.value.len() != 64
        {
            return Err(invalid);
        }
        for (byte, pair) in decoded
            .iter_mut()
            .zip(self.value.as_bytes().as_chunks::<2>().0)
        {
            let text = str::from_utf8(pair).map_err(|_| InvalidField("digest.value"))?;
            *byte = u8::from_str_radix(text, 16).map_err(|_| InvalidField("digest.value"))?;
        }
        Ok(decoded)
    }
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub enum DigestVersion {
    LimitAwareV1,
}

impl DigestVersion {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::LimitAwareV1 => "limit-aware-v1",
        }
    }
}
