use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use super::{GatewayEffect, requests::write_value};

fn write_effect() -> GatewayEffect {
    GatewayEffect::Write
}

/// Projected MCP definition. The application gateway supplies the source fields
/// and effect in each tool's `_meta["patina/gateway"]`. Names are unique across
/// the offer. Third-party annotations never establish a read.
#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GatewayCatalogTool {
    pub source_id: String,
    pub connection_id: String,
    pub authorization_revision: String,
    pub name: String,
    #[serde(default)]
    pub description: String,
    pub input_schema: Map<String, Value>,
    #[serde(
        default,
        deserialize_with = "super::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub output_schema: Option<Map<String, Value>>,
    #[serde(default = "write_effect")]
    pub effect: GatewayEffect,
}

/// UTF-8 JSON with submission key/number ordering. No Unicode normalization.
/// Missing descriptions become empty strings and missing effects become writes.
pub fn encode_gateway_catalog(tools: &[GatewayCatalogTool]) -> Result<String, serde_json::Error> {
    let mut sorted: Vec<_> = tools.iter().collect();
    sorted.sort_unstable_by(|a, b| a.name.encode_utf16().cmp(b.name.encode_utf16()));
    let mut out = String::new();
    write_value(
        &mut out,
        &json!({"format":"gateway-catalog-v1","tools":sorted}),
    )?;
    Ok(out)
}

pub fn gateway_catalog_digest(tools: &[GatewayCatalogTool]) -> Result<String, serde_json::Error> {
    Ok(hex::encode(Sha256::digest(encode_gateway_catalog(tools)?)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn published_gateway_example_matches_its_confirmation() {
        let guide = include_str!("../../../../apps/docs/content/docs/guides/gateway-catalogs.mdx");
        let mut examples = guide
            .split("```json\n")
            .skip(1)
            .map(|block| block.split("```").next().unwrap());
        let tools: Vec<GatewayCatalogTool> =
            serde_json::from_str(examples.next().unwrap()).unwrap();
        let result: Value = serde_json::from_str(examples.next().unwrap()).unwrap();
        let digest = gateway_catalog_digest(&tools).unwrap();
        assert_eq!(result["_meta"]["patina/gateway"]["catalogDigest"], digest);
        assert!(guide.contains(&format!("`{digest}`")));
    }

    #[test]
    fn shared_gateway_catalog_vectors() -> Result<(), serde_json::Error> {
        #[derive(Deserialize)]
        struct Vector {
            tools: Vec<GatewayCatalogTool>,
            canonical: String,
            digest: String,
        }
        let vectors: Vec<Vector> =
            serde_json::from_str(include_str!("../../tests/fixtures/gateway-catalog.json"))?;
        assert!(!vectors.is_empty());
        for case in vectors {
            assert_eq!(encode_gateway_catalog(&case.tools)?, case.canonical);
            assert_eq!(gateway_catalog_digest(&case.tools)?, case.digest);
        }
        Ok(())
    }
}
