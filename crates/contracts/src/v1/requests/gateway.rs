use serde::{Deserialize, Deserializer, Serialize, de::Error as _};

use super::{InvalidField, PositiveInt};

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FencedGrant {
    pub(super) mode: FencedMode,
    #[cfg_attr(feature = "openapi", schema(pattern = "^[!-~]{16,512}$"))]
    pub(super) token: String,
    #[cfg_attr(feature = "openapi", schema(value_type = i32, minimum = 1))]
    pub(super) product_fence: PositiveInt,
    #[cfg_attr(feature = "openapi", schema(value_type = i32, minimum = 1))]
    pub(super) grant_generation: PositiveInt,
    /// Lowercase SHA-256 of the gateway-catalog-v1 projection. Required for per-user
    /// registrations, omitted for static gateways.
    #[serde(default, deserialize_with = "catalog_digest")]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, pattern = "^[a-f0-9]{64}$")
    )]
    pub(super) catalog_digest: Option<String>,
}

fn catalog_digest<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    let digest = String::deserialize(d)?;
    if digest.len() != 64
        || !digest
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(D::Error::custom("invalid catalog digest"));
    }
    Ok(Some(digest))
}

impl FencedGrant {
    #[must_use]
    pub fn catalog_digest(&self) -> Option<&str> {
        self.catalog_digest.as_deref()
    }

    #[must_use]
    pub fn token(&self) -> &str {
        &self.token
    }

    #[must_use]
    pub fn product_fence(&self) -> u64 {
        self.product_fence.get()
    }

    #[must_use]
    pub fn grant_generation(&self) -> u64 {
        self.grant_generation.get()
    }
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GatewayGrantVersion {
    pub attempt_id: uuid::Uuid,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    #[serde(deserialize_with = "gateway_counter")]
    pub router_fence: i32,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    #[serde(deserialize_with = "gateway_counter")]
    pub product_fence: i32,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    #[serde(deserialize_with = "gateway_counter")]
    pub grant_generation: i32,
}

fn gateway_counter<'de, D: Deserializer<'de>>(deserializer: D) -> Result<i32, D::Error> {
    i32::try_from(PositiveInt::deserialize(deserializer)?.get()).map_err(D::Error::custom)
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RotateGatewayGrant {
    pub expected: GatewayGrantVersion,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    #[serde(deserialize_with = "gateway_counter")]
    pub product_fence: i32,
    #[cfg_attr(feature = "openapi", schema(pattern = "^[!-~]{16,512}$"))]
    pub token: String,
}

#[derive(Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowGatewayGrantVersion {
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub registration: i64,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    #[serde(deserialize_with = "gateway_counter")]
    pub product_fence: i32,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    #[serde(deserialize_with = "gateway_counter")]
    pub grant_generation: i32,
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RotateWorkflowGatewayGrant {
    pub expected: WorkflowGatewayGrantVersion,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    #[serde(deserialize_with = "gateway_counter")]
    pub product_fence: i32,
    #[cfg_attr(feature = "openapi", schema(pattern = "^[!-~]{16,512}$"))]
    pub token: String,
}

impl RotateWorkflowGatewayGrant {
    pub fn validate(&self) -> Result<(), InvalidField> {
        if self.expected.registration < 1
            || self.expected.product_fence < 1
            || self.expected.grant_generation < 1
        {
            return Err(InvalidField("gatewayGrant"));
        }
        validate_rotation(self.product_fence, &self.token)
    }
}

impl RotateGatewayGrant {
    pub fn validate(&self) -> Result<(), InvalidField> {
        if self.expected.router_fence < 1
            || self.expected.product_fence < 1
            || self.expected.grant_generation < 1
        {
            return Err(InvalidField("gatewayGrant"));
        }
        validate_rotation(self.product_fence, &self.token)
    }
}

fn validate_rotation(product_fence: i32, token: &str) -> Result<(), InvalidField> {
    if product_fence < 1
        || !(16..=512).contains(&token.len())
        || !token.bytes().all(|byte| byte.is_ascii_graphic())
    {
        return Err(InvalidField("gatewayGrant"));
    }
    Ok(())
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct GatewayGrantAuthority {
    pub run_id: uuid::Uuid,
    pub attempt_id: uuid::Uuid,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub router_fence: i32,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub product_fence: i32,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub grant_generation: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workflow_id: Option<uuid::Uuid>,
}

impl GatewayGrantAuthority {
    #[must_use]
    pub fn version(&self) -> GatewayGrantVersion {
        GatewayGrantVersion {
            attempt_id: self.attempt_id,
            router_fence: self.router_fence,
            product_fence: self.product_fence,
            grant_generation: self.grant_generation,
        }
    }
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
pub(super) enum FencedMode {
    FencedV1,
}
