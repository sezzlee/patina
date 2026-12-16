use serde::{Deserialize, Deserializer, Serialize, de};
use zeroize::Zeroizing;

use super::SubscriptionModel;
use crate::v1::{js_whitespace, visible_ascii};

#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub enum ProviderKeyProvider {
    OpenAi,
    Anthropic,
    Gemini,
}

impl ProviderKeyProvider {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OpenAi => "openai",
            Self::Anthropic => "anthropic",
            Self::Gemini => "gemini",
        }
    }

    #[must_use]
    pub fn from_storage(provider: &str) -> Option<Self> {
        match provider {
            "openai" => Some(Self::OpenAi),
            "anthropic" => Some(Self::Anthropic),
            "gemini" => Some(Self::Gemini),
            _ => None,
        }
    }
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub enum ProviderKeyStatus {
    Active,
    Rejected,
    Revoked,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ProviderKey {
    pub name: String,
    pub provider: ProviderKeyProvider,
    pub credential_ref: String,
    pub hint: String,
    pub status: ProviderKeyStatus,
    #[cfg_attr(feature = "openapi", schema(required = true, format = DateTime))]
    pub verified_at: Option<String>,
    #[cfg_attr(feature = "openapi", schema(required = true, format = DateTime))]
    pub checked_at: Option<String>,
    pub check_requested: bool,
    #[cfg_attr(feature = "openapi", schema(required = true, format = DateTime))]
    pub last_used_at: Option<String>,
    pub models: Vec<SubscriptionModel>,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub created_at: String,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub updated_at: String,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ListProviderKeysResponse {
    pub keys: Vec<ProviderKey>,
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct CreateProviderKeyRequest {
    #[cfg_attr(feature = "openapi", schema(pattern = "^[a-z0-9][a-z0-9-]{0,62}$"))]
    pub name: String,
    pub provider: ProviderKeyProvider,
    pub secret: ProviderKeySecret,
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct ReplaceProviderKeySecretRequest {
    pub secret: ProviderKeySecret,
}

pub struct ProviderKeySecret(Zeroizing<String>);

#[cfg(feature = "openapi")]
impl utoipa::PartialSchema for ProviderKeySecret {
    fn schema() -> utoipa::openapi::RefOr<utoipa::openapi::Schema> {
        use utoipa::openapi::{
            ObjectBuilder,
            schema::{KnownFormat, SchemaFormat, Type},
        };

        ObjectBuilder::new()
            .schema_type(Type::String)
            .format(Some(SchemaFormat::KnownFormat(KnownFormat::Password)))
            .write_only(true)
            .description(Some("20 to 512 visible ASCII characters after trimming."))
            .into()
    }
}

#[cfg(feature = "openapi")]
impl utoipa::ToSchema for ProviderKeySecret {}

impl ProviderKeySecret {
    #[must_use]
    pub fn expose(&self) -> &str {
        self.0.as_str()
    }
}

impl<'de> Deserialize<'de> for ProviderKeySecret {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let secret = Zeroizing::new(String::deserialize(deserializer)?);
        let trimmed = secret.trim_matches(js_whitespace);
        if !visible_ascii(trimmed, 20, 512) {
            return Err(de::Error::custom("invalid provider key secret"));
        }
        if trimmed.len() == secret.len() {
            Ok(Self(secret))
        } else {
            Ok(Self(Zeroizing::new(trimmed.to_owned())))
        }
    }
}
