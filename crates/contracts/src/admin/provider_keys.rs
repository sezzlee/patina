use std::{collections::BTreeMap, fmt};

use serde::{Deserialize, Deserializer, Serialize, de};
use serde_json::Value;
use zeroize::Zeroizing;

use super::SubscriptionModel;
use crate::v1::{js_whitespace, present, valid_model_id, visible_ascii};

pub const MAX_PROVIDER_KEY_CONTEXT_WINDOWS: usize = 200;
pub const MAX_CONTEXT_WINDOW_TOKENS: usize = 16_000_000;

#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub enum ProviderKeyProvider {
    OpenAi,
    Anthropic,
    Gemini,
    #[serde(rename = "openai_compatible")]
    OpenAiCompatible,
}

impl ProviderKeyProvider {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OpenAi => "openai",
            Self::Anthropic => "anthropic",
            Self::Gemini => "gemini",
            Self::OpenAiCompatible => "openai_compatible",
        }
    }

    #[must_use]
    pub fn from_storage(provider: &str) -> Option<Self> {
        match provider {
            "openai" => Some(Self::OpenAi),
            "anthropic" => Some(Self::Anthropic),
            "gemini" => Some(Self::Gemini),
            "openai_compatible" => Some(Self::OpenAiCompatible),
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
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub base_url: Option<String>,
    pub context_windows: BTreeMap<String, usize>,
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
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateProviderKeyRequest {
    #[cfg_attr(feature = "openapi", schema(pattern = "^[a-z0-9][a-z0-9-]{0,62}$"))]
    pub name: String,
    pub provider: ProviderKeyProvider,
    pub secret: ProviderKeySecret,
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(feature = "openapi", schema(nullable = false, max_length = 2048))]
    pub base_url: Option<String>,
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct ReplaceProviderKeySecretRequest {
    pub secret: ProviderKeySecret,
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SetProviderKeyContextWindowsRequest {
    #[serde(deserialize_with = "deserialize_context_windows")]
    #[cfg_attr(feature = "openapi", schema(schema_with = context_windows_schema))]
    pub context_windows: BTreeMap<String, usize>,
}

#[cfg(feature = "openapi")]
fn context_windows_schema() -> utoipa::openapi::RefOr<utoipa::openapi::Schema> {
    use utoipa::openapi::{ObjectBuilder, schema::Type};

    ObjectBuilder::new()
        .schema_type(Type::Object)
        .max_properties(Some(MAX_PROVIDER_KEY_CONTEXT_WINDOWS))
        .additional_properties(Some(
            ObjectBuilder::new()
                .schema_type(Type::Integer)
                .minimum(Some(1.0))
                .maximum(Some(16_000_000.0)),
        ))
        .into()
}

fn deserialize_context_windows<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeMap<String, usize>, D::Error> {
    struct Visitor;

    impl<'de> de::Visitor<'de> for Visitor {
        type Value = BTreeMap<String, usize>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a map of model ids to context window sizes")
        }

        fn visit_map<A: de::MapAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
            let mut windows = BTreeMap::new();
            let mut count = 0usize;
            while let Some(key) = access.next_key::<String>()? {
                count += 1;
                if count > MAX_PROVIDER_KEY_CONTEXT_WINDOWS {
                    return Err(de::Error::custom("too many context windows"));
                }
                // Decode each value as JSON so serde_path_to_error stays on contextWindows
                // instead of falling back to "request" for model ids with hyphens or "@".
                let raw: Value = access.next_value()?;
                if !valid_model_id(&key) {
                    return Err(de::Error::custom("invalid model id"));
                }
                let Some(tokens) = raw
                    .as_u64()
                    .and_then(|n| usize::try_from(n).ok())
                    .filter(|n| (1..=MAX_CONTEXT_WINDOW_TOKENS).contains(n))
                else {
                    return Err(de::Error::custom("invalid context window"));
                };
                windows.insert(key, tokens);
            }
            Ok(windows)
        }
    }

    deserializer.deserialize_map(Visitor)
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
