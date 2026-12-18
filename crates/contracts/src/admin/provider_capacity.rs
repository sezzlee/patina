use std::{fmt, str::FromStr};

use serde::{Deserialize, Deserializer, Serialize, de};
use thiserror::Error;
use uuid::Uuid;

use super::SubscriptionProvider;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub enum CapacityCredentialKind {
    Apikey,
    Chatgpt,
    Antigravity,
    Claude,
}

#[derive(Clone, Debug, PartialEq, Eq, Error)]
#[error("unknown capacity credential kind: {0}")]
pub struct UnknownCapacityCredentialKind(pub String);

impl CapacityCredentialKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Apikey => "apikey",
            Self::Chatgpt => "chatgpt",
            Self::Antigravity => "antigravity",
            Self::Claude => "claude",
        }
    }

    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "apikey" => Some(Self::Apikey),
            "chatgpt" => Some(Self::Chatgpt),
            "antigravity" => Some(Self::Antigravity),
            "claude" => Some(Self::Claude),
            _ => None,
        }
    }

    #[must_use]
    pub const fn subscription_provider(self) -> Option<SubscriptionProvider> {
        match self {
            Self::Apikey => None,
            Self::Chatgpt => Some(SubscriptionProvider::Chatgpt),
            Self::Antigravity => Some(SubscriptionProvider::Antigravity),
            Self::Claude => Some(SubscriptionProvider::Claude),
        }
    }
}

impl From<SubscriptionProvider> for CapacityCredentialKind {
    fn from(provider: SubscriptionProvider) -> Self {
        match provider {
            SubscriptionProvider::Chatgpt => Self::Chatgpt,
            SubscriptionProvider::Antigravity => Self::Antigravity,
            SubscriptionProvider::Claude => Self::Claude,
        }
    }
}

impl fmt::Display for CapacityCredentialKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for CapacityCredentialKind {
    type Err = UnknownCapacityCredentialKind;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value).ok_or_else(|| UnknownCapacityCredentialKind(value.to_owned()))
    }
}

impl TryFrom<String> for CapacityCredentialKind {
    type Error = UnknownCapacityCredentialKind;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value).ok_or(UnknownCapacityCredentialKind(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct CapacityCredentialRef {
    pub kind: CapacityCredentialKind,
    pub name: String,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum CapacityCooldownReason {
    ProviderRateLimited,
    SubscriptionWindow,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct CapacityCooldown {
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub until: String,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub reason: Option<CapacityCooldownReason>,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct CapacityUsage {
    #[cfg_attr(feature = "openapi", schema(required = true, minimum = 0))]
    pub max_concurrent: Option<i32>,
    #[cfg_attr(feature = "openapi", schema(minimum = 0))]
    pub live_permits: i64,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub cooldown: Option<CapacityCooldown>,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct CredentialCapacity {
    #[serde(flatten)]
    pub credential: CapacityCredentialRef,
    pub credit_exhausted: bool,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub scope_id: Option<Uuid>,
    #[serde(flatten)]
    pub usage: CapacityUsage,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub shared_scope_id: Option<Uuid>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub effective_cooldown: Option<CapacityCooldown>,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct SharedCapacityScope {
    pub id: Uuid,
    #[serde(flatten)]
    pub usage: CapacityUsage,
    pub members: Vec<CapacityCredentialRef>,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ListProviderCapacityResponse {
    pub credentials: Vec<CredentialCapacity>,
    pub shared_scopes: Vec<SharedCapacityScope>,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct CapacityScopeSettings {
    pub id: Uuid,
    #[cfg_attr(feature = "openapi", schema(required = true, minimum = 0))]
    pub max_concurrent: Option<i32>,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SetCredentialCapacityRequest {
    /// Explicitly clear the credit block after funding. Supply the current capacity settings unchanged.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub clear_credit_exhaustion: bool,
    #[serde(deserialize_with = "ceiling")]
    #[cfg_attr(feature = "openapi", schema(required = true, minimum = 0))]
    pub max_concurrent: Option<i32>,
    #[serde(deserialize_with = "nullable_scope")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub shared_scope_id: Option<Uuid>,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SetCapacityScopeRequest {
    #[serde(deserialize_with = "ceiling")]
    #[cfg_attr(feature = "openapi", schema(required = true, minimum = 0))]
    pub max_concurrent: Option<i32>,
}

fn ceiling<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<i32>, D::Error> {
    let ceiling = Option::<i32>::deserialize(deserializer)?;
    if ceiling.is_some_and(|value| value < 0) {
        return Err(de::Error::custom("expected a non-negative integer or null"));
    }
    Ok(ceiling)
}

fn nullable_scope<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Uuid>, D::Error> {
    Option::<Uuid>::deserialize(deserializer)
}
