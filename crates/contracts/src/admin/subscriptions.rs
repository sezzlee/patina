use std::{fmt, str::FromStr};

use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};
use serde_json::Number;
use thiserror::Error;

use super::valid_name;
use crate::v1::{nullable, nullable_timestamp, timestamp};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionProvider {
    #[default]
    Chatgpt,
    Antigravity,
    Claude,
}

#[derive(Clone, Debug, PartialEq, Eq, Error)]
#[error("unknown subscription provider: {0}")]
pub struct UnknownSubscriptionProvider(pub String);

impl SubscriptionProvider {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Chatgpt => "chatgpt",
            Self::Antigravity => "antigravity",
            Self::Claude => "claude",
        }
    }

    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "chatgpt" => Some(Self::Chatgpt),
            "antigravity" => Some(Self::Antigravity),
            "claude" => Some(Self::Claude),
            _ => None,
        }
    }

    #[must_use]
    pub fn credential_ref(self, name: &str) -> String {
        format!("{}:{name}", self.as_str())
    }

    #[must_use]
    pub fn split_credential_ref(reference: &str) -> Option<(Self, &str)> {
        let (prefix, name) = reference.split_once(':')?;
        Some((Self::parse(prefix)?, name))
    }

    #[must_use]
    pub fn parse_credential_ref(reference: &str) -> Option<(Self, &str)> {
        Self::split_credential_ref(reference).filter(|(_, name)| valid_name(name))
    }
}

impl fmt::Display for SubscriptionProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for SubscriptionProvider {
    type Err = UnknownSubscriptionProvider;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value).ok_or_else(|| UnknownSubscriptionProvider(value.to_owned()))
    }
}

impl TryFrom<String> for SubscriptionProvider {
    type Error = UnknownSubscriptionProvider;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value).ok_or(UnknownSubscriptionProvider(value))
    }
}

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct CreateSubscriptionAccountRequest {
    #[cfg_attr(feature = "openapi", schema(pattern = "^[a-z0-9][a-z0-9-]{0,62}$"))]
    pub name: String,
    // Panels and scripts from before other providers existed send only `name`.
    #[serde(default)]
    pub provider: SubscriptionProvider,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionAccountStatus {
    AwaitingLogin,
    Active,
    Expired,
    Revoked,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ListSubscriptionStatusesResponse {
    pub accounts: Vec<SubscriptionStatus>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct SubscriptionStatus {
    pub name: String,
    pub provider: SubscriptionProvider,
    pub credential_ref: String,
    pub status: SubscriptionAccountStatus,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub plan_type: Option<String>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub rate_limits: Option<SubscriptionRateLimits>,
    pub models: Vec<SubscriptionModel>,
    #[cfg_attr(feature = "openapi", schema(required = true, format = DateTime))]
    pub refreshed_at: Option<String>,
    pub refresh_requested: bool,
    #[cfg_attr(feature = "openapi", schema(required = true, format = DateTime))]
    pub last_used_at: Option<String>,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub created_at: String,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct SubscriptionAccount {
    pub name: String,
    pub provider: SubscriptionProvider,
    pub credential_ref: String,
    pub status: SubscriptionAccountStatus,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub plan_type: Option<String>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub login: Option<SubscriptionLogin>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub rate_limits: Option<SubscriptionRateLimits>,
    pub models: Vec<SubscriptionModel>,
    #[cfg_attr(feature = "openapi", schema(required = true, format = DateTime))]
    pub refreshed_at: Option<String>,
    pub refresh_requested: bool,
    #[cfg_attr(feature = "openapi", schema(required = true, format = DateTime))]
    pub last_used_at: Option<String>,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub created_at: String,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct SubscriptionLogin {
    pub kind: SubscriptionLoginKind,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub user_code: Option<String>,
    #[cfg_attr(feature = "openapi", schema(format = "uri"))]
    pub verification_url: String,
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub expires_at: String,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub enum SubscriptionLoginKind {
    DeviceCode,
    Paste,
}

pub const SUBSCRIPTION_CALLBACK_MAX_BYTES: usize = 4096;

#[derive(Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct SubmitSubscriptionLoginCallbackRequest {
    #[cfg_attr(feature = "openapi", schema(min_length = 1, max_length = 4096))]
    pub callback: String,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct SubscriptionRateLimitWindow {
    #[serde(serialize_with = "serialize_percent")]
    #[cfg_attr(feature = "openapi", schema(value_type = f64))]
    pub used_percent: Number,
    #[serde(deserialize_with = "nullable_window_minutes")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub window_minutes: Option<i64>,
    #[serde(deserialize_with = "nullable_timestamp")]
    #[cfg_attr(feature = "openapi", schema(required = true, format = DateTime))]
    pub resets_at: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct SubscriptionRateLimits {
    #[serde(deserialize_with = "nullable")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub primary: Option<SubscriptionRateLimitWindow>,
    #[serde(deserialize_with = "nullable")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub secondary: Option<SubscriptionRateLimitWindow>,
    #[serde(deserialize_with = "nullable")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub ordinary_usage_allowed: Option<bool>,
    #[serde(deserialize_with = "timestamp")]
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub checked_at: String,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct SubscriptionModel {
    pub id: String,
    #[serde(deserialize_with = "nullable")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub display_name: Option<String>,
    pub efforts: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub capabilities: Option<super::ModelCapabilities>,

    #[serde(default, deserialize_with = "nullable")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub quota: Option<ModelQuota>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ModelQuota {
    #[serde(serialize_with = "serialize_percent")]
    #[cfg_attr(feature = "openapi", schema(value_type = f64))]
    pub remaining_percent: Number,
    #[serde(default, deserialize_with = "nullable_timestamp")]
    #[cfg_attr(feature = "openapi", schema(required = true, format = DateTime))]
    pub resets_at: Option<String>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ListSubscriptionAccountsResponse {
    pub accounts: Vec<SubscriptionAccount>,
}

fn serialize_percent<S: Serializer>(value: &Number, serializer: S) -> Result<S::Ok, S::Error> {
    if let Some(integer) = integer_number(value) {
        serializer.serialize_i64(integer)
    } else {
        value.serialize(serializer)
    }
}

fn nullable_window_minutes<'de, D: Deserializer<'de>>(d: D) -> Result<Option<i64>, D::Error> {
    nullable::<D, Number>(d)?
        .map(|number| {
            integer_number(&number).ok_or_else(|| D::Error::custom("expected a safe integer"))
        })
        .transpose()
}

fn integer_number(number: &Number) -> Option<i64> {
    const SAFE_INTEGER: u64 = 9_007_199_254_740_991;
    let value = number.as_i64().or_else(|| {
        let number = number.as_f64()?;
        ryu_js::Buffer::new().format_finite(number).parse().ok()
    })?;
    (value.unsigned_abs() <= SAFE_INTEGER).then_some(value)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        SubscriptionLogin, SubscriptionLoginKind, SubscriptionModel, SubscriptionProvider,
    };

    #[test]
    fn stored_model_without_quota_still_reads_and_writes_null() {
        let stored = json!({"id": "gemini-3-pro", "displayName": null, "efforts": []});

        let model: SubscriptionModel = serde_json::from_value(stored).unwrap();

        assert!(model.quota.is_none());
        assert_eq!(serde_json::to_value(&model).unwrap()["quota"], json!(null));
    }

    #[test]
    fn model_quota_round_trips_the_catalog_shape() {
        let stored = json!({
            "id": "gemini-3-pro",
            "displayName": null,
            "efforts": [],
            "quota": {"remainingPercent": 62.5, "resetsAt": "2026-12-16T20:00:00.000Z"},
        });

        let model: SubscriptionModel = serde_json::from_value(stored.clone()).unwrap();

        assert_eq!(serde_json::to_value(&model).unwrap(), stored);
    }

    #[test]
    fn provider_serializes_and_parses_credential_refs() {
        for (provider, expected) in [
            (SubscriptionProvider::Chatgpt, "chatgpt"),
            (SubscriptionProvider::Antigravity, "antigravity"),
            (SubscriptionProvider::Claude, "claude"),
        ] {
            assert_eq!(serde_json::to_value(provider).unwrap(), json!(expected));
            assert_eq!(
                serde_json::from_value::<SubscriptionProvider>(json!(expected)).unwrap(),
                provider
            );
            assert_eq!(provider.as_str(), expected);
            let reference = provider.credential_ref("work-1");
            assert_eq!(reference, format!("{expected}:work-1"));
            assert_eq!(
                SubscriptionProvider::parse_credential_ref(&reference),
                Some((provider, "work-1"))
            );
        }
        assert_eq!(
            SubscriptionProvider::parse_credential_ref("apikey:prod"),
            None
        );
        assert_eq!(SubscriptionProvider::parse_credential_ref("claude:"), None);
        assert_eq!(
            SubscriptionProvider::parse_credential_ref("claude:BadName"),
            None
        );
    }

    #[test]
    fn subscription_login_serializes_optional_user_code() {
        let with_code = SubscriptionLogin {
            kind: SubscriptionLoginKind::DeviceCode,
            user_code: Some("ABCD-EFGH".into()),
            verification_url: "https://auth.example/device".into(),
            expires_at: "2026-04-10T00:00:00.000Z".into(),
        };
        assert_eq!(
            serde_json::to_value(with_code).unwrap(),
            json!({
                "kind": "deviceCode",
                "userCode": "ABCD-EFGH",
                "verificationUrl": "https://auth.example/device",
                "expiresAt": "2026-04-10T00:00:00.000Z",
            })
        );

        let without_code = SubscriptionLogin {
            kind: SubscriptionLoginKind::Paste,
            user_code: None,
            verification_url: "https://auth.example/oauth".into(),
            expires_at: "2026-04-10T00:00:00.000Z".into(),
        };
        assert_eq!(
            serde_json::to_value(without_code).unwrap(),
            json!({
                "kind": "paste",
                "userCode": null,
                "verificationUrl": "https://auth.example/oauth",
                "expiresAt": "2026-04-10T00:00:00.000Z",
            })
        );
    }
}
