use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize, de::Error as _};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{RunId, SessionId, admin::UsdAmount};

use super::{
    InvalidField,
    requests::{present, validate_attribution},
    valid_run_feature,
};

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "openapi", schema(pattern = "^[a-z0-9._-]{1,64}$"))]
#[serde(transparent)]
pub struct UsageSlug(#[serde(deserialize_with = "usage_slug")] String);

impl UsageSlug {
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn usage_slug<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let slug = String::deserialize(d)?;
    if valid_run_feature(&slug) {
        Ok(slug)
    } else {
        Err(D::Error::custom(
            "expected 1 to 64 lowercase slug characters",
        ))
    }
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ReportUsageRequest {
    pub service: UsageSlug,
    #[cfg_attr(
        feature = "openapi",
        schema(minimum = 1, maximum = 9_007_199_254_740_991_i64)
    )]
    pub quantity: i64,
    pub unit: UsageSlug,
    /// Decimal USD with up to nine fractional digits and a maximum of 999999.999999999.
    pub cost_usd: UsdAmount,
    /// Defaults to the server time. Must be within run retention and at most 24 hours ahead.
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = DateTime, nullable = false))]
    pub occurred_at: Option<DateTime<Utc>>,
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, pattern = "^[a-z0-9._-]{1,64}$")
    )]
    pub feature: Option<String>,
    /// Up to 16 attribution tags, with the same key and value limits as run tags.
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub tags: Option<BTreeMap<String, String>>,
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub run_id: Option<RunId>,
    #[serde(default, deserialize_with = "present")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub session_id: Option<SessionId>,
}

impl ReportUsageRequest {
    pub fn validate(&self) -> Result<(), InvalidField> {
        validate_attribution(self.feature.as_deref(), self.tags.as_ref())?;
        if !(1..=9_007_199_254_740_991).contains(&self.quantity) {
            return Err(InvalidField("quantity"));
        }
        let amount = self.cost_usd.as_str();
        let whole = amount.split_once('.').map_or(amount, |(whole, _)| whole);
        if whole.trim_start_matches('0').len() > 6 {
            return Err(InvalidField("costUsd"));
        }
        Ok(())
    }

    pub fn digest(&self) -> Result<[u8; 32], serde_json::Error> {
        Ok(Sha256::digest(serde_json::to_vec(self)?).into())
    }
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct UsageRecord {
    pub id: Uuid,
    pub service: UsageSlug,
    #[cfg_attr(
        feature = "openapi",
        schema(minimum = 1, maximum = 9_007_199_254_740_991_i64)
    )]
    pub quantity: i64,
    pub unit: UsageSlug,
    pub cost_usd: UsdAmount,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = DateTime))]
    pub occurred_at: DateTime<Utc>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub feature: Option<String>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub tags: Option<BTreeMap<String, String>>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub run_id: Option<RunId>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub session_id: Option<SessionId>,
    #[cfg_attr(feature = "openapi", schema(value_type = String, format = DateTime))]
    pub created_at: DateTime<Utc>,
}
