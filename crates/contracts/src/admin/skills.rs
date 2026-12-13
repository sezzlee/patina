use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SkillUsage {
    pub versions: Vec<SkillVersionUsage>,
    pub totals: SkillUsageCounts,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SkillVersionUsage {
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub version: i32,
    pub usage: SkillUsageCounts,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SkillUsageCounts {
    #[cfg_attr(feature = "openapi", schema(minimum = 0))]
    pub pinned_runs: i64,
    #[cfg_attr(feature = "openapi", schema(minimum = 0))]
    pub loaded_runs: i64,
    #[serde(deserialize_with = "crate::v1::nullable_timestamp")]
    #[cfg_attr(feature = "openapi", schema(required = true, format = DateTime))]
    pub last_loaded_at: Option<String>,
}
