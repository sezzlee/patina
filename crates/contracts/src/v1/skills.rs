use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use uuid::Uuid;

use super::{nullable, timestamp};

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SkillSummary {
    pub plugin_id: Option<Uuid>,
    pub id: Uuid,
    pub name: String,
    #[serde(deserialize_with = "nullable")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub description: Option<String>,
    #[serde(deserialize_with = "nullable")]
    #[cfg_attr(feature = "openapi", schema(required = true, minimum = 1))]
    pub default_version: Option<i32>,
    #[serde(deserialize_with = "nullable")]
    #[cfg_attr(feature = "openapi", schema(required = true, minimum = 1))]
    pub latest_version: Option<i32>,
    #[serde(deserialize_with = "timestamp")]
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub updated_at: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SkillVersion {
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub version: i32,
    #[cfg_attr(feature = "openapi", schema(pattern = "^[0-9a-f]{64}$"))]
    pub sha256: String,
    pub description: String,
    #[cfg_attr(feature = "openapi", schema(minimum = 0))]
    pub size_bytes: i32,
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub file_count: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<SkillVersionSource>,
    #[serde(deserialize_with = "timestamp")]
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub created_at: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum SkillVersionSource {
    Zip,
    Github {
        repository: String,
        #[serde(rename = "ref")]
        git_ref: String,
        #[cfg_attr(feature = "openapi", schema(pattern = "^[0-9a-f]{40}$"))]
        commit: String,
        path: String,
    },
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SkillList {
    pub skills: Vec<SkillSummary>,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SkillVersionList {
    pub versions: Vec<SkillVersion>,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SkillUploadResponse {
    pub skill: SkillSummary,
    pub version: SkillVersion,
    pub created: bool,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SetSkillDefaultRequest {
    #[serde(deserialize_with = "nullable")]
    #[cfg_attr(feature = "openapi", schema(required = true, minimum = 1))]
    pub version: Option<i32>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ImportSkillRequest {
    pub source: String,
    pub skill: Option<String>,
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(default = false))]
    pub make_default: bool,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ImportSkillLockRequest {
    /// The skills-lock.json object (at most 256 KiB and 64 skills).
    #[cfg_attr(feature = "openapi", schema(value_type = Object))]
    pub lock: Box<RawValue>,
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(default = false))]
    pub make_default: bool,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SkillLockImportResponse {
    pub results: Vec<SkillLockImportResult>,
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SkillLockImportResult {
    pub name: String,
    pub outcome: SkillLockImportOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false, minimum = 1))]
    pub version: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub reason: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum SkillLockImportOutcome {
    Created,
    Existing,
    Refused,
    Failed,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SyncSkillRequest {
    #[serde(default)]
    #[cfg_attr(feature = "openapi", schema(default = false))]
    pub make_default: bool,
}
