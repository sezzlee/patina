use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use uuid::Uuid;

use super::{CatalogDefinition, PlanTarget, present};

#[derive(Clone, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct PublicationMapping {
    pub parameters: Vec<String>,
    pub templates: Vec<TaskTemplate>,
}

#[derive(Clone, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct TaskTemplate {
    pub slot: String,
    pub parts: Vec<TemplatePart>,
}

#[derive(Clone, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum TemplatePart {
    Text {
        text: String,
        #[serde(default, rename = "applicationAuthored")]
        application_authored: bool,
    },
    Input {
        name: String,
    },
    Result {
        slot: String,
    },
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "camelCase", deny_unknown_fields)]
pub enum PublicationDestination {
    Create {
        name: String,
        #[serde(rename = "displayName")]
        display_name: String,
    },
    Version {
        #[serde(rename = "entryId")]
        entry_id: Uuid,
        #[serde(rename = "expectedLatestVersion")]
        expected_latest_version: super::PositiveInt,
    },
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PreviewPlanPublication {
    #[cfg_attr(feature = "openapi", schema(minimum = 1))]
    pub revision: i64,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub destination: Option<PublicationDestination>,
    /// Omit to infer required string inputs from the templates.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub parameters: Option<Vec<String>>,
    #[serde(default)]
    pub templates: Vec<TaskTemplate>,
    /// Required above the direct task count when a pinned agent can call workflows.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, minimum = 1, maximum = 1000)
    )]
    pub max_invocations: Option<usize>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PublicationSlot {
    pub slot: String,
    pub stage: usize,
    pub position: usize,
    pub agent: PlanTarget,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum PublicationIssueCode {
    MissingDestination,
    UnmappedPrompt,
    UnknownSlot,
    DuplicateTemplate,
    InvalidParameter,
    UnusedParameter,
    UnknownParameter,
    UnknownResult,
    ResultNotEarlier,
    HistoricalText,
    InvalidText,
    StaticTemplate,
    BoundsExceeded,
    InvalidWorkflow,
    InvalidInvocationLimit,
    DependencyUnavailable,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct PublicationIssue {
    pub code: PublicationIssueCode,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub slot: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PublicationSchemaChange {
    pub input_changed: bool,
    pub output_changed: bool,
    /// The application must acknowledge these changes when approving publication.
    pub acknowledgment_required: bool,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct PlanPublicationPreview {
    pub valid: bool,
    pub revision: i64,
    pub compiler_version: u32,
    pub slots: Vec<PublicationSlot>,
    pub output_schema: Map<String, Value>,
    pub direct_invocations: usize,
    pub nested_workflows: bool,
    pub issues: Vec<PublicationIssue>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub destination: Option<PublicationDestination>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub schema_change: Option<PublicationSchemaChange>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub resolved: Option<CatalogDefinition>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub definition_digest: Option<String>,
    /// Issued only to the scoped application. Expires after 15 minutes.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub preview_token: Option<String>,
}
