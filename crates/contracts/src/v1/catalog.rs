use super::{
    Instructions, InvalidField, PositiveInt, ReasoningEffort, RunLimits, WorkflowDefinition,
};
use crate::ProfileId;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use uuid::Uuid;

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum AgentSelector {
    Catalog { id: Uuid, version: PositiveInt },
    Inline { definition: Box<AgentDefinition> },
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum WorkflowSelector {
    Catalog { id: Uuid, version: PositiveInt },
    Inline { definition: Box<WorkflowDefinition> },
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProfileBinding {
    pub id: ProfileId,
    pub revision: PositiveInt,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentDefinition {
    #[cfg_attr(feature = "openapi", schema(minimum = 1, maximum = 1))]
    pub format_version: u8,
    pub profile: ProfileBinding,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "super::present"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub role: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "super::present"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub instructions: Option<Instructions>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "super::present"
    )]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, pattern = "^[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}$")
    )]
    pub model: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "super::present"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub reasoning_effort: Option<ReasoningEffort>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "super::present"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub tools: Option<AgentTools>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "super::present"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub limits: Option<RunLimits>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "super::present"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub output_schema: Option<Map<String, Value>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "super::present"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub sandbox_mode: Option<SandboxRestriction>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub enum SandboxRestriction {
    Off,
}

#[derive(Deserialize, Serialize, Default)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AgentTools {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "super::present"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub native: Option<super::RunNativeTools>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "super::present"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub web_search: Option<super::RunWebSearch>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "super::present"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub gateway: Option<Vec<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "super::present"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub external: Option<Vec<Uuid>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "super::present"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub delegation: Option<bool>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "super::present"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub questions: Option<bool>,
    #[cfg_attr(feature = "openapi", schema(no_recursion))]
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "super::present"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub workflows: Option<Vec<WorkflowSelector>>,
    /// Named, exact catalog versions available to the children tool.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "super::present"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false, max_items = 8))]
    pub children: Option<Vec<ChildAgent>>,
    /// Request a plan for this agent's own run. Requires profile planning and split access.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "super::present"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub planning: Option<bool>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct ChildAgent {
    #[cfg_attr(feature = "openapi", schema(pattern = "^[A-Za-z0-9_-]{1,64}$"))]
    pub name: String,
    #[cfg_attr(feature = "openapi", schema(max_length = 200, pattern = "^.*$"))]
    pub purpose: String,
    pub id: Uuid,
    pub version: PositiveInt,
}

impl ChildAgent {
    #[must_use]
    pub fn selector(&self) -> AgentSelector {
        AgentSelector::Catalog {
            id: self.id,
            version: self.version,
        }
    }
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(
    tag = "kind",
    content = "definition",
    rename_all = "lowercase",
    deny_unknown_fields
)]
pub enum CatalogDefinition {
    Agent(Box<AgentDefinition>),
    Workflow(Box<WorkflowDefinition>),
}

#[derive(Deserialize, Serialize, Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub enum CatalogKind {
    Agent,
    Workflow,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateCatalogEntry {
    pub name: String,
    pub display_name: String,
    pub body: CatalogDefinition,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PublishCatalogVersion {
    pub body: CatalogDefinition,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "super::present"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub expected_latest_version: Option<PositiveInt>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RollbackCatalogWorkflow {
    pub source_version: PositiveInt,
    pub expected_latest_version: PositiveInt,
    #[cfg_attr(feature = "openapi", schema(pattern = "^sha256:[0-9a-f]{64}$"))]
    pub expected_source_digest: String,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct CatalogRollbackReceipt {
    pub id: Uuid,
    pub previous_version: i32,
    pub rollback_source_version: i32,
    pub approved_definition_digest: String,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct CatalogRollbackResult {
    pub version: CatalogVersion,
    pub receipt: CatalogRollbackReceipt,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CatalogEntry {
    pub id: Uuid,
    pub kind: CatalogKind,
    pub name: String,
    pub display_name: String,
    pub latest_version: i32,
    pub created_at: String,
    pub archived_at: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CatalogVersion {
    pub entry_id: Uuid,
    pub version: i32,
    pub digest: String,
    pub published_at: String,
    pub published_by: String,
    pub body: CatalogDefinition,
}

#[derive(Deserialize, Serialize, Clone, Debug)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
pub enum DefinitionIdentity {
    Catalog {
        id: Uuid,
        version: i32,
        digest: String,
    },
    Inline {
        digest: String,
    },
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowToolNode {
    pub id: String,
    pub target: GatewayTarget,
    pub arguments: super::WorkflowExpression,
    pub output_schema: Map<String, Value>,
    pub timeout_ms: PositiveInt,
    pub max_output_bytes: PositiveInt,
    #[serde(
        default,
        deserialize_with = "super::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub retry: Option<super::WorkflowRetry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub catch: Vec<super::WorkflowCatch>,
    #[serde(default)]
    pub on_failure: super::WorkflowOnFailure,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GatewayTarget {
    pub source: GatewaySource,
    pub name: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "super::present"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub schema_digest: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "super::present"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub effect: Option<GatewayEffect>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "super::present"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub input_schema: Option<Map<String, Value>>,
}

#[derive(Deserialize, Serialize, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub enum GatewaySource {
    Gateway,
}

#[derive(Deserialize, Serialize, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
pub enum GatewayEffect {
    Read,
    Write,
}

impl AgentSelector {
    pub fn validate(&self) -> Result<(), InvalidField> {
        if let Self::Inline { definition } = self {
            definition.validate()?;
        }
        Ok(())
    }
}
impl AgentDefinition {
    pub fn validate(&self) -> Result<(), InvalidField> {
        self.invalid_fields()
            .into_iter()
            .next()
            .map_or(Ok(()), |name| {
                Err(InvalidField(match name {
                    "profile.id" => "profileId",
                    "formatVersion" | "role" | "model" => "agent",
                    other => other,
                }))
            })
    }

    #[must_use]
    pub fn invalid_fields(&self) -> Vec<&'static str> {
        let mut fields = Vec::new();
        if self.profile.id.validate().is_err() {
            fields.push("profile.id");
        }
        if self.format_version != 1 {
            fields.push("formatVersion");
        }
        if self
            .role
            .as_deref()
            .is_some_and(|s| s.trim().is_empty() || s.len() > 1024 || s.contains('\0'))
        {
            fields.push("role");
        }
        if self.model.as_deref().is_some_and(|s| {
            s.len() > 200
                || !s.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
                || !s
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._:/-".contains(&b))
        }) {
            fields.push("model");
        }
        if let Some(children) = self.tools.as_ref().and_then(|t| t.children.as_ref()) {
            let mut names = std::collections::BTreeSet::new();
            if children.len() > 8
                || children.iter().any(|c| {
                    !(1..=64).contains(&c.name.len())
                        || !c
                            .name
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
                        || !names.insert(&c.name)
                        || c.purpose.chars().count() > 200
                        || c.purpose.contains(|ch: char| {
                            ch.is_control() || matches!(ch, '\u{2028}' | '\u{2029}')
                        })
                })
            {
                fields.push("tools.children");
            }
        }
        if let Some(i) = &self.instructions {
            fields.extend(i.invalid_fields());
        }
        if self
            .output_schema
            .as_ref()
            .is_some_and(|s| super::validate_workflow_output_schema(s).is_err())
        {
            fields.push("outputSchema");
        }
        fields
    }
    #[must_use]
    pub fn narrow_tools(
        &self,
        requested: Option<super::RunToolOverrides>,
    ) -> Option<super::RunToolOverrides> {
        let mut tools = requested.unwrap_or(super::RunToolOverrides {
            native: None,
            web_search: None,
        });
        if self.sandbox_mode.is_some() || self.tools.as_ref().is_some_and(|t| t.native.is_some()) {
            tools.native = Some(super::RunNativeTools::None);
        }
        if self.tools.as_ref().is_some_and(|t| t.web_search.is_some()) {
            tools.web_search = Some(super::RunWebSearch::Off);
        }
        (tools.web_search.is_some() || tools.native.is_some()).then_some(tools)
    }
    pub fn effective_instructions(&self) -> Result<Option<Value>, serde_json::Error> {
        let mut value = self
            .instructions
            .as_ref()
            .map(serde_json::to_value)
            .transpose()?;
        if let Some(role) = &self.role {
            let obj = value.get_or_insert_with(|| Value::Object(Map::new()));
            obj["system"] = Value::String(
                obj["system"]
                    .as_str()
                    .map_or_else(|| role.clone(), |s| format!("{role}\n{s}")),
            );
        }
        Ok(value)
    }
}
impl WorkflowSelector {
    #[must_use]
    pub fn inline(&self) -> Option<&WorkflowDefinition> {
        match self {
            Self::Inline { definition } => Some(definition),
            Self::Catalog { .. } => None,
        }
    }
}
impl RunLimits {
    #[must_use]
    pub fn narrowed(self, other: Self) -> Self {
        fn min(a: Option<PositiveInt>, b: Option<PositiveInt>) -> Option<PositiveInt> {
            a.into_iter().chain(b).min_by_key(|n| n.get())
        }
        Self {
            deadline_ms: min(self.deadline_ms, other.deadline_ms),
            input_wait_ms: min(self.input_wait_ms, other.input_wait_ms),
            max_total_input_wait_ms: min(
                self.max_total_input_wait_ms,
                other.max_total_input_wait_ms,
            ),
            max_output_tokens: min(self.max_output_tokens, other.max_output_tokens),
        }
    }
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct CatalogEntries {
    pub entries: Vec<CatalogEntry>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct CatalogVersions {
    pub versions: Vec<CatalogVersion>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct ValidateCatalogDefinition {
    pub body: CatalogDefinition,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct CatalogIssue {
    /// JSON Pointer relative to the submitted body.
    pub path: String,
    pub code: super::ErrorCode,
    pub message: String,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct CatalogValidation {
    pub valid: bool,
    pub issues: Vec<CatalogIssue>,
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub resolved: Option<CatalogDefinition>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn planning_preserves_absent_and_explicit_agent_settings() {
        for value in [
            json!({}),
            json!({"planning":false}),
            json!({"planning":true}),
        ] {
            let tools: AgentTools = serde_json::from_value(value.clone()).unwrap();
            assert_eq!(serde_json::to_value(tools).unwrap(), value);
        }
        for invalid in [json!(null), json!("true"), json!(1)] {
            assert!(serde_json::from_value::<AgentTools>(json!({"planning":invalid})).is_err());
        }
    }

    #[test]
    fn child_agents_are_unique_bounded_exact_catalog_versions() {
        let agent = |children: Value| json!({"formatVersion":1,"profile":{"id":"demo","revision":1},"tools":{"children":children}});
        let child =
            json!({"name":"A_-1","purpose":"é".repeat(200),"id":Uuid::now_v7(),"version":1});
        let value = agent(json!([child]));
        let definition: AgentDefinition = serde_json::from_value(value.clone()).unwrap();
        assert!(definition.validate().is_ok());
        assert_eq!(serde_json::to_value(definition).unwrap(), value);
        let valid = |children| {
            serde_json::from_value::<AgentDefinition>(agent(children))
                .is_ok_and(|a| a.validate().is_ok())
        };
        assert!(!valid(json!([child, child])));
        assert!(!valid(Value::Null));
        let many = (0..9)
            .map(|i| {
                let mut c = child.clone();
                c["name"] = json!(format!("a{i}"));
                c
            })
            .collect();
        assert!(!valid(Value::Array(many)));
        for (field, bad) in [
            ("name", json!("x.y")),
            ("name", json!("a".repeat(65))),
            ("purpose", json!("x\nb")),
            ("purpose", json!("é".repeat(201))),
            ("version", json!(0)),
            ("version", json!("latest")),
            ("definition", json!({})),
        ] {
            let mut c = child.clone();
            c[field] = bad;
            assert!(!valid(json!([c])));
        }
    }
}
