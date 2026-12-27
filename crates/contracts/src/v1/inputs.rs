use crate::RunId;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum WaitReason {
    Children,
    Member,
    Workflow,
    Input,
    McpTask,
    Box,
    Limit,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum LimitReason {
    SubscriptionWindow,
    ProviderCredit,
    RateLimit,
    #[serde(alias = "credit")]
    Usd,
    ApplicationBudget,
    ModelCalls,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct LimitWait {
    pub reason: LimitReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false, format = DateTime))]
    pub resets_at: Option<String>,
}

#[derive(Clone, Copy, Default, Debug, PartialEq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResumeRunRequest {
    #[serde(
        default,
        deserialize_with = "super::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false, exclusive_minimum = 0))]
    pub extra_usd: Option<f64>,
    #[serde(
        default,
        deserialize_with = "super::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false, minimum = 1))]
    pub extra_model_calls: Option<i32>,
}

#[derive(Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct ResumeRunReceipt {
    pub run_id: RunId,
    /// True if spend still meets or exceeds the raised ceiling.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub waiting_on_usd: Option<bool>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum InputSource {
    Agent,
    Gateway,
    ExternalMcpWrite,
    McpElicitation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum InputKind {
    Text,
    Choice,
    Approval,
    Form,
    Url,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum InputState {
    Open,
    Answered,
    Expired,
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum InputResolution {
    Answer,
    Approve,
    ApproveAlways,
    Decline,
    Accept,
    Cancel,
    Expired,
    Revoked,
    RunCancelled,
    Terminated,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct QuestionOption {
    pub id: String,
    pub label: String,
    #[serde(
        default,
        deserialize_with = "super::present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, min_length = 1, max_length = 512)
    )]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub recommended: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Question {
    Text {
        question: String,
        #[serde(
            default,
            deserialize_with = "super::present",
            skip_serializing_if = "Option::is_none"
        )]
        #[cfg_attr(
            feature = "openapi",
            schema(nullable = false, min_length = 1, max_length = 12)
        )]
        header: Option<String>,
    },
    Choice {
        question: String,
        #[serde(
            default,
            deserialize_with = "super::present",
            skip_serializing_if = "Option::is_none"
        )]
        #[cfg_attr(
            feature = "openapi",
            schema(nullable = false, min_length = 1, max_length = 12)
        )]
        header: Option<String>,
        #[cfg_attr(feature = "openapi", schema(min_items = 2, max_items = 5))]
        options: Vec<QuestionOption>,
        multiple: bool,
        #[serde(
            rename = "allowOther",
            default,
            skip_serializing_if = "std::ops::Not::not"
        )]
        allow_other: bool,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(untagged)]
pub enum QuestionAnswer {
    Single(String),
    Multiple(Vec<String>),
    Explicit(ExplicitAnswer),
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "source", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExplicitAnswer {
    Option {
        #[serde(rename = "optionIds")]
        #[cfg_attr(feature = "openapi", schema(min_items = 1, max_items = 5))]
        option_ids: Vec<String>,
    },
    Custom {
        #[cfg_attr(feature = "openapi", schema(min_length = 1, max_length = 16384))]
        text: String,
    },
    Mixed {
        #[serde(rename = "optionIds")]
        #[cfg_attr(feature = "openapi", schema(min_items = 1, max_items = 5))]
        option_ids: Vec<String>,
        #[cfg_attr(feature = "openapi", schema(min_length = 1, max_length = 16384))]
        text: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum AnswerSource {
    Text,
    Option,
    Custom,
    Mixed,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(
    tag = "source",
    rename_all = "snake_case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum InputRequest {
    Agent {
        question: Question,
    },
    Gateway {
        server: String,
        tool: String,
        target: String,
    },
    ExternalMcpWrite {
        server: String,
        tool: String,
        target: String,
    },
    McpElicitation {
        server: String,
        request: ServerQuestion,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ServerQuestion {
    Form {
        message: String,
        schema: Value,
    },
    Url {
        message: String,
        url: String,
        #[serde(rename = "elicitationId")]
        elicitation_id: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum AnswerRunInputRequest {
    Answer {
        value: QuestionAnswer,
    },
    Approve,
    ApproveAlways,
    Decline,
    Cancel,
    Accept {
        /// For URL elicitation, null and omission both mean no form content.
        #[serde(skip_serializing_if = "Option::is_none")]
        content: Option<Map<String, Value>>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RunInputReceipt {
    pub input_id: Uuid,
    pub run_id: RunId,
    pub state: InputState,
    pub resolution: InputResolution,
    pub resolved_at: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ChildInputOrigin {
    /// Catalog name of the agent that asked the question.
    pub agent: String,
    /// Zero-based position in the asking agent's split group.
    #[cfg_attr(feature = "openapi", schema(minimum = 0, maximum = 7))]
    pub task_index: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PendingInput {
    pub input_id: Uuid,
    pub tool_call_id: Uuid,
    pub source: InputSource,
    pub kind: InputKind,
    pub created_at: String,
    pub expires_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub origin: Option<ChildInputOrigin>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CatalogApproval {
    pub tool: String,
    pub source_id: String,
    pub connection_id: String,
    pub authorization_revision: String,
    pub definition_digest: String,
    pub arguments: serde_json::Map<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RunInputDetail {
    /// Only the owning application can approve a per-user gateway write.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub application_only: Option<bool>,
    /// Available only to the owning application for an open, confirmed write.
    /// Withhold approval if applicationOnly is true and this field is absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub catalog_approval: Option<CatalogApproval>,
    pub input_id: Uuid,
    pub run_id: RunId,
    pub tool_call_id: Uuid,
    pub source: InputSource,
    pub kind: InputKind,
    pub created_at: String,
    pub expires_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub origin: Option<ChildInputOrigin>,
    pub state: InputState,
    pub request: InputRequest,
    pub answer: Option<AnswerRunInputRequest>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub answer_source: Option<AnswerSource>,
    pub receipt: Option<RunInputReceipt>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn direct_input_metadata_and_detail_keep_their_wire_bytes() {
        let pending = r#"{"inputId":"00000000-0000-0000-0000-000000000001","toolCallId":"00000000-0000-0000-0000-000000000002","source":"agent","kind":"text","createdAt":"2026-01-01T00:00:00Z","expiresAt":"2026-01-02T00:00:00Z"}"#;
        let detail = r#"{"inputId":"00000000-0000-0000-0000-000000000001","runId":"00000000-0000-0000-0000-000000000003","toolCallId":"00000000-0000-0000-0000-000000000002","source":"agent","kind":"text","createdAt":"2026-01-01T00:00:00Z","expiresAt":"2026-01-02T00:00:00Z","state":"open","request":{"source":"agent","question":{"kind":"text","question":"Where?"}},"answer":null,"receipt":null}"#;
        let metadata: PendingInput = serde_json::from_str(pending).unwrap();
        let input: RunInputDetail = serde_json::from_str(detail).unwrap();
        assert_eq!(serde_json::to_string(&metadata).unwrap(), pending);
        assert_eq!(serde_json::to_string(&input).unwrap(), detail);
    }

    #[test]
    fn legacy_questions_and_answers_keep_their_wire_bytes() {
        for request in [
            r#"{"source":"agent","question":{"kind":"text","question":"Where?"}}"#,
            r#"{"source":"agent","question":{"kind":"choice","question":"Which?","options":[{"id":"a","label":"A"},{"id":"b","label":"B"}],"multiple":false}}"#,
        ] {
            let parsed: InputRequest = serde_json::from_str(request).unwrap();
            assert_eq!(serde_json::to_string(&parsed).unwrap(), request);
        }
        for answer in [
            r#"{"action":"answer","value":"a"}"#,
            r#"{"action":"answer","value":["b"]}"#,
        ] {
            let parsed: AnswerRunInputRequest = serde_json::from_str(answer).unwrap();
            assert_eq!(serde_json::to_string(&parsed).unwrap(), answer);
        }
    }
}
