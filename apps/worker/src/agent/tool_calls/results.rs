use oi_kit_provider_types::conversation::message::MessageContentBlock;
use patina_contracts::v1::ToolOutcome;
use patina_tools::{Definition, DispatchOutcome, MASKED, ToolImage};
use rmcp::model::{CallToolResult, ContentBlock, MetaObject};
use serde_json::{Value, json};
use uuid::Uuid;

use super::PERMISSION_DENIED;

pub(super) struct ResultView {
    pub(super) outcome: ToolOutcome,
    pub(super) model: String,
    public: Option<String>,
    pub(super) images: Vec<ToolImage>,
}

impl ResultView {
    pub(super) fn completion(&mut self, event_id: Uuid, definition: Option<&Definition>) -> Value {
        let budget = definition.map(Definition::budget);
        if let Some(budget) = budget {
            self.model = budget.model_text(&self.model);
            self.public = self.public.as_deref().map(|text| budget.event_text(text));
        }
        let mut payload = json!({ "toolCallId": event_id, "outcome": self.outcome });
        if let Some(public) = &self.public {
            payload["output"] = json!(public);
        }
        payload
    }

    pub(super) fn delegate(answer: super::delegation::Answer) -> Self {
        Self {
            outcome: if answer.is_ok() {
                ToolOutcome::Succeeded
            } else {
                ToolOutcome::Failed
            },
            model: answer.unwrap_or_else(|error| json!({"error":error}).to_string()),
            public: None,
            images: Vec::new(),
        }
    }

    pub(super) fn rejected(reason: &str) -> Self {
        Self {
            outcome: ToolOutcome::Rejected,
            model: reason.to_owned(),
            public: None,
            images: Vec::new(),
        }
    }

    pub(super) fn into_response(self, id: &str) -> MessageContentBlock {
        let mut content = Vec::with_capacity(1 + self.images.len());
        content.push(ContentBlock::text(self.model));
        for image in self.images {
            content.push(ContentBlock::image(image.data, image.mime_type));
        }
        let mut result = if matches!(self.outcome, ToolOutcome::Succeeded) {
            CallToolResult::success(content)
        } else {
            CallToolResult::error(content)
        };
        result.meta = Some(MetaObject(serde_json::Map::from_iter([(
            "patinaOutcome".to_owned(),
            json!(self.outcome),
        )])));
        MessageContentBlock::tool_response(id, Ok(result))
    }
}

pub(super) fn degrade_response_images(block: &mut MessageContentBlock, note: &str) {
    let MessageContentBlock::ToolResponse(response) = block else {
        return;
    };
    let Ok(result) = &mut response.tool_result else {
        return;
    };
    let mut noted = false;
    result.content.retain_mut(|item| {
        if !matches!(item, ContentBlock::Image(_)) {
            return true;
        }
        if noted {
            return false;
        }
        *item = ContentBlock::text(note);
        noted = true;
        true
    });
}

pub(super) fn view(outcome: DispatchOutcome) -> ResultView {
    let status = outcome.outcome();
    let mut result = match outcome {
        DispatchOutcome::Succeeded(output) => ResultView {
            outcome: status,
            model: output.model,
            public: Some(output.public_summary.unwrap_or_else(|| MASKED.to_owned())),
            images: output.images,
        },
        DispatchOutcome::Failed(output) => ResultView {
            outcome: status,
            model: output.model,
            public: Some(output.public_summary.unwrap_or_else(|| MASKED.to_owned())),
            images: Vec::new(),
        },
        DispatchOutcome::InvalidOutput => ResultView {
            outcome: status,
            model: "Invalid gateway result.".into(),
            public: None,
            images: Vec::new(),
        },
        DispatchOutcome::Rejected => ResultView::rejected(PERMISSION_DENIED),
        DispatchOutcome::RejectedWithMessage(message) => ResultView::rejected(&message),
        DispatchOutcome::Uncertain | DispatchOutcome::Parked(_) => ResultView {
            outcome: status,
            model: "The operation may have taken effect. Its outcome is unknown.".to_owned(),
            public: None,
            images: Vec::new(),
        },
    };
    // PostgreSQL jsonb cannot represent a literal NUL in a JSON string.
    replace_nul(&mut result.model);
    if let Some(public) = &mut result.public {
        replace_nul(public);
    }
    result
}

fn replace_nul(text: &mut String) {
    if text.contains('\0') {
        *text = text.replace('\0', "\u{fffd}");
    }
}
