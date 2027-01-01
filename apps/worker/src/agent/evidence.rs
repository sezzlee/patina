use super::{AgentRun, RunError};
use patina_store::evidence::{self, Fingerprint};
use patina_tools::{
    Definition,
    box_tools::{BASH, EDIT, GLOB, GREP, JOB_STATUS, JOB_STOP, JOB_WAIT, READ, WRITE},
    mcp::discovery::Source,
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use uuid::Uuid;

impl AgentRun<'_> {
    // Scope low-entropy argument and result hashes to this run. Include
    // lengths so a different partition of the same bytes cannot match.
    fn fingerprint<'a>(&self, values: impl Iterator<Item = &'a [u8]>) -> Fingerprint {
        let mut hash = Sha256::new();
        hash.update(self.run.fence.run_id.0.as_bytes());
        let mut bytes = 0_i64;
        for value in values {
            let size = i64::try_from(value.len()).unwrap_or(i64::MAX);
            hash.update(size.to_be_bytes());
            hash.update(value);
            bytes = bytes.saturating_add(size);
        }
        Fingerprint {
            digest: hash.finalize().into(),
            bytes,
        }
    }

    pub(super) async fn tool_started(
        &self,
        id: Uuid,
        delegation: Option<Uuid>,
        definition: Option<&Definition>,
        mut args: Value,
    ) -> Result<(), RunError> {
        args.sort_all_objects();
        let encoded = serde_json::to_vec(&args).map_err(|_| RunError::Store)?;
        let fingerprint = self.fingerprint(std::iter::once(encoded.as_slice()));
        let name = definition.map_or("unknown_tool", Definition::name);
        let operation = match definition.and_then(Definition::remote).map(|t| &t.source) {
            Some(Source::Gateway { .. } | Source::UserGateway { .. }) => {
                Some(if definition.is_some_and(Definition::mutates) {
                    "gateway_write"
                } else {
                    "gateway_read"
                })
            }
            Some(Source::External { .. }) => Some(if definition.is_some_and(Definition::mutates) {
                "mcp_write"
            } else {
                "mcp_read"
            }),
            Some(Source::Workflow { .. }) => Some("workflow"),
            None => match name {
                READ => Some("file_read"),
                WRITE | EDIT => Some("file_write"),
                GREP | GLOB => Some("file_search"),
                BASH | JOB_STATUS | JOB_WAIT | JOB_STOP => Some("shell"),
                "web_fetch" => Some("web_fetch"),
                "team" if args["action"] == "share" && args["path"].is_string() => {
                    Some("file_share")
                }
                "team" if args["action"] == "open" => Some("file_open"),
                _ => None,
            },
        };
        let path = match operation {
            Some("file_read" | "file_write" | "file_search" | "file_share") => {
                args["path"].as_str()
            }
            Some("file_open") => args["id"].as_str(),
            _ => None,
        }
        .map(|path| self.fingerprint(std::iter::once(path.as_bytes())).digest);
        let tool = evidence::ToolEvidence {
            name,
            arguments: fingerprint,
            operation,
            path,
        };
        evidence::start_tool(self.pool, self.run.fence, id, delegation, tool).await?;
        Ok(())
    }

    pub(super) async fn tool_finished(
        &self,
        id: Uuid,
        status: &patina_contracts::v1::ToolOutcome,
        text: &str,
        images: &[patina_tools::ToolImage],
    ) -> Result<(), RunError> {
        let tool = self.tool_outcome(id, status, text, images)?;
        evidence::finish_tool(self.pool, self.run.fence, tool).await?;
        Ok(())
    }

    pub(super) fn tool_outcome(
        &self,
        id: Uuid,
        status: &patina_contracts::v1::ToolOutcome,
        text: &str,
        images: &[patina_tools::ToolImage],
    ) -> Result<evidence::FinishedTool, RunError> {
        let values = std::iter::once(text.as_bytes()).chain(
            images
                .iter()
                .flat_map(|image| [image.mime_type.as_bytes(), image.data.as_bytes()]),
        );
        let status = serde_json::to_value(status).map_err(|_| RunError::Store)?;
        Ok(evidence::FinishedTool {
            id,
            status: status.as_str().ok_or(RunError::Store)?.into(),
            result: self.fingerprint(values),
        })
    }
}
