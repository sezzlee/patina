use super::{AgentRun, RunError};
use patina_store::evidence::{self, Fingerprint};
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
        name: &str,
        mut args: Value,
    ) -> Result<(), RunError> {
        args.sort_all_objects();
        let encoded = serde_json::to_vec(&args).map_err(|_| RunError::Store)?;
        let fingerprint = self.fingerprint(std::iter::once(encoded.as_slice()));
        evidence::start_tool(self.pool, self.run.fence, id, delegation, name, fingerprint).await?;
        Ok(())
    }

    pub(super) async fn tool_finished(
        &self,
        id: Uuid,
        status: &patina_contracts::v1::ToolOutcome,
        text: &str,
        images: &[patina_tools::ToolImage],
    ) -> Result<(), RunError> {
        let values = std::iter::once(text.as_bytes()).chain(
            images
                .iter()
                .flat_map(|image| [image.mime_type.as_bytes(), image.data.as_bytes()]),
        );
        let status = serde_json::to_value(status).map_err(|_| RunError::Store)?;
        evidence::finish_tool(
            self.pool,
            self.run.fence,
            id,
            status.as_str().ok_or(RunError::Store)?,
            self.fingerprint(values),
        )
        .await?;
        Ok(())
    }
}
