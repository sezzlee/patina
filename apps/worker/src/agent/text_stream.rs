use std::{borrow::Cow, future::pending, time::Duration};

use serde_json::json;
use tokio::time::{Instant, sleep_until};

use super::{AgentRun, RunError, append_response_text};

const FLUSH_INTERVAL: Duration = Duration::from_millis(200);
const FLUSH_BYTES: usize = 4 * 1024;

#[derive(Default)]
pub(super) struct TextPart {
    pub(super) step: u32,
    pub(super) paused: String,
    id: Option<String>,
    completed: bool,
    revision: u32,
    sent: usize,
    next_flush: Option<Instant>,
}

impl TextPart {
    pub(super) async fn recover(
        &mut self,
        agent: &AgentRun<'_>,
        step: u32,
        committed_text: Option<&str>,
    ) -> Result<(), RunError> {
        let Some(part) =
            patina_store::events::last_published_text_part(agent.pool, agent.run.fence).await?
        else {
            return Ok(());
        };
        let started_at = part
            .id
            .rsplit('-')
            .nth(1)
            .and_then(|step| step.parse::<u32>().ok());
        let belongs = started_at == Some(step)
            || (!self.paused.is_empty() && started_at.is_some_and(|start| start < step));
        let mut expected = self.paused.clone();
        expected.push_str(committed_text.unwrap_or_default());
        let matches = if part.completed {
            committed_text.is_some() && part.text == expected
        } else {
            expected.starts_with(&part.text)
        };
        if belongs && matches {
            self.sent = part.text.len();
            self.completed = part.completed;
            self.id = Some(part.id);
        } else if !part.completed {
            self.id = Some(part.id);
            self.close(agent).await?;
        }
        Ok(())
    }

    pub(super) fn sent_in_turn(&self) -> usize {
        self.sent.saturating_sub(self.paused.len())
    }

    pub(super) fn flush_at(&mut self, agent: &AgentRun<'_>, text: &str) -> Option<Instant> {
        if agent.run.retention.is_some() {
            return None;
        }
        let buffered = self.paused.len() + text.len() - self.sent;
        match buffered {
            0 => None,
            FLUSH_BYTES.. => Some(Instant::now()),
            _ => Some(
                *self
                    .next_flush
                    .get_or_insert_with(|| Instant::now() + FLUSH_INTERVAL),
            ),
        }
    }

    pub(super) async fn flush(&mut self, agent: &AgentRun<'_>, text: &str) -> Result<(), RunError> {
        if agent.run.retention.is_some() || self.sent == self.paused.len() + text.len() {
            return Ok(());
        }
        let tail = &text[self.sent_in_turn()..];
        let delta = match self.paused.get(self.sent..) {
            Some(prefix) if !prefix.is_empty() && !tail.is_empty() => {
                Cow::Owned([prefix, tail].concat())
            }
            Some(prefix) if !prefix.is_empty() => Cow::Borrowed(prefix),
            _ => Cow::Borrowed(tail),
        };
        if self.id.is_none() {
            let id = format!(
                "text-{}-{}-{}",
                agent.run.fence.fence, self.step, self.revision
            );
            agent.emit("text.started", &json!({ "partId": id })).await?;
            self.id = Some(id);
        }
        agent
            .emit("text.delta", &json!({ "partId": self.id, "delta": delta }))
            .await?;
        self.sent = self.paused.len() + text.len();
        self.next_flush = Some(Instant::now() + FLUSH_INTERVAL);
        Ok(())
    }

    pub(super) async fn pause(&mut self, agent: &AgentRun<'_>, text: &str) -> Result<(), RunError> {
        append_response_text(&mut self.paused, text)?;
        self.flush(agent, "").await
    }

    pub(super) async fn discard_turn(&mut self, agent: &AgentRun<'_>) -> Result<(), RunError> {
        self.next_flush = None;
        if self.sent_in_turn() > 0 {
            self.close(agent).await?;
        }
        Ok(())
    }

    pub(super) async fn finish(
        &mut self,
        agent: &AgentRun<'_>,
        text: &str,
    ) -> Result<String, RunError> {
        self.flush(agent, text).await?;
        Ok(self
            .close(agent)
            .await?
            .unwrap_or_else(|| "response".to_owned()))
    }

    pub(super) async fn close(&mut self, agent: &AgentRun<'_>) -> Result<Option<String>, RunError> {
        let id = self.id.take();
        let completed = std::mem::take(&mut self.completed);
        if let Some(id) = &id {
            if !completed {
                agent
                    .emit("text.completed", &json!({ "partId": id }))
                    .await?;
            }
            self.revision += 1;
        }
        self.sent = 0;
        self.next_flush = None;
        Ok(id)
    }
}

pub(super) async fn wait_to_flush(at: Option<Instant>) {
    match at {
        Some(at) if at > Instant::now() => sleep_until(at).await,
        Some(_) => {}
        None => pending().await,
    }
}
