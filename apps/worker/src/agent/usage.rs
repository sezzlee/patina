use oi_kit_provider_types::conversation::token_usage::Usage;
use patina_store::execution::ADAPTER;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{AgentRun, RunError, Turn};

impl AgentRun<'_> {
    pub(super) async fn finish_context_usage(
        &self,
        result: Result<Turn, RunError>,
        usage: &UsageTotals,
    ) -> Result<Turn, RunError> {
        if matches!(&result, Err(RunError::ContextLengthExceeded(_))) && usage.calls > 0 {
            self.emit("usage.reported", &usage.event(true)).await?;
        }
        result
    }
}

#[derive(Default, Deserialize, Serialize)]
pub(super) struct UsageTotals {
    pub(super) calls: u64,
    pub(super) incomplete: bool,
    pub(super) input: Option<i32>,
    pub(super) output: Option<i32>,
    pub(super) cache_read: Option<i32>,
    pub(super) cache_write: Option<i32>,
}

impl UsageTotals {
    pub(super) fn record(&mut self, usage: Option<&Usage>) {
        let usage = usage.copied().unwrap_or_default();
        let input = token_count(usage.input_tokens);
        let output = token_count(usage.output_tokens);
        let next_input = add_tokens(self.input, input);
        let next_output = add_tokens(self.output, output);
        self.incomplete |= next_input.is_none() || next_output.is_none();
        self.input = next_input.or(self.input);
        self.output = next_output.or(self.output);
        self.cache_read = self.cache_total(self.cache_read, usage.cache_read_input_tokens);
        self.cache_write = self.cache_total(self.cache_write, usage.cache_write_input_tokens);
        self.calls += 1;
    }

    fn cache_total(&self, previous: Option<i32>, reported: Option<i64>) -> Option<i32> {
        if self.calls > 0 && previous.is_none() {
            return None;
        }
        add_tokens(previous, token_count(reported))
    }

    pub(super) fn event(&self, final_step: bool) -> Value {
        let mut observation = json!({
            "source": { "adapterId": ADAPTER, "protocolRevision": "1" },
            "basis": "run_cumulative", "epoch": 0, "sourceSequence": self.calls,
            "finality": if final_step { "final" } else { "interim" },
        });
        if self
            .input
            .or(self.output)
            .or(self.cache_read)
            .or(self.cache_write)
            .is_some()
        {
            let (cache_read, cache_write) = (self.cache_read, self.cache_write);
            let impossible_cache_total = self.input.is_some_and(|input| {
                i64::from(cache_read.unwrap_or(0)) + i64::from(cache_write.unwrap_or(0))
                    > i64::from(input)
            });
            let (cache_read, cache_write) = if impossible_cache_total {
                (None, None)
            } else {
                (cache_read, cache_write)
            };
            let uncached = self
                .input
                .zip(cache_read)
                .zip(cache_write)
                .map(|((input, read), write)| input - read - write);
            observation["type"] = json!("measured");
            observation["coverage"] = json!(if self.incomplete {
                "partial"
            } else {
                "complete"
            });
            observation["inputTotalTokens"] = json!(self.input);
            observation["inputUncachedTokens"] = json!(uncached);
            observation["cacheReadTokens"] = json!(cache_read);
            observation["cacheWriteTokens"] = json!(cache_write);
            observation["outputTotalTokens"] = json!(self.output);
            observation["reasoningTokens"] = Value::Null;
        } else {
            observation["type"] = json!("unavailable");
            observation["coverage"] = json!("unknown");
            observation["reason"] = json!("provider_did_not_report_usage");
        }
        json!({ "usage": { "inputTokens": self.input, "outputTokens": self.output, "observation": observation } })
    }
}

fn token_count(reported: Option<i64>) -> Option<i32> {
    i32::try_from(reported?).ok().filter(|value| *value >= 0)
}

fn add_tokens(previous: Option<i32>, reported: Option<i32>) -> Option<i32> {
    previous.unwrap_or(0).checked_add(reported?)
}
