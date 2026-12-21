use super::{
    AgentRun, Catalog, ClaimedRun, Instant, Message, MessageMetadata, ModelConfig, RunError,
    context, discovery,
};
use patina_contracts::v1::ResourceWork;
use patina_store::{
    execution,
    run_control::{DecisionResources, decision_resources},
    workflows::WorkflowCapacity,
};
use std::fmt::Write as _;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Presentation {
    Monthly,
    Legacy,
    Ledger {
        children: bool,
        workflows: bool,
    },
    Delegation {
        workflows: bool,
        delegate: bool,
        attempt: Option<(i32, i32)>,
    },
}

impl Presentation {
    pub(super) fn for_run(
        run: &ClaimedRun,
        catalog: &Catalog,
        tools: &[rmcp::model::Tool],
        turn: Option<&patina_store::workflows::WorkflowTurn>,
    ) -> Option<Self> {
        let policy = &run.execution_policy_version;
        if !execution::policy_capabilities(policy)?.resource_observations {
            return None;
        }
        let workflows = discovery::has_workflows(catalog);
        if policy == execution::AUTHORITY && run.settings["delegationResources"] == true {
            // The fleet gate can withdraw children after building the catalog.
            let offered = |name: &str| tools.iter().any(|t| t.name.as_ref() == name);
            let delegate = offered(patina_tools::delegate::NAME);
            if workflows
                || delegate
                || offered(patina_tools::children::NAME)
                || offered(patina_tools::team::NAME)
            {
                return Some(Self::Delegation {
                    workflows,
                    delegate,
                    attempt: turn.map(|t| (t.attempt, t.max_attempts)),
                });
            }
            // A queued child can have a split owner without a split tool of its own.
            return Some(if run.is_standalone() || run.uses_children() {
                Self::Ledger {
                    children: false,
                    workflows: false,
                }
            } else {
                Self::Monthly
            });
        }
        let children = run.planning.is_some() || run.uses_children();
        let workflows = workflows && !run.is_standalone();
        if !run.is_standalone() && !children && !workflows {
            return (policy == execution::AUTHORITY).then_some(Self::Monthly);
        }
        Some(if execution::is_ledger(policy) {
            Self::Ledger {
                children,
                workflows,
            }
        } else {
            Self::Legacy
        })
    }

    pub(super) fn reserve(self) -> usize {
        match self {
            Self::Monthly => ledger_reserve(256, false),
            Self::Legacy => reserve(),
            Self::Ledger {
                children,
                workflows,
            } => ledger_reserve(if children { 768 } else { 512 }, workflows),
            // Includes the step attempt and inline delegate facts when both apply.
            Self::Delegation { workflows, .. } => ledger_reserve(896, workflows),
        }
    }

    fn ledger_note(
        self,
        r: &patina_contracts::v1::ResourceSnapshot,
        workflow: Option<&WorkflowCapacity>,
        provider: &str,
        config: &ModelConfig,
        context_left: usize,
    ) -> Result<Message, RunError> {
        let mut text = format!(
            "Resources at decision. Execution time remaining: {} ms. Wall time remaining: {} ms.",
            r.time.execution_remaining_ms, r.time.wall_remaining_ms
        );
        if let Some(budget) = &r.spend.application_budget {
            let _ = write!(
                text,
                " Application budget: {} of {} USD this month.",
                budget.spent_usd, budget.monthly_budget_usd
            );
        }
        if let Some(max) = r.spend.max_usd {
            let _ = write!(text, " Root spend: {} of {max} USD.", r.spend.root.usd);
        }

        self.work_facts(&mut text, &r.work, workflow)?;
        if let Some(n) = r.work.remaining_model_attempts {
            let _ = write!(text, " Model attempts remaining: {n}.");
        }
        if let Some(n) = r.work.remaining_model_turns {
            let _ = write!(text, " Model turns remaining: {n}.");
        }
        if let Some(cap) = output_cap(provider, config) {
            let _ = write!(text, " Max output tokens per generation: {cap}.");
        } else {
            text.push_str(" The provider does not enforce the output token limit.");
        }
        let _ = write!(
            text,
            " Estimated context remaining before this observation: {context_left} tokens."
        );
        Ok(Message::user()
            .with_text(text)
            .with_metadata(MessageMetadata::agent_only()))
    }

    fn work_facts(
        self,
        text: &mut String,
        work: &ResourceWork,
        workflow: Option<&WorkflowCapacity>,
    ) -> Result<(), RunError> {
        let (children, workflows) = match self {
            Self::Legacy | Self::Monthly => return Ok(()),
            Self::Ledger {
                children,
                workflows,
            } => {
                if children
                    && let (Some(children), Some(descendants)) =
                        (work.remaining_children, work.remaining_descendants)
                {
                    let _ = write!(
                        text,
                        " Children remaining here {children}. Descendants remaining in this branch {descendants}. Remaining depth {}. Parallel slots in use {} of {}. Waiting releases this run's slot.",
                        work.remaining_depth,
                        work.active_slots,
                        work.active_slots + work.available_parallel_slots
                    );
                }
                (children, workflows)
            }
            Self::Delegation {
                workflows,
                delegate,
                attempt,
            } => {
                if let Some((current, max)) = attempt {
                    let _ = write!(text, " Workflow attempt {current} of {max}.");
                }
                let descendants = work.remaining_descendants.ok_or(RunError::Store)?;
                let children = if work.remaining_depth == 0 {
                    0
                } else {
                    work.remaining_children
                        .ok_or(RunError::Store)?
                        .min(descendants)
                };
                let _ = write!(
                    text,
                    " Direct children available here {children}. Descendants remaining in this branch {descendants}. Remaining depth {}. Parallel slots available {} of {}. Waiting releases this run's slot.",
                    work.remaining_depth,
                    work.available_parallel_slots,
                    work.active_slots + work.available_parallel_slots
                );
                if delegate {
                    text.push_str(" Inline delegates share this run's slot.");
                }
                (true, workflows)
            }
        };
        if workflows {
            let cap = workflow.ok_or(RunError::Store)?;
            let _ = write!(
                text,
                " Workflow calls remaining {}. Invocations remaining in this branch {}. Invocation attempts remaining {}. This run can reserve {} more attempts for workflow calls. The next call can fit up to {} steps before definition limits.",
                cap.calls, cap.invocations, cap.attempts, cap.reservation_left, cap.per_call
            );
            if !children {
                let _ = write!(
                    text,
                    " Remaining depth {}. Waiting releases this run's slot.",
                    work.remaining_depth
                );
            }
            text.push_str(
                " A workflow needs one depth level and its agent or gateway steps need one more.",
            );
        }
        Ok(())
    }
}

impl AgentRun<'_> {
    pub(super) async fn ledger_resources(
        &self,
    ) -> Result<patina_contracts::v1::ExecutionResources, RunError> {
        use patina_store::ledger::{Reader, resource_snapshot};
        let mut snapshot = Box::pin(resource_snapshot(
            self.pool,
            Reader::Worker(self.run.fence),
            self.run.fence.run_id.0,
            None,
        ))
        .await?
        .ok_or(RunError::FenceLost)?;
        // Keep the previous model-facing projection for runs outside split groups.
        if self.run.planning.is_none() && !self.run.uses_children() {
            snapshot.counters = None;
            snapshot.resources.work.remaining_children = None;
            snapshot.resources.work.remaining_descendants = None;
        }
        Ok(snapshot)
    }
    pub(super) async fn resource_result(&self) -> Result<String, RunError> {
        if self.run.planning.is_none() {
            return serde_json::to_string(&self.ledger_resources().await?)
                .map_err(|_| RunError::Store);
        }
        let snapshot = patina_store::ledger::fenced_resource_snapshot(self.pool, self.run.fence)
            .await?
            .ok_or(RunError::FenceLost)?;
        let mut result = serde_json::to_value(&snapshot.view).map_err(|_| RunError::Store)?;
        result["planning"] = super::plans::Limits::new(&snapshot)?.projection();
        Ok(result.to_string())
    }

    pub(super) async fn resource_note(
        &self,
        presentation: Presentation,
        provider: &str,
        config: &ModelConfig,
        context_left: usize,
    ) -> Result<Option<Message>, RunError> {
        if patina_store::execution::is_ledger(&self.run.execution_policy_version) {
            let (snapshot, workflow, plan) = if self.run.planning.is_some()
                || matches!(
                    presentation,
                    Presentation::Delegation { .. }
                        | Presentation::Ledger {
                            workflows: true,
                            ..
                        }
                ) {
                let fenced = Box::pin(patina_store::ledger::fenced_resource_snapshot(
                    self.pool,
                    self.run.fence,
                ))
                .await?
                .ok_or(RunError::FenceLost)?;
                let note = if self.run.planning.is_some() {
                    let ready = execution::planning_fleet_ready(self.pool).await?;
                    Some(super::plans::Limits::new(&fenced)?.note(ready))
                } else {
                    None
                };
                (fenced.view, fenced.workflow, note)
            } else {
                (self.ledger_resources().await?, None, None)
            };
            if presentation == Presentation::Monthly {
                let Some(budget) = snapshot.resources.spend.application_budget else {
                    return Ok(None);
                };
                let text = format!(
                    "Resources at decision. Application budget: {} of {} USD this month.",
                    budget.spent_usd, budget.monthly_budget_usd
                );
                return Ok(Some(
                    Message::user()
                        .with_text(text)
                        .with_metadata(MessageMetadata::agent_only()),
                ));
            }
            let note = presentation.ledger_note(
                &snapshot.resources,
                workflow.as_ref(),
                provider,
                config,
                context_left,
            )?;
            return Ok(Some(if let Some(plan) = plan {
                Message::user()
                    .with_text(note.as_concat_text() + &plan)
                    .with_metadata(MessageMetadata::agent_only())
            } else {
                note
            }));
        }
        let remaining = decision_resources(self.pool, self.run.fence).await?;
        let ms = self
            .deadline
            .map(|at| at.saturating_duration_since(Instant::now()).as_millis());
        Ok(note(ms, &remaining, output_cap(provider, config)))
    }
}

pub(crate) fn is_observation(message: &Message) -> bool {
    !message.metadata.user_visible
        && message.has_only_text_content()
        && message
            .as_concat_text()
            .starts_with("Resources at decision. ")
}
pub(crate) fn definition() -> Result<patina_tools::Definition, patina_tools::CatalogError> {
    patina_tools::Definition::new(
        "resources".into(),
        "Inspect this execution's limits, balances, time and outstanding allocations.".into(),
        serde_json::json!({"type":"object","properties":{},"additionalProperties":false})
            .as_object()
            .ok_or(patina_tools::CatalogError::Schema)?
            .clone(),
        false,
        patina_tools::ResultBudget::new(4096, 4096)?,
    )
}

fn ledger_reserve(base: usize, nested_caller: bool) -> usize {
    let workflow = if nested_caller { 448 } else { 0 };
    context::message_tokens(&Message::user().with_text("9".repeat(base + workflow)))
}

// The ChatGPT subscription formatter removes the public token cap.
fn output_cap(provider: &str, config: &ModelConfig) -> Option<i32> {
    (provider != "chatgpt_codex").then(|| config.max_output_tokens())
}

fn note(ms: Option<u128>, remaining: &DecisionResources, cap: Option<i32>) -> Option<Message> {
    let mut facts = Vec::new();
    if let Some(ms) = ms {
        facts.push(format!("Execution time remaining: {ms} ms."));
    }
    if let Some(calls) = remaining.calls {
        facts.push(format!("Model calls remaining: {calls}."));
    }
    if let Some(cap) = cap {
        facts.push(format!("Max output tokens per generation: {cap}."));
    }
    if let Some(credits) = remaining.credits {
        facts.push(format!("Available credits: {credits}."));
    }
    (!facts.is_empty()).then(|| {
        Message::user()
            .with_text(format!("Resources at decision. {}", facts.join(" ")))
            .with_metadata(MessageMetadata::agent_only())
    })
}

// Leave room before compaction for the largest possible snapshot. Only the
// actual message goes into the provider request and its cost estimate.
pub(super) fn reserve() -> usize {
    note(
        Some(u128::MAX),
        &DecisionResources {
            calls: Some(i64::MAX),
            credits: Some(i64::MAX),
        },
        Some(i32::MAX),
    )
    .as_ref()
    .map_or(0, context::message_tokens)
}

#[cfg(test)]
mod presentation;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::{encode_session_history, request_history};
    use crate::tests::{tool_calls::turn, wire_prompt};
    use patina_store::session_history::{HistoryItem, SessionHistory};
    use rmcp::model::{CallToolResult, ContentBlock};
    use serde_json::json;

    #[test]
    fn unmetered_subscription_omits_unenforced_and_unbounded_limits() {
        let cap = output_cap(
            "chatgpt_codex",
            &ModelConfig::new("gpt-5.4").with_max_tokens(Some(128)),
        );
        let mut counters = DecisionResources {
            calls: None,
            credits: None,
        };
        assert!(note(None, &counters, cap).is_none());
        counters.calls = Some(1);
        let message = note(Some(700), &counters, cap).unwrap();
        assert_eq!(
            message.content[0].as_text(),
            Some(
                "Resources at decision. Execution time remaining: 700 ms. Model calls remaining: 1."
            )
        );
    }

    #[test]
    fn tool_loop_and_stored_turn_keep_the_serialized_resource_prefix() {
        for (provider, model) in [
            ("openai", "gpt-5.4"),
            ("anthropic", "claude-sonnet-4-5"),
            ("google", "gemini-2.5-pro"),
        ] {
            let config = ModelConfig::new(model)
                .with_max_tokens(Some(4096))
                .with_cache_ttl("1h");
            let wire =
                |messages: &[Message]| wire_prompt(provider, &config, "system", messages, &[]);
            let snapshot = |ms, calls| {
                note(
                    Some(ms),
                    &DecisionResources {
                        calls: Some(calls),
                        credits: Some(87),
                    },
                    output_cap(provider, &config),
                )
                .unwrap()
            };
            let mut messages = vec![
                Message::user().with_text("Read the report"),
                snapshot(48200, 3),
            ];
            let first = wire(&messages);
            assert!(std::str::from_utf8(&first).unwrap().contains("Resources at decision. Execution time remaining: 48200 ms. Model calls remaining: 3. Max output tokens per generation: 4096. Available credits: 87."));
            messages.extend([
                turn(&[("call_1", "read", json!({}))]),
                Message::user().with_tool_response(
                    "call_1",
                    Ok(CallToolResult::success(vec![ContentBlock::text("report")])),
                ),
                snapshot(41500, 2),
            ]);
            let second = wire(&messages);
            assert!(second.starts_with(&first), "{provider} tool loop");
            messages.push(Message::assistant().with_text("Done."));
            let stored = encode_session_history(messages).ok().unwrap();
            let history = SessionHistory {
                head_seq: i64::try_from(stored.len()).unwrap(),
                turns_omitted: 0,
                items: stored
                    .into_iter()
                    .map(|item| HistoryItem {
                        turn_first_seq: 1,
                        provider: provider.into(),
                        model: model.into(),
                        item,
                    })
                    .collect(),
            };
            let mut replay = request_history(history, provider, model)
                .ok()
                .unwrap()
                .pop()
                .unwrap();
            replay.extend([Message::user().with_text("Continue"), snapshot(60000, 3)]);
            assert!(
                wire(&replay).starts_with(&second),
                "{provider} turn boundary"
            );
        }
    }
}
