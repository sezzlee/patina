use super::{
    AgentRun, Catalog, ClaimedRun, Message, MessageMetadata, ModelConfig, RunError, context,
    discovery,
};
use patina_contracts::v1::ResourceWork;
use patina_store::{execution, workflows::WorkflowCapacity};
use std::fmt::Write as _;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Presentation {
    Monthly,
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
    ) -> Self {
        let workflows = discovery::has_workflows(catalog);
        if run.settings["delegationResources"] == true {
            // The fleet gate can withdraw children after building the catalog.
            let offered = |name: &str| tools.iter().any(|t| t.name.as_ref() == name);
            let delegate = offered(patina_tools::delegate::NAME);
            if workflows
                || delegate
                || offered(patina_tools::children::NAME)
                || offered(patina_tools::team::NAME)
            {
                return Self::Delegation {
                    workflows,
                    delegate,
                    attempt: turn.map(|t| (t.attempt, t.max_attempts)),
                };
            }
            // A queued child can have a split owner without a split tool of its own.
            return if run.is_standalone() || run.uses_children() {
                Self::Ledger {
                    children: false,
                    workflows: false,
                }
            } else {
                Self::Monthly
            };
        }
        let children = run.planning.is_some() || run.uses_children();
        let workflows = workflows && !run.is_standalone();
        if !run.is_standalone() && !children && !workflows {
            return Self::Monthly;
        }
        Self::Ledger {
            children,
            workflows,
        }
    }

    pub(super) fn reserve(self) -> usize {
        match self {
            Self::Monthly => ledger_reserve(256, false),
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
            Self::Monthly => return Ok(()),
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
        Ok(Some(if let Some(plan) = plan {
            Message::user()
                .with_text(note.as_concat_text() + &plan)
                .with_metadata(MessageMetadata::agent_only())
        } else {
            note
        }))
    }
}

pub(crate) fn is_observation(message: &Message) -> bool {
    !message.metadata.user_visible
        && message.has_only_text_content()
        && message
            .as_concat_text()
            .starts_with("Resources at decision. ")
}
pub(crate) const NAME: &str = "resources";

pub(crate) fn definition() -> Result<patina_tools::Definition, patina_tools::CatalogError> {
    patina_tools::Definition::new(
        NAME.into(),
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

#[cfg(test)]
mod presentation;
