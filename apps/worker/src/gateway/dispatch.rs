use patina_store::{execution::RunFence, workflows::ReportProblemOutcome};
use patina_tools::{DispatchContext, DispatchOutcome, Dispatcher, ToolOutput};
use serde_json::{Value, json};
use sqlx::PgPool;
use uuid::Uuid;

use super::{ExternalTools, GatewayTools, platform};

pub(crate) struct RunTools<'a> {
    pub(crate) reporting: Option<(&'a PgPool, RunFence)>,
    pub(crate) workspace: Option<&'a patina_worker::box_tools::BoxTools<'a>>,
    pub(crate) gateway: Option<&'a GatewayTools<'a>>,
    pub(crate) external: Option<&'a ExternalTools<'a>>,
    pub(crate) platform: Option<&'a platform::PlatformTools<'a>>,
    pub(crate) skills: Option<&'a crate::skills::SkillTools<'a>>,
    pub(crate) delivery: Option<&'a patina_worker::box_tools::BoxTools<'a>>,
}

impl Dispatcher for RunTools<'_> {
    fn needs_box(&self, name: &str, input: &Value) -> bool {
        self.workspace
            .is_some_and(|tools| tools.needs_box(name, input))
    }

    fn attached(&self) -> Option<String> {
        self.external.and_then(ExternalTools::attached)
    }

    fn unavailable_servers(&self) -> std::collections::BTreeMap<String, &'static str> {
        self.external
            .map(ExternalTools::unavailable_servers)
            .unwrap_or_default()
    }

    fn skill_listing(&self) -> Option<String> {
        self.skills.map(crate::skills::SkillTools::pinned_listing)
    }

    fn permits(&self, name: &str, input: &Value) -> bool {
        if name == patina_tools::ask_user::NAME {
            return patina_tools::ask_user::parse(input).is_some();
        }
        if name == patina_tools::problem::NAME {
            return self.reporting.is_some() && patina_tools::problem::parse(input).is_some();
        }
        // Without a backend these calls can only return the local error below.
        if name == crate::skills::TOOL_NAME {
            self.skills.is_none_or(|skills| skills.permits(name, input))
        } else if name == platform::MODEL_TOOL_NAME {
            self.platform
                .is_none_or(|platform| platform.permits(name, input))
        } else if name.starts_with("mcp_") {
            self.gateway.is_some_and(|gateway| gateway.permits(name))
                || self.external.is_some_and(|external| external.permits(name))
        } else {
            self.workspace
                .is_some_and(|workspace| workspace.permits(name, input))
        }
    }

    fn min_output_bytes(&self) -> Option<usize> {
        self.workspace
            .and_then(Dispatcher::min_output_bytes)
            .or((self.gateway.is_some()
                || self.external.is_some()
                || self.platform.is_some()
                || self.skills.is_some())
            .then_some(128))
    }

    async fn dispatch(
        &self,
        name: &str,
        input: &Value,
        context: &DispatchContext<'_>,
    ) -> DispatchOutcome {
        if name == patina_tools::ask_user::NAME {
            return patina_tools::ask_user::parse(input).map_or(
                DispatchOutcome::Rejected,
                |questions| {
                    DispatchOutcome::Parked(Box::new(patina_tools::ParkedCall::Input(
                        patina_tools::InputWait::Questions(questions),
                    )))
                },
            );
        }
        if name == patina_tools::problem::NAME {
            let (Some((pool, run)), Some(report), Some(path)) = (
                self.reporting,
                patina_tools::problem::parse(input),
                context.model_call_path(),
            ) else {
                return DispatchOutcome::Rejected;
            };
            if !context.mark_sent() {
                return DispatchOutcome::Rejected;
            }
            return match patina_store::workflows::report_problem(
                pool,
                run,
                path,
                report.category,
                report.message,
            )
            .await
            {
                Ok(ReportProblemOutcome::Recorded) => {
                    DispatchOutcome::Succeeded(ToolOutput::text("Problem reported.".into(), None))
                }
                Ok(ReportProblemOutcome::Unavailable) | Err(_) => DispatchOutcome::Failed(
                    ToolOutput::text("Problem could not be recorded.".into(), None),
                ),
            };
        }
        if name == crate::skills::TOOL_NAME {
            let Some(skills) = self.skills else {
                return DispatchOutcome::RejectedWithMessage(crate::skills::NO_SKILLS.into());
            };
            return skills.dispatch(name, input, context, self.delivery).await;
        }
        if name == platform::MODEL_TOOL_NAME {
            let Some(platform) = self.platform else {
                return DispatchOutcome::RejectedWithMessage("Web fetch unavailable.".into());
            };
            return platform.dispatch(name, input, context, self.delivery).await;
        }
        if name.starts_with("mcp_") {
            if let Some(gateway) = self.gateway.filter(|gateway| gateway.permits(name)) {
                return gateway.dispatch(name, input, context, self.delivery).await;
            }
            if let Some(external) = self.external.filter(|external| external.permits(name)) {
                return external.dispatch(name, input, context, self.delivery).await;
            }
        } else if let Some(workspace) = self.workspace {
            return workspace.dispatch(name, input, context).await;
        }
        DispatchOutcome::Rejected
    }

    async fn resume(
        &self,
        name: &str,
        input: &Value,
        outcome: &str,
        operation: Option<Uuid>,
        context: &DispatchContext<'_>,
    ) -> DispatchOutcome {
        use patina_tools::InputResult;
        if let Ok(result) = serde_json::from_str::<InputResult>(outcome) {
            match result {
                InputResult::Questions { answers } if name == patina_tools::ask_user::NAME => {
                    return DispatchOutcome::Succeeded(ToolOutput::text(
                        json!({"answers":answers}).to_string(),
                        None,
                    ));
                }
                InputResult::Write {
                    approved: false, ..
                } => {
                    return DispatchOutcome::RejectedWithMessage(
                        "Write not approved: declined or timed out.".into(),
                    );
                }
                InputResult::Write {
                    input: input_id,
                    operation,
                    approved: true,
                } => {
                    let pending = Some(patina_store::gateway::writes::PendingWrite {
                        input_id: Some(input_id),
                        operation_id: operation,
                    });
                    if let Some(gateway) = self.gateway.filter(|gateway| gateway.permits(name)) {
                        return gateway
                            .dispatch_write(
                                &gateway.tools[name],
                                input,
                                context,
                                self.delivery,
                                pending,
                            )
                            .await;
                    }
                    if let Some(external) = self.external {
                        return external
                            .approved(name, input, context, self.delivery, pending)
                            .await;
                    }
                }
                InputResult::Elicitation { .. } => {
                    if let Some(external) = self.external {
                        return external
                            .continue_input(name, input, result, operation, context, self.delivery)
                            .await;
                    }
                    if operation.is_some() {
                        return DispatchOutcome::Uncertain;
                    }
                }
                _ => {}
            }
            return DispatchOutcome::Rejected;
        }
        match self.external.filter(|external| external.permits(name)) {
            Some(external) => {
                external
                    .resumed(name, outcome, operation, context, self.delivery)
                    .await
            }
            None => DispatchOutcome::Failed(ToolOutput::text(
                "The tool is no longer available to this run.".to_owned(),
                Some("The resumed tool is no longer available.".to_owned()),
            )),
        }
    }
}
