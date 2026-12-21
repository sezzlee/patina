//! Accepted writes replay the original receipt. Live balances are
//! appended separately at the next fresh decision.
use super::{AgentRun, RunError};
use patina_contracts::v1::ResourceWork;
use patina_runtime::workflow::plan::{MAX_STAGES, Plan, PlanError, Position, Stage, TASK_BYTES};
use patina_store::{
    execution::planning_fleet_ready,
    ledger::{self, Dimension, FencedResources, Outcome, PlanCapacity, plans},
    sessions::ActorScope,
};
use patina_tools::{
    DispatchOutcome, ToolOutput,
    plans::{AMEND, READ, START},
};
use plans::Outcome as Write;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Amendment {
    base_revision: i64,
    started_stages: i64,
    remaining: Vec<Stage>,
}

fn rejected(code: &str) -> Value {
    json!({"status":"rejected","code":code})
}

fn invalid(field: &str, reason: &str) -> Value {
    json!({"status":"rejected","code":"invalid_plan","field":field,"reason":reason})
}

fn invalid_plan(error: &PlanError) -> Value {
    let (code, id) = match error {
        PlanError::FrozenId(id) => ("step_frozen", id),
        PlanError::RetiredId(id) => ("step_retired", id),
        PlanError::MissingTarget(_) => return rejected("target_unavailable"),
        _ => return invalid("remaining", &error.to_string()),
    };
    json!({"status":"rejected","code":code,"id":id})
}

// The provider call id is checkpointed with the assistant response. Event
// ids and fences change when a worker replays a lost result.
fn operation(run: Uuid, call: &str) -> Uuid {
    let digest = Sha256::new()
        .chain_update(b"patina/plan-amend/v1")
        .chain_update(run.as_bytes())
        .chain_update(call.as_bytes())
        .finalize();
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&digest[..16]);
    uuid::Builder::from_custom_bytes(bytes).into_uuid()
}

pub(super) struct Limits<'a> {
    capacity: &'a PlanCapacity,
    work: &'a ResourceWork,
}

impl<'a> Limits<'a> {
    pub(super) fn new(snapshot: &'a FencedResources) -> Result<Self, RunError> {
        Ok(Self {
            capacity: snapshot.capacity.as_ref().ok_or(RunError::Store)?,
            work: &snapshot.view.resources.work,
        })
    }

    pub(super) fn note(&self, ready: bool) -> String {
        let c = self.capacity;
        let availability = if ready {
            "available"
        } else {
            "temporarily unavailable"
        };
        let existence = if c.revision == 0 {
            " No plan exists."
        } else {
            ""
        };
        format!(
            " Planning is {availability}.{existence} Current revision {}. Started stages {}. Maximum stages {MAX_STAGES}. Amendments remaining {}. This plan reserves {} children and {} descendants. Model calls reserved across this execution {}. Calls reserved for this run {}.",
            c.revision,
            c.started_stages,
            c.amendments_remaining.unwrap_or(6),
            c.reserved_children,
            c.reserved_children,
            c.reserved_model_calls,
            c.reserved_for_node
        )
    }

    pub(super) fn projection(&self) -> Value {
        let c = self.capacity;
        let w = self.work;
        json!({"revision":c.revision,"startedStages":c.started_stages,"maximumStages":MAX_STAGES,
            "reserved":{"children":c.reserved_children,"descendants":c.reserved_children,"modelCalls":c.reserved_model_calls,"forThisRun":c.reserved_for_node},
            "available":{"amendments":c.amendments_remaining.unwrap_or(6),"children":w.remaining_children,"descendants":w.remaining_descendants,
            "depth":w.remaining_depth,"parallelSlots":w.available_parallel_slots,"modelAttempts":w.remaining_model_attempts,"modelTurns":w.remaining_model_turns}})
    }

    fn conflict(&self, code: &str) -> Value {
        json!({"status":"rejected","code":code,"currentRevision":self.capacity.revision,"startedStages":self.capacity.started_stages})
    }

    fn shortage(&self, dimension: Dimension, tasks: i64, stages: i64) -> Value {
        let c = self.capacity;
        let w = self.work;
        // Replacing the suffix releases its holds, but not converted calls.
        let calls = c.reserved_children + c.reserved_stages;
        let (name, required, available) = match dimension {
            Dimension::Amendments => ("amendments", 1, 0),
            Dimension::Children => (
                "children",
                tasks,
                w.remaining_children.unwrap_or_default() + c.reserved_children,
            ),
            Dimension::Descendants => (
                "descendants",
                tasks,
                w.remaining_descendants.unwrap_or_default() + c.reserved_children,
            ),
            Dimension::ModelAttempts => (
                "model_attempts",
                tasks + stages,
                w.remaining_model_attempts.unwrap_or_default() + calls,
            ),
            Dimension::ModelTurns => (
                "model_turns",
                tasks + stages,
                w.remaining_model_turns.unwrap_or_default() + calls,
            ),
            Dimension::Usd => return rejected("root_usd_ceiling_reached"),
            Dimension::ApplicationBudget => return rejected("application_budget_exhausted"),
            Dimension::Credit => return rejected("budget_unavailable"),
            _ => return rejected("capacity_busy"),
        };
        json!({"status":"rejected","code":"plan_limit_exceeded","dimension":name,"required":required,"available":available})
    }

    fn depth(&self) -> Value {
        json!({"status":"rejected","code":"plan_limit_exceeded","dimension":"depth","required":1,"available":self.work.remaining_depth})
    }

    fn refusal<T>(&self, o: &Outcome<T>, base: Option<i64>) -> Result<Value, RunError> {
        Ok(match o {
            Outcome::FenceLost => return Err(RunError::FenceLost),
            Outcome::Applied(_) | Outcome::Replayed(_) => return Err(RunError::Store),
            Outcome::UnpricedModel => rejected("unpriced_model"),
            Outcome::Unavailable | Outcome::Unconfigured => rejected("planning_unavailable"),
            Outcome::NotFound if self.capacity.revision == 0 => self.conflict("revision_conflict"),
            Outcome::NotFound => rejected("target_unavailable"),
            Outcome::Busy => rejected("capacity_busy"),
            Outcome::Stopped | Outcome::AuthorityExceeded => rejected("permission_denied"),
            Outcome::CallCycle => rejected("call_cycle"),
            Outcome::Conflict if base != Some(self.capacity.revision) => {
                self.conflict("revision_conflict")
            }
            Outcome::Conflict => self.conflict("frontier_changed"),
            Outcome::AllowanceExhausted => rejected("budget_unavailable"),
            Outcome::DepthExceeded => self.depth(),
            Outcome::AllocationExceeded(d) => self.shortage(*d, 1, 0),
            Outcome::InvalidLimits | Outcome::Overflow => {
                invalid("input", "Invalid execution limits.")
            }
        })
    }
}

impl AgentRun<'_> {
    pub(super) async fn plan_tool(
        &self,
        name: &str,
        call: &str,
        input: &Value,
        limit: usize,
    ) -> Result<DispatchOutcome, RunError> {
        let Some(owner) = &self.run.planning else {
            return Ok(DispatchOutcome::RejectedWithMessage(
                rejected("permission_denied").to_string(),
            ));
        };
        if !planning_fleet_ready(self.pool).await? {
            return Ok(DispatchOutcome::RejectedWithMessage(
                rejected("planning_unavailable").to_string(),
            ));
        }
        let fence = self.run.fence;
        let snapshot = ledger::fenced_resource_snapshot(self.pool, fence)
            .await?
            .ok_or(RunError::FenceLost)?;
        let limits = Limits::new(&snapshot)?;
        let scope = ActorScope {
            application_id: fence.application_id,
            tenant_id: &owner.tenant_id,
            actor_id: &owner.actor_id,
        };
        let mut tx = self.pool.begin().await.map_err(|_| RunError::Store)?;
        let result = match name {
            READ => match plans::evaluate(&mut tx, scope, fence).await? {
                Outcome::Applied(view) => read(&view, input, &limits, limit)?,
                Outcome::NotFound if input.get("stage").is_some() => {
                    invalid("stage", "Unknown stage.")
                }
                Outcome::NotFound if input.get("offset").is_some() => {
                    invalid("offset", "Only stage details have byte offsets.")
                }
                Outcome::NotFound => limits.projection(),
                other => limits.refusal(&other, None)?,
            },
            AMEND => match Amendment::deserialize(input) {
                Ok(change) => {
                    self.amend(&mut tx, scope, call, change, owner.snapshot_id, &limits)
                        .await?
                }
                Err(_) => invalid("input", "Invalid amendment fields."),
            },
            START => {
                let Some((base, stage)) =
                    input["baseRevision"].as_i64().zip(input["stage"].as_str())
                else {
                    return Ok(DispatchOutcome::RejectedWithMessage(
                        invalid("baseRevision", "Invalid revision.").to_string(),
                    ));
                };
                match plans::start(&mut tx, scope, fence, base, stage).await? {
                    Outcome::Applied(group) | Outcome::Replayed(group) => {
                        let indexes: Vec<_> = group.children.iter().map(|c| c.ordinal).collect();
                        json!({"status":"accepted","stage":stage,"key":group.key,"indexes":indexes})
                    }
                    other => limits.refusal(&other, Some(base))?,
                }
            }
            _ => return Err(RunError::Store),
        };
        let text = result.to_string();
        if text.len() > limit {
            return Ok(DispatchOutcome::RejectedWithMessage(
                rejected("result_too_large").to_string(),
            ));
        }
        if result["status"] == "rejected" {
            return Ok(DispatchOutcome::RejectedWithMessage(text));
        }
        tx.commit().await.map_err(|_| RunError::Store)?;
        Ok(DispatchOutcome::Succeeded(ToolOutput::text(text, None)))
    }

    async fn amend(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        scope: ActorScope<'_>,
        call: &str,
        change: Amendment,
        snapshot_id: Option<Uuid>,
        limits: &Limits<'_>,
    ) -> Result<Value, RunError> {
        let tasks = change.remaining.iter().flat_map(|s| &s.tasks);
        let count = i64::try_from(tasks.count()).map_err(|_| RunError::Store)?;
        let stages: Vec<_> = change.remaining.iter().map(|s| s.id.clone()).collect();
        let n = i64::try_from(stages.len()).map_err(|_| RunError::Store)?;
        let request = plans::Change {
            operation_key: operation(self.run.fence.run_id.0, call),
            base_revision: change.base_revision,
            started_stages: change.started_stages,
            remaining: Plan {
                format_version: 1,
                stages: change.remaining,
            },
            snapshot_id,
        };
        Ok(
            match plans::write(tx, scope, self.run.fence, request).await? {
                Write::Applied(r) | Write::Replayed(r) => {
                    json!({"status":"accepted","revision":r.revision,"startedStages":r.started_stages,
                "remainingStages":stages,"reserved":{"children":count,"descendants":count,"modelCalls":count+n}})
                }
                Write::FenceLost => return Err(RunError::FenceLost),
                Write::NotFound => limits.conflict("revision_conflict"),
                Write::RevisionConflict { active_revision } => json!({
                    "status":"rejected","code":"revision_conflict","currentRevision":active_revision,
                    "startedStages":limits.capacity.started_stages
                }),
                Write::CallCycle => rejected("call_cycle"),
                Write::OperationConflict => rejected("operation_conflict"),
                Write::FrontierChanged { started_stages } => json!({
                    "status":"rejected","code":"frontier_changed","currentRevision":limits.capacity.revision,
                    "startedStages":started_stages
                }),
                Write::Closed | Write::AuthorityExceeded => rejected("permission_denied"),
                Write::Invalid(error) => invalid_plan(&error),
                Write::AllocationExceeded(d) => limits.shortage(d, count, n),
                Write::DepthExceeded => limits.depth(),
                Write::Overflow => invalid("remaining", "Plan exceeds supported limits."),
            },
        )
    }
}

fn read(
    view: &plans::Evaluation,
    input: &Value,
    limits: &Limits<'_>,
    limit: usize,
) -> Result<Value, RunError> {
    if let Some(stage) = input["stage"].as_str() {
        let Some(stage) = view.plan.definition().stages.iter().find(|s| s.id == stage) else {
            return Ok(invalid("stage", "Unknown stage."));
        };
        let body = serde_json::to_string(stage).map_err(|_| RunError::Store)?;
        let Some(offset) = input
            .get("offset")
            .map_or(Some(0), Value::as_u64)
            .and_then(|n| usize::try_from(n).ok())
            .filter(|&i| i < body.len() && body.is_char_boundary(i))
        else {
            return Ok(invalid("offset", "Invalid UTF-8 byte offset."));
        };
        let mut end = body.floor_char_boundary((offset + TASK_BYTES).min(body.len()));
        while end > offset {
            let page = json!({"revision":view.revision,"stage":stage.id,"text":&body[offset..end],"nextOffset":(end<body.len()).then_some(end)});
            if page.to_string().len() <= limit {
                return Ok(page);
            }
            end = body.floor_char_boundary(offset + (end - offset) / 2);
        }
        return Ok(rejected("result_too_large"));
    }
    if input.get("offset").is_some() {
        return Ok(invalid("offset", "Only stage details have byte offsets."));
    }
    let mut result = limits.projection();
    result["position"] = match &view.progress.position {
        Position::Ready(id) => json!({"ready":id}),
        Position::Waiting(id) => json!({"waiting":id}),
        Position::NeedsAttention(id) => json!({"needsAttention":id}),
        Position::Complete => json!("complete"),
    };
    result["stages"] = Value::Array(
        view.plan
            .definition()
            .stages
            .iter()
            .map(|s| {
                let mut attempts = view
                    .attempts
                    .iter()
                    .filter(|a| a.stage_id == s.id)
                    .peekable();
                let key = attempts.peek().map(|a| &a.group_key);
                json!({"id":s.id,"key":key,"steps":s.tasks.iter().map(|t|&t.id).collect::<Vec<_>>(),
            "outcomes":attempts.map(|a|a.status).collect::<Vec<_>>()})
            })
            .collect(),
    );
    Ok(result)
}
