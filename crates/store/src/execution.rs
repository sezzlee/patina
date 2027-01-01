macro_rules! eligible_profile {
    () => { eligible_profile!(plain_agent_run!()) };
    ($owned:expr) => {
        concat!(
            " JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
              LEFT JOIN profile_revision p ON (p.profile_id, p.revision) = (s.profile_id, s.profile_revision)
              WHERE (p.adapter = $1 OR (s.gateway_target IS NOT NULL AND $1='patina')) AND ($2::uuid IS NULL OR r.application_id = $2) AND ",
            $owned
        )
    };
}

macro_rules! plain_agent_run {
    () => { $crate::execution::plain_agent_run!(" AND (r.gateway_version IS NULL OR r.gateway_fenced_token IS NOT NULL)") };
    // A rotated grant prevents another claim, but cannot relinquish recovery ownership.
    ($grant:literal) => {
        concat!(" ((p.adapter_kind = 'agent' OR s.gateway_target IS NOT NULL)
            AND r.workflow_id IS NOT DISTINCT FROM s.workflow_id
            AND (r.workflow_id IS NULL OR EXISTS (
                SELECT FROM workflow w WHERE (w.application_id, w.id) = (r.application_id, r.workflow_id)
                  AND w.rust_owned))", $grant, ") ")
    };
}

pub(crate) use plain_agent_run;

macro_rules! queue_timeout_ms {
    ($default:literal) => {
        concat!(
            "COALESCE((p.settings->>'queueTimeoutMs')::bigint, ",
            $default,
            ")"
        )
    };
}

macro_rules! background_run {
    () => {
        "(coalesce(p.settings,'{}') @> '{\"background\":true}'::jsonb)"
    };
}

macro_rules! eligible_claim {
    ($parent_lock:literal) => {
        concat!(
            " AND (r.status = 'queued' OR (r.status = 'waiting_mcp_task' AND r.box_wait_tool_call_id IS NOT NULL AND EXISTS (SELECT FROM outbox d WHERE d.run_id=r.id AND d.topic='run.dispatch'))) AND r.cancel_requested_at IS NULL
         AND team_can_dispatch(r.application_id,r.id)
         AND (r.step_sequence > 0 OR r.execution_deadline_at IS NOT NULL OR r.created_at > statement_timestamp() - ",
            queue_timeout_ms!("$4"),
            " * interval '1 ms')
         AND (r.execution_deadline_at IS NULL OR r.execution_deadline_at > statement_timestamp())
         AND (r.workflow_id IS NULL OR EXISTS (
             SELECT FROM workflow w WHERE (w.application_id, w.id) = (r.application_id, r.workflow_id)
               AND w.rust_owned AND w.status = 'running' AND w.cancel_requested_at IS NULL AND NOT workflow_cancel_pending(w.application_id,w.id)
               AND workflow_deadline(w.deadline_at,w.paused_budget) > statement_timestamp() ",
            $parent_lock,
            ")) "
        )
    };
}

macro_rules! worker_compatible {
    ($credential:literal, $key_id:literal, $subscriptions:literal) => {
        concat!(
            " (",
            $credential,
            " IS NULL OR ",
            $credential,
            " NOT LIKE 'apikey:%'
                OR (",
            $key_id,
            " IS NOT NULL
                    -- During key rotation, leave sealed keys to workers that can open them.
                    -- Missing or revoked keys are still claimed and fail.
                    AND NOT EXISTS (SELECT FROM provider_key k
                                    WHERE k.name = substr(",
            $credential,
            ", 8) AND k.revoked_at IS NULL
                                      AND k.key_id IS NOT NULL AND k.key_id <> ",
            $key_id,
            ")))
              AND (",
            $subscriptions,
            " OR ",
            $credential,
            " IS NULL
                   OR (",
            $credential,
            " NOT LIKE 'chatgpt:%'
                       AND ",
            $credential,
            " NOT LIKE 'antigravity:%'
                       AND ",
            $credential,
            " NOT LIKE 'claude:%'))"
        )
    };
}

pub(crate) use worker_compatible;

macro_rules! unresolved_write {
    () => {
        "(r.step_mutation_pending OR r.gateway_write_in_flight IS NOT NULL
          OR EXISTS (SELECT FROM box_job j WHERE (j.application_id,j.run_id)=(r.application_id,r.id)
             AND j.final_status IS NULL)
          OR r.box_mutation_in_flight IS NOT NULL OR EXISTS (
             SELECT FROM gateway_operation o WHERE (o.application_id,o.run_id)=(r.application_id,r.id)
               AND (o.state='task_pending' OR (o.state='sent' AND o.effect='write'
                    AND (EXISTS (SELECT FROM execution_split_child x WHERE
                      (x.application_id,x.root_id,x.child_node_id)=(r.application_id,r.execution_root_id,r.id))
                      OR EXISTS (SELECT FROM execution_root e WHERE
                        (e.application_id,e.id)=(r.application_id,r.execution_root_id)
                        AND (e.requires_nested_workflow OR (e.requires_planning AND plan_covers_run(e.application_id,e.id,r.id)))))))))"
    };
}

macro_rules! unsafe_recovery {
    () => {
        concat!(
            "(", unresolved_write!(), " OR (r.workflow_id IS NOT NULL AND workflow_step_has_write(
                r.application_id,r.execution_root_id,r.workflow_id,r.workflow_step_ordinal,r.workflow_step_attempt))
              OR (r.workflow_id IS NULL AND EXISTS (
                    SELECT FROM execution_root e WHERE (e.application_id,e.id)=(r.application_id,r.execution_root_id)
                      AND e.requires_planning AND plan_covers_run(e.application_id,e.id,r.id))
                  AND run_subtree_has_write(r.application_id,r.execution_root_id,r.id))
              OR (r.workflow_id IS NULL AND EXISTS (
                    SELECT FROM execution_root e JOIN workflow_call c
                      ON (c.application_id,c.execution_root_id)=(e.application_id,e.id)
                    WHERE (e.application_id,e.id,c.parent_run_id)=(r.application_id,r.execution_root_id,r.id)
                      AND e.requires_nested_workflow AND e.kind='team_job' AND c.child_workflow_id IS NOT NULL)
                  AND run_subtree_has_write(r.application_id,r.execution_root_id,r.id)))"
        )
    };
}

// Approval events can appear between a tool request and its completion.
macro_rules! pending_tool_call {
    () => {
        "(SELECT CASE WHEN e.type = 'tool.requested' THEN payload->>'toolCallId' END
          FROM run_event e WHERE (e.application_id, e.run_id) = (r.application_id, r.id)
            AND e.type IN ('tool.requested', 'tool.completed')
          ORDER BY e.seq DESC LIMIT 1)"
    };
}

mod dispatch;
mod events;
mod fair_dispatch;
mod finish;
pub(crate) mod fleet;
pub mod jobs;
mod lease;
mod recovery;
pub(crate) mod split_answers;

pub use crate::access::{
    policy::{BoxToolAccess, EffectiveSearchMode, EffectiveWebSearch},
    profiles::{ADAPTER, MIN_OUTPUT_TOKENS},
};
pub use crate::provider::provider_key_check::{SealedProviderKey, find_provider_key};
pub use crate::run::{claim::*, fence::*};
pub use dispatch::*;
pub use events::*;
pub(crate) use fair_dispatch::mapped_provider_scopes;
pub use finish::*;
pub use fleet::{
    AUTHORITY, WorkerAdmission, WorkerBoxCapacity, WorkerRegistration, planning_fleet_ready,
    split_fleet_ready,
};
pub(crate) use fleet::{catalog_fleet_ready, ledger_fleet_ready};
pub use lease::*;
pub use recovery::*;

#[cfg(test)]
mod tests;
