//! Caller bindings are read under the caller's existing fence. The park and
//! spawn paths already hold their locks, so this lookup takes no row locks.
use crate::{StoreError, execution::RunFence};
use serde_json::Value;
use sqlx::{FromRow, PgConnection, query_as};
use uuid::Uuid;

#[derive(FromRow)]
pub(super) struct Pins {
    snapshot: Uuid,
    has_step_workflows: bool,
    targets: Value,
    node_id: Option<String>,
    snapshot_digest: String,
    policy: Option<Value>,
}

pub(crate) struct Pin {
    pub target: Value,
    pub has_step_workflows: bool,
    pub snapshot_digest: String,
    pub policy: Option<Value>,
}

pub(super) async fn caller(
    conn: impl sqlx::PgExecutor<'_>,
    run: RunFence,
) -> Result<Option<Pins>, StoreError> {
    // A step shares the enclosing snapshot. Its invocation is the only
    // source of the node id, including for retries and mapped instances.
    Ok(query_as::<_, Pins>(
        "SELECT x.id AS snapshot,x.digest AS snapshot_digest,s.execution_policy AS policy,
            x.manifest ? 'stepWorkflows' AS has_step_workflows, i.node_id, CASE WHEN r.workflow_id IS NULL THEN x.manifest->'targets'
                 ELSE x.manifest->'stepWorkflows'->(w.definition_identity->>'digest')
            END AS targets
         FROM run r
         JOIN session s ON (s.application_id,s.id,s.snapshot_id)=(r.application_id,r.session_id,r.snapshot_id)
         JOIN execution_snapshot x ON (x.application_id,x.id)=(r.application_id,r.snapshot_id)
         LEFT JOIN execution_root e ON (e.application_id,e.id)=(r.application_id,r.execution_root_id)
         LEFT JOIN execution_node n ON (n.application_id,n.root_id,n.id,n.run_id)=(e.application_id,e.id,r.execution_node_id,r.id)
         LEFT JOIN execution_authority a ON (a.application_id,a.root_id,a.node_id,a.authority_digest)=
             (n.application_id,n.root_id,n.id,n.authority_digest)
         LEFT JOIN workflow w ON (w.application_id,w.execution_root_id,w.id,w.snapshot_id)=
             (r.application_id,r.execution_root_id,r.workflow_id,x.id)
         LEFT JOIN workflow_invocation i ON (i.application_id,i.workflow_id,i.ordinal,i.attempts,i.run_id,i.snapshot_id)=
             (r.application_id,r.workflow_id,r.workflow_step_ordinal,r.workflow_step_attempt,r.id,x.id)
         WHERE (r.application_id,r.id,r.fence)=($1,$2,$3) AND r.status='running'
           AND r.lease_expires_at>clock_timestamp() AND r.cancel_requested_at IS NULL
           AND s.workflow_id IS NOT DISTINCT FROM r.workflow_id AND s.split_owner_node_id IS NULL
           AND s.gateway_target IS NULL
           AND (NOT (x.manifest ? 'stepWorkflows') OR e.requires_nested_workflow)
           AND NOT EXISTS(SELECT FROM execution_snapshot_profile p WHERE (p.application_id,p.snapshot_id)=(x.application_id,x.id)
             AND NOT EXISTS(SELECT FROM application_profile ap WHERE (ap.application_id,ap.profile_id)=(p.application_id,p.profile_id)))
           AND (
             (r.workflow_id IS NULL AND r.execution_parent_run_id IS NULL AND coalesce(r.execution_root_id,r.id)=r.id
               -- Ordinary roots can bind by snapshot alone when both identities are absent.
               AND s.agent_identity IS NOT DISTINCT FROM (x.manifest->'root')
               AND (r.execution_node_id IS NULL OR (n.id=r.id AND n.kind='run' AND n.parent_id IS NULL AND a.subject_kind='agent'))
               AND NOT EXISTS(SELECT FROM team_member m WHERE (m.application_id,m.session_id)=(s.application_id,s.id)))
             OR (e.ledger_format=2 AND e.requires_nested_workflow AND n.id=r.id AND a.format_version=2
               AND n.slot_state='running' AND n.slot_fence=r.fence AND n.slot_expires_at>clock_timestamp()
               AND (
                 (n.kind='workflow_step' AND a.subject_kind='agent' AND w.execution_node_id=w.id
                   AND n.workflow_id=w.id AND n.parent_id=w.id AND n.logical_work_id=i.logical_work_id
                   AND r.execution_parent_run_id IS NULL AND EXISTS (
                     SELECT FROM execution_authority wa
                     WHERE (wa.application_id,wa.root_id,wa.node_id)=(e.application_id,e.id,w.id)
                       AND wa.subject_kind='workflow' AND wa.definition_digest=w.definition_identity->>'digest')
                   AND n.attempt_number=i.attempts AND i.status='running' AND w.status='running' AND w.cancel_requested_at IS NULL
                   AND i.target_identity=w.targets->i.node_id AND i.target_identity->>'kind'='agent'
                   AND i.request#>>'{target,kind}'='agent' AND i.request->>'path'=i.path
                   AND (s.profile_id,s.profile_revision)=(i.profile_id,i.profile_revision)
                   AND i.target_identity->'profile'=s.agent_body->'profile'
                   AND s.agent_identity=i.target_identity->'agent' AND a.definition_digest=s.agent_identity->>'digest'
                   AND s.agent_body=i.request#>'{target,definition}' AND i.request->>'nodeId'=i.node_id
                   AND x.manifest->'stepWorkflows'->(w.definition_identity->>'digest') ? i.node_id)
                 OR (r.workflow_id IS NULL AND n.kind IN ('team_job','team_assignment','team_wake')
                   AND s.agent_identity=x.manifest->'root'
                   AND a.effective#>>'{subject,agent,digest}'=s.agent_identity->>'digest'
                   AND a.subject_kind='member' AND r.execution_parent_run_id IS NOT DISTINCT FROM n.parent_id
                   AND EXISTS (
                     SELECT FROM team_job j JOIN team_member m USING(application_id,team_id)
                     JOIN team_turn t ON (t.application_id,t.root_id,t.session_id)=(j.application_id,j.id,m.session_id)
                     JOIN team_turn lead ON (lead.application_id,lead.root_id,lead.run_id)=(j.application_id,j.id,j.id)
                     WHERE (j.application_id,j.execution_root_id,j.id,m.session_id,t.run_id)=(e.application_id,e.id,e.id,s.id,r.id)
                       AND NOT j.closed AND NOT m.revoked AND NOT t.stopped AND NOT lead.stopped
                       AND workflow_deadline(j.deadline_at,j.paused_budget)>clock_timestamp()
                       AND t.sender_run_id IS NOT DISTINCT FROM n.parent_id
                       AND (n.kind='team_assignment')=(t.task_key IS NOT NULL)
                       AND (j.team_id::text,m.session_id::text)=(a.effective#>>'{subject,team}',a.effective#>>'{subject,session}')))
               ))
           )",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_optional(conn)
    .await?)
}

pub(crate) async fn resolve(
    conn: &mut PgConnection,
    run: RunFence,
    snapshot: Uuid,
    index: i32,
    digest: &str,
) -> Result<Option<Pin>, StoreError> {
    Ok(caller(conn, run)
        .await?
        .and_then(|pins| pins.resolve(snapshot, index, digest)))
}

impl Pins {
    pub(super) fn into_targets(mut self) -> Option<(Uuid, Value)> {
        let targets = self.array()?;
        let value = targets.take();
        Some((self.snapshot, value))
    }

    fn array(&mut self) -> Option<&mut Value> {
        let targets = match &self.node_id {
            Some(node) => self.targets.get_mut(node)?,
            None => &mut self.targets,
        };
        targets.is_array().then_some(targets)
    }

    fn resolve(mut self, snapshot: Uuid, index: i32, digest: &str) -> Option<Pin> {
        if snapshot != self.snapshot {
            return None;
        }
        let target = self.array()?.get_mut(usize::try_from(index).ok()?)?;
        if target["digest"] != digest {
            return None;
        }
        let target = target.take();
        Some(Pin {
            target,
            has_step_workflows: self.has_step_workflows,
            snapshot_digest: self.snapshot_digest,
            policy: self.policy,
        })
    }
}

#[cfg(test)]
mod tests;
