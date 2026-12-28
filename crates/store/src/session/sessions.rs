use chrono::{DateTime, Utc};
use patina_contracts::{
    ApplicationId, ProfileId, RunId, SessionId, WorkflowId, v1::SessionDeletionState,
};
use serde_json::Value;
use sqlx::{
    FromRow, PgConnection, PgExecutor, PgPool, Postgres, Transaction, query, query_as, query_scalar,
};
use uuid::Uuid;

use crate::access::policy::{Envelope, refuse_policy};
use crate::access::profiles::ProfileRevision;
use crate::{StoreError, access::policy::PolicyRefusal};

#[derive(Clone, Copy, Debug)]
pub struct ActorScope<'a> {
    pub application_id: ApplicationId,
    pub tenant_id: &'a str,
    pub actor_id: &'a str,
}

#[derive(Debug, FromRow)]
pub struct Session {
    pub agent_body: Option<Value>,
    pub agent_identity: Option<Value>,
    pub snapshot_id: Option<Uuid>,
    #[sqlx(try_from = "Uuid")]
    pub id: SessionId,
    #[sqlx(try_from = "Uuid")]
    pub application_id: ApplicationId,
    pub tenant_id: String,
    pub actor_id: String,
    #[sqlx(try_from = "String")]
    pub profile_id: ProfileId,
    pub profile_revision: i32,
    pub created_at: DateTime<Utc>,
    pub execution_policy: Option<Value>,
    pub submission_receipt_coverage: bool,
}

#[derive(Debug)]
pub struct SessionWithProfile {
    pub session: Session,
    pub revision: ProfileRevision,
}

#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "A successful admission transfers its one session directly to the caller."
)]
pub enum CreateSessionOutcome {
    Created(Session),
    ProfileNotAllowed,
    ProfileRevisionNotFound,
    PolicyRefused(PolicyRefusal),
}

#[derive(FromRow)]
struct Selection {
    revision: Option<i32>,
    adapter: Option<String>,
    credential_ref: Option<String>,
    settings: Option<Value>,
    allowed_models: Option<Vec<String>>,
}

pub async fn create_session(
    pool: &PgPool,
    scope: ActorScope<'_>,
    profile_id: &ProfileId,
    profile_revision: i32,
    policy: Option<&Value>,
) -> Result<CreateSessionOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    lock_application_for_admission(&mut tx, scope.application_id, AdmissionLock::Shared).await?;
    let outcome =
        create_session_in_transaction(&mut tx, scope, profile_id, profile_revision, policy, None)
            .await?;
    tx.commit().await?;
    Ok(outcome)
}

pub(crate) async fn create_session_in_transaction(
    tx: &mut PgConnection,
    scope: ActorScope<'_>,
    profile_id: &ProfileId,
    profile_revision: i32,
    policy: Option<&Value>,
    workflow_id: Option<WorkflowId>,
) -> Result<CreateSessionOutcome, StoreError> {
    let selected = query_as::<_, Selection>(
        "SELECT pr.revision, pr.adapter, pr.credential_ref, pr.settings, pr.allowed_models
         FROM application_profile ap
         LEFT JOIN profile_revision pr ON pr.profile_id = ap.profile_id AND pr.revision = $3
         WHERE ap.application_id = $1::uuid AND ap.profile_id = $2::text",
    )
    .bind(scope.application_id.0)
    .bind(&profile_id.0)
    .bind(profile_revision)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(selected) = selected else {
        return Ok(CreateSessionOutcome::ProfileNotAllowed);
    };
    let (Some(revision), Some(adapter), Some(settings)) = (
        selected.revision,
        selected.adapter.as_deref(),
        selected.settings.as_ref(),
    ) else {
        return Ok(CreateSessionOutcome::ProfileRevisionNotFound);
    };
    let envelope = query_as::<_, Envelope>(
        "SELECT max_native_tools, max_web_search, max_gateway_tool_timeout_seconds,
                allow_subscription, allow_approval_forwarding, gateway_owns_writes, box_network_hosts, box_network_package_sources
         FROM application WHERE id = $1::uuid",
    )
    .bind(scope.application_id.0)
    .fetch_one(&mut *tx)
    .await?;
    if let Some(refusal) = refuse_policy(
        &envelope,
        adapter,
        selected.credential_ref.as_deref(),
        settings,
        policy,
    )? {
        return Ok(CreateSessionOutcome::PolicyRefused(refusal));
    }
    let models = crate::admin::models::snapshot(
        tx,
        selected.credential_ref.as_deref(),
        settings,
        selected.allowed_models.as_deref().unwrap_or_default(),
    )
    .await?;
    let session = query_as(
        "INSERT INTO session (application_id, tenant_id, actor_id, profile_id, profile_revision, execution_policy, workflow_id, model_capabilities)
         VALUES ($1::uuid, $2::text, $3::text, $4::text, $5::int, $6::jsonb, $7, $8)
         RETURNING *",
    )
    .bind(scope.application_id.0)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .bind(&profile_id.0)
    .bind(revision)
    .bind(policy)
    .bind(workflow_id.map(|id| id.0))
    .bind(models)
    .fetch_one(tx)
    .await?;
    Ok(CreateSessionOutcome::Created(session))
}

pub async fn find_session(
    pool: &PgPool,
    scope: ActorScope<'_>,
    session_id: SessionId,
) -> Result<Option<SessionWithProfile>, StoreError> {
    let mut tx = pool.begin().await?;
    query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await?;
    let session = query_as::<_, Session>(
        "SELECT * FROM session
         WHERE application_id = $1::uuid AND id = $2::uuid AND tenant_id = $3::text AND actor_id = $4::text
           AND workflow_id IS NULL AND split_owner_node_id IS NULL
                   AND (snapshot_id IS NULL OR EXISTS (
                       SELECT FROM application_profile ap WHERE (ap.application_id,ap.profile_id)=(session.application_id,session.profile_id)))
           AND deletion_requested_at IS NULL",
    )
    .bind(scope.application_id.0)
    .bind(session_id.0)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(session) = session else {
        return Ok(None);
    };
    let revision = session_revision(&mut tx, scope.application_id, session_id).await?;
    tx.commit().await?;
    Ok(Some(SessionWithProfile { session, revision }))
}

pub(crate) async fn session_revision(
    connection: &mut PgConnection,
    app: ApplicationId,
    session_id: SessionId,
) -> Result<ProfileRevision, sqlx::Error> {
    query_as(
        "SELECT pr.profile_id, pr.revision, pr.adapter_kind::text, pr.adapter, pr.capabilities,
                pr.settings, pr.credential_ref, pr.deadline_ms, pr.max_model_calls, pr.max_output_tokens, pr.created_at, pr.allowed_models
         FROM session s JOIN profile_revision pr
           ON (pr.profile_id, pr.revision) = (s.profile_id, s.profile_revision)
         WHERE s.application_id = $1::uuid AND s.id = $2::uuid",
    )
    .bind(app.0)
    .bind(session_id.0)
    .fetch_one(connection)
    .await
}

#[derive(Clone, Copy, Debug)]
pub enum AdmissionLock {
    Shared,
    Exclusive,
}

pub async fn lock_application_for_admission(
    tx: &mut Transaction<'_, Postgres>,
    application_id: ApplicationId,
    mode: AdmissionLock,
) -> Result<(), StoreError> {
    let sql = match mode {
        AdmissionLock::Shared => "SELECT 1 FROM application WHERE id = $1::uuid FOR SHARE",
        AdmissionLock::Exclusive => {
            "SELECT 1 FROM application WHERE id = $1::uuid FOR NO KEY UPDATE"
        }
    };
    query(sql).bind(application_id.0).execute(&mut **tx).await?;
    Ok(())
}

pub async fn blocking_run(
    conn: &mut PgConnection,
    application_id: ApplicationId,
    session_id: SessionId,
) -> Result<Option<RunId>, StoreError> {
    Ok(query_scalar(
        "SELECT id FROM run WHERE application_id = $1 AND session_id = $2
        AND status IN ('queued', 'running', 'waiting_mcp_task', 'needs_attention') LIMIT 1",
    )
    .bind(application_id.0)
    .bind(session_id.0)
    .fetch_optional(conn)
    .await?
    .map(RunId))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestSessionDeletionOutcome {
    Accepted,
    Busy(RunId),
    NotFound,
}

pub async fn request_session_deletion(
    pool: &PgPool,
    scope: ActorScope<'_>,
    session_id: SessionId,
) -> Result<RequestSessionDeletionOutcome, StoreError> {
    use RequestSessionDeletionOutcome::{Accepted, Busy, NotFound};

    let mut tx = pool.begin().await?;
    lock_application_for_admission(&mut tx, scope.application_id, AdmissionLock::Exclusive).await?;
    let marked = query_scalar::<_, bool>(
        "SELECT deletion_requested_at IS NOT NULL FROM session
         WHERE application_id = $1 AND id = $2 AND tenant_id = $3 AND actor_id = $4
           AND workflow_id IS NULL AND split_owner_node_id IS NULL
         FOR NO KEY UPDATE",
    )
    .bind(scope.application_id.0)
    .bind(session_id.0)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .fetch_optional(&mut *tx)
    .await?;
    match marked {
        // A receipt also makes a retry idempotent after the worker removes the row.
        None => Ok(
            if find_session_deletion_receipt(&mut *tx, scope, session_id)
                .await?
                .is_some()
            {
                Accepted
            } else {
                NotFound
            },
        ),
        Some(true) => Ok(Accepted),
        Some(false) => {
            if let Some(run) = blocking_run(&mut tx, scope.application_id, session_id).await? {
                return Ok(Busy(run));
            }
            query("UPDATE session SET deletion_requested_at = now() WHERE application_id = $1 AND id = $2",
    )
                .bind(scope.application_id.0)
                .bind(session_id.0)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            Ok(Accepted)
        }
    }
}

pub async fn find_session_deletion_receipt<'e>(
    executor: impl PgExecutor<'e>,
    scope: ActorScope<'_>,
    session_id: SessionId,
) -> Result<Option<SessionDeletionState>, StoreError> {
    let removed = query_scalar::<_, Option<bool>>(
        "SELECT CASE WHEN EXISTS (
             SELECT 1 FROM maintenance_receipt m
             WHERE (m.application_id, m.subject_id, m.tenant_id, m.actor_id) = ($1, $2, $3, $4)
               AND m.kind = 'session'
         ) THEN true WHEN EXISTS (
             SELECT 1 FROM session s
             WHERE (s.application_id, s.id, s.tenant_id, s.actor_id) = ($1, $2, $3, $4)
               AND s.workflow_id IS NULL AND s.split_owner_node_id IS NULL
               AND s.deletion_requested_at IS NOT NULL
         ) THEN false END",
    )
    .bind(scope.application_id.0)
    .bind(session_id.0)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .fetch_one(executor)
    .await?;
    Ok(removed.map(|removed| {
        if removed {
            SessionDeletionState::Removed
        } else {
            SessionDeletionState::Blocked
        }
    }))
}

pub async fn create_agent_session(
    pool: &PgPool,
    scope: ActorScope<'_>,
    selector: &patina_contracts::v1::AgentSelector,
    policy: Option<&Value>,
) -> Result<CreateSessionOutcome, crate::definitions::catalog::CatalogError> {
    let mut tx = pool.begin().await?;
    let app = scope.application_id;
    lock_application_for_admission(&mut tx, app, AdmissionLock::Shared).await?;
    let outcome = pin_session(
        &mut tx,
        scope,
        selector,
        policy,
        crate::definitions::catalog::AgentRole::Root,
    )
    .await?;
    tx.commit().await?;
    Ok(outcome)
}

pub(crate) async fn pin_session(
    tx: &mut Transaction<'_, Postgres>,
    scope: ActorScope<'_>,
    selector: &patina_contracts::v1::AgentSelector,
    policy: Option<&Value>,
    role: crate::definitions::catalog::AgentRole,
) -> Result<CreateSessionOutcome, crate::definitions::catalog::CatalogError> {
    let app = scope.application_id;
    let pin = crate::definitions::catalog::resolve_agent(tx, app, selector, role).await?;
    if pin.has_step_workflows
        && role == crate::definitions::catalog::AgentRole::Root
        && !crate::admin::readiness::nested_workflow_fleet_ready(tx).await?
    {
        return Err(crate::definitions::catalog::CatalogError::Refused(
            crate::definitions::catalog::Refusal::WorkersUpdating,
        ));
    }
    let profile = &pin.body.profile;
    let mut outcome = create_session_in_transaction(
        tx,
        scope,
        &profile.id,
        i32::try_from(profile.revision.get()).map_err(|_| {
            crate::definitions::catalog::CatalogError::Refused(
                crate::definitions::catalog::Refusal::NotFound,
            )
        })?,
        policy,
        None,
    )
    .await?;
    if let CreateSessionOutcome::Created(s) = &mut outcome {
        s.agent_identity = Some(serde_json::to_value(pin.identity)?);
        s.agent_body = Some(serde_json::to_value(pin.body)?);
        s.snapshot_id = Some(pin.id);
        query(
            "UPDATE session SET agent_body=$3, agent_identity=$4,snapshot_id=$5 WHERE application_id=$1 AND id=$2",
        )
        .bind(app.0)
        .bind(s.id.0)
        .bind(&s.agent_body)
        .bind(&s.agent_identity)
        .bind(pin.id)
        .execute(&mut **tx)
        .await?;
    }
    Ok(outcome)
}
