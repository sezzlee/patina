//! Actor-owned teams. New turns and inbox writes take the application
//! admission lock before touching any run. Delivery never locks a child.
use crate::{
    StoreError,
    catalog::{CatalogError, Refusal},
    execution::RunFence,
    sessions::{self, ActorScope, AdmissionLock, CreateSessionOutcome},
};
use patina_contracts::{
    ApplicationId, RunId, SessionId,
    v1::{CreateTeam, PublishTeamShare, Team, TeamLimits, TeamShare},
};
use serde_json::{Value, json};
use sqlx::{
    PgConnection, PgPool, Postgres, Transaction, query, query_as, query_scalar, types::Json,
};
use uuid::Uuid;

mod turns;
pub use turns::{Assignments, Reply, assign_batch, command};
pub(crate) use turns::{Child, attach, charge_turn, transfer};
mod waits;
pub(crate) use waits::{advance, park, revalidate};

async fn serialize(
    tx: &mut Transaction<'_, Postgres>,
    app: ApplicationId,
) -> Result<(), StoreError> {
    sessions::lock_application_for_admission(tx, app, AdmissionLock::Exclusive).await
}

pub async fn create(
    pool: &PgPool,
    scope: ActorScope<'_>,
    request: &CreateTeam,
) -> Result<Team, CatalogError> {
    let l = &request.limits;
    let mut names = std::collections::HashSet::new();
    if !(2..=16).contains(&request.members.len())
        || !(0..=256).contains(&l.max_messages)
        || !(0..=64).contains(&l.max_tasks)
        || !(1..=1000).contains(&l.max_turns)
        || !(1..=16).contains(&l.max_parallel)
        || !(1..=86_400_000).contains(&l.duration_ms)
        || !(1..=1_000_000_000_000).contains(&l.credits)
        || request.members.iter().any(|m| {
            !(1..=64).contains(&m.name.len())
                || !names.insert(&m.name)
                || !m
                    .name
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
        })
    {
        return Err(CatalogError::Refused(Refusal::Invalid));
    }
    let mut tx = pool.begin().await?;
    serialize(&mut tx, scope.application_id).await?;
    let policy: Option<String> =
        query_scalar("SELECT execution_policy_version FROM application WHERE id=$1")
            .bind(scope.application_id.0)
            .fetch_one(&mut *tx)
            .await?;
    if policy.as_deref() == Some(crate::execution::ROOT_LEDGER) {
        return Err(CatalogError::Refused(Refusal::LedgerTeam));
    }
    if query_scalar::<_,bool>("SELECT EXISTS(SELECT FROM worker_registration WHERE NOT draining AND expires_at>clock_timestamp()
        AND adapters ? $1 AND adapters->$1->>'teamVersion' IS DISTINCT FROM '1')")
        .bind(crate::execution::ADAPTER).fetch_one(&mut *tx).await? {
        return Err(CatalogError::Refused(Refusal::WorkersUpdating));
    }
    let app = scope.application_id.0;
    let id = Uuid::now_v7();
    query("INSERT INTO team(application_id,id,tenant_id,actor_id,limits) VALUES($1,$2,$3,$4,$5)")
        .bind(app)
        .bind(id)
        .bind(scope.tenant_id)
        .bind(scope.actor_id)
        .bind(Json(l))
        .execute(&mut *tx)
        .await?;
    let mut nested = false;
    for m in &request.members {
        let CreateSessionOutcome::Created(session) = sessions::pin_session(
            &mut tx,
            scope,
            &m.agent,
            None,
            crate::catalog::AgentRole::TeamMember,
        )
        .await?
        else {
            return Err(CatalogError::Refused(Refusal::NotFound));
        };
        nested |= session
            .agent_body
            .as_ref()
            .and_then(|a| a.pointer("/tools/workflows"))
            .and_then(Value::as_array)
            .is_some_and(|a| !a.is_empty());
        query("INSERT INTO team_member(application_id,team_id,session_id,name,can_send,can_wake,can_assign) VALUES($1,$2,$3,$4,$5,$6,$7)")
            .bind(app).bind(id).bind(session.id.0).bind(&m.name).bind(m.send).bind(m.wake).bind(m.assign).execute(&mut *tx).await?;
    }
    if nested {
        if policy.as_deref() != Some(crate::execution::AUTHORITY) {
            return Err(CatalogError::Refused(Refusal::Unsupported));
        }
        if !crate::admin::readiness::nested_workflow_fleet_ready(&mut tx).await? {
            return Err(CatalogError::Refused(Refusal::WorkersUpdating));
        }
    }
    let team = read(&mut tx, scope, id)
        .await?
        .ok_or(sqlx::Error::RowNotFound)?;
    tx.commit().await?;
    Ok(team)
}

pub async fn get(
    pool: &PgPool,
    scope: ActorScope<'_>,
    id: Uuid,
) -> Result<Option<Team>, StoreError> {
    read(&mut *pool.acquire().await?, scope, id).await
}

async fn read(
    conn: &mut PgConnection,
    scope: ActorScope<'_>,
    id: Uuid,
) -> Result<Option<Team>, StoreError> {
    read_window(conn, scope, id, 64, None).await
}

// The model's short preview pages omit active runs and human input metadata.
async fn read_window(
    conn: &mut PgConnection,
    scope: ActorScope<'_>,
    id: Uuid,
    limit: i64,
    before: Option<(Uuid, Uuid)>,
) -> Result<Option<Team>, StoreError> {
    Ok(query_scalar::<_,Json<Team>>(
        "WITH owned AS (SELECT * FROM team WHERE (application_id,id,tenant_id,actor_id)=($1,$2,$3,$4)),
         members AS (SELECT m.* FROM owned t JOIN team_member m ON (m.application_id,m.team_id)=(t.application_id,t.id))
         SELECT jsonb_build_object('id',id,'limits',limits,
          'members',(SELECT coalesce(jsonb_agg(jsonb_build_object('sessionId',session_id,'name',name,'send',can_send,
              'wake',can_wake,'assign',can_assign,'revoked',revoked,
              'activeRun', CASE WHEN $5::bigint=64 AND NOT revoked THEN (
                SELECT jsonb_build_object('runId',r.id,'status',CASE WHEN r.status='waiting_mcp_task' THEN 'waiting' ELSE r.status::text END,
                    'pendingInputs',visible_pending_inputs(r.application_id,r.id))
                FROM run r WHERE (r.application_id,r.session_id)=(m.application_id,m.session_id)
                  AND r.status IN ('queued','running','waiting_mcp_task','needs_attention')) END
              ) ORDER BY session_id),'[]') FROM members m),
          'tasks',(SELECT coalesce(jsonb_agg(q),'[]') FROM (
              SELECT x.root_id AS \"rootId\",x.run_id AS \"runId\",m.name AS member,
                     coalesce(x.outcome->>'status',r.status::text,'removed') AS status,left(x.outcome->>'text',CASE WHEN $5::bigint=64 THEN 4096 ELSE 128 END) AS text
              FROM members m JOIN team_turn x USING(application_id,session_id)
              LEFT JOIN run r ON (r.application_id,r.id)=(x.application_id,x.run_id)
              WHERE NOT m.revoked AND x.task_key IS NOT NULL AND ($6::uuid IS NULL OR x.run_id<$6) ORDER BY x.run_id DESC LIMIT $5) q),
          'shares',(SELECT coalesce(jsonb_agg(q),'[]') FROM (
              SELECT c.id,m.name AS member,c.path,left(c.finding,CASE WHEN $5::bigint=64 THEN 8192 ELSE 128 END) AS finding,encode(c.sha256,'hex') AS sha256 FROM members m
              JOIN team_share c ON (c.application_id,c.source)=(m.application_id,m.session_id)
              WHERE NOT m.revoked AND (c.path IS NULL OR EXISTS(SELECT FROM session_file f
                WHERE (f.application_id,f.session_id,f.path,f.object_key,f.sha256)=(c.application_id,c.source,c.path,c.object_key,c.sha256)))
              AND ($7::uuid IS NULL OR c.id<$7) ORDER BY c.id DESC LIMIT $5) q)) FROM owned")
        .bind(scope.application_id.0).bind(id).bind(scope.tenant_id).bind(scope.actor_id).bind(limit).bind(before.map(|p|p.0)).bind(before.map(|p|p.1))
        .fetch_optional(conn).await?.map(|t|t.0))
}

#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent team grants and revocation mirror the membership row"
)]
#[derive(sqlx::FromRow)]
pub(crate) struct Membership {
    id: Uuid,
    pub limits: Json<TeamLimits>,
    pub operator_limit: Option<i64>,
    pub revoked: bool,
    can_assign: bool,
    can_send: bool,
    can_wake: bool,
}

impl Membership {
    pub(crate) fn bind(
        &self,
        mut authority: patina_runtime::authority::Authority,
        session: SessionId,
        limits: &mut patina_contracts::v1::ResourceLimits,
    ) -> Result<patina_runtime::authority::Authority, StoreError> {
        use patina_runtime::authority::Right;
        authority.subject = authority
            .subject
            .into_member(self.id.to_string(), session.0.to_string())
            .ok_or(StoreError::LedgerInvariant)?;
        for (action, allowed) in [
            ("assign", self.can_assign),
            ("send", self.can_send),
            ("wake", self.can_wake),
        ] {
            if allowed {
                authority
                    .permissions
                    .rights
                    .insert(Right::Coordinate(action.into()));
            }
        }
        let team = &self.limits;
        limits.execution_ms = Some(
            limits
                .execution_ms
                .unwrap_or(i64::MAX)
                .min(i64::from(team.duration_ms)),
        );
        limits.max_parallel = Some(
            limits
                .max_parallel
                .unwrap_or(i32::MAX)
                .min(team.max_parallel),
        );
        limits.max_model_turns = Some(
            limits
                .max_model_turns
                .unwrap_or(i32::MAX)
                .min(team.max_turns),
        );
        limits.credit = Some(
            limits
                .credit
                .unwrap_or(i64::MAX)
                .min(team.credits)
                .min(self.operator_limit.unwrap_or(i64::MAX)),
        );
        Ok(authority)
    }
}

pub(crate) async fn membership(
    conn: &mut PgConnection,
    scope: ActorScope<'_>,
    session: SessionId,
) -> Result<Option<Membership>, StoreError> {
    Ok(query_as("SELECT t.id,t.limits,m.revoked,m.can_assign,m.can_send,m.can_wake,a.workflow_credit_limit AS operator_limit FROM team_member m
        JOIN team t ON (t.application_id,t.id)=(m.application_id,m.team_id)
        JOIN application a ON a.id=t.application_id
        WHERE (m.application_id,m.session_id,t.tenant_id,t.actor_id)=($1,$2,$3,$4)")
        .bind(scope.application_id.0).bind(session.0).bind(scope.tenant_id).bind(scope.actor_id).fetch_optional(conn).await?)
}

pub async fn is_member(pool: &PgPool, run: RunFence) -> Result<bool, StoreError> {
    Ok(
        query_scalar("SELECT EXISTS(SELECT FROM team_turn WHERE (application_id,run_id)=($1,$2))")
            .bind(run.application_id.0)
            .bind(run.run_id.0)
            .fetch_one(pool)
            .await?,
    )
}

pub async fn revoke(
    pool: &PgPool,
    scope: ActorScope<'_>,
    id: Uuid,
    session: SessionId,
) -> Result<bool, StoreError> {
    let mut tx = pool.begin().await?;
    serialize(&mut tx, scope.application_id).await?;
    let app = scope.application_id.0;
    let Some(member) = membership(&mut tx, scope, session)
        .await?
        .filter(|m| m.id == id)
    else {
        return Ok(false);
    };
    if member.revoked {
        return Ok(true);
    }
    // Take the ledger locks before any operational run. A member can have
    // finished in an older job with a wake still running under its grant.
    query("SELECT FROM execution_root e JOIN team_job j ON (j.application_id,j.execution_root_id)=(e.application_id,e.id)
          WHERE (j.application_id,j.team_id)=($1,$2) AND NOT j.closed AND e.ledger_format=2
          ORDER BY e.id FOR NO KEY UPDATE OF e")
        .bind(app).bind(id).execute(&mut *tx).await?;
    let owners:Vec<Uuid>=query_scalar("SELECT x.run_id FROM team_turn x JOIN team_job j
        ON (j.application_id,j.execution_root_id)=(x.application_id,x.root_id)
        JOIN execution_node n ON (n.application_id,n.root_id,n.id)=(x.application_id,x.root_id,x.run_id)
        WHERE (j.application_id,j.team_id,x.session_id)=($1,$2,$3) AND NOT j.closed
          AND n.completed_at IS NOT NULL AND n.released_at IS NULL")
        .bind(app).bind(id).bind(session.0).fetch_all(&mut *tx).await?;
    for owner in owners {
        if let Some(guard) =
            crate::ledger::Guard::lock(&mut tx, scope.application_id, RunId(owner)).await?
        {
            guard.cancel(&mut tx).await?;
        }
    }
    // Match result staging and publication: active runs before their session.
    let active=query_as::<_,(Uuid,Uuid)>("SELECT r.id,r.session_id FROM run r JOIN team_member m
       ON (m.application_id,m.session_id)=(r.application_id,r.session_id)
       WHERE m.application_id=$1 AND m.team_id=$2 AND r.status IN ('running','waiting_mcp_task','queued')
       ORDER BY (r.status='waiting_mcp_task' AND EXISTS(SELECT FROM workflow_call c WHERE c.application_id=r.application_id AND c.parent_run_id=r.id AND c.state='waiting')),r.id FOR NO KEY UPDATE OF r").bind(app).bind(id).fetch_all(&mut *tx).await?;
    // Serialize against direct file opens and in-flight request commits.
    query("SELECT FROM session WHERE application_id=$1 AND id=$2 AND deletion_requested_at IS NULL FOR NO KEY UPDATE")
        .bind(app)
        .bind(session.0)
        .execute(&mut *tx)
        .await?;
    query("UPDATE team_member SET revoked=true WHERE application_id=$1 AND session_id=$2")
        .bind(app)
        .bind(session.0)
        .execute(&mut *tx)
        .await?;
    // Invalidate the preparation token while the run rows are locked.
    // Already claimed generations remain active only for teardown.
    query("UPDATE run r SET box_preparation_id=NULL,box_preparation_expires_at=NULL
        FROM team_member m JOIN session_box b ON (b.application_id,b.session_id)=(m.application_id,m.session_id)
        WHERE (m.application_id,m.team_id)=($1,$2) AND b.state='active'
          AND (r.application_id,r.id,r.box_preparation_id)=(b.application_id,b.run_id,b.preparation_id)")
        .bind(app).bind(id).execute(&mut *tx).await?;
    query("UPDATE session_box b SET retire_on_stop=true,
        state=CASE WHEN state='stopped' THEN 'evicting' ELSE state END
        FROM team_member m WHERE (m.application_id,m.team_id)=($1,$2)
        AND (b.application_id,b.session_id)=(m.application_id,m.session_id) AND b.state IN ('active','stopped')")
        .bind(app).bind(id).execute(&mut *tx).await?;
    query("DELETE FROM team_share WHERE application_id=$1 AND source=$2")
        .bind(app)
        .bind(session.0)
        .execute(&mut *tx)
        .await?;
    // Delivery takes the same run lock. Only unclaimed inbox entries
    // and their queued copies can be withdrawn.
    query("WITH withdrawn AS (UPDATE team_message SET body=NULL WHERE application_id=$1 AND $2 IN(sender,recipient) AND NOT delivered AND body IS NOT NULL RETURNING id)
        DELETE FROM run_message WHERE application_id=$1 AND sender_kind='agent' AND id IN(SELECT id FROM withdrawn) AND applied_at IS NULL")
        .bind(app).bind(session.0).execute(&mut *tx).await?;
    for (run, s) in active {
        if s == session.0 {
            crate::runs::cancel_run_in_transaction(&mut tx, scope.application_id, RunId(run))
                .await?;
        }
    }
    tx.commit().await?;
    Ok(true)
}

pub async fn publish(
    pool: &PgPool,
    scope: ActorScope<'_>,
    id: Uuid,
    share: &PublishTeamShare,
) -> Result<Option<Uuid>, StoreError> {
    let mut tx = pool.begin().await?;
    serialize(&mut tx, scope.application_id).await?;
    if !membership(&mut tx, scope, share.session_id)
        .await?
        .is_some_and(|m| m.id == id && !m.revoked)
    {
        return Ok(None);
    }
    let result = insert_share(&mut tx, scope.application_id, share).await?;
    tx.commit().await?;
    Ok(result)
}

async fn insert_share(
    conn: &mut PgConnection,
    app: ApplicationId,
    share: &PublishTeamShare,
) -> Result<Option<Uuid>, StoreError> {
    if share.finding.is_some() == share.path.is_some()
        || share
            .finding
            .as_ref()
            .is_some_and(|s| s.trim().is_empty() || s.len() > 8192 || s.contains('\0'))
    {
        return Ok(None);
    }
    Ok(query_scalar("INSERT INTO team_share(application_id,id,source,finding,path,object_key,sha256)
        SELECT $1,$2,$3,$4,f.path,f.object_key,f.sha256 FROM team_member m LEFT JOIN session_file f
        ON (f.application_id,f.session_id,f.path)=(m.application_id,m.session_id,$5)
        WHERE (m.application_id,m.session_id)=($1,$3) AND NOT m.revoked AND ($4::text IS NOT NULL OR f.path IS NOT NULL) RETURNING id")
        .bind(app.0).bind(Uuid::now_v7()).bind(share.session_id.0).bind(&share.finding).bind(share.path.as_ref().map(patina_contracts::v1::SessionFilePath::as_str))
        .fetch_optional(conn).await?)
}

/// A lookup result is only an object identity. It owns no database locks
/// and must be checked again once the object store returns.
pub struct File {
    pub key: String,
    pub digest: Vec<u8>,
    app: ApplicationId,
    tenant: String,
    actor: String,
    team: Uuid,
    share: Uuid,
    reader: Option<RunFence>,
}

impl File {
    pub async fn current(&self, pool: &PgPool) -> Result<bool, StoreError> {
        let scope = ActorScope {
            application_id: self.app,
            tenant_id: &self.tenant,
            actor_id: &self.actor,
        };
        Ok(open(pool, scope, self.team, self.share, self.reader)
            .await?
            .is_some_and(|other| other.key == self.key && other.digest == self.digest))
    }
}

pub async fn share(
    pool: &PgPool,
    scope: ActorScope<'_>,
    team: Uuid,
    id: Uuid,
) -> Result<Option<TeamShare>, StoreError> {
    Ok(query_scalar::<_,Json<TeamShare>>(
        "SELECT jsonb_build_object('id',c.id,'member',m.name,'finding',c.finding,'path',c.path,'sha256',encode(c.sha256,'hex'))
         FROM team t JOIN team_member m ON (m.application_id,m.team_id)=(t.application_id,t.id)
         JOIN team_share c ON (c.application_id,c.source)=(m.application_id,m.session_id)
         JOIN session s ON (s.application_id,s.id)=(m.application_id,m.session_id)
         WHERE (t.application_id,t.id,t.tenant_id,t.actor_id,c.id)=($1,$2,$3,$4,$5)
           AND NOT m.revoked AND s.deletion_requested_at IS NULL
           AND (c.path IS NULL OR EXISTS(SELECT FROM session_file f
                WHERE (f.application_id,f.session_id,f.path,f.object_key,f.sha256)=(c.application_id,c.source,c.path,c.object_key,c.sha256)))")
        .bind(scope.application_id.0).bind(team).bind(scope.tenant_id).bind(scope.actor_id).bind(id)
        .fetch_optional(pool).await?.map(|s|s.0))
}

pub async fn file(
    pool: &PgPool,
    scope: ActorScope<'_>,
    team: Uuid,
    id: Uuid,
) -> Result<Option<File>, StoreError> {
    open(pool, scope, team, id, None).await
}

// Each lookup is one short snapshot. Recheck the worker's own membership
// and fence as well as the source, including on the post-download lookup.
async fn open(
    pool: &PgPool,
    scope: ActorScope<'_>,
    team: Uuid,
    id: Uuid,
    reader: Option<RunFence>,
) -> Result<Option<File>, StoreError> {
    let item=query_as("SELECT f.object_key,f.sha256 FROM team t JOIN team_member m ON (m.application_id,m.team_id)=(t.application_id,t.id)
        JOIN team_share c ON (c.application_id,c.source)=(m.application_id,m.session_id)
        JOIN session_file f ON (f.application_id,f.session_id,f.path,f.object_key,f.sha256)=(c.application_id,c.source,c.path,c.object_key,c.sha256)
        JOIN session s ON (s.application_id,s.id)=(m.application_id,m.session_id)
        WHERE (t.application_id,t.id,t.tenant_id,t.actor_id,c.id)=($1,$2,$3,$4,$5)
        AND NOT m.revoked AND s.deletion_requested_at IS NULL
        AND ($6::uuid IS NULL OR EXISTS (
            SELECT FROM run r JOIN team_member viewer ON (viewer.application_id,viewer.session_id)=(r.application_id,r.session_id)
            JOIN team_turn x ON (x.application_id,x.run_id)=(r.application_id,r.id)
            JOIN team_turn root ON (root.application_id,root.run_id)=(x.application_id,x.root_id)
            WHERE (r.application_id,r.id,r.fence,viewer.team_id)=(t.application_id,$6,$7,t.id)
              AND NOT viewer.revoked AND NOT root.stopped AND r.cancel_requested_at IS NULL
              AND r.status='running' AND r.lease_expires_at>clock_timestamp() AND (r.execution_deadline_at>clock_timestamp() OR (r.execution_deadline_at IS NULL AND r.paused_budget IS NULL))))")
        .bind(scope.application_id.0).bind(team).bind(scope.tenant_id).bind(scope.actor_id).bind(id)
        .bind(reader.map(|r|r.run_id.0)).bind(reader.map(|r|r.fence))
        .fetch_optional(pool).await?;
    Ok(item.map(|(key, digest)| File {
        key,
        digest,
        app: scope.application_id,
        tenant: scope.tenant_id.to_owned(),
        actor: scope.actor_id.to_owned(),
        team,
        share: id,
        reader,
    }))
}

// A lead can finish without joining its children. Cancelling the root
// still stops outstanding turns without changing the completed result.
pub(crate) async fn stop_root(
    conn: &mut PgConnection,
    app: ApplicationId,
    run: RunId,
) -> Result<(), StoreError> {
    query("UPDATE team_turn SET stopped=true WHERE (application_id,root_id,run_id)=($1,$2,$2) AND NOT stopped")
        .bind(app.0).bind(run.0).execute(conn).await?;
    Ok(())
}
