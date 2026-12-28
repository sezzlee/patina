use super::{GrantKey, GrantRow, PreparedGrant, ROTATABLE_GRANT, lock_registration};
use crate::{StoreError, session::sessions::ActorScope};
use patina_contracts::{
    RunId, WorkflowId,
    v1::{
        GatewayGrantAuthority, RotateGatewayGrant, RotateWorkflowGatewayGrant,
        WorkflowGatewayGrantVersion as Version,
    },
};
use sqlx::{PgConnection, PgPool, Postgres, Transaction, query, query_as, query_scalar};
use subtle::ConstantTimeEq;
use uuid::Uuid;
use zeroize::Zeroizing;

pub enum RotateOutcome<T = GatewayGrantAuthority> {
    Rotated(T),
    NotFound,
    Conflict,
}

struct Current {
    version: Version,
    digest: Vec<u8>,
    catalog: Option<String>,
}

async fn standalone(
    conn: &mut PgConnection,
    scope: ActorScope<'_>,
    workflow: WorkflowId,
) -> Result<Option<Current>, StoreError> {
    let grant = query_as::<_, (i64, i32, i32, Vec<u8>, String)>(
        "SELECT c.registration_generation,w.gateway_product_fence,w.gateway_grant_generation,w.gateway_token_digest,c.digest
         FROM workflow w JOIN application a ON a.id=w.application_id
         JOIN workflow_gateway_catalog_pin c ON (c.application_id,c.workflow_id,c.root_id)=(w.application_id,w.id,w.id)
         JOIN mcp_server_policy p ON (p.application_id,p.registration_generation)=(a.id,a.gateway_registration_generation)
         JOIN execution_root e ON (e.application_id,e.id)=(w.application_id,w.id)
         WHERE (w.application_id,w.id,w.tenant_id,w.actor_id)=($1,$2,$3,$4)
           AND w.execution_parent_run_id IS NULL AND c.gateway_scope_id IS NOT NULL
           AND w.status='running' AND w.cancel_requested_at IS NULL AND w.gateway_fenced_token IS NOT NULL
           AND e.state='open' AND e.stop_reason IS NULL AND e.cancel_requested_at IS NULL
           AND workflow_deadline(w.deadline_at,w.paused_budget)>statement_timestamp() AND e.wall_deadline_at>clock_timestamp()
           AND a.tool_gateway_url IS NOT NULL AND a.gateway_registration_generation=c.registration_generation
           AND p.enabled AND p.user_catalog_rules IS NOT NULL")
        .bind(scope.application_id.0).bind(workflow.0).bind(scope.tenant_id).bind(scope.actor_id)
        .fetch_optional(conn).await?;
    Ok(grant.map(
        |(registration, product_fence, grant_generation, digest, catalog)| Current {
            version: Version {
                registration,
                product_fence,
                grant_generation,
            },
            digest,
            catalog: Some(catalog),
        },
    ))
}

pub async fn workflow_grant_authority(
    pool: &PgPool,
    scope: ActorScope<'_>,
    workflow: WorkflowId,
) -> Result<Option<Version>, StoreError> {
    Ok(standalone(&mut *pool.acquire().await?, scope, workflow)
        .await?
        .map(|g| g.version))
}

async fn lock_owner<'a>(
    pool: &'a PgPool,
    scope: ActorScope<'_>,
    id: Uuid,
    kinds: &[&str],
) -> Result<Option<Transaction<'a, Postgres>>, StoreError> {
    let mut tx = pool.begin().await?;
    lock_registration(&mut tx, scope.application_id).await?;
    let owner = query(
        "SELECT FROM execution_root WHERE (application_id,id,tenant_id,actor_id)=($1,$2,$3,$4) AND kind=ANY($5)
         AND ledger_format=2 AND state='open' AND stop_reason IS NULL AND cancel_requested_at IS NULL
         AND wall_deadline_at>clock_timestamp() FOR NO KEY UPDATE")
        .bind(scope.application_id.0).bind(id).bind(scope.tenant_id).bind(scope.actor_id).bind(kinds)
        .fetch_optional(&mut *tx).await?;
    Ok(owner.map(|_| tx))
}

pub async fn rotate_workflow_grant(
    pool: &PgPool,
    scope: ActorScope<'_>,
    workflow: WorkflowId,
    request: &RotateWorkflowGatewayGrant,
) -> Result<RotateOutcome<Version>, StoreError> {
    let Some(mut tx) = lock_owner(pool, scope, workflow.0, &["workflow"]).await? else {
        return Ok(RotateOutcome::NotFound);
    };
    let Some(current) = standalone(&mut tx, scope, workflow).await? else {
        return Ok(RotateOutcome::Conflict);
    };
    if request.expected != current.version || request.validate().is_err() {
        return Ok(RotateOutcome::Conflict);
    }
    current
        .renew(tx, scope, workflow.0, request.product_fence, &request.token)
        .await
}

pub async fn rotate_grant(
    pool: &PgPool,
    scope: ActorScope<'_>,
    run: RunId,
    request: &RotateGatewayGrant,
) -> Result<RotateOutcome, StoreError> {
    let Some(mut tx) = lock_owner(pool, scope, run.0, &["run", "team_job"]).await? else {
        return Ok(RotateOutcome::NotFound);
    };
    let Some(row): Option<GrantRow> = query_as(ROTATABLE_GRANT)
        .bind(scope.application_id.0)
        .bind(run.0)
        .fetch_optional(&mut *tx)
        .await?
    else {
        return Ok(RotateOutcome::Conflict);
    };
    let expected = request.expected;
    if row.workflow_id.is_some()
        || row.tenant_id != scope.tenant_id
        || row.actor_id != scope.actor_id
        || expected.attempt_id != row.attempt_id
        || expected.router_fence != row.router_fence
        || expected.product_fence != row.product_fence
        || expected.grant_generation != row.grant_generation
        || request.validate().is_err()
    {
        return Ok(RotateOutcome::Conflict);
    }
    let mut authority = row.authority();
    let current = Current {
        version: Version {
            registration: row.registration,
            product_fence: row.product_fence,
            grant_generation: row.grant_generation,
        },
        digest: row.digest,
        catalog: row.user_catalog_digest,
    };
    let RotateOutcome::Rotated(version) = current
        .renew(tx, scope, run.0, request.product_fence, &request.token)
        .await?
    else {
        return Ok(RotateOutcome::Conflict);
    };
    authority.product_fence = version.product_fence;
    authority.grant_generation = version.grant_generation;
    Ok(RotateOutcome::Rotated(authority))
}

impl Current {
    async fn renew(
        self,
        mut tx: Transaction<'_, Postgres>,
        scope: ActorScope<'_>,
        root: Uuid,
        product_fence: i32,
        token: &str,
    ) -> Result<RotateOutcome<Version>, StoreError> {
        let app = scope.application_id;
        let key = GrantKey::configured()?.ok_or(StoreError::GatewaySecret)?;
        let Some(generation) = self.version.grant_generation.checked_add(1) else {
            return Ok(RotateOutcome::Conflict);
        };
        if product_fence < self.version.product_fence
            || bool::from(self.digest.ct_eq(&key.digest(token)?))
        {
            return Ok(RotateOutcome::Conflict);
        }
        let grant = PreparedGrant {
            key,
            token: Zeroizing::new(token.to_owned()),
            registration: self.version.registration,
            product_fence,
            generation,
            catalog_digest: self.catalog,
        };
        let waits = crate::waits::run_inputs::gateway_waits(&mut tx, app, root).await?;
        let workflows = query_scalar::<_, Uuid>(
            "SELECT id FROM workflow WHERE (application_id,execution_root_id)=($1,$2)
             AND status='running' AND cancel_requested_at IS NULL AND gateway_fenced_token IS NOT NULL
             ORDER BY id FOR NO KEY UPDATE")
            .bind(app.0).bind(root).fetch_all(&mut *tx).await?;
        let runs = query_scalar::<_, Uuid>(
            "SELECT id FROM run WHERE (application_id,execution_root_id)=($1,$2)
             AND status IN ('queued','running','waiting_mcp_task') AND cancel_requested_at IS NULL
             AND gateway_fenced_token IS NOT NULL ORDER BY id<>$2,id FOR NO KEY UPDATE",
        )
        .bind(app.0)
        .bind(root)
        .fetch_all(&mut *tx)
        .await?;
        if !workflows.contains(&root) && !runs.contains(&root) {
            return Ok(RotateOutcome::Conflict);
        }
        for id in workflows {
            let (envelope, digest) = grant.seal_workflow(app, WorkflowId(id))?;
            let updated = query(
                "UPDATE workflow SET gateway_fenced_token=$3,gateway_token_digest=$4,gateway_product_fence=$5,
                     gateway_grant_generation=$6,updated_at=clock_timestamp()
                 WHERE (application_id,id,tenant_id,actor_id)=($1,$2,$7,$8)
                   AND (gateway_registration_generation,gateway_product_fence,gateway_grant_generation,gateway_token_digest,user_catalog_digest)
                       =($9,$10,$11,$12,$13)")
                .bind(app.0).bind(id).bind(envelope).bind(digest.as_slice()).bind(product_fence).bind(generation)
                .bind(scope.tenant_id).bind(scope.actor_id).bind(grant.registration).bind(self.version.product_fence)
                .bind(self.version.grant_generation).bind(&self.digest).bind(&grant.catalog_digest)
                .execute(&mut *tx).await?;
            if updated.rows_affected() != 1 {
                return Ok(RotateOutcome::Conflict);
            }
        }
        for &id in &runs {
            let (envelope, digest) = grant.seal(app, RunId(id))?;
            let updated = query(
                "UPDATE run r SET gateway_fenced_token=$3,gateway_token_digest=$4,gateway_product_fence=$5,
                     gateway_grant_generation=$6,updated_at=clock_timestamp()
                 FROM session s WHERE (r.application_id,r.id)=($1,$2)
                   AND (s.application_id,s.id,s.tenant_id,s.actor_id)=(r.application_id,r.session_id,$7,$8)
                   AND (r.gateway_registration_generation,r.gateway_product_fence,r.gateway_grant_generation,r.gateway_token_digest)
                       =($9,$10,$11,$12) AND r.user_catalog_digest IS NOT DISTINCT FROM $13
                   AND (r.id<>r.execution_root_id OR r.status='waiting_mcp_task' OR r.lease_expires_at>clock_timestamp())")
                .bind(app.0).bind(id).bind(envelope).bind(digest.as_slice()).bind(product_fence).bind(generation)
                .bind(scope.tenant_id).bind(scope.actor_id).bind(grant.registration).bind(self.version.product_fence)
                .bind(self.version.grant_generation).bind(&self.digest).bind(&grant.catalog_digest)
                .execute(&mut *tx).await?;
            if updated.rows_affected() != 1 {
                return Ok(RotateOutcome::Conflict);
            }
        }
        for (run, guard) in waits {
            if !crate::waits::run_inputs::revoke_gateway(&mut tx, app, run, &guard).await? {
                return Ok(RotateOutcome::Conflict);
            }
        }
        query(
            "UPDATE gateway_operation SET state='failed'
               WHERE (application_id,execution_root_id)=($1,$2) AND run_id=ANY($3)
                 AND server_id IS NULL AND effect='write' AND state='pending'",
        )
        .bind(app.0)
        .bind(root)
        .bind(&runs)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(RotateOutcome::Rotated(Version {
            registration: grant.registration,
            product_fence,
            grant_generation: generation,
        }))
    }
}
