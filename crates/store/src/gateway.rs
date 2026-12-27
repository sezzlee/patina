use aes_gcm::{Aes256Gcm, KeyInit, Nonce, Tag, aead::AeadInOut};
use hmac::{Hmac, Mac};
use patina_contracts::{
    ApplicationId, RunId, WorkflowId,
    v1::{FencedGrant, GatewayGrantAuthority, RotateGatewayGrant},
};
use patina_tools::mcp::{
    self, GatewayError, Session,
    user_catalog::{CatalogCache, CatalogScope, Confirmation},
};
use rand::{TryRng, rngs::SysRng};
use serde_json::Value;
use sha2::Sha256;
use sqlx::{AssertSqlSafe, FromRow, PgConnection, PgPool, query, query_as, query_scalar};
use std::time::Duration;
use subtle::ConstantTimeEq;
use tokio::time::{Instant, timeout_at};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{
    StoreError,
    execution::{RunFence, lock_run_fence},
    sessions::ActorScope,
};

pub mod catalog;
pub mod credential;
pub mod external;
pub mod external_writes;

pub mod oauth;
pub mod revocation;
pub mod tool_permissions;
pub mod user_catalog;
pub mod writes;

macro_rules! grant_query { ($suffix:literal)=>{concat!("
    SELECT r.id AS run_id, t.id AS attempt_id, r.fence AS router_fence,
           r.gateway_product_fence AS product_fence, r.gateway_grant_generation AS grant_generation,
           r.workflow_id, r.gateway_registration_generation AS registration,
           r.gateway_fenced_token AS envelope, r.gateway_token_digest AS digest,
           a.tool_gateway_name AS name, a.tool_gateway_url AS url,
           s.tenant_id, s.actor_id, r.user_catalog_digest, c.session_id, c.gateway_scope_id,
           CASE WHEN r.user_catalog_digest IS NOT NULL THEN
               (SELECT (p.user_catalog_rules->>'maxDiscoveryMs')::bigint FROM mcp_server_policy p
                WHERE p.application_id=r.application_id AND p.registration_generation=r.gateway_registration_generation)
           END AS max_discovery_ms
    FROM run r
    JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
    JOIN application a ON a.id = r.application_id
    JOIN attempt t ON (t.run_id, t.fence) = (r.id, r.fence)
    LEFT JOIN run_gateway_catalog_pin c ON (c.application_id,c.run_id,c.digest)=
                                         (r.application_id,r.id,r.user_catalog_digest)
    WHERE r.application_id = $1 AND r.id = $2
      AND a.gateway_registration_generation = r.gateway_registration_generation
      AND r.gateway_claim_binding = jsonb_build_object('name', a.tool_gateway_name, 'url', a.tool_gateway_url)
      AND r.gateway_version = 1 AND r.gateway_fenced_token IS NOT NULL
      AND ((r.workflow_id IS NULL AND r.user_catalog_digest IS NULL) OR EXISTS (
          SELECT FROM mcp_server_policy p
          WHERE (p.application_id,p.registration_generation)=(c.application_id,c.registration_generation)
            AND p.enabled AND p.user_catalog_rules IS NOT NULL))
      AND r.cancel_requested_at IS NULL ",$suffix)};}
const LIVE_GRANT: &str = grant_query!(
    "AND r.status='running' AND t.ended_at IS NULL AND t.worker_id=r.lease_owner AND r.lease_expires_at>clock_timestamp()"
);
const ROTATABLE_GRANT: &str = grant_query!(
    "AND ((r.status='running' AND t.ended_at IS NULL AND t.worker_id=r.lease_owner AND r.lease_expires_at>clock_timestamp())
       OR (r.status='waiting_mcp_task' AND r.user_catalog_digest IS NOT NULL AND (r.workflow_id IS NULL OR EXISTS (
           SELECT FROM run_input i WHERE (i.application_id,i.run_id,i.wait_generation)=(r.application_id,r.id,r.wait_generation)
           AND i.source='gateway' AND i.state='open' AND i.expires_at>clock_timestamp()))))"
);
async fn waiting_grant(
    tx: &mut PgConnection,
    run: RunFence,
) -> Result<Option<GrantRow>, StoreError> {
    Ok(query_as(grant_query!(
        "AND r.status='waiting_mcp_task' AND r.fence=$3"
    ))
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_optional(tx)
    .await?)
}

pub(crate) struct GrantKey(Zeroizing<[u8; 32]>);

impl GrantKey {
    pub(crate) fn configured() -> Result<Option<Self>, StoreError> {
        Self::from_env("GATEWAY_GRANT_KEY_HEX")
    }

    pub(crate) fn from_env(variable: &str) -> Result<Option<Self>, StoreError> {
        let value = match std::env::var(variable) {
            Ok(value) => Zeroizing::new(value),
            Err(std::env::VarError::NotPresent) => return Ok(None),
            Err(_) => return Err(StoreError::GatewaySecret),
        };
        let mut key = Zeroizing::new([0; 32]);
        hex::decode_to_slice(value.as_bytes(), &mut *key).map_err(|_| StoreError::GatewaySecret)?;
        Ok(Some(Self(key)))
    }

    fn digest(&self, token: &str) -> Result<[u8; 32], StoreError> {
        let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(&*self.0)
            .map_err(|_| StoreError::GatewaySecret)?;
        mac.update(b"patina/gateway/token-digest/v1\n");
        mac.update(token.as_bytes());
        Ok(mac.finalize().into_bytes().into())
    }

    pub(crate) fn seal(&self, token: &str, aad: &[u8]) -> Result<String, StoreError> {
        let mut nonce = [0; 12];
        SysRng
            .try_fill_bytes(&mut nonce)
            .map_err(|_| StoreError::GatewaySecret)?;
        let mut ciphertext = token.as_bytes().to_vec();
        let cipher = Aes256Gcm::new_from_slice(&*self.0).map_err(|_| StoreError::GatewaySecret)?;
        let tag = cipher
            .encrypt_inout_detached(&Nonce::from(nonce), aad, ciphertext.as_mut_slice().into())
            .map_err(|_| StoreError::GatewaySecret)?;
        Ok(format!(
            "v1.{}.{}.{}",
            hex::encode(nonce),
            hex::encode(tag),
            hex::encode(ciphertext)
        ))
    }

    pub(crate) fn open(&self, envelope: &str, aad: &[u8]) -> Result<Zeroizing<String>, StoreError> {
        let parts: Vec<_> = envelope.split('.').collect();
        let ["v1", nonce, tag, ciphertext] = parts.as_slice() else {
            return Err(StoreError::GatewaySecret);
        };
        let mut nonce_bytes = [0; 12];
        let mut tag_bytes = [0; 16];
        hex::decode_to_slice(nonce, &mut nonce_bytes).map_err(|_| StoreError::GatewaySecret)?;
        hex::decode_to_slice(tag, &mut tag_bytes).map_err(|_| StoreError::GatewaySecret)?;
        let mut plaintext = hex::decode(ciphertext).map_err(|_| StoreError::GatewaySecret)?;
        let cipher = Aes256Gcm::new_from_slice(&*self.0).map_err(|_| StoreError::GatewaySecret)?;
        cipher
            .decrypt_inout_detached(
                &Nonce::from(nonce_bytes),
                aad,
                plaintext.as_mut_slice().into(),
                &Tag::from(tag_bytes),
            )
            .map_err(|_| StoreError::GatewaySecret)?;
        String::from_utf8(plaintext)
            .map(Zeroizing::new)
            .map_err(|_| StoreError::GatewaySecret)
    }
}

fn associated_data(app: ApplicationId, run: RunId, registration: i64, generation: i32) -> String {
    format!(
        "patina/gateway/grant/v1\n{}\n{}\n{registration}\n{generation}",
        app.0, run.0
    )
}

fn workflow_aad(
    app: ApplicationId,
    workflow: WorkflowId,
    registration: i64,
    product_fence: i32,
    generation: i32,
) -> String {
    format!(
        "patina/gateway/workflow-grant/v1\n{}\n{}\n{registration}\n{product_fence}\n{generation}",
        app.0, workflow.0
    )
}

pub(crate) struct PreparedGrant {
    pub(crate) catalog_digest: Option<String>,
    key: GrantKey,
    token: Zeroizing<String>,
    pub(crate) registration: i64,
    pub(crate) product_fence: i32,
    pub(crate) generation: i32,
}

impl PreparedGrant {
    pub(crate) fn seal_workflow(
        &self,
        app: ApplicationId,
        workflow: WorkflowId,
    ) -> Result<(String, [u8; 32]), StoreError> {
        let aad = workflow_aad(
            app,
            workflow,
            self.registration,
            self.product_fence,
            self.generation,
        );
        Ok((
            self.key.seal(&self.token, aad.as_bytes())?,
            self.key.digest(&self.token)?,
        ))
    }

    pub(crate) fn seal(
        &self,
        app: ApplicationId,
        run: RunId,
    ) -> Result<(String, [u8; 32]), StoreError> {
        Ok((
            self.key.seal(
                &self.token,
                associated_data(app, run, self.registration, self.generation).as_bytes(),
            )?,
            self.key.digest(&self.token)?,
        ))
    }
}

pub(crate) async fn workflow_grant(
    tx: &mut PgConnection,
    app: ApplicationId,
    workflow: WorkflowId,
) -> Result<Option<PreparedGrant>, StoreError> {
    let grant = query_as::<_, (i64, i32, i32, String, Vec<u8>,String)>(
        "SELECT w.gateway_registration_generation, w.gateway_product_fence, w.gateway_grant_generation,
                w.gateway_fenced_token, w.gateway_token_digest,c.digest
         FROM workflow w JOIN application a ON a.id = w.application_id
         JOIN mcp_server_policy p ON (p.application_id,p.registration_generation)=(w.application_id,w.gateway_registration_generation)
         JOIN workflow_gateway_catalog_pin c ON (c.application_id,c.workflow_id)=(w.application_id,w.id)
         WHERE w.application_id = $1 AND w.id = $2 AND w.rust_owned AND w.status = 'running'
           AND w.cancel_requested_at IS NULL AND w.gateway_fenced_token IS NOT NULL
           AND a.tool_gateway_url IS NOT NULL AND a.gateway_registration_generation = w.gateway_registration_generation
           AND p.enabled AND p.user_catalog_rules IS NOT NULL
         FOR SHARE OF a, w, p",
    )
    .bind(app.0)
    .bind(workflow.0)
    .fetch_optional(tx)
    .await?;
    let Some((registration, product_fence, generation, envelope, digest, catalog_digest)) = grant
    else {
        return Ok(None);
    };
    let Some(key) = GrantKey::configured()? else {
        return Ok(None);
    };
    let aad = workflow_aad(app, workflow, registration, product_fence, generation);
    let token = key.open(&envelope, aad.as_bytes())?;
    if !bool::from(digest.ct_eq(&key.digest(&token)?)) {
        return Err(StoreError::GatewaySecret);
    }
    Ok(Some(PreparedGrant {
        catalog_digest: Some(catalog_digest),
        key,
        token,
        registration,
        product_fence,
        generation,
    }))
}

pub(crate) async fn prepare_grant(
    tx: &mut PgConnection,
    app: ApplicationId,
    grant: &FencedGrant,
) -> Result<Option<PreparedGrant>, StoreError> {
    let Some(key) = GrantKey::configured()? else {
        return Ok(None);
    };
    let registration = query_scalar(
        "SELECT gateway_registration_generation FROM application
         WHERE id = $1 AND tool_gateway_url IS NOT NULL FOR SHARE",
    )
    .bind(app.0)
    .fetch_optional(tx)
    .await?;
    let product_fence =
        i32::try_from(grant.product_fence()).map_err(|_| StoreError::GatewaySecret)?;
    let generation =
        i32::try_from(grant.grant_generation()).map_err(|_| StoreError::GatewaySecret)?;
    Ok(registration.map(|registration| PreparedGrant {
        catalog_digest: grant.catalog_digest().map(str::to_owned),
        key,
        token: Zeroizing::new(grant.token().to_owned()),
        registration,
        product_fence,
        generation,
    }))
}

#[derive(FromRow)]
struct GrantRow {
    max_discovery_ms: Option<i64>,
    user_catalog_digest: Option<String>,
    session_id: Option<Uuid>,
    gateway_scope_id: Option<Uuid>,
    run_id: Uuid,
    attempt_id: Uuid,
    router_fence: i32,
    product_fence: i32,
    grant_generation: i32,
    workflow_id: Option<Uuid>,
    registration: i64,
    envelope: String,
    digest: Vec<u8>,
    name: String,
    url: String,
    tenant_id: String,
    actor_id: String,
}

impl GrantRow {
    fn catalog_scope(&self) -> Option<CatalogScope> {
        match (self.session_id, self.gateway_scope_id) {
            (Some(id), None) => Some(CatalogScope::Session(patina_contracts::SessionId(id))),
            (None, Some(id)) => Some(CatalogScope::Workflow(id)),
            _ => None,
        }
    }

    fn authority(&self) -> GatewayGrantAuthority {
        GatewayGrantAuthority {
            run_id: self.run_id,
            attempt_id: self.attempt_id,
            router_fence: self.router_fence,
            product_fence: self.product_fence,
            grant_generation: self.grant_generation,
            workflow_id: self.workflow_id,
        }
    }
}

pub async fn grant_authority(
    pool: &PgPool,
    scope: ActorScope<'_>,
    run: RunId,
) -> Result<Option<GatewayGrantAuthority>, StoreError> {
    // Workflow steps are verifiable here but stay excluded from grant rotation.
    let sql = format!(
        "{ROTATABLE_GRANT} AND s.tenant_id = $3 AND s.actor_id = $4 AND s.split_owner_node_id IS NULL
         AND s.workflow_id IS NOT DISTINCT FROM r.workflow_id"
    );
    let row: Option<GrantRow> = query_as(AssertSqlSafe(sql))
        .bind(scope.application_id.0)
        .bind(run.0)
        .bind(scope.tenant_id)
        .bind(scope.actor_id)
        .fetch_optional(pool)
        .await?;
    Ok(row.map(|row| row.authority()))
}

pub enum RotateOutcome {
    Rotated(GatewayGrantAuthority),
    NotFound,
    Conflict,
}

pub async fn rotate_grant(
    pool: &PgPool,
    scope: ActorScope<'_>,
    run: RunId,
    request: &RotateGatewayGrant,
) -> Result<RotateOutcome, StoreError> {
    let mut tx = pool.begin().await?;
    lock_registration(&mut tx, scope.application_id).await?;
    let scoped: Option<Uuid> = query_scalar(
        "SELECT r.id FROM run r JOIN session s ON (s.application_id, s.id) = (r.application_id, r.session_id)
         WHERE r.application_id = $1 AND r.id = $2 AND s.tenant_id = $3 AND s.actor_id = $4
           AND r.workflow_id IS NULL AND s.split_owner_node_id IS NULL
         FOR NO KEY UPDATE OF r",
    ).bind(scope.application_id.0).bind(run.0).bind(scope.tenant_id).bind(scope.actor_id)
        .fetch_optional(&mut *tx).await?;
    if scoped.is_none() {
        return Ok(RotateOutcome::NotFound);
    }
    let Some(mut row): Option<GrantRow> = query_as(ROTATABLE_GRANT)
        .bind(scope.application_id.0)
        .bind(run.0)
        .fetch_optional(&mut *tx)
        .await?
    else {
        return Ok(RotateOutcome::Conflict);
    };
    let expected = request.expected;
    let Some(generation) = row.grant_generation.checked_add(1) else {
        return Ok(RotateOutcome::Conflict);
    };
    if expected.attempt_id != row.attempt_id
        || expected.router_fence != row.router_fence
        || expected.product_fence != row.product_fence
        || expected.grant_generation != row.grant_generation
        || request.product_fence < row.product_fence
    {
        return Ok(RotateOutcome::Conflict);
    }
    let key = GrantKey::configured()?.ok_or(StoreError::GatewaySecret)?;
    let digest = key.digest(&request.token)?;
    if bool::from(row.digest.ct_eq(&digest)) {
        return Ok(RotateOutcome::Conflict);
    }
    let envelope = key.seal(
        &request.token,
        associated_data(scope.application_id, run, row.registration, generation).as_bytes(),
    )?;
    let updated = query(
        "UPDATE run SET gateway_fenced_token = $3, gateway_token_digest = $4,
             gateway_product_fence = $5, gateway_grant_generation = $6, updated_at = clock_timestamp()
         WHERE application_id = $1 AND id = $2 AND (lease_expires_at > clock_timestamp()
             OR (status='waiting_mcp_task' AND user_catalog_digest IS NOT NULL))",
    ).bind(scope.application_id.0).bind(run.0).bind(envelope).bind(digest.as_slice())
        .bind(request.product_fence).bind(generation).execute(&mut *tx).await?;
    if updated.rows_affected() == 0 {
        return Ok(RotateOutcome::Conflict);
    }
    tx.commit().await?;
    row.product_fence = request.product_fence;
    row.grant_generation = generation;
    row.workflow_id = None;
    Ok(RotateOutcome::Rotated(row.authority()))
}

pub struct LiveGateway {
    confirmed: Option<Confirmation>,
    discovery_budget: Duration,
    pub catalog: Option<patina_tools::mcp::user_catalog::CatalogKey>,
    pub authority: GatewayGrantAuthority,
    pub registration: i64,
    pub name: String,
    pub url: String,
    pub tenant_id: String,
    pub actor_id: String,
    pub token: Zeroizing<String>,
}

/// Confirm before taking the answer locks. The locked consent digest
/// independently binds the grant generation and definition after this await.
pub(crate) async fn confirm_approval(
    pool: &PgPool,
    scope: ActorScope<'_>,
    run: RunId,
    input: Uuid,
) -> Result<Option<LiveGateway>, StoreError> {
    let Some(row): Option<GrantRow> = query_as(grant_query!(
        "AND r.status='waiting_mcp_task' AND r.user_catalog_digest IS NOT NULL
         AND s.tenant_id=$3 AND s.actor_id=$4 AND EXISTS (
             SELECT FROM run_input i WHERE (i.application_id,i.run_id,i.id)=($1,$2,$5)
             AND i.source='gateway' AND i.state='open' AND i.expires_at>clock_timestamp() AND i.wait_generation=r.wait_generation)"
    ))
    .bind(scope.application_id.0)
    .bind(run.0)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .bind(input)
    .fetch_optional(pool)
    .await?
    else {
        return Ok(None);
    };
    let fence = RunFence {
        application_id: scope.application_id,
        run_id: run,
        fence: row.router_fence,
    };
    let mut grant = open_gateway(fence, row)?;
    match Box::pin(grant.confirm_catalog(&CatalogCache::default())).await {
        Ok(()) => Ok(Some(grant)),
        Err(code @ (GatewayError::Identity | GatewayError::CatalogChanged)) => {
            tracing::warn!(?code, "gateway approval refused");
            Ok(None)
        }
        Err(_) => Err(StoreError::GatewayConfirmationUnavailable),
    }
}

impl LiveGateway {
    pub async fn connect(&mut self, cache: &CatalogCache) -> Result<Session, GatewayError> {
        self.connect_until(cache, Instant::now() + self.discovery_budget)
            .await
    }

    async fn connect_until(
        &mut self,
        cache: &CatalogCache,
        deadline: Instant,
    ) -> Result<Session, GatewayError> {
        self.confirmed = None;
        let connect = async {
            let mut session = Session::connect(
                mcp::Endpoint::ApplicationGateway,
                &self.url,
                &self.token,
                mcp::DISCOVERY_BYTES,
            )
            .await?;
            session.initialize().await?;
            if let Some(key) = &self.catalog {
                self.confirmed = Some(mcp::user_catalog::confirm(&mut session, key, cache).await?);
            }
            Ok(session)
        };
        if self.catalog.is_some() {
            timeout_at(deadline, connect)
                .await
                .unwrap_or(Err(GatewayError::Transport))
        } else {
            connect.await
        }
    }

    pub async fn confirm_catalog(&mut self, cache: &CatalogCache) -> Result<(), GatewayError> {
        let deadline = Instant::now() + self.discovery_budget;
        let session = self.connect_until(cache, deadline).await?;
        let close_by = deadline.min(Instant::now() + Duration::from_millis(100));
        let _ = timeout_at(close_by, session.close()).await;
        Ok(())
    }

    #[must_use]
    pub fn confirmed_digest(&self) -> Option<&str> {
        self.confirmed.as_ref().map(|c| c.digest.as_str())
    }
}

pub(crate) async fn parent_grant(
    tx: &mut PgConnection,
    run: RunFence,
) -> Result<Option<PreparedGrant>, StoreError> {
    let Some(row) = lock_live_grant(tx, run).await? else {
        return Ok(None);
    };
    if row.user_catalog_digest.is_none() {
        return Ok(None);
    }
    let key = GrantKey::configured()?.ok_or(StoreError::GatewaySecret)?;
    let grant = PreparedGrant {
        catalog_digest: row.user_catalog_digest.clone(),
        key,
        registration: row.registration,
        product_fence: row.product_fence,
        generation: row.grant_generation,
        token: open_gateway(run, row)?.token,
    };
    Ok(Some(grant))
}
pub async fn live_gateway(pool: &PgPool, run: RunFence) -> Result<Option<LiveGateway>, StoreError> {
    let sql = format!("{LIVE_GRANT} AND r.fence = $3");
    let row: Option<GrantRow> = query_as(AssertSqlSafe(sql))
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .fetch_optional(pool)
        .await?;
    row.map(|row| open_gateway(run, row)).transpose()
}

fn open_gateway(run: RunFence, row: GrantRow) -> Result<LiveGateway, StoreError> {
    let key = GrantKey::configured()?.ok_or(StoreError::GatewaySecret)?;
    let aad = associated_data(
        run.application_id,
        run.run_id,
        row.registration,
        row.grant_generation,
    );
    let token = key.open(&row.envelope, aad.as_bytes())?;
    Ok(LiveGateway {
        confirmed: None,
        discovery_budget: Duration::from_millis(
            row.max_discovery_ms
                .and_then(|n| u64::try_from(n).ok())
                .unwrap_or(10_000)
                .min(10_000),
        ),
        catalog: if let Some(digest) = &row.user_catalog_digest {
            Some(patina_tools::mcp::user_catalog::CatalogKey {
                application_id: run.application_id,
                registration: row.registration,
                tenant_id: row.tenant_id.clone(),
                actor_id: row.actor_id.clone(),
                scope: row.catalog_scope().ok_or(StoreError::LedgerInvariant)?,
                digest: digest.clone(),
            })
        } else {
            None
        },
        authority: row.authority(),
        registration: row.registration,
        name: row.name,
        url: row.url,
        tenant_id: row.tenant_id,
        actor_id: row.actor_id,
        token,
    })
}

pub async fn authorize_read(
    pool: &PgPool,
    run: RunFence,
    original_name: &str,
    invocation: Uuid,
    initial: &LiveGateway,
) -> Result<Option<(LiveGateway, Uuid)>, StoreError> {
    let mut tx = pool.begin().await?;
    let Some(guard) = crate::ledger::Guard::for_fence(&mut tx, run).await? else {
        return Ok(None);
    };
    if !guard.permits(&mut tx, run).await? {
        return Ok(None);
    }
    let Some(row) = lock_live_grant(&mut tx, run).await? else {
        return Ok(None);
    };
    let permitted = if row.user_catalog_digest.is_some() {
        user_catalog::allowed(&mut tx, run, &row, Some(initial))
            .await?
            .is_some_and(|tools| {
                tools.iter().any(|t| {
                    t.reference == original_name
                        && t.tool.effect == patina_contracts::v1::GatewayEffect::Read
                })
            })
    } else {
        catalog::read_enabled(&mut tx, run, row.registration, original_name).await?
    };
    if !permitted {
        return Ok(None);
    }
    let operation = query_scalar(
        "INSERT INTO gateway_operation (application_id, run_id, fence, invocation_key, effect)
         VALUES ($1, $2, $3, $4, 'read') RETURNING id",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(invocation)
    .fetch_one(&mut *tx)
    .await?;
    let gateway = open_gateway(run, row)?;
    tx.commit().await?;
    Ok(Some((gateway, operation)))
}

pub async fn complete_read(
    pool: &PgPool,
    run: RunFence,
    operation: Uuid,
    succeeded: bool,
) -> Result<bool, StoreError> {
    let result = query(
        "WITH live AS (
            SELECT application_id, id, fence FROM run
            WHERE (application_id, id, fence) = ($1, $2, $3) AND status = 'running'
              AND lease_expires_at > clock_timestamp() AND cancel_requested_at IS NULL
            FOR NO KEY UPDATE
         ) UPDATE gateway_operation o SET state = CASE WHEN $5 THEN 'succeeded' ELSE 'failed' END FROM live
           WHERE (o.application_id, o.run_id, o.fence) = (live.application_id, live.id, live.fence)
             AND o.id = $4 AND o.effect = 'read' AND o.state = 'sent'",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .bind(operation)
    .bind(succeeded)
    .execute(pool)
    .await?;
    Ok(result.rows_affected() == 1)
}

async fn lock_live_grant(
    tx: &mut PgConnection,
    run: RunFence,
) -> Result<Option<GrantRow>, StoreError> {
    lock_registration(tx, run.application_id).await?;
    locked_registration_grant(tx, run).await
}

async fn locked_registration_grant(
    tx: &mut PgConnection,
    run: RunFence,
) -> Result<Option<GrantRow>, StoreError> {
    lock_run_fence(tx, run).await?;
    let sql = format!("{LIVE_GRANT} AND r.fence = $3");
    Ok(query_as(AssertSqlSafe(sql))
        .bind(run.application_id.0)
        .bind(run.run_id.0)
        .bind(run.fence)
        .fetch_optional(tx)
        .await?)
}

async fn lock_registration(tx: &mut PgConnection, app: ApplicationId) -> Result<(), StoreError> {
    // Registration edits take the application lock before invalidating runs.
    query("SELECT id FROM application WHERE id = $1 FOR SHARE")
        .bind(app.0)
        .execute(tx)
        .await?;
    Ok(())
}

fn policy_matches(policy: Option<&Value>, matches: impl FnOnce(&[Value]) -> bool) -> bool {
    policy.is_none_or(|value| match value["mode"].as_str() {
        Some("all") => true,
        Some("allowlist") => value["tools"]
            .as_array()
            .is_some_and(|tools| matches(tools)),
        _ => false,
    })
}

pub(crate) fn permits_gateway(
    profile: Option<&Value>,
    agent: Option<&Value>,
    session: Option<&Value>,
) -> bool {
    agent.is_none_or(|agent| agent.as_array().is_some_and(|tools| !tools.is_empty()))
        && [profile, session]
            .into_iter()
            .all(|policy| policy_matches(policy, |tools| !tools.is_empty()))
}

pub(crate) fn policy_allows(policy: Option<&Value>, tool: &str) -> bool {
    policy_matches(policy, |tools| tools.iter().any(|name| name == tool))
}

pub(crate) fn allows_tool(
    name: &str,
    ceiling: &Value,
    profile: Option<&Value>,
    agent: Option<&Value>,
    session: Option<&Value>,
) -> bool {
    agent.is_none_or(|a| {
        a.as_array()
            .is_some_and(|names| names.iter().any(|n| n == name))
    }) && [Some(ceiling), profile, session]
        .into_iter()
        .all(|policy| policy_allows(policy, name))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn gateway_envelope_is_bound_to_application_run_and_generations() {
        let key = GrantKey(Zeroizing::new([4; 32]));
        let app = ApplicationId(Uuid::new_v4());
        let run = RunId(Uuid::new_v4());
        let token = "test-grant-for-one-run";
        let aad = associated_data(app, run, 3, 7);
        let envelope = key.seal(token, aad.as_bytes()).unwrap();
        assert_eq!(&*key.open(&envelope, aad.as_bytes()).unwrap(), token);
        assert_ne!(key.seal(token, aad.as_bytes()).unwrap(), envelope);
        for bad_aad in [
            associated_data(ApplicationId(Uuid::new_v4()), run, 3, 7),
            associated_data(app, RunId(Uuid::new_v4()), 3, 7),
            associated_data(app, run, 4, 7),
            associated_data(app, run, 3, 8),
        ] {
            assert!(key.open(&envelope, bad_aad.as_bytes()).is_err());
        }
    }

    #[test]
    fn gateway_allowlist_matches_original_names_and_only_omission_defaults_to_all() {
        let policy = json!({"mode":"allowlist","tools":["List-Records"]});
        assert!(policy_allows(Some(&policy), "List-Records"));
        assert!(!policy_allows(Some(&policy), "list_records"));
        assert!(policy_allows(None, "List-Records"));
        for denied in [
            json!(null),
            json!({}),
            json!({"mode":"allowlist","tools":[]}),
        ] {
            assert!(!policy_allows(Some(&denied), "List-Records"));
        }
    }
}
