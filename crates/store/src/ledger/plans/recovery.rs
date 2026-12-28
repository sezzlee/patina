//! Evidence is read through immutable task and split bindings, including after
//! the owner has lost its lease or the plan has closed.
use crate::{StoreError, session::sessions::ActorScope};
use patina_contracts::RunId;
use sqlx::{FromRow, PgExecutor, query_as};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case")]
pub enum WriteDisposition {
    Pending,
    Declined,
    Uncertain,
    Succeeded,
    Failed,
}

#[derive(Debug, FromRow, PartialEq, Eq)]
pub struct SourceOperation {
    pub plan_id: Uuid,
    pub step_id: String,
    pub logical_work_id: Uuid,
    pub source_run_id: Uuid,
    pub operation_id: Uuid,
    pub disposition: WriteDisposition,
}

/// Read source identities without opening tool arguments, inputs or results.
pub async fn source_operations<'e>(
    executor: impl PgExecutor<'e>,
    scope: ActorScope<'_>,
    owner: RunId,
) -> Result<Vec<SourceOperation>, StoreError> {
    Ok(query_as(
        "SELECT s.* FROM execution_plan p JOIN execution_root e
           ON (e.application_id,e.id)=(p.application_id,p.root_id)
         CROSS JOIN LATERAL plan_write_sources(p.application_id,p.root_id,p.id) s
         WHERE (p.application_id,p.owner_run_id,e.tenant_id,e.actor_id)=($1,$2,$3,$4)
         ORDER BY s.step_id,s.operation_id",
    )
    .bind(scope.application_id.0)
    .bind(owner.0)
    .bind(scope.tenant_id)
    .bind(scope.actor_id)
    .fetch_all(executor)
    .await?)
}
