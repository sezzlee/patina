//! A closed head is immutable, but it can also describe abandoned or failed work.
use std::collections::{BTreeMap, BTreeSet};

use patina_contracts::v1::{ChildAgent, DefinitionIdentity};
use patina_runtime::workflow::{
    plan::Plan,
    publication::{PublicationError, SuccessfulPlanProjection, TaskBinding},
};
use sqlx::{AssertSqlSafe, FromRow, PgConnection, query_as, query_scalar};
use uuid::Uuid;

use super::{NotFound, Refusal, Refused, Result, StoreError};
use crate::{run::evidence::Access, session::sessions::ActorScope};

pub enum SourceAccess<'a> {
    Preview(Access<'a>),
    Publish(ActorScope<'a>),
}

pub struct Source {
    pub projection: SuccessfulPlanProjection,
    /// Private evidence for binding approval to the reviewed revision.
    pub revision_digest: String,
    pub nested_workflows: bool,
}

#[derive(FromRow)]
struct Head {
    owner_run_id: Uuid,
    eligible: bool,
    digest: String,
    definition: String,
}

#[derive(FromRow)]
struct Binding {
    step_id: String,
    #[sqlx(json)]
    admitted: DefinitionIdentity,
    #[sqlx(json)]
    catalog: ChildAgent,
    catalog_digest: Option<String>,
    inconsistent: bool,
    nested_workflows: bool,
}

/// Use the caller's repeatable-read, read-only preview snapshot or pending catalog
/// publication transaction. Retention deletes runs independently, so protect both
/// the owner and the admitted children until the publication commits.
pub async fn read(
    tx: &mut PgConnection,
    access: SourceAccess<'_>,
    root: Uuid,
    plan: Uuid,
    revision: i64,
) -> Result<Source> {
    let lock = matches!(access, SourceAccess::Publish(_));
    let (app, tenant, actor) = match access {
        SourceAccess::Preview(Access::Actor(s)) | SourceAccess::Publish(s) => {
            (s.application_id.0, Some(s.tenant_id), Some(s.actor_id))
        }
        SourceAccess::Preview(Access::Operator(app)) => (app.0, None, None),
    };
    let select = |sql: &'static str| {
        AssertSqlSafe(if lock {
            format!("{sql} FOR KEY SHARE OF r")
        } else {
            sql.to_owned()
        })
    };
    let head = query_as::<_, Head>(select(
        "SELECT p.owner_run_id,v.digest,v.definition::text AS definition,
                p.state='closed' AND NOT p.early_outcome_emitted AND p.active_revision=$6
                AND r.status='succeeded' AS eligible
         FROM execution_plan p
         JOIN execution_root e ON (e.application_id,e.id)=(p.application_id,p.root_id)
         JOIN run r ON (r.application_id,r.execution_root_id,r.execution_node_id,r.id)=
                       (p.application_id,p.root_id,p.owner_node_id,p.owner_run_id)
         JOIN execution_plan_revision v ON (v.application_id,v.root_id,v.plan_id,v.revision)=
                       (p.application_id,p.root_id,p.id,p.active_revision)
         WHERE (p.application_id,p.root_id,p.id)=($1,$2,$3)
           AND ($4::text IS NULL OR (e.tenant_id,e.actor_id)=($4,$5))",
    ))
    .bind(app)
    .bind(root)
    .bind(plan)
    .bind(tenant)
    .bind(actor)
    .bind(revision)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or(Refused(NotFound))?;
    if !head.eligible || unsettled(tx, app, root, head.owner_run_id).await? {
        return Err(Refused(Refusal::Conflict));
    }

    // Unknown fields may change execution semantics. Keep decoder diagnostics private.
    let definition = serde_json::from_str::<Plan>(&head.definition)
        .map_err(|_| Refused(Refusal::Unsupported))?
        .validate(&BTreeSet::new())
        .map_err(|_| Refused(Refusal::Unsupported))?;
    if definition
        .digest()
        .map_err(|_| StoreError::LedgerInvariant)?
        != head.digest
    {
        return Err(StoreError::LedgerInvariant.into());
    }
    let rows = query_as::<_, Binding>(select(include_str!("plan_bindings.sql")))
        .bind(app)
        .bind(root)
        .bind(plan)
        .bind(revision)
        .bind(head.owner_run_id)
        .fetch_all(tx)
        .await?;
    if rows.len() != definition.requirements().children {
        return Err(Refused(Refusal::Conflict));
    }
    if rows.iter().any(|b| b.inconsistent) {
        return Err(StoreError::LedgerInvariant.into());
    }
    if rows.iter().any(|b| b.catalog_digest.is_none()) {
        return Err(Refused(NotFound));
    }
    let bindings: BTreeMap<_, _> = rows.iter().map(|b| (b.step_id.as_str(), b)).collect();
    let projection = SuccessfulPlanProjection::from_verified(&definition, |id| {
        let binding = bindings.get(id)?;
        Some(TaskBinding {
            admitted: &binding.admitted,
            catalog: &binding.catalog,
            catalog_digest: binding.catalog_digest.as_deref()?,
        })
    })
    .map_err(|error| match error {
        PublicationError::DigestMismatch(_) => StoreError::LedgerInvariant.into(),
        PublicationError::UnsupportedFormat => Refused(Refusal::Unsupported),
        _ => Refused(Refusal::Conflict),
    })?;
    Ok(Source {
        projection,
        revision_digest: head.digest,
        nested_workflows: rows.iter().any(|row| row.nested_workflows),
    })
}

// A nested owner need not wait for unrelated branches of the enclosing execution.
// Expiring attention can end a run without resolving its write.
async fn unsettled(tx: &mut PgConnection, app: Uuid, root: Uuid, owner: Uuid) -> Result<bool> {
    Ok(query_scalar(
        "WITH RECURSIVE tree(id,run_id) AS (
             SELECT $3::uuid,$3
             UNION ALL
             SELECT n.id,n.run_id FROM tree t JOIN execution_node n
               ON (n.application_id,n.root_id,n.parent_id)=($1,$2,t.id)
         )
         SELECT EXISTS (
             SELECT FROM tree t LEFT JOIN run r ON (r.application_id,r.execution_root_id,r.id)=($1,$2,t.run_id)
             WHERE t.run_id IS NOT NULL AND (r.id IS NULL OR r.status NOT IN ('succeeded','failed','cancelled')
                   OR r.failure_code='attention_expired')
         ) OR EXISTS (
             SELECT FROM tree t JOIN gateway_operation o ON (o.application_id,o.execution_root_id,o.run_id)=($1,$2,t.run_id)
             WHERE o.effect='write' AND o.state IN ('sent','task_pending')
         )",
    )
    .bind(app).bind(root).bind(owner).fetch_one(tx).await?)
}
