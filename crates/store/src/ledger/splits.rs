//! A split receipt covers the entire ordered batch. Individual edge receipts
//! cannot distinguish a shorter retry from the original request.
mod waits;

pub use patina_tools::JoinMode;
pub use waits::{Join, Page, empty_result, join_by_key, read};
pub(crate) use waits::{deliver, park};

use super::{
    Amounts, Guard, Outcome, ResultOf, Root, Spawn, SpawnLimits, SpawnParent, StoreError, Tx, Work,
    authority, finish, spawn_batch,
};
use crate::{
    execution::RunFence,
    sessions::{ActorScope, AdmissionLock, lock_application_for_admission},
};
use patina_contracts::{RunId, v1::AgentSelector};
use patina_runtime::authority::Restrictions;
use serde_json::json;
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, PgPool, query, query_as, query_scalar};
use uuid::Uuid;

#[derive(Clone, Copy)]
pub struct SplitTask<'a> {
    pub agent: &'a str,
    pub selector: &'a AgentSelector,
    pub input: &'a str,
}

#[derive(Debug, PartialEq, Eq)]
pub struct SplitGroup {
    pub id: Uuid,
    pub key: String,
    pub children: Vec<SplitChild>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct SplitChild {
    pub ordinal: i16,
    pub agent: String,
    pub node_id: Uuid,
    pub run_id: RunId,
}

impl Guard {
    // Stop at the first non-split edge, e.g. a step or a team member.
    fn split_owners(&self) -> impl DoubleEndedIterator<Item = Uuid> + '_ {
        let edges = self
            .path
            .iter()
            .take_while(|n| n.split_group.is_some())
            .count();
        self.path.iter().skip(1).take(edges).map(|n| n.id)
    }

    pub(crate) async fn lock_split_runs(&self, conn: &mut PgConnection) -> Result<(), StoreError> {
        let Some(parent) = self.split_owners().next_back() else {
            return Ok(());
        };
        let ids: Vec<_> = self.split_owners().chain([self.node().id]).collect();
        crate::mcp_tasks::lock_input_workflow(
            conn,
            patina_contracts::ApplicationId(self.root.app),
            RunId(parent),
        )
        .await?;
        query(
            "SELECT FROM run WHERE (application_id,execution_root_id)=($1,$2) AND id=ANY($3)
               ORDER BY id<>$4,id FOR NO KEY UPDATE",
        )
        .bind(self.root.app)
        .bind(self.root.id)
        .bind(ids)
        .bind(parent)
        .execute(conn)
        .await?;
        Ok(())
    }

    // Read the persisted outcome: a requested success can have been converted
    // to attention by the unresolved-write check.
    pub(super) async fn split_attention(
        &self,
        conn: &mut PgConnection,
    ) -> Result<bool, StoreError> {
        let root = self.root;
        let mut child = self.node().id;
        let Some(top) = self.split_owners().next_back() else {
            return Ok(false);
        };
        if !query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT FROM run WHERE (application_id,execution_root_id,id)=($1,$2,$3)
                AND status='needs_attention')",
        )
        .bind(root.app)
        .bind(root.id)
        .bind(child)
        .fetch_one(&mut *conn)
        .await?
        {
            return Ok(false);
        }
        let mut ended = Vec::new();
        let stopped = super::blocked(&self.path[1..])
            || query_scalar::<_, bool>(
                "SELECT state<>'open' FROM execution_root WHERE (application_id,id)=($1,$2)",
            )
            .bind(root.app)
            .bind(root.id)
            .fetch_one(&mut *conn)
            .await?;
        for owner in self.split_owners() {
            if !stopped {
                waits::seal_uncertain(conn, root, owner, child).await?;
            }
            if crate::mcp_tasks::stop_child_owner(conn, root.app, root.id, owner).await? {
                ended.push(owner);
            }
            child = owner;
        }
        query("UPDATE execution_node SET cancel_requested_at=clock_timestamp()
               WHERE (application_id,root_id,id)=($1,$2,$3) AND cancel_requested_at IS NULL AND released_at IS NULL")
            .bind(root.app).bind(root.id).bind(top).execute(&mut *conn).await?;
        if !ended.is_empty() {
            self.retire_nodes(conn, &ended).await?;
        }
        Ok(true)
    }
}

/// Admit a group or return the original children to the current owner of the parent run.
pub async fn split(
    pool: &PgPool,
    fence: RunFence,
    key: &str,
    tasks: &[SplitTask<'_>],
) -> ResultOf<SplitGroup> {
    submit(pool, fence, key, tasks, None).await
}

#[derive(Clone, Copy, serde::Serialize)]
pub struct ReservedStage<'a> {
    pub plan_id: Uuid,
    pub revision: i64,
    pub stage_id: &'a str,
}

/// Convert the next reserved stage through the ordinary split transaction.
/// A matching split key alone never authorizes conversion.
pub async fn split_reserved(
    pool: &PgPool,
    fence: RunFence,
    key: &str,
    tasks: &[SplitTask<'_>],
    stage: ReservedStage<'_>,
) -> ResultOf<SplitGroup> {
    submit(pool, fence, key, tasks, Some(stage)).await
}

async fn submit(
    pool: &PgPool,
    fence: RunFence,
    key: &str,
    tasks: &[SplitTask<'_>],
    stage: Option<ReservedStage<'_>>,
) -> ResultOf<SplitGroup> {
    if !(1..=48).contains(&key.len())
        || !key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
        || !(1..=8).contains(&tasks.len())
        || tasks.iter().any(|t| {
            t.agent.trim().is_empty()
                || t.agent.contains('\0')
                || t.input.len() > patina_tools::delegate::TASK_BYTES
                || t.input.trim().is_empty()
                || t.input.contains('\0')
                || !matches!(t.selector, AgentSelector::Catalog { .. })
        })
    {
        return Ok(Outcome::InvalidLimits);
    }
    if tasks.iter().map(|t| t.input.len()).sum::<usize>() > patina_tools::children::TOTAL_BYTES {
        return Ok(Outcome::InvalidLimits);
    }
    let mut tx = pool.begin().await?;
    let result = admit(&mut tx, fence, key, tasks, stage).await;
    match finish(tx, result).await {
        Err(StoreError::Query(sqlx::Error::Database(error)))
            if error.constraint() == Some("execution_split_fleet_ready") =>
        {
            Ok(Outcome::Unavailable)
        }
        other => other,
    }
}

async fn admit(
    tx: &mut Tx<'_>,
    fence: RunFence,
    key: &str,
    tasks: &[SplitTask<'_>],
    stage: Option<ReservedStage<'_>>,
) -> ResultOf<SplitGroup> {
    lock_application_for_admission(tx, fence.application_id, AdmissionLock::Exclusive).await?;
    let Some(guard) = Guard::for_fence(tx, fence).await? else {
        return Ok(Outcome::FenceLost);
    };
    let root = guard.root;
    let parent = fence.run_id.0;
    if stage.is_some() && !guard.owns_plan() {
        return Ok(Outcome::AuthorityExceeded);
    }
    if stage.is_some() && !crate::execution::workflow_dispatch_allowed(tx, fence).await? {
        return Ok(Outcome::Stopped);
    }
    let Some((tenant, actor)) = query_as::<_, (String, String)>(
        "SELECT e.tenant_id,e.actor_id FROM run r JOIN execution_root e
           ON (e.application_id,e.id)=(r.application_id,r.execution_root_id)
         WHERE (r.application_id,r.execution_root_id,r.execution_node_id,r.id,r.fence)=($1,$2,$3,$3,$4)
           AND r.status='running' AND r.lease_expires_at>clock_timestamp() AND r.cancel_requested_at IS NULL
           AND (r.execution_deadline_at IS NULL OR r.execution_deadline_at>clock_timestamp())
         FOR NO KEY UPDATE OF r",
    )
    .bind(root.app).bind(root.id).bind(parent).bind(fence.fence)
    .fetch_optional(&mut **tx).await? else {
        return Ok(Outcome::FenceLost);
    };
    let clock = root.sample(tx).await?;
    if !guard.node().owns(i64::from(fence.fence), clock.now) {
        return Ok(Outcome::FenceLost);
    }
    if !guard.shared() {
        return Ok(Outcome::Unavailable);
    }
    if clock.deadline(&guard.path).is_none() {
        return Ok(Outcome::Stopped);
    }
    if !authority::live(tx, root, &guard.path).await? {
        return Ok(Outcome::AuthorityExceeded);
    }

    let prior = query_as::<_, (Uuid, Vec<u8>)>(
        "SELECT id,request_digest FROM execution_split
         WHERE (application_id,root_id,parent_run_id,group_key)=($1,$2,$3,$4)",
    )
    .bind(root.app)
    .bind(root.id)
    .bind(parent)
    .bind(key)
    .fetch_optional(&mut **tx)
    .await?;
    let digest = request_digest(tx, root.app, key, tasks, stage).await?;
    let (id, fresh) = if let Some((id, stored)) = prior {
        if digest.is_none_or(|hash| hash != stored.as_slice()) {
            return Ok(Outcome::Conflict);
        }
        (id, false)
    } else {
        let Some(digest) = digest else {
            return Ok(Outcome::NotFound);
        };
        let scope = ActorScope {
            application_id: fence.application_id,
            tenant_id: &tenant,
            actor_id: &actor,
        };
        if let Some(stage) = stage
            && !stage.convert(tx, &guard, tasks).await?
        {
            return Ok(Outcome::Conflict);
        }
        let ids = match start(tx, scope, root.id, fence, key, tasks).await? {
            Outcome::Applied(ids) => ids,
            // Edges without a group belong to a different admission.
            Outcome::Replayed(_) => return Ok(Outcome::Conflict),
            other => return other.refusal(),
        };
        let group = record(tx, root, parent, key, &digest, &ids, tasks).await?;
        if let Some(stage) = stage {
            stage.transfer_calls(tx, &guard, &ids).await?;
        }
        (group, true)
    };
    let group = load_group(tx, root, id, key, tasks.len()).await?;
    Ok(if fresh {
        Outcome::Applied(group)
    } else {
        Outcome::Replayed(group)
    })
}

async fn load_group(
    conn: &mut PgConnection,
    root: Root,
    id: Uuid,
    key: &str,
    expected: usize,
) -> Result<SplitGroup, StoreError> {
    let children = query_as::<_, (i16, String, Uuid)>(
        "SELECT ordinal,agent_name,child_node_id FROM execution_split_child
         WHERE (application_id,root_id,group_id)=($1,$2,$3) ORDER BY ordinal",
    )
    .bind(root.app)
    .bind(root.id)
    .bind(id)
    .fetch_all(conn)
    .await?;
    if children.len() != expected {
        return Err(StoreError::LedgerInvariant);
    }
    Ok(SplitGroup {
        id,
        key: key.to_owned(),
        children: children
            .into_iter()
            .map(|(ordinal, agent, node_id)| SplitChild {
                ordinal,
                agent,
                node_id,
                run_id: RunId(node_id),
            })
            .collect(),
    })
}

async fn request_digest(
    conn: &mut PgConnection,
    app: Uuid,
    key: &str,
    tasks: &[SplitTask<'_>],
    stage: Option<ReservedStage<'_>>,
) -> Result<Option<[u8; 32]>, StoreError> {
    let mut ids = Vec::with_capacity(tasks.len());
    let mut versions = Vec::with_capacity(tasks.len());
    for task in tasks {
        let AgentSelector::Catalog { id, version } = task.selector else {
            return Err(StoreError::LedgerInvariant);
        };
        let Ok(version) = i32::try_from(version.get()) else {
            return Ok(None);
        };
        ids.push(*id);
        versions.push(version);
    }
    // Versions retain their canonical digest even after the entry is archived.
    let targets = query_as::<_, (Uuid, i32, String)>(
        "SELECT v.entry_id,v.version,v.definition_digest
         FROM unnest($2::uuid[],$3::int[]) WITH ORDINALITY AS t(id,version,pos)
         JOIN catalog_version v ON (v.application_id,v.entry_id,v.version)=($1,t.id,t.version)
         WHERE v.kind='agent' ORDER BY t.pos",
    )
    .bind(app)
    .bind(&ids)
    .bind(&versions)
    .fetch_all(conn)
    .await?;
    if targets.len() != tasks.len() {
        return Ok(None);
    }
    let ordered: Vec<_> = tasks
        .iter()
        .zip(targets)
        .map(|(task, (id, version, digest))| (task.agent, id, version, digest, task.input))
        .collect();
    let bytes = match stage {
        None => serde_json::to_vec(&(key, ordered))?,
        Some(stage) => serde_json::to_vec(&(key, ordered, stage))?,
    };
    Ok(Some(Sha256::digest(bytes).into()))
}

async fn start(
    tx: &mut Tx<'_>,
    scope: ActorScope<'_>,
    root: Uuid,
    fence: RunFence,
    key: &str,
    tasks: &[SplitTask<'_>],
) -> ResultOf<Vec<Uuid>> {
    let shares = Amounts::new();
    let restrictions = Restrictions::default();
    let edges: Vec<_> = tasks
        .iter()
        .enumerate()
        .map(|(i, task)| {
            (
                format!("split:{key}:{i}"),
                json!({"kind":"text","text":task.input}),
            )
        })
        .collect();
    let requests: Vec<_> = tasks
        .iter()
        .zip(&edges)
        .map(|(task, (key, input))| Spawn {
            key,
            work: Work::Agent {
                target: task.selector,
                shares: &shares,
            },
            input,
            restrictions: &restrictions,
            limits: SpawnLimits::default(),
        })
        .collect();
    spawn_batch(tx, scope, root, SpawnParent::Run(fence), &requests).await
}

async fn record(
    conn: &mut PgConnection,
    root: Root,
    parent: Uuid,
    key: &str,
    digest: &[u8],
    ids: &[Uuid],
    tasks: &[SplitTask<'_>],
) -> Result<Uuid, StoreError> {
    let group = query_scalar::<_, Uuid>(
        "INSERT INTO execution_split(application_id,root_id,parent_run_id,group_key,request_digest)
         VALUES ($1,$2,$3,$4,$5) RETURNING id",
    )
    .bind(root.app)
    .bind(root.id)
    .bind(parent)
    .bind(key)
    .bind(digest)
    .fetch_one(&mut *conn)
    .await?;
    let names: Vec<_> = tasks.iter().map(|t| t.agent).collect();
    query(
        "INSERT INTO execution_split_child(application_id,root_id,group_id,ordinal,child_node_id,agent_name)
         SELECT $1,$2,$3,pos-1,id,agent FROM unnest($4::uuid[],$5::text[]) WITH ORDINALITY AS t(id,agent,pos)",
    )
    .bind(root.app).bind(root.id).bind(group).bind(ids).bind(names)
    .execute(&mut *conn).await?;
    let updated = query(
        "UPDATE session s SET split_owner_node_id=$3 FROM run r
         WHERE (r.application_id,r.execution_root_id,r.execution_parent_run_id)=($1,$2,$3)
           AND r.id=ANY($4) AND (s.application_id,s.id)=(r.application_id,r.session_id)",
    )
    .bind(root.app)
    .bind(root.id)
    .bind(parent)
    .bind(ids)
    .execute(conn)
    .await?;
    if updated.rows_affected() != tasks.len() as u64 {
        return Err(StoreError::LedgerInvariant);
    }
    Ok(group)
}
