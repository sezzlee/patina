//! The group is immutable. Only delivery changes collection, under the same
//! root and parent locks as parking and cancellation.
use super::{Guard, JoinMode, Outcome, ResultOf, StoreError};
use crate::{
    execution::RunFence,
    ledger::Transition,
    mcp_tasks::{self, Parked},
};
use patina_contracts::{ApplicationId, RunId, v1::FailureCode};
use serde_json::{Value, json};
use sqlx::{FromRow, PgConnection, PgPool, query, query_as};
use uuid::Uuid;

const INLINE_BYTES: u16 = 4096;
const JOIN_BYTES: u16 = 16 * 1024;
const PAGE_BYTES: i32 = 8192;

#[derive(FromRow)]
struct Group {
    id: Uuid,
    key: String,
    tasks: Vec<Uuid>,
}

impl Group {
    fn empty(&self) -> Option<Value> {
        self.tasks
            .is_empty()
            .then(|| json!({"key":self.key,"results":[],"remaining":0}))
    }
}

enum Lookup<'a> {
    Id(Uuid),
    Key(&'a str),
}

async fn group(
    conn: &mut PgConnection,
    run: RunFence,
    lookup: Lookup<'_>,
) -> Result<Option<Group>, StoreError> {
    let (id, key) = match lookup {
        Lookup::Id(id) => (Some(id), None),
        Lookup::Key(key) => (None, Some(key)),
    };
    Ok(query_as(
        "SELECT g.id,g.group_key AS key, ARRAY(
             SELECT x.child_node_id FROM execution_split_child x
             WHERE (x.application_id,x.root_id,x.group_id)=(g.application_id,g.root_id,g.id)
               AND x.collected_by IS NULL ORDER BY x.ordinal
         ) AS tasks
         FROM run r JOIN execution_split g
           ON (g.application_id,g.root_id,g.parent_run_id)=(r.application_id,r.execution_root_id,r.id)
         WHERE (r.application_id,r.id,r.fence)=($1,$2,$3) AND (g.id=$4 OR g.group_key=$5)
           AND r.execution_node_id=r.id AND r.durable_fence=r.fence AND r.wait_generation IS NULL",
    )
    .bind(run.application_id.0).bind(run.run_id.0).bind(run.fence).bind(id).bind(key)
    .fetch_optional(conn).await?)
}

async fn lock_reader(conn: &mut PgConnection, run: RunFence) -> Result<bool, StoreError> {
    let Some(guard) = Guard::for_fence(conn, run).await? else {
        return Ok(false);
    };
    let live = query(
        "SELECT FROM run WHERE (application_id,id,fence)=($1,$2,$3)
           AND status='running' AND cancel_requested_at IS NULL AND lease_expires_at>clock_timestamp()
           AND (execution_deadline_at IS NULL OR execution_deadline_at>clock_timestamp())
         FOR NO KEY UPDATE",
    )
    .bind(run.application_id.0).bind(run.run_id.0).bind(run.fence)
    .fetch_optional(&mut *conn).await?;
    Ok(live.is_some() && guard.permits(conn, run).await?)
}

pub enum Join {
    Empty(Value),
    Pending(Uuid),
}

/// Resolve a model-visible key only within the fenced parent's groups.
pub async fn join_by_key(pool: &PgPool, run: RunFence, key: &str) -> ResultOf<Join> {
    let mut tx = pool.begin().await?;
    if !lock_reader(&mut tx, run).await? {
        return Ok(Outcome::FenceLost);
    }
    let group = group(&mut tx, run, Lookup::Key(key)).await?;
    tx.commit().await?;
    Ok(group.map_or(Outcome::NotFound, |g| {
        Outcome::Applied(g.empty().map_or(Join::Pending(g.id), Join::Empty))
    }))
}

/// Resolve an empty join while the worker still owns the turn. Only this
/// parent can collect, so a nonempty group stays nonempty until it parks.
pub async fn empty_result(pool: &PgPool, run: RunFence, group_id: Uuid) -> ResultOf<Option<Value>> {
    let mut tx = pool.begin().await?;
    if !lock_reader(&mut tx, run).await? {
        return Ok(Outcome::FenceLost);
    }
    let group = group(&mut tx, run, Lookup::Id(group_id)).await?;
    tx.commit().await?;
    Ok(group.map_or(Outcome::NotFound, |g| Outcome::Applied(g.empty())))
}

pub(crate) async fn park(
    conn: &mut PgConnection,
    run: RunFence,
    call: Uuid,
    group_id: Uuid,
    mode: JoinMode,
) -> Result<Parked, StoreError> {
    let Some(group) = group(conn, run, Lookup::Id(group_id)).await? else {
        return Ok(Parked::Refused);
    };
    if let Some(result) = group.empty() {
        return Ok(Parked::Immediate(result));
    }
    let generation = Uuid::now_v7();
    query(
        "WITH parent AS (
             UPDATE run SET wait_generation=$4 WHERE (application_id,id,fence)=($1,$2,$3)
             RETURNING application_id,id,execution_root_id,execution_node_id,wait_generation
         )
         INSERT INTO workflow_call(application_id,parent_run_id,execution_root_id,execution_node_id,
             wait_generation,tool_call_id,target_digest,request_digest,reserved_attempts,split_group_id,split_tasks,wait_any)
         SELECT application_id,id,execution_root_id,execution_node_id,wait_generation,$5,'split',$5::uuid::text,0,$6,$7,$8
         FROM parent",
    )
    .bind(run.application_id.0).bind(run.run_id.0).bind(run.fence).bind(generation)
    .bind(call).bind(group_id).bind(&group.tasks).bind(mode == JoinMode::Any)
    .execute(conn).await?;
    Ok(Parked::Parked)
}

#[derive(FromRow)]
struct Candidate {
    application_id: Uuid,
    parent_run_id: Uuid,
    tool_call_id: Uuid,
    wait_generation: Uuid,
}

pub(crate) async fn deliver(
    pool: &PgPool,
    application: Option<ApplicationId>,
    batch: u32,
) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    let ready = query_as::<_, Candidate>(
        "SELECT c.application_id,c.parent_run_id,c.tool_call_id,c.wait_generation
         FROM workflow_call c JOIN execution_root e
           ON (e.application_id,e.id)=(c.application_id,c.execution_root_id)
         JOIN run p ON (p.application_id,p.execution_root_id,p.id,p.wait_generation)=
                       (e.application_id,e.id,c.parent_run_id,c.wait_generation)
         JOIN execution_node n ON (n.application_id,n.root_id,n.id,n.wait_generation)=
                                  (e.application_id,e.id,p.execution_node_id,c.wait_generation)
         WHERE ($1::uuid IS NULL OR c.application_id=$1) AND c.state='waiting' AND c.split_group_id IS NOT NULL
           AND e.ledger_format=2 AND e.state='open' AND execution_spend_limit(e.application_id,e.id) IS NULL
           AND p.status='waiting_mcp_task' AND p.cancel_requested_at IS NULL
           AND n.wait_kind='children' AND n.cancel_requested_at IS NULL
           AND cardinality(c.split_tasks)>0
           AND (SELECT count(*) FROM run r
                WHERE (r.application_id,r.execution_root_id,r.execution_parent_run_id)=(e.application_id,e.id,p.id)
                  AND r.id=ANY(c.split_tasks) AND r.status IN ('succeeded','failed','cancelled','needs_attention')
                HAVING bool_and(r.status<>'needs_attention'))
               >= CASE WHEN c.wait_any THEN 1 ELSE cardinality(c.split_tasks) END
         ORDER BY c.created_at,c.tool_call_id LIMIT $2 FOR NO KEY UPDATE OF e SKIP LOCKED",
    )
    .bind(application.map(|a| a.0)).bind(i64::from(batch)).fetch_all(&mut *tx).await?;
    for wait in ready {
        wait.deliver(&mut tx).await?;
    }
    tx.commit().await?;
    Ok(())
}

#[derive(FromRow)]
struct Frozen {
    group_key: String,
    split_group_id: Uuid,
    split_tasks: Vec<Uuid>,
    wait_any: bool,
}

impl Candidate {
    async fn deliver(&self, conn: &mut PgConnection) -> Result<(), StoreError> {
        let app = ApplicationId(self.application_id);
        let parent = RunId(self.parent_run_id);
        let generation = self.wait_generation;
        let Some(guard) = Guard::lock(conn, app, parent).await? else {
            return Ok(());
        };
        let root = guard.root.id;
        if guard.node().wait_generation != Some(generation) {
            return Ok(());
        }
        let waiting = query(
            "SELECT FROM run WHERE (application_id,execution_root_id,id,wait_generation)=($1,$2,$3,$4)
               AND status='waiting_mcp_task' AND cancel_requested_at IS NULL FOR NO KEY UPDATE",
        )
        .bind(app.0).bind(root).bind(parent.0).bind(generation)
        .fetch_optional(&mut *conn).await?;
        if waiting.is_none() {
            return Ok(());
        }
        self.collect(conn, root, Some(&guard)).await
    }

    async fn collect(
        &self,
        conn: &mut PgConnection,
        root: Uuid,
        wake: Option<&Guard>,
    ) -> Result<(), StoreError> {
        let app = ApplicationId(self.application_id);
        let parent = RunId(self.parent_run_id);
        let generation = self.wait_generation;
        let Some(group) = query_as::<_, Frozen>(
            "SELECT g.group_key,c.split_group_id,c.split_tasks,c.wait_any
             FROM workflow_call c JOIN execution_split g
               ON (g.application_id,g.root_id,g.parent_run_id,g.id)=
                  (c.application_id,c.execution_root_id,c.parent_run_id,c.split_group_id)
             WHERE (c.application_id,c.execution_root_id,c.parent_run_id,c.tool_call_id,c.wait_generation)=($1,$2,$3,$4,$5)
               AND c.state='waiting' FOR NO KEY UPDATE OF c",
        )
        .bind(app.0).bind(root).bind(parent.0).bind(self.tool_call_id).bind(generation)
        .fetch_optional(&mut *conn).await? else {
            return Ok(());
        };
        if let Some(guard) = wake
            && guard.apply(conn, Transition::Wake { generation }).await? != Outcome::Applied(())
        {
            guard.cancel(conn).await?;
            return Ok(());
        }
        // Re-read after acquiring the root so "any" includes every completion
        // that committed before this delivery won the generation.
        let answers = query_as::<_, Answer>(
            "WITH collected AS (
                 UPDATE execution_split_child x SET collected_by=$4::uuid::text,collected_at=clock_timestamp()
                 FROM run r WHERE (x.application_id,x.root_id,x.group_id)=($1,$2,$3)
                   AND x.collected_by IS NULL AND x.child_node_id=ANY($5)
                   AND (r.application_id,r.execution_root_id,r.execution_parent_run_id,r.id)=($1,$2,$6,x.child_node_id)
                   AND r.status IN ('succeeded','failed','cancelled','needs_attention')
                 RETURNING x.ordinal,left(x.agent_name,$8) AS agent_name,r.status::text AS status,r.failure_code,
                           left(r.result->>'text',$7) AS prefix,octet_length(r.result->>'text') AS bytes
             ) SELECT * FROM collected ORDER BY ordinal",
        )
        .bind(app.0).bind(root).bind(group.split_group_id).bind(self.tool_call_id)
        .bind(&group.split_tasks).bind(parent.0).bind(i32::from(INLINE_BYTES)).bind(i32::from(JOIN_BYTES))
        .fetch_all(&mut *conn).await?;
        let remaining = group
            .split_tasks
            .len()
            .checked_sub(answers.len())
            .ok_or(StoreError::LedgerInvariant)?;
        if answers.is_empty() || (wake.is_some() && !group.wait_any && remaining != 0) {
            return Err(StoreError::LedgerInvariant);
        }
        let text = join(&group.group_key, &answers, remaining)?;
        let sealed = mcp_tasks::seal_workflow_outcome(app, parent, &text)?;
        query("UPDATE workflow_call SET state='ready',sealed_outcome=$4,completed_at=clock_timestamp()
               WHERE (application_id,parent_run_id,tool_call_id)=($1,$2,$3)")
            .bind(app.0).bind(parent.0).bind(self.tool_call_id).bind(sealed).execute(&mut *conn).await?;
        if wake.is_some() {
            mcp_tasks::wake(conn, app, parent).await?;
        }
        Ok(())
    }
}

// Seal the uncertain result before the terminal run trigger abandons the
// wait. Even an all-join ends here, without dispatching another model turn.
pub(super) async fn seal_uncertain(
    conn: &mut PgConnection,
    root: super::Root,
    parent: Uuid,
    child: Uuid,
) -> Result<(), StoreError> {
    if let Some(wait) = query_as::<_, Candidate>(
        "SELECT c.application_id,c.parent_run_id,c.tool_call_id,c.wait_generation
           FROM workflow_call c JOIN run r ON (r.application_id,r.id,r.wait_generation)=
               (c.application_id,c.parent_run_id,c.wait_generation)
           JOIN execution_node n ON (n.application_id,n.root_id,n.id,n.wait_generation)=
               (c.application_id,c.execution_root_id,c.parent_run_id,c.wait_generation)
          WHERE (c.application_id,c.execution_root_id,c.parent_run_id)=($1,$2,$3)
            AND c.state='waiting' AND $4=ANY(c.split_tasks)
            AND n.wait_kind='children' AND n.cancel_requested_at IS NULL
            AND r.status='waiting_mcp_task' AND r.cancel_requested_at IS NULL",
    )
    .bind(root.app)
    .bind(root.id)
    .bind(parent)
    .bind(child)
    .fetch_optional(&mut *conn)
    .await?
    {
        wait.collect(conn, root.id, None).await?;
    }
    Ok(())
}

#[derive(FromRow)]
struct Answer {
    ordinal: i16,
    agent_name: String,
    status: String,
    failure_code: Option<String>,
    prefix: Option<String>,
    bytes: Option<i32>,
}

impl Answer {
    fn result(&self, limit: usize) -> Result<Value, StoreError> {
        let mut result = json!({"index":self.ordinal,"agent":self.agent_name,"status":self.status});
        if self.status == "succeeded" {
            let prefix = self.prefix.as_deref().ok_or(StoreError::LedgerInvariant)?;
            let bytes = self
                .bytes
                .and_then(|n| usize::try_from(n).ok())
                .ok_or(StoreError::LedgerInvariant)?;
            let text = &prefix[..prefix.floor_char_boundary(limit)];
            result["text"] = json!(text);
            if text.len() < bytes {
                result["truncated"] = json!(true);
                result["bytes"] = json!(bytes);
            }
        } else {
            let code = match self.status.as_str() {
                "cancelled" => json!(self.status),
                "needs_attention" => json!("tool_outcome_uncertain"),
                "failed" => json!(
                    serde_json::from_value::<FailureCode>(json!(self.failure_code))
                        .unwrap_or(FailureCode::Internal)
                ),
                _ => return Err(StoreError::LedgerInvariant),
            };
            result["error"] = json!({"code":code});
        }
        Ok(result)
    }
}

fn join(key: &str, answers: &[Answer], remaining: usize) -> Result<String, StoreError> {
    // Measure the serialized envelope, including JSON escapes and truncation metadata.
    let mut limit = usize::from(INLINE_BYTES);
    loop {
        let results = answers
            .iter()
            .map(|a| a.result(limit))
            .collect::<Result<Vec<_>, _>>()?;
        let mut envelope = json!({"key":key,"results":results,"remaining":remaining});
        let text = serde_json::to_string(&envelope)?;
        if text.len() <= usize::from(JOIN_BYTES) {
            return Ok(text);
        }
        if limit == 0 {
            // Admission permits unbounded aliases. Only if metadata alone
            // overflows, allow for eight labels with six-byte JSON escapes.
            for (i, answer) in answers.iter().enumerate() {
                let name = &answer.agent_name;
                if name.len() > 256 {
                    envelope["results"][i]["agent"] =
                        json!(format!("{}…", &name[..name.floor_char_boundary(256)]));
                }
            }
            return Ok(serde_json::to_string(&envelope)?);
        }
        limit /= 2;
    }
}

#[tokio::test]
async fn uncertain_join_exposes_the_public_failure_code() -> Result<(), StoreError> {
    let answer = Answer {
        ordinal: 0,
        agent_name: "writer".into(),
        status: "needs_attention".into(),
        failure_code: None,
        prefix: None,
        bytes: None,
    };
    let result: Value = serde_json::from_str(&join("save", &[answer], 1)?)?;
    assert_eq!(
        result["results"][0],
        json!({
            "index":0,"agent":"writer","status":"needs_attention","error":{"code":"tool_outcome_uncertain"}
        })
    );
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
pub struct Page {
    pub text: String,
    pub next_offset: Option<usize>,
    pub bytes: usize,
}

/// Read a collected answer at a UTF-8 byte boundary without changing collection.
pub async fn read(
    pool: &PgPool,
    fence: RunFence,
    key: &str,
    index: i16,
    offset: usize,
) -> ResultOf<Page> {
    let Ok(start) = i32::try_from(offset.saturating_add(1)) else {
        return Ok(Outcome::InvalidLimits);
    };
    let mut tx = pool.begin().await?;
    if !lock_reader(&mut tx, fence).await? {
        return Ok(Outcome::FenceLost);
    }
    let row = query_as::<_, (Vec<u8>, i32)>(
        "SELECT substring(convert_to(r.result->>'text','UTF8') FROM $5 FOR $6),octet_length(r.result->>'text')
         FROM run p JOIN execution_split g
           ON (g.application_id,g.root_id,g.parent_run_id)=(p.application_id,p.execution_root_id,p.id)
         JOIN execution_split_child x ON (x.application_id,x.root_id,x.group_id)=(g.application_id,g.root_id,g.id)
         JOIN run r ON (r.application_id,r.execution_root_id,r.execution_parent_run_id,r.id)=
                       (g.application_id,g.root_id,g.parent_run_id,x.child_node_id)
         WHERE (p.application_id,p.id,g.group_key,x.ordinal)=($1,$2,$3,$4)
           AND x.collected_by IS NOT NULL AND r.status='succeeded'",
    )
    .bind(fence.application_id.0).bind(fence.run_id.0).bind(key).bind(index).bind(start).bind(PAGE_BYTES)
    .fetch_optional(&mut *tx).await?;
    tx.commit().await?;
    let Some((mut page, bytes)) = row else {
        return Ok(Outcome::NotFound);
    };
    let bytes = usize::try_from(bytes).map_err(|_| StoreError::LedgerInvariant)?;
    if offset > bytes {
        return Ok(Outcome::InvalidLimits);
    }
    if let Err(error) = std::str::from_utf8(&page) {
        if error.error_len().is_some() {
            return Ok(Outcome::InvalidLimits);
        }
        page.truncate(error.valid_up_to());
    }
    let end = offset + page.len();
    Ok(Outcome::Applied(Page {
        text: String::from_utf8(page).map_err(|_| StoreError::LedgerInvariant)?,
        next_offset: (end < bytes).then_some(end),
        bytes,
    }))
}
