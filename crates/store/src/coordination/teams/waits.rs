use super::{
    ApplicationId, PgConnection, PgPool, RunFence, RunId, StoreError, Uuid, Value, query, query_as,
    query_scalar,
};

pub(crate) async fn park(
    conn: &mut PgConnection,
    run: RunFence,
    call: Uuid,
    any: bool,
) -> Result<bool, StoreError> {
    let app = run.application_id.0;
    let parent = run.run_id.0;
    // Freeze the set, including already completed tasks. Later calls only
    // collect results that were not returned by an earlier "any" join.
    // A child can enter human wait while the lead is parking. Lock the
    // shared clock before copying it so neither transition misses the other.
    query("SELECT FROM team_job WHERE application_id=$1 AND id=$2 FOR NO KEY UPDATE")
        .bind(app)
        .bind(parent)
        .execute(&mut *conn)
        .await?;
    let generation = Uuid::now_v7();
    let inserted=query("INSERT INTO workflow_call(application_id,parent_run_id,tool_call_id,wait_generation,
        target_digest,request_digest,reserved_attempts,member_tasks,wait_any,execution_root_id,execution_node_id)
        SELECT $1,$2,$3,$4,'member',$3::uuid::text,0,
            coalesce(array_agg(x.run_id ORDER BY x.run_id) FILTER(WHERE x.run_id IS NOT NULL),'{}'),$5,j.execution_root_id,j.execution_node_id
        FROM team_turn root JOIN team_job j ON (j.application_id,j.id)=(root.application_id,root.run_id)
        JOIN team_member m ON (m.application_id,m.session_id)=(root.application_id,root.session_id)
        LEFT JOIN team_turn x ON (x.application_id,x.sender_run_id)=(root.application_id,root.run_id)
          AND x.task_key IS NOT NULL AND NOT x.collected
        WHERE (root.application_id,root.root_id,root.run_id)=($1,$2,$2) AND NOT root.stopped AND NOT m.revoked AND m.can_assign
        GROUP BY root.run_id,j.execution_root_id,j.execution_node_id")
        .bind(app).bind(parent).bind(call).bind(generation).bind(any).execute(&mut *conn).await?;
    if inserted.rows_affected() == 0 {
        return Ok(false);
    }
    query("UPDATE run SET wait_generation=$3 WHERE application_id=$1 AND id=$2")
        .bind(app)
        .bind(parent)
        .bind(generation)
        .execute(conn)
        .await?;
    Ok(true)
}

pub(crate) async fn advance(
    pool: &PgPool,
    application: Option<ApplicationId>,
    batch: u32,
) -> Result<(), StoreError> {
    let app = application.map(|a| a.0);
    deliver(pool, app, batch).await
}

#[derive(sqlx::FromRow)]
struct Join {
    application_id: Uuid,
    parent_run_id: Uuid,
    tool_call_id: Uuid,
    member_tasks: Vec<Uuid>,
    generation: Uuid,
}

async fn deliver(pool: &PgPool, app: Option<Uuid>, batch: u32) -> Result<(), StoreError> {
    let mut tx = pool.begin().await?;
    // Lock the execution before its run. A concurrent join, cancellation
    // or resume either wins the same generation or leaves it for a later tick.
    let ready=query_as::<_,Join>(
        "SELECT c.application_id,c.parent_run_id,c.tool_call_id,c.member_tasks,c.wait_generation AS generation
         FROM workflow_call c JOIN execution_root e ON (e.application_id,e.id)=(c.application_id,c.execution_root_id)
         JOIN run r ON (r.application_id,r.execution_root_id,r.id,r.wait_generation)=(e.application_id,e.id,c.parent_run_id,c.wait_generation)
         WHERE ($1::uuid IS NULL OR c.application_id=$1) AND c.state='waiting' AND c.member_tasks IS NOT NULL
           AND e.kind='team_job' AND e.ledger_format=2 AND e.state='open' AND execution_spend_limit(e.application_id,e.id) IS NULL
           AND r.status='waiting_mcp_task' AND r.cancel_requested_at IS NULL
           AND (cardinality(c.member_tasks)=0 OR (SELECT CASE WHEN c.wait_any THEN bool_or(x.outcome IS NOT NULL)
                    ELSE bool_and(x.outcome IS NOT NULL) OR (e.requires_nested_workflow AND bool_or(
                        (x.outcome->>'status'='needs_attention' OR x.outcome->>'error'='attention_expired')
                        AND EXISTS (SELECT FROM workflow_call nested
                            WHERE (nested.application_id,nested.execution_root_id,nested.parent_run_id)=
                                  (x.application_id,x.root_id,x.run_id) AND nested.child_workflow_id IS NOT NULL)))
                    END FROM team_turn x
                    WHERE (x.application_id,x.root_id)=(c.application_id,c.parent_run_id) AND x.run_id=ANY(c.member_tasks)))
         ORDER BY c.created_at LIMIT $2 FOR NO KEY UPDATE OF e SKIP LOCKED")
        .bind(app).bind(i64::from(batch)).fetch_all(&mut *tx).await?;
    for Join {
        application_id: a,
        parent_run_id: parent,
        tool_call_id: call,
        member_tasks: tasks,
        generation,
    } in ready
    {
        let Some(guard) =
            crate::ledger::Guard::lock(&mut tx, ApplicationId(a), RunId(parent)).await?
        else {
            continue;
        };
        if !guard.wake_call(&mut tx, call, generation, None).await? {
            continue;
        }
        let results=query_scalar::<_,Value>("WITH collected AS (
            UPDATE team_turn x SET collected=true
            WHERE (x.application_id,x.root_id)=($1,$2) AND x.run_id=ANY($3) AND x.outcome IS NOT NULL
            AND NOT x.collected
            RETURNING x.run_id,coalesce((SELECT x.outcome || jsonb_build_object('member',m.name)
                FROM team_member m WHERE (m.application_id,m.session_id)=(x.application_id,x.session_id)),
                jsonb_build_object('runId',x.run_id,'member',x.outcome->'member','status','revoked')) AS answer)
            SELECT coalesce(jsonb_agg(answer ORDER BY run_id),'[]') FROM collected")
            .bind(a).bind(parent).bind(tasks).fetch_one(&mut *tx).await?;
        let sealed = crate::waits::mcp_tasks::seal_workflow_outcome(
            ApplicationId(a),
            RunId(parent),
            &results.to_string(),
        )?;
        query("UPDATE workflow_call SET state='ready',sealed_outcome=$4,completed_at=clock_timestamp()
             WHERE (application_id,parent_run_id,tool_call_id)=($1,$2,$3)")
            .bind(a).bind(parent).bind(call).bind(sealed).execute(&mut *tx).await?;
        crate::waits::mcp_tasks::wake(&mut tx, ApplicationId(a), RunId(parent)).await?;
    }
    tx.commit().await?;
    Ok(())
}

// The lead run is locked by take_resume. Revocation also locks that row
// before withdrawing a source, so first delivery has one clear ordering.
pub(crate) async fn revalidate(
    conn: &mut PgConnection,
    run: RunFence,
    call: Uuid,
    text: &str,
) -> Result<String, StoreError> {
    let withdrawn=query_scalar::<_,Uuid>(
        "SELECT x.run_id FROM workflow_call c
         JOIN team_turn x ON (x.application_id,x.root_id)=(c.application_id,c.parent_run_id)
         WHERE (c.application_id,c.parent_run_id,c.tool_call_id)=($1,$2,$3)
           AND x.run_id=ANY(c.member_tasks)
           AND NOT EXISTS(SELECT FROM team_member m
                  WHERE (m.application_id,m.session_id)=(x.application_id,x.session_id) AND NOT m.revoked)")
        .bind(run.application_id.0).bind(run.run_id.0).bind(call).fetch_all(conn).await?;
    if withdrawn.is_empty() {
        return Ok(text.to_owned());
    }
    let mut outcomes: Vec<Value> = serde_json::from_str(text)?;
    for outcome in &mut outcomes {
        if outcome["runId"]
            .as_str()
            .and_then(|v| Uuid::parse_str(v).ok())
            .is_some_and(|id| withdrawn.contains(&id))
        {
            *outcome = serde_json::json!({"runId":outcome["runId"],"member":outcome["member"],"status":"revoked"});
        }
    }
    Ok(serde_json::to_string(&outcomes)?)
}
