use super::*;
use patina_contracts::SessionId;
use patina_contracts::v1::SendRunMessageRequest;
use patina_store::{
    events::{RunProgressOutcome, find_run_progress},
    retention, run_messages, runs,
    session_files::{self, FileRefusal},
    sessions::{self, RequestSessionDeletionOutcome},
};

struct Split {
    f: Fixture,
    root: Uuid,
    group: Uuid,
    child: RunId,
    session: SessionId,
    key: String,
}

async fn with_child() -> TestResult<(Fixture, WorkerRegistration, Uuid, RunId, Vec<AgentSelector>)>
{
    let (f, worker, parent, targets) = running_authority_root().await?;
    let root = parent.run_id.0;
    let input = json!({"text":"test"});
    let request = call(&targets[0], &input, "first", 10);
    let Outcome::Applied(child) = admit_call(&f, root, parent, &request).await? else {
        return Err("missing child".into());
    };
    Ok((f, worker, root, child, targets))
}

async fn group(f: &Fixture, root: Uuid) -> TestResult<Uuid> {
    Ok(query_scalar(
        "INSERT INTO execution_split(application_id,root_id,parent_run_id,group_key,request_digest)
         VALUES ($1,$2,$2,'research',sha256('research'::bytea)) RETURNING id",
    )
    .bind(f.id.0)
    .bind(root)
    .fetch_one(&f.pool)
    .await?)
}

async fn add_child(f: &Fixture, root: Uuid, group: Uuid, child: RunId) -> Result<(), sqlx::Error> {
    query("INSERT INTO execution_split_child(application_id,root_id,group_id,ordinal,child_node_id,agent_name)
           VALUES ($1,$2,$3,0,$4,'first')")
        .bind(f.id.0).bind(root).bind(group).bind(child.0).execute(&f.pool).await?;
    Ok(())
}

async fn split() -> TestResult<Split> {
    let (f, worker, root, child, _) = with_child().await?;
    worker.expire(&f.pool).await?;
    let group = group(&f, root).await?;
    add_child(&f, root, group, child).await?;
    let (session, key) = query_as(
        "UPDATE session s SET split_owner_node_id=$2 FROM run r
         WHERE (r.application_id,r.id)=($1,$3) AND (s.application_id,s.id)=(r.application_id,r.session_id)
         RETURNING s.id,r.idempotency_key",
    )
    .bind(f.id.0).bind(root).bind(child.0).fetch_one(&f.pool).await?;
    Ok(Split {
        f,
        root,
        group,
        child,
        session: SessionId(session),
        key,
    })
}

#[tokio::test]
async fn split_group_rejects_foreign_or_indirect_children() -> TestResult {
    let (f, worker, root, child, targets) = with_child().await?;
    let input = json!({"text":"test"});
    let middle = claim(&f, &worker).await?;
    assert_eq!(middle.run_id, child);
    let second = call(&targets[1], &input, "second", 5);
    let Outcome::Applied(grandchild) = admit_call(&f, root, middle, &second).await? else {
        return Err("missing grandchild".into());
    };
    worker.expire(&f.pool).await?;
    let (other, other_worker, _, foreign, _) = with_child().await?;
    other_worker.expire(&other.pool).await?;
    let group = group(&f, root).await?;
    for node in [foreign, grandchild] {
        let error = add_child(&f, root, group, node).await.unwrap_err();
        assert!(
            error
                .as_database_error()
                .is_some_and(sqlx::error::DatabaseError::is_foreign_key_violation)
        );
    }
    add_child(&f, root, group, child).await?;
    Ok(())
}

#[tokio::test]
async fn workflow_call_refuses_two_destination_kinds() -> TestResult {
    let Split {
        f,
        root,
        group,
        child,
        ..
    } = split().await?;
    let call: Uuid = query_scalar(
        "INSERT INTO workflow_call(application_id,parent_run_id,tool_call_id,wait_generation,target_digest,
             request_digest,reserved_attempts,execution_root_id,execution_node_id,split_group_id,split_tasks)
         VALUES ($1,$2,uuidv7(),uuidv7(),'split','wait',0,$2,$2,$3,ARRAY[$4::uuid]) RETURNING tool_call_id",
    )
    .bind(f.id.0).bind(root).bind(group).bind(child.0).fetch_one(&f.pool).await?;
    for sql in [
        "UPDATE workflow_call SET member_tasks='{}' WHERE (application_id,parent_run_id,tool_call_id)=($1,$2,$3)",
        "UPDATE workflow_call SET purged_workflow_id=uuidv7() WHERE (application_id,parent_run_id,tool_call_id)=($1,$2,$3)",
        "UPDATE workflow_call SET reserved_attempts=1 WHERE (application_id,parent_run_id,tool_call_id)=($1,$2,$3)",
        "UPDATE workflow_call SET split_tasks=NULL WHERE (application_id,parent_run_id,tool_call_id)=($1,$2,$3)",
    ] {
        let error = query(sql)
            .bind(f.id.0)
            .bind(root)
            .bind(call)
            .execute(&f.pool)
            .await
            .unwrap_err();
        assert_eq!(
            error.as_database_error().and_then(|e| e.constraint()),
            Some("workflow_call_destination")
        );
    }
    Ok(())
}

#[tokio::test]
async fn split_session_is_not_found_through_application_routes() -> TestResult {
    let Split {
        f,
        child,
        session,
        key,
        ..
    } = split().await?;
    let scope = f.scope("tenant");
    let pool = &f.pool;
    assert!(
        sessions::find_session(pool, scope, session)
            .await?
            .is_none()
    );
    assert!(matches!(
        accept_run(
            pool,
            &f.admission(session, "ordinary", &[8; 32], &json!({"text":"test"}))
        )
        .await?,
        AcceptRunOutcome::NotFound
    ));
    assert!(runs::find_run(pool, scope, child).await?.is_none());
    assert!(
        runs::find_run_by_idempotency_key(pool, scope, session, &key)
            .await?
            .is_none()
    );
    assert!(matches!(
        find_run_progress(pool, f.id, child).await?,
        RunProgressOutcome::Missing
    ));
    assert!(matches!(
        session_files::list_session_files(pool, scope, session).await?,
        Err(FileRefusal::NotFound)
    ));
    let message = SendRunMessageRequest {
        text: "more".into(),
    };
    assert!(matches!(
        run_messages::enqueue(pool, scope, child, "message", &message).await?,
        run_messages::EnqueueOutcome::NotFound
    ));
    assert!(
        runs::request_run_cancel(pool, scope, child)
            .await?
            .is_none()
    );
    assert_eq!(
        sessions::request_session_deletion(pool, scope, session).await?,
        RequestSessionDeletionOutcome::NotFound
    );
    Ok(())
}

#[tokio::test]
async fn split_rows_survive_retention_while_root_is_open() -> TestResult {
    let Split {
        f,
        root,
        group,
        session,
        ..
    } = split().await?;
    let pool = &f.pool;
    let app = Some(f.id);
    // Both operational runs have aged out before the ledger closes.
    query(
        "UPDATE run SET status='cancelled',lease_owner=NULL,lease_expires_at=NULL,
           finished_at=now()-interval '60 days' WHERE (application_id,execution_root_id)=($1,$2)",
    )
    .bind(f.id.0)
    .bind(root)
    .execute(pool)
    .await?;
    assert_eq!(retention::purge_expired_run_events(pool, app, 10).await?, 2);
    assert_eq!(retention::delete_expired_runs(pool, app, 10).await?, 0);
    query(
        "UPDATE session SET deletion_requested_at=now(),session_file_prefix_pending=true
           WHERE (application_id,id)=($1,$2)",
    )
    .bind(f.id.0)
    .bind(session.0)
    .execute(pool)
    .await?;
    assert!(
        session_files::next_session_file_cleanup(pool, app, None)
            .await?
            .is_none()
    );
    query("UPDATE session SET session_file_prefix_pending=false WHERE (application_id,id)=($1,$2)")
        .bind(f.id.0)
        .bind(session.0)
        .execute(pool)
        .await?;
    assert!(!retention::delete_pending_session_batch(pool, app, 10, 10).await?);
    assert!(query_scalar::<_,bool>(
        "SELECT EXISTS (
             SELECT FROM execution_split g JOIN execution_split_child c
               ON (c.application_id,c.root_id,c.group_id)=(g.application_id,g.root_id,g.id)
             JOIN run r ON (r.application_id,r.execution_root_id,r.execution_node_id)=(c.application_id,c.root_id,c.child_node_id)
             JOIN session s ON (s.application_id,s.id,s.split_owner_node_id)=(r.application_id,r.session_id,g.parent_run_id)
             JOIN execution_root e ON (e.application_id,e.id)=(g.application_id,g.root_id)
             WHERE (g.application_id,g.root_id,g.id,s.id)=($1,$2,$3,$4) AND e.state='open')",
    ).bind(f.id.0).bind(root).bind(group).bind(session.0).fetch_one(pool).await?);
    query("UPDATE execution_root SET state='closed',closed_at=clock_timestamp(),running_since=NULL,human_since=NULL
           WHERE (application_id,id)=($1,$2)")
        .bind(f.id.0).bind(root).execute(pool).await?;
    assert_eq!(retention::delete_expired_runs(pool, app, 10).await?, 1);
    while retention::delete_pending_session_batch(pool, app, 10, 10).await? {}
    assert!(
        !query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT FROM session WHERE (application_id,id)=($1,$2))"
        )
        .bind(f.id.0)
        .bind(session.0)
        .fetch_one(pool)
        .await?
    );
    assert!(
        sessions::find_session_deletion_receipt(pool, f.scope("tenant"), session)
            .await?
            .is_none()
    );
    Ok(())
}
