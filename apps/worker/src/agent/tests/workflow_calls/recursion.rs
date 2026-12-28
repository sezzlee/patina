use super::*;

#[tokio::test]
async fn workflow_depth_and_authority_refusals_leave_no_child_and_cancellation_stops_it()
-> TestResult {
    use patina_store::mcp_tasks::{Destination, Parked, park_call};
    for (depth, allowed) in [(0, true), (2, false), (2, true)] {
        let (f, session) = coordinated_quote(depth, allowed).await?;
        f.submit(session, 60000).await?;
        let parent = f.claim().await?;
        let (snapshot, targets) = patina_store::workflows::workflow_targets(&f.pool, parent.fence)
            .await?
            .ok_or("missing snapshot")?;
        let outcome = park_call(
            &f.pool,
            parent.fence,
            uuid::Uuid::now_v7(),
            "checkpoint",
            Destination::Workflow {
                snapshot,
                index: 0,
                digest: targets[0]["digest"]
                    .as_str()
                    .ok_or("missing workflow digest")?,
                input: &json!({}),
            },
        )
        .await?;
        if depth == 0 || !allowed {
            assert!(matches!(outcome, Parked::WorkflowRefused(_)));
            let counts:(i64,i64,i64)=sqlx::query_as("SELECT (SELECT count(*) FROM workflow WHERE application_id=$1),
                (SELECT count(*) FROM run_agent_checkpoint WHERE application_id=$1),consumed FROM execution_counter
                WHERE (application_id,node_id,dimension)=($1,$2,'workflow_calls')").bind(f.app.0).bind(parent.fence.run_id.0).fetch_one(&f.pool).await?;
            assert_eq!(counts, (0, 0, 0));
        } else {
            assert_eq!(outcome, Parked::Parked);
            patina_store::runs::request_run_cancel(&f.pool, f.scope(), parent.fence.run_id).await?;
            advance_due_workflows(&f.pool, Some(f.app), chrono::Utc::now(), 10, Duration::ZERO)
                .await?;
            let stopped:bool=sqlx::query_scalar("SELECT w.status='cancelled' AND c.state='abandoned' FROM workflow w JOIN workflow_call c
                ON (w.application_id,w.id)=(c.application_id,c.child_workflow_id) WHERE w.application_id=$1").bind(f.app.0).fetch_one(&f.pool).await?;
            assert!(stopped);
        }
    }
    Ok(())
}

#[tokio::test]
async fn workflow_refuses_an_ancestor_revision_before_park() -> TestResult {
    use patina_store::ledger::{Outcome, Spawn, SpawnLimits, SpawnParent, Work, spawn_batch};
    let (f, _) = coordinated_quote(2, true).await?;
    let (entry, agent) = publish_review_cycle(&f).await?;
    for cyclic in [true, false] {
        let selector = serde_json::from_value(if cyclic {
            json!({"type":"catalog","id":entry,"version":2})
        } else {
            json!({"type":"inline","definition":agent["definition"]})
        })?;
        let CreateSessionOutcome::Created(session) =
            create_agent_session(&f.pool, f.scope(), &selector, None).await?
        else {
            return Err("session refused".into());
        };
        sqlx::query("UPDATE profile_revision p SET settings=settings || jsonb_build_object('callTargets',
              jsonb_build_array(x.manifest#>>'{targets,0,digest}',x.manifest#>>'{targets,0,targets,step,agent,digest}'))
            FROM session s JOIN execution_snapshot x ON (x.application_id,x.id)=(s.application_id,s.snapshot_id)
            WHERE (s.application_id,s.id)=($1,$2) AND p.profile_id=s.profile_id AND p.revision=1")
            .bind(f.app.0).bind(session.id.0).execute(&f.pool).await?;
        f.submit(session.id, 60000).await?;
        let parent = f.claim().await?;
        let (snapshot, targets) = patina_store::workflows::workflow_targets(&f.pool, parent.fence)
            .await?
            .ok_or("missing snapshot")?;
        let digest = targets[0]["digest"].as_str().ok_or("missing digest")?;
        if cyclic {
            let request = Spawn {
                key: "review",
                work: Work::WorkflowCall {
                    snapshot,
                    index: 0,
                    digest,
                },
                input: &json!({}),
                restrictions: &patina_runtime::authority::Restrictions::default(),
                limits: SpawnLimits::default(),
            };
            let mut tx = f.pool.begin().await?;
            let outcome = spawn_batch(
                &mut tx,
                f.scope(),
                parent.fence.run_id.0,
                SpawnParent::Run(parent.fence),
                &[request],
            )
            .await?;
            tx.commit().await?;
            assert_eq!(outcome, Outcome::CallCycle);
            let children: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM execution_node WHERE application_id=$1 AND parent_id=$2",
            )
            .bind(f.app.0)
            .bind(parent.fence.run_id.0)
            .fetch_one(&f.pool)
            .await?;
            assert_eq!(children, 0);
            patina_store::execution::finish_run(
                &f.pool,
                parent.fence,
                patina_store::execution::Finished::Cancelled,
            )
            .await?;
        } else {
            use patina_store::mcp_tasks::{Destination, Parked, park_call};
            assert_eq!(
                park_call(
                    &f.pool,
                    parent.fence,
                    uuid::Uuid::now_v7(),
                    "checkpoint",
                    Destination::Workflow {
                        snapshot,
                        index: 0,
                        digest,
                        input: &json!({})
                    }
                )
                .await?,
                Parked::Parked
            );
            verify_revocation_after_first_step(&f).await?;
        }
    }
    Ok(())
}

async fn verify_revocation_after_first_step(f: &Fixture) -> TestResult {
    advance_due_workflows(&f.pool, Some(f.app), chrono::Utc::now(), 10, Duration::ZERO).await?;
    let child = f.claim().await?;
    assert!(child.workflow_id.is_some());
    assert_eq!(child.input["text"], "Read");
    patina_store::execution::finish_run(
        &f.pool,
        child.fence,
        patina_store::execution::Finished::Succeeded(patina_contracts::v1::RunResult::Text {
            text: "done".into(),
            citations: vec![],
        }),
    )
    .await?;
    sqlx::query("DELETE FROM application_profile WHERE application_id=$1 AND profile_id=$2")
        .bind(f.app.0)
        .bind(&f.profile.0)
        .execute(&f.pool)
        .await?;
    advance_due_workflows(&f.pool, Some(f.app), chrono::Utc::now(), 10, Duration::ZERO).await?;
    let stopped:bool=sqlx::query_scalar("SELECT w.status='cancelled' AND 1=(
                SELECT count(*) FROM run WHERE application_id=w.application_id AND workflow_id=w.id) FROM workflow w WHERE w.application_id=$1")
                .bind(f.app.0).fetch_one(&f.pool).await?;
    assert!(stopped);
    Ok(())
}
