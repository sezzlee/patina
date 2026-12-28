use super::*;

#[tokio::test]
async fn one_slot_parent_child_grandchild_completes_and_releases_each_permit() -> TestResult {
    use crate::run_messages::{claim, try_claim};
    let (f, parent, [first, second]) = one_slot().await?;
    let holds = async || {
        query_as::<_,(Vec<Uuid>,Vec<Uuid>)>(
        "SELECT ARRAY(SELECT id FROM execution_node WHERE (application_id,root_id)=($1,$2) AND slot_state IS NOT NULL),
                ARRAY(SELECT run_id FROM provider_run_permit WHERE application_id=$1)")
        .bind(f.id.0).bind(parent.run_id.0).fetch_one(&f.pool).await
    };
    let mut owner = parent;
    let mut parked = Vec::new();
    for selector in [&first, &second] {
        let group = start(&f, owner, &[task("next", selector, "go")]).await?;
        assert!(try_claim(&f).await?.is_none());
        assert_eq!(holds().await?, (vec![owner.run_id.0], vec![owner.run_id.0]));
        let call = park(&f, owner, &group, JoinMode::All).await?;
        parked.push((owner, call));
        assert_eq!(holds().await?, (vec![], vec![]));
        owner = claim(&f).await?;
        assert_eq!(owner.run_id, group.children[0].run_id);
    }
    assert_eq!(holds().await?, (vec![owner.run_id.0], vec![owner.run_id.0]));
    succeed(&f, owner, "done").await?;
    for (prior, call) in parked.into_iter().rev() {
        assert_eq!(holds().await?, (vec![], vec![]));
        advance(&f).await?;
        let current = claim(&f).await?;
        assert_eq!(current.run_id, prior.run_id);
        let saved = take_resume(&f.pool, current).await?.ok_or("missing join")?;
        assert_eq!(saved.tool_call_id, call);
        assert_eq!(
            serde_json::from_str::<Value>(&saved.outcome)?["results"][0]["text"],
            "done"
        );
        assert_eq!(
            holds().await?,
            (vec![current.run_id.0], vec![current.run_id.0])
        );
        succeed(&f, current, "done").await?;
    }
    assert_eq!(holds().await?, (vec![], vec![]));
    Ok(())
}

#[tokio::test]
async fn cancelled_parent_ignores_late_child_completion() -> TestResult {
    let (f, parent, targets) = root().await?;
    let group = start(&f, parent, &pair(&targets)[..1]).await?;
    let call = park(&f, parent, &group, JoinMode::All).await?;
    let child = claim_parent(&f).await?;
    request_run_cancel(&f.pool, f.scope("tenant"), parent.run_id)
        .await?
        .ok_or("missing parent")?;
    assert_eq!(
        execution::finish_run(
            &f.pool,
            child,
            Finished::Succeeded(RunResult::Text {
                text: "late".into(),
                citations: vec![]
            })
        )
        .await?,
        FinishState::FenceLost
    );
    finish(&f, child, Finished::Cancelled).await?;
    advance(&f).await?;
    assert!(query_scalar::<_,bool>("SELECT r.status='cancelled' AND c.state='abandoned' AND c.sealed_outcome IS NULL
         AND x.collected_by IS NULL AND NOT EXISTS(SELECT FROM outbox WHERE run_id=r.id AND topic='run.dispatch')
         FROM run r JOIN workflow_call c ON (c.application_id,c.parent_run_id)=(r.application_id,r.id)
         JOIN execution_split_child x ON (x.application_id,x.root_id,x.group_id)=(c.application_id,c.execution_root_id,c.split_group_id)
         WHERE (r.application_id,r.id,c.tool_call_id)=($1,$2,$3)")
        .bind(f.id.0).bind(parent.run_id.0).bind(call).fetch_one(&f.pool).await?);
    Ok(())
}

#[tokio::test]
async fn root_cancel_drains_split_siblings_and_grandchildren_under_late_usage() -> TestResult {
    use super::super::teams::{authorize_agent, settle};
    use patina_store::ledger::{self, provider};
    let (f, parent, targets) = root().await?;
    let id = parent.run_id.0;
    let scope = f.scope("tenant");
    let siblings = start(&f, parent, &pair(&targets)).await?;
    let owners = children(&f, &siblings).await?;
    park(&f, parent, &siblings, JoinMode::All).await?;
    let deeper = start(
        &f,
        owners[0],
        &[
            task("third", &targets[2], "work"),
            task("fourth", &targets[3], "work"),
        ],
    )
    .await?;
    park(&f, owners[0], &deeper, JoinMode::All).await?;
    let active = claim_parent(&f).await?;
    assert!(deeper.children.iter().any(|c| c.run_id == active.run_id));
    let sent = authorize_agent(&f, active, 1).await?;
    assert_eq!(
        provider::dispatch(&f.pool, active, sent).await?,
        Outcome::Applied(())
    );
    let mut tx = f.pool.begin().await?;
    assert_eq!(
        ledger::cancel(&mut tx, scope, id, id).await?,
        Outcome::Applied(())
    );
    tx.commit().await?;
    ledger::drain(&f.pool, scope, id).await?;
    for running in [active, owners[1]] {
        assert!(execution::run_has_cancel_request(&f.pool, running).await?);
        finish(&f, running, Finished::Cancelled).await?;
    }
    assert!(matches!(settle(&f.pool, sent).await?, Outcome::Applied(_)));
    assert!(matches!(settle(&f.pool, sent).await?, Outcome::Replayed(_)));
    for _ in 0..3 {
        ledger::drain(&f.pool, scope, id).await?;
    }
    advance(&f).await?;
    let end:(String,i64,i64,i64,i64)=query_as(
        "SELECT e.state,(SELECT sum(input_tokens+output_tokens)::bigint FROM operator_model_call WHERE (application_id,execution_root_id)=(e.application_id,e.id)),
           (SELECT count(*) FROM run WHERE (application_id,execution_root_id)=($1,$2) AND status='cancelled'),
           (SELECT count(*) FROM execution_node WHERE (application_id,root_id)=($1,$2) AND released_at IS NOT NULL),
           (SELECT count(*) FROM workflow_call WHERE (application_id,execution_root_id)=($1,$2) AND state='abandoned' AND sealed_outcome IS NULL)
         FROM execution_root e
         WHERE (e.application_id,e.id)=($1,$2)")
         .bind(f.id.0).bind(id).fetch_one(&f.pool).await?;
    assert_eq!(end, ("closed".into(), 11, 5, 5, 2));
    Ok(())
}
