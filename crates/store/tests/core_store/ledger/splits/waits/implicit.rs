use super::*;

async fn committed_answer(f: &Fixture, parent: RunFence) -> TestResult<Vec<String>> {
    Ok(query_scalar(
        "SELECT jsonb_build_array(t.first_seq,t.last_seq,t.payload_digest,t.provider,t.model,
            (SELECT jsonb_agg(i.item ORDER BY i.seq) FROM session_history_item i
              WHERE (i.application_id,i.session_id,i.run_id)=(t.application_id,t.session_id,t.run_id)),
            c.items,r.result,e.payload)::text
         FROM run r JOIN session_history_turn t ON (t.application_id,t.session_id,t.run_id,t.fence)=
             (r.application_id,r.session_id,r.id,r.fence)
         JOIN session_history_compaction c ON (c.application_id,c.session_id,c.run_id)=
             (t.application_id,t.session_id,t.run_id)
         JOIN run_event e ON (e.application_id,e.run_id)=(r.application_id,r.id)
         WHERE (r.application_id,r.id,r.fence)=($1,$2,$3) AND r.status='succeeded' AND e.type='run.succeeded'"
    ).bind(f.id.0).bind(parent.run_id.0).bind(parent.fence).fetch_all(&f.pool).await?)
}

async fn assert_no_answer(f: &Fixture, parent: RunFence, ending: Option<&str>) -> TestResult {
    assert!(query_scalar::<_,bool>(
        "SELECT r.result IS NULL AND NOT EXISTS (SELECT FROM run_agent_checkpoint WHERE (application_id,run_id)=($1,$2))
             AND NOT EXISTS (SELECT FROM run_event WHERE (application_id,run_id)=($1,$2) AND type='run.succeeded')
         FROM run r WHERE (r.application_id,r.id)=($1,$2)"
    ).bind(f.id.0).bind(parent.run_id.0).fetch_one(&f.pool).await?);
    let items = query_scalar::<_, String>(
        "SELECT item->'message'->'content'->0->>'text' FROM session_history_item
        WHERE (application_id,run_id)=($1,$2) ORDER BY seq",
    )
    .bind(f.id.0)
    .bind(parent.run_id.0)
    .fetch_all(&f.pool)
    .await?;
    if let Some(note) = ending {
        assert_eq!(items, ["question", "early", note]);
    } else {
        assert!(items.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn parent_answer_waits_for_live_split_children_then_succeeds_with_the_kept_answer()
-> TestResult {
    let (f, parent, targets) = root().await?;
    let [a, b] = pair(&targets);
    start(&f, parent, &[a]).await?;
    let first = claim_parent(&f).await?;
    assert!(matches!(
        split(&f.pool, parent, "other", &[b]).await?,
        Outcome::Applied(_)
    ));
    let second = claim_parent(&f).await?;
    answer_with_history(&f, parent).await?;
    succeed(&f, first, "one").await?;
    advance(&f).await?;
    assert_eq!(snapshot(&f, parent).await?.run.status, RunStatus::Waiting);
    assert!(crate::run_messages::try_claim(&f).await?.is_none());
    assert!(
        query_scalar::<_, bool>(
            "SELECT sealed_state LIKE 'v1.%' AND position('early' in sealed_state)=0
          AND NOT EXISTS (SELECT FROM session_history_turn WHERE (application_id,run_id)=($1,$2))
         FROM run_agent_checkpoint WHERE (application_id,run_id)=($1,$2)"
        )
        .bind(f.id.0)
        .bind(parent.run_id.0)
        .fetch_one(&f.pool)
        .await?
    );
    succeed(&f, second, "two").await?;
    advance(&f).await?;
    let view = snapshot(&f, parent).await?;
    assert_eq!(view.run.status, RunStatus::Succeeded);
    assert_eq!(view.result.ok_or("missing result")?["text"], "early");
    assert_eq!(view.fence, parent.fence);
    let (control, immediate, _) = root().await?;
    answer_with_history(&control, immediate).await?;
    let expected = committed_answer(&control, immediate).await?;
    assert_eq!(expected.len(), 1);
    assert_eq!(committed_answer(&f, parent).await?, expected);
    let uncollected: Vec<String> = query_scalar(
        "SELECT r.result->>'text' FROM execution_split_child x JOIN run r
           ON (r.application_id,r.execution_root_id,r.id)=(x.application_id,x.root_id,x.child_node_id)
         WHERE (x.application_id,x.root_id)=($1,$2) AND x.collected_by IS NULL ORDER BY r.result->>'text'"
    ).bind(f.id.0).bind(parent.run_id.0).fetch_all(&f.pool).await?;
    assert_eq!(uncollected, ["one", "two"]);
    Ok(())
}

#[tokio::test]
async fn implicit_wait_releases_the_slot_and_permits() -> TestResult {
    use crate::run_messages::{claim, try_claim};
    let (f, parent, targets) = one_slot().await?;
    let held = async || {
        query_as::<_,(i64,i64,i64)>(
        "SELECT (SELECT count(*) FROM execution_node WHERE (application_id,root_id)=($1,$2) AND slot_state IS NOT NULL),
                (SELECT count(*) FROM provider_run_permit WHERE application_id=$1),
                (SELECT count(*) FROM attempt a JOIN run r ON r.id=a.run_id
                 WHERE (r.application_id,r.execution_root_id)=($1,$2) AND a.ended_at IS NULL)"
    ).bind(f.id.0).bind(parent.run_id.0).fetch_one(&f.pool).await
    };
    let mut owner = parent;
    for target in &targets {
        let group = start(&f, owner, &[task("next", target, "go")]).await?;
        assert_eq!(held().await?, (1, 1, 1));
        assert!(try_claim(&f).await?.is_none());
        succeed(&f, owner, "kept").await?;
        assert_eq!(held().await?, (0, 0, 0));
        owner = claim(&f).await?;
        assert_eq!(owner.run_id, group.children[0].run_id);
    }
    advance(&f).await?;
    assert_eq!(snapshot(&f, parent).await?.run.status, RunStatus::Waiting);
    succeed(&f, owner, "leaf").await?;
    advance(&f).await?;
    advance(&f).await?;
    assert_eq!(held().await?, (0, 0, 0));
    assert_eq!(snapshot(&f, parent).await?.run.status, RunStatus::Succeeded);
    Ok(())
}

#[tokio::test]
async fn implicit_wait_succeeds_when_children_fail_or_are_cancelled() -> TestResult {
    let (f, parent, targets) = root().await?;
    let group = start(&f, parent, &pair(&targets)).await?;
    let runs = children(&f, &group).await?;
    succeed(&f, parent, "kept").await?;
    finish(
        &f,
        runs[0],
        Finished::Failed(RunFailure {
            code: FailureCode::Internal,
            message: "child failed".into(),
            reason: None,
        }),
    )
    .await?;
    advance(&f).await?;
    assert_eq!(snapshot(&f, parent).await?.run.status, RunStatus::Waiting);
    finish(&f, runs[1], Finished::Cancelled).await?;
    advance(&f).await?;
    let view = snapshot(&f, parent).await?;
    assert_eq!(view.run.status, RunStatus::Succeeded);
    assert_eq!(view.result, Some(json!({"kind":"text","text":"kept"})));
    Ok(())
}

#[tokio::test]
async fn implicit_wait_child_attention_makes_parent_need_attention() -> TestResult {
    let (f, parent, _) = waiting_parent().await?;
    finish(&f, claim_parent(&f).await?, Finished::NeedsAttention).await?;
    advance(&f).await?;
    let view = snapshot(&f, parent).await?;
    assert_eq!(view.run.status, RunStatus::NeedsAttention);
    assert_eq!(view.attention.as_deref(), Some("recovery_unsupported"));
    assert_no_answer(&f, parent, None).await
}

#[tokio::test]
async fn implicit_wait_cancel_keeps_history_without_publishing_the_answer_and_cancels_children()
-> TestResult {
    for through_root in [false, true] {
        let (f, parent, child) = waiting_parent().await?;
        let scope = f.scope("tenant");
        if through_root {
            let mut tx = f.pool.begin().await?;
            assert_eq!(
                ledger::cancel(&mut tx, scope, parent.run_id.0, parent.run_id.0).await?,
                Outcome::Applied(())
            );
            tx.commit().await?;
        } else {
            request_run_cancel(&f.pool, scope, parent.run_id)
                .await?
                .ok_or("missing parent")?;
        }
        ledger::drain(&f.pool, scope, parent.run_id.0).await?;
        advance(&f).await?;
        assert_eq!(snapshot(&f, parent).await?.run.status, RunStatus::Cancelled);
        assert!(
            query_scalar::<_, bool>(
                "SELECT status='cancelled' FROM run WHERE (application_id,id)=($1,$2)"
            )
            .bind(f.id.0)
            .bind(child.0)
            .fetch_one(&f.pool)
            .await?
        );
        assert_no_answer(
            &f,
            parent,
            Some("This turn ended without an answer: the run was cancelled."),
        )
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn implicit_wait_deadline_fails_parent_and_cancels_children() -> TestResult {
    let (f, parent, targets) = root().await?;
    start(&f, parent, &pair(&targets)[..1]).await?;
    let nested = claim_parent(&f).await?;
    let group = start(&f, nested, &pair(&targets)[1..]).await?;
    succeed(&f, nested, "nested answer").await?;
    answer_with_history(&f, parent).await?;
    assert_eq!(snapshot(&f, parent).await?.run.status, RunStatus::Waiting);
    query("UPDATE execution_root SET execution_used_us=execution_limit_us WHERE (application_id,id)=($1,$2)")
        .bind(f.id.0).bind(parent.run_id.0).execute(&f.pool).await?;
    execution::recover_expired_runs(&f.pool, Some(f.id)).await?;
    advance(&f).await?;
    let view = snapshot(&f, parent).await?;
    assert_eq!(view.run.status, RunStatus::Failed);
    assert_eq!(view.failure_code.as_deref(), Some("resource_exhausted"));
    assert_eq!(view.failure_reason.as_deref(), Some("execution"));
    assert!(query_scalar::<_, bool>(
        "SELECT status='failed' AND failure_code='resource_exhausted' AND failure_reason='execution'
         FROM run WHERE (application_id,id)=($1,$2)"
    ).bind(f.id.0).bind(nested.run_id.0).fetch_one(&f.pool).await?);
    assert!(
        query_scalar::<_, bool>(
            "SELECT status='cancelled' FROM run WHERE (application_id,id)=($1,$2)"
        )
        .bind(f.id.0)
        .bind(group.children[0].run_id.0)
        .fetch_one(&f.pool)
        .await?
    );
    assert_no_answer(&f, nested, None).await?;
    assert_no_answer(
        &f,
        parent,
        Some("This turn ended without an answer: the run failed."),
    )
    .await
}

#[tokio::test]
async fn implicit_wait_survives_parent_lease_loss_and_completes_once() -> TestResult {
    let (f, parent, _) = waiting_parent().await?;
    assert_eq!(
        execution::release_for_recovery(&f.pool, parent).await?,
        execution::LeaseState::FenceLost
    );
    assert_eq!(
        execution::recover_expired_runs(&f.pool, Some(f.id)).await?,
        0
    );
    assert_eq!(
        execution::finish_run(&f.pool, parent, Finished::Cancelled).await?,
        FinishState::FenceLost
    );
    succeed(&f, claim_parent(&f).await?, "done").await?;
    tokio::try_join!(advance(&f), advance(&f))?;
    answer_with_history(&f, parent).await?;
    advance(&f).await?;
    assert_eq!(committed_answer(&f, parent).await?.len(), 1);
    assert!(query_scalar::<_,bool>("SELECT NOT EXISTS(SELECT FROM run_agent_checkpoint WHERE (application_id,run_id)=($1,$2))
        AND NOT EXISTS(SELECT FROM outbox WHERE run_id=r.id AND topic='run.dispatch')
        AND (SELECT count(*) FROM attempt WHERE run_id=r.id)=1
        FROM run r WHERE (application_id,id)=($1,$2)")
        .bind(f.id.0).bind(parent.run_id.0).fetch_one(&f.pool).await?);
    Ok(())
}

#[tokio::test]
async fn parent_answer_without_live_children_finishes_immediately() -> TestResult {
    for already_finished in [false, true] {
        let (f, parent, targets) = root().await?;
        if already_finished {
            start(&f, parent, &pair(&targets)[..1]).await?;
            succeed(&f, claim_parent(&f).await?, "done").await?;
        }
        answer_with_history(&f, parent).await?;
        assert_eq!(snapshot(&f, parent).await?.run.status, RunStatus::Succeeded);
        assert_eq!(committed_answer(&f, parent).await?.len(), 1);
    }
    Ok(())
}

#[tokio::test]
async fn implicit_wait_is_reported_as_waiting_in_the_run_snapshot() -> TestResult {
    let (f, parent, _) = waiting_parent().await?;
    let view = snapshot(&f, parent).await?;
    assert_eq!(view.run.status, RunStatus::Waiting);
    assert!(
        view.result.is_none()
            && view.finished_at.is_none()
            && view.lease_owner.is_none()
            && view.lease_expires_at.is_none()
    );
    assert_eq!(
        view.coordination_wait.map(|r| r.0),
        Some(patina_contracts::v1::WaitReason::Children)
    );
    assert!(!view.waiting_for_box);
    let details = ledger::resource_snapshot(
        &f.pool,
        ledger::Reader::Actor(f.scope("tenant")),
        parent.run_id.0,
        None,
    )
    .await?
    .ok_or("missing resources")?;
    assert_eq!(details.resources.wait_reason.as_deref(), Some("children"));
    let event:Value=query_scalar("SELECT payload FROM run_event WHERE (application_id,run_id,seq)=($1,$2,$3) AND type='status.changed'")
        .bind(f.id.0).bind(parent.run_id.0).bind(view.last_event_seq).fetch_one(&f.pool).await?;
    assert_eq!(event["status"], "waiting");
    assert_eq!(event["waitReason"], "children");
    Ok(())
}
