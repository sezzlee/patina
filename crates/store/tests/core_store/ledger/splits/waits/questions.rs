use super::*;

#[tokio::test]
async fn grandchild_question_is_scoped_to_the_visible_owner_and_its_deadline() -> TestResult {
    use patina_contracts::v1::{AnswerRunInputRequest, ChildInputOrigin, QuestionAnswer};
    use patina_store::run_inputs::{self, Decided};
    let (f, parent, [first, second]) = asking_tree().await?;
    let scope = f.scope("tenant");
    let branch = start(&f, parent, &[task("branch", &first, "go")]).await?;
    park(&f, parent, &branch, JoinMode::All).await?;
    let middle = claim_parent(&f).await?;
    let group = start(
        &f,
        middle,
        &[task("alias", &second, "one"), task("alias", &second, "two")],
    )
    .await?;
    park(&f, middle, &group, JoinMode::All).await?;
    let leaf = children(&f, &group).await?[1];
    ask(&f, leaf).await?;
    let view = snapshot(&f, parent).await?;
    let [pending] = view.pending_inputs.as_slice() else {
        return Err("expected one question".into());
    };
    let origin = ChildInputOrigin {
        agent: "second".into(),
        task_index: 1,
    };
    assert_eq!(pending.origin.as_ref(), Some(&origin));
    let id = pending.input_id;
    let detail = run_inputs::detail(&f.pool, scope, parent.run_id, id)
        .await?
        .ok_or("missing question")?;
    assert_eq!(detail.run_id, parent.run_id);
    assert_eq!(detail.origin, Some(origin));
    assert!(
        query_scalar::<_, bool>(
            "SELECT wall_deadline_at=$3::text::timestamptz FROM execution_root
        WHERE (application_id,id)=($1,$2)"
        )
        .bind(f.id.0)
        .bind(parent.run_id.0)
        .bind(&detail.expires_at)
        .fetch_one(&f.pool)
        .await?
    );
    crate::run_messages::queue(&f).await?;
    let unrelated = claim_parent(&f).await?;
    let other = Fixture::new(4, None).await?;
    let reply = AnswerRunInputRequest::Answer {
        value: QuestionAnswer::Single("Paris".into()),
    };
    for hidden in [middle, leaf] {
        assert!(find_run(&f.pool, scope, hidden.run_id).await?.is_none());
    }
    for (actor, run) in [
        (scope, middle.run_id),
        (scope, leaf.run_id),
        (scope, unrelated.run_id),
        (other.scope("tenant"), parent.run_id),
        (f.scope("elsewhere"), parent.run_id),
    ] {
        assert!(run_inputs::detail(&f.pool, actor, run, id).await?.is_none());
        assert_eq!(
            run_inputs::answer(&f.pool, actor, run, id, &reply).await?,
            Decided::NotFound
        );
    }
    Ok(())
}

#[tokio::test]
async fn cancelling_asking_child_closes_the_input_and_delivers_a_cancelled_join() -> TestResult {
    use patina_contracts::v1::InputState;
    use patina_store::run_inputs;
    let (f, parent, [first, _]) = asking_tree().await?;
    let group = start(&f, parent, &[task("alias", &first, "one")]).await?;
    let call = park(&f, parent, &group, JoinMode::All).await?;
    let child = claim_parent(&f).await?;
    ask(&f, child).await?;
    let id = snapshot(&f, parent).await?.pending_inputs[0].input_id;
    let scope = f.scope("tenant");
    let mut tx = f.pool.begin().await?;
    assert_eq!(
        ledger::cancel(&mut tx, scope, parent.run_id.0, child.run_id.0).await?,
        Outcome::Applied(())
    );
    tx.commit().await?;
    ledger::drain(&f.pool, scope, parent.run_id.0).await?;
    let detail = run_inputs::detail(&f.pool, scope, parent.run_id, id)
        .await?
        .ok_or("missing receipt")?;
    assert_eq!(detail.state, InputState::Closed);
    assert!(snapshot(&f, parent).await?.pending_inputs.is_empty());
    let (_, result) = resume(&f, parent, call).await?;
    assert_eq!(result["results"][0]["status"], "cancelled");
    Ok(())
}

#[tokio::test]
async fn cancelling_implicit_owner_closes_child_question_before_draining() -> TestResult {
    use patina_contracts::v1::{InputResolution, InputState};
    use patina_store::run_inputs;
    let (f, parent, [first, _]) = asking_tree().await?;
    start(&f, parent, &[task("alias", &first, "one")]).await?;
    succeed(&f, parent, "held").await?;
    let child = claim_parent(&f).await?;
    ask(&f, child).await?;
    advance(&f).await?;
    let view = snapshot(&f, parent).await?;
    assert_eq!(view.run.status, RunStatus::Waiting);
    let id = view.pending_inputs[0].input_id;
    let scope = f.scope("tenant");
    let cancelled = request_run_cancel(&f.pool, scope, parent.run_id)
        .await?
        .ok_or("missing owner")?;
    assert!(cancelled.pending_inputs.is_empty());
    let detail = run_inputs::detail(&f.pool, scope, parent.run_id, id)
        .await?
        .ok_or("missing closed input")?;
    assert_eq!(detail.state, InputState::Closed);
    let receipt = detail.receipt.ok_or("missing receipt")?;
    assert_eq!(receipt.run_id, parent.run_id);
    assert_eq!(receipt.resolution, InputResolution::RunCancelled);
    ledger::drain(&f.pool, scope, parent.run_id.0).await?;
    assert_eq!(snapshot(&f, parent).await?.run.status, RunStatus::Cancelled);
    Ok(())
}

async fn asking_tree() -> TestResult<(Fixture, RunFence, [super::AgentSelector; 2])> {
    let f = Fixture::new(8, None).await?;
    let (first, a) = super::agent(&f, "first", 1).await?;
    let (second, b) = super::agent(&f, "second", 1).await?;
    super::allow(&f, &[a, b]).await?;
    query("UPDATE profile_revision p SET settings=settings || $3 FROM application_profile a
           WHERE (a.application_id,a.profile_id)=($1,$2) AND p.profile_id=a.profile_id AND p.revision=1")
        .bind(f.id.0).bind(&f.profile.0).bind(json!({"askUser":true})).execute(&f.pool).await?;
    query("UPDATE application SET root_wall_limit_us=120000000 WHERE id=$1")
        .bind(f.id.0)
        .execute(&f.pool)
        .await?;
    crate::run_messages::queue(&f).await?;
    let parent = claim_parent(&f).await?;
    Ok((f, parent, [first, second]))
}
