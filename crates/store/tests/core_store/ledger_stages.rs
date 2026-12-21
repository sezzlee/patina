use super::super::{
    advance,
    splits::{self, waits},
};
use super::*;
use ledger::{
    Outcome as Admission,
    splits::{Join, JoinMode, SplitGroup, join_by_key, split},
};
use patina_contracts::RunStatus;
use patina_runtime::workflow::plan::Position;
use patina_store::mcp_tasks::take_resume;

pub(super) async fn view(f: &Fixture, run: RunFence) -> TestResult<plans::Evaluation> {
    let mut tx = f.pool.begin().await?;
    let Admission::Applied(view) = plans::evaluate(&mut tx, f.scope("tenant"), run).await? else {
        return Err("evaluation refused".into());
    };
    tx.commit().await?;
    Ok(view)
}

pub(super) fn next(base: i64, text: &str) -> Change {
    let mut input = change(base, text);
    input.started_stages = 1;
    input.remaining.stages[0].id = "later".into();
    input.remaining.stages[0].tasks[0].id = "review".into();
    input
}

async fn finish_tree(f: &Fixture, run: RunFence) -> TestResult {
    ledger::drain(&f.pool, f.scope("tenant"), run.run_id.0).await?;
    cleanup(f, run).await
}

pub(super) async fn text(f: &Fixture, run: RunFence) -> TestResult<String> {
    Ok(
        query_scalar("SELECT input->>'text' FROM run WHERE (application_id,id)=($1,$2)")
            .bind(f.id.0)
            .bind(run.run_id.0)
            .fetch_one(&f.pool)
            .await?,
    )
}

#[tokio::test]
async fn restart_selects_only_the_active_revision_and_omits_removed_work() -> TestResult {
    guarded(async move |f| {
        let owner = owner(&f).await?;
        let mut old = reservations::pair(0);
        old.remaining
            .stages
            .extend(next(0, "removed stage").remaining.stages);
        accept(&f, owner, old).await?;
        accept(&f, owner, change(1, "replacement")).await?;
        execution::release_for_recovery(&f.pool, owner).await?;
        execution::recover_expired_runs(&f.pool, Some(f.id)).await?;
        let current = claim_parent(&f).await?;
        assert_eq!(current.run_id, owner.run_id);
        assert!(current.fence > owner.fence);
        let before = splits::state(&f).await?;
        for (base, stage) in [(1, "research"), (2, "later")] {
            assert_eq!(start(&f, current, base, stage).await?, Admission::Conflict);
        }
        let active = view(&f, current).await?;
        assert_eq!(active.revision, 2);
        assert_eq!(active.progress.position, Position::Ready("research".into()));
        assert_eq!(splits::state(&f).await?, before);
        let group = admitted(&f, current, 2, "research").await?;
        assert_eq!(group.children.len(), 1);
        let child = claim_parent(&f).await?;
        assert_eq!(child.run_id, group.children[0].run_id);
        assert_eq!(text(&f, child).await?, "replacement");
        waits::succeed(&f, child, "done").await?;
        assert_eq!(
            view(&f, current).await?.progress.position,
            Position::Complete
        );
        ledger::drain(&f.pool, f.scope("tenant"), current.run_id.0).await?;
        waits::succeed(&f, current, "answer").await?;
        let events =
            patina_store::events::list_run_events(&f.pool, f.id, current.run_id, 0, 100).await?;
        let plans: Vec<_> = events
            .iter()
            .filter(|e| e.r#type.starts_with("plan."))
            .collect();
        assert_eq!(
            plans.iter().map(|e| e.r#type.as_str()).collect::<Vec<_>>(),
            [
                "plan.created",
                "plan.amended",
                "plan.stage.started",
                "plan.step.completed",
                "plan.completed"
            ]
        );
        assert_eq!(plans[1].payload["reservedBefore"], 3);
        assert_eq!(plans[1].payload["reservedAfter"], 1);
        assert_eq!(plans[2].payload["groupId"], json!(group.id));
        assert_eq!(plans[4].payload["lastSuccessfulRevision"], 2);
        assert_eq!(
            events.last().ok_or("missing terminal event")?.r#type,
            "run.succeeded"
        );
        for e in plans {
            assert!(!e.payload.to_string().contains("replacement"));
            patina_contracts::v1::RunEvent::from_payload(
                e.run_id,
                e.seq,
                e.created_at.to_rfc3339(),
                &e.r#type,
                e.payload.clone(),
            )?;
        }
        close_root(&f, current).await
    })
    .await
}

#[tokio::test]
async fn queued_stage_is_frozen_and_direct_splits_cannot_claim_its_key() -> TestResult {
    guarded(async move |f| {
        let (run, target) = reservations::tree(&f, 8, 4, 12).await?;
        let receipt = accept(&f, run, change(0, "original")).await?;
        let logical: Uuid = query_scalar(
            "SELECT logical_work_id FROM execution_plan_step
             WHERE (application_id,root_id,plan_id,step_id)=($1,$2,$3,'research')",
        )
        .bind(f.id.0)
        .bind(run.run_id.0)
        .bind(receipt.plan_id)
        .fetch_one(&f.pool)
        .await?;
        let key = format!("plan_{}", logical.simple());
        assert_eq!(
            split(
                &f.pool,
                run,
                &key,
                &[splits::task("reader", &target, "substitute")]
            )
            .await?,
            Admission::Conflict
        );
        let group = admitted(&f, run, 1, "research").await?;
        assert_eq!(group.key, key);
        let mut overwrite = change(1, "rewritten");
        overwrite.started_stages = 1;
        assert!(matches!(
            submit(&f, run, overwrite).await?,
            Outcome::Invalid(PlanError::FrozenId(_))
        ));
        let second = accept(&f, run, next(1, "future")).await?;
        assert_eq!(second.started_stages, 1);
        let active = view(&f, run).await?;
        assert_eq!(
            active.progress.position,
            Position::Waiting("research".into())
        );
        assert_eq!(active.plan.remaining().len(), 1);
        let [attempt] = active.attempts.as_slice() else {
            return Err("expected one attempt".into());
        };
        assert_eq!(attempt.status, RunStatus::Queued);
        assert_eq!(attempt.started_revision, 1);
        assert_eq!(attempt.step_id, "read");
        assert_eq!(attempt.child_node_id, group.children[0].node_id);
        assert_eq!(attempt.group_id, group.id);
        assert_eq!(start(&f, run, 2, "later").await?, Admission::Busy);
        assert_eq!(
            start(&f, run, 1, "research").await?,
            Admission::Replayed(group)
        );
        let child = claim_parent(&f).await?;
        assert_eq!(text(&f, child).await?, "original");
        waits::succeed(&f, child, "done").await?;
        assert_eq!(
            view(&f, run).await?.progress.position,
            Position::Ready("later".into())
        );
        finish_tree(&f, run).await
    })
    .await
}

#[tokio::test]
async fn amendment_racing_stage_start_has_one_winner_even_without_a_revision_bump() -> TestResult {
    guarded(async move |f| {
        let run = owner(&f).await?;
        accept(&f, run, change(0, "first")).await?;
        let (stage, change_result) = tokio::try_join!(
            start(&f, run, 1, "research"),
            submit(&f, run, change(1, "second"))
        )?;
        let expected = match (stage, change_result) {
            (Admission::Applied(_), Outcome::FrontierChanged { started_stages: 1 }) => "first",
            (Admission::Conflict, Outcome::Applied(receipt)) => {
                admitted(&f, run, receipt.revision, "research").await?;
                "second"
            }
            other => return Err(format!("unexpected race outcome {other:?}").into()),
        };
        let before = splits::state(&f).await?;
        let active = view(&f, run).await?;
        assert_eq!(active.attempts.len(), 1);
        assert!(matches!(
            submit(&f, run, change(active.revision, "stale")).await?,
            Outcome::FrontierChanged { started_stages: 1 }
        ));
        assert_eq!(splits::state(&f).await?, before);
        let child = claim_parent(&f).await?;
        assert_eq!(text(&f, child).await?, expected);
        waits::succeed(&f, child, "ok").await?;
        finish_tree(&f, run).await
    })
    .await
}

#[tokio::test]
async fn lost_start_response_replays_one_group_and_attempt_set_after_reclaim() -> TestResult {
    guarded(async move |f| {
        let run = owner(&f).await?;
        let input = change(0, "one");
        let operation_key = input.operation_key;
        let original = accept(&f, run, input).await?;
        let group = admitted(&f, run, 1, "research").await?;
        execution::release_for_recovery(&f.pool, run).await?;
        assert_eq!(start(&f, run, 1, "research").await?, Admission::FenceLost);
        execution::recover_expired_runs(&f.pool, Some(f.id)).await?;
        let a = claim_parent(&f).await?;
        let b = claim_parent(&f).await?;
        let (owner, child) = if a.run_id == run.run_id {
            (a, b)
        } else {
            (b, a)
        };
        assert_eq!(owner.run_id, run.run_id);
        assert_eq!(child.run_id, group.children[0].run_id);
        assert!(owner.fence > run.fence);
        let before = splits::state(&f).await?;
        assert_eq!(
            start(&f, owner, 1, "research").await?,
            Admission::Replayed(group)
        );
        let retry = Change {
            operation_key,
            ..change(0, "one")
        };
        assert!(
            matches!(submit(&f, owner, retry).await?, Outcome::Replayed(saved) if saved == original)
        );
        assert_eq!(splits::state(&f).await?, before);
        let active = view(&f, owner).await?;
        assert_eq!(active.attempts.len(), 1);
        assert_eq!(active.attempts[0].child_node_id, child.run_id.0);
        waits::succeed(&f, child, "ok").await?;
        finish_tree(&f, owner).await
    })
    .await
}

async fn pending(f: &Fixture, run: RunFence, group: &SplitGroup) -> TestResult {
    assert!(
        matches!(join_by_key(&f.pool, run, &group.key).await?, Admission::Applied(Join::Pending(id)) if id == group.id)
    );
    Ok(())
}

#[tokio::test]
async fn amendment_after_any_preserves_running_sibling_and_sealed_collection() -> TestResult {
    guarded(async move |f| {
        let (run, _) = reservations::tree(&f, 8, 4, 12).await?;
        accept(&f, run, reservations::pair(0)).await?;
        let group = admitted(&f, run, 1, "research").await?;
        let children = waits::children(&f, &group).await?;
        let before = view(&f, run).await?;
        waits::succeed(&f, children[0], "first").await?;
        pending(&f, run, &group).await?;
        let call = waits::park(&f, run, &group, JoinMode::Any).await?;
        tokio::try_join!(advance(&f), advance(&f))?;
        let (owner, answer) = waits::resume(&f, run, call).await?;
        assert_eq!(answer["remaining"], 1);
        assert_eq!(answer["results"][0]["text"], "first");
        let sealed = async || {
            query_scalar::<_, String>(
                "SELECT sealed_outcome FROM workflow_call
             WHERE (application_id,parent_run_id,tool_call_id)=($1,$2,$3) AND state='consumed'",
            )
            .bind(f.id.0)
            .bind(owner.run_id.0)
            .bind(call)
            .fetch_one(&f.pool)
            .await
        };
        let original = sealed().await?;
        let generation: Uuid = query_scalar(
            "SELECT wait_generation FROM workflow_call
            WHERE (application_id,parent_run_id,tool_call_id)=($1,$2,$3)",
        )
        .bind(f.id.0)
        .bind(owner.run_id.0)
        .bind(call)
        .fetch_one(&f.pool)
        .await?;
        let input = next(1, "new work");
        let operation_key = input.operation_key;
        let amendment = accept(&f, owner, input).await?;
        assert_eq!(sealed().await?, original);
        let active = view(&f, owner).await?;
        assert_eq!(active.attempts.len(), 2);
        for (prior, now) in before.attempts.iter().zip(&active.attempts) {
            assert_eq!(prior.logical_work_id, now.logical_work_id);
            assert_eq!(prior.child_node_id, now.child_node_id);
            assert_eq!(now.started_revision, 1);
        }
        assert_eq!(active.attempts[0].collected_by, Some(call));
        assert_eq!(active.attempts[0].collection_generation, Some(generation));
        assert_eq!(active.attempts[1].status, RunStatus::Running);
        assert!(active.attempts[1].collected_by.is_none());
        assert_eq!(start(&f, owner, 2, "later").await?, Admission::Busy);
        pending(&f, owner, &group).await?;
        let second = waits::park(&f, owner, &group, JoinMode::All).await?;
        assert_eq!(
            waits::frozen(&f, owner, second).await?,
            [children[1].run_id.0]
        );
        waits::succeed(&f, children[1], "second").await?;
        let (owner, answer) = waits::resume(&f, owner, second).await?;
        assert_eq!(
            answer,
            json!({"key":group.key,"remaining":0,
            "results":[{"index":1,"agent":"reader","status":"succeeded","text":"second"}]})
        );
        assert!(take_resume(&f.pool, owner).await?.is_none());
        execution::release_for_recovery(&f.pool, owner).await?;
        assert_eq!(execution::recover_expired_runs(&f.pool, Some(f.id)).await?, 1);
        let owner = claim_parent(&f).await?;
        let replay = take_resume(&f.pool, owner).await?.ok_or("missing second resume")?;
        assert_eq!(replay.tool_call_id, second);
        assert_eq!(serde_json::from_str::<Value>(&replay.outcome)?, answer);
        assert!(matches!(
            join_by_key(&f.pool, owner, &group.key).await?,
            Admission::Applied(Join::Empty(_))
        ));
        let later = admitted(&f, owner, 2, "later").await?;
        assert_ne!(later.id, group.id);
        let retry = Change {
            operation_key,
            ..next(1, "new work")
        };
        assert!(
            matches!(submit(&f, owner, retry).await?, Outcome::Replayed(saved) if saved == amendment)
        );
        let child = claim_parent(&f).await?;
        assert_eq!(text(&f, child).await?, "new work");
        waits::succeed(&f, child, "done").await?;
        assert_eq!(view(&f, owner).await?.progress.position, Position::Complete);
        finish_tree(&f, owner).await
    })
    .await
}

pub(super) enum Enclosing {
    Team(Uuid),
    Workflow(patina_contracts::WorkflowId),
}

async fn child_question(
    f: &Fixture,
    owner: RunFence,
    child: RunFence,
    enclosing: Enclosing,
) -> TestResult<RunFence> {
    use patina_contracts::v1::{AnswerRunInputRequest, QuestionAnswer, WorkflowEventBody};
    use patina_store::{
        run_inputs::{self, Decided},
        teams, workflows,
    };
    let scope = f.scope("tenant");
    waits::ask(f, child).await?;
    let (root, id) = match enclosing {
        Enclosing::Team(team) => {
            let detail = teams::get(&f.pool, scope, team)
                .await?
                .ok_or("missing team")?;
            let active = detail.members.iter().filter_map(|m| m.active_run.as_ref());
            let turn = active
                .clone()
                .find(|r| r.run_id == owner.run_id)
                .ok_or("missing owner")?;
            assert!(
                active
                    .filter(|r| r.run_id != owner.run_id)
                    .all(|r| r.pending_inputs.is_empty())
            );
            (owner.run_id.0, turn.pending_inputs[0].input_id)
        }
        Enclosing::Workflow(workflow) => {
            let page = workflows::list_workflow_invocations(&f.pool, scope, workflow, 0, 10)
                .await?
                .ok_or("missing invocation")?;
            let step = &page.invocations[0];
            assert_eq!(step.run_id, Some(owner.run_id));
            let id = step.pending_inputs[0].input_id;
            let page = workflows::list_workflow_events(&f.pool, scope, workflow, 0, 100)
                .await?
                .ok_or("missing events")?;
            assert!(page.events.iter().any(|e|matches!(&e.body,WorkflowEventBody::PlanStageStarted{path,run_id,owner_node_id,stage_id,..}
                if path==&step.path && *run_id==owner.run_id && *owner_node_id==owner.run_id.0 && stage_id=="research")));
            assert!(page.events.iter().any(
                |e| matches!(&e.body,WorkflowEventBody::InputRequested{path,run_id,input_id,..}
                if path==&step.path && *run_id==owner.run_id && *input_id==id)
            ));
            (workflow.0, id)
        }
    };
    let receipt = read(f, owner, None).await?.receipt;
    let plan = plans::reads::detail(&f.pool, scope, root, receipt.plan_id)
        .await?
        .ok_or("missing plan")?;
    assert_eq!(plan.summary.visible_run_id, owner.run_id.0);
    assert_eq!(plan.progress.attempts[0].pending_input_ids, [id]);
    assert!(
        run_inputs::detail(&f.pool, scope, child.run_id, id)
            .await?
            .is_none()
    );
    let answer = AnswerRunInputRequest::Answer {
        value: QuestionAnswer::Single("Paris".into()),
    };
    assert!(
        matches!(run_inputs::answer(&f.pool,scope,owner.run_id,id,&answer).await?,Decided::Recorded(r) if r.run_id==owner.run_id)
    );
    let resumed = claim_parent(f).await?;
    assert_eq!(resumed.run_id, child.run_id);
    take_resume(&f.pool, resumed)
        .await?
        .ok_or("child did not resume")?;
    Ok(resumed)
}

pub(super) async fn join_one(
    f: &Fixture,
    owner: RunFence,
    enclosing: Enclosing,
) -> TestResult<RunFence> {
    let group = admitted(f, owner, 1, "research").await?;
    pending(f, owner, &group).await?;
    let call = waits::park(f, owner, &group, JoinMode::All).await?;
    let child = claim_parent(f).await?;
    assert_eq!(child.run_id, group.children[0].run_id);
    let child = child_question(f, owner, child, enclosing).await?;
    waits::succeed(f, child, "joined").await?;
    patina_store::workflows::advance_due_workflows(
        &f.pool,
        Some(f.id),
        patina_store::workflows::database_now(&f.pool).await?,
        10,
        std::time::Duration::ZERO,
    )
    .await?;
    let current = claim_parent(f).await?;
    assert_eq!(current.run_id, owner.run_id);
    assert!(current.fence > owner.fence);
    let resume = take_resume(&f.pool, current).await?.ok_or("missing join")?;
    assert_eq!(resume.tool_call_id, call);
    assert_eq!(
        serde_json::from_str::<Value>(&resume.outcome)?["results"][0]["text"],
        "joined"
    );
    let active = view(f, current).await?;
    assert_eq!(active.progress.position, Position::Complete);
    assert_eq!(active.attempts[0].collected_by, Some(call));
    Ok(current)
}

#[tokio::test]
async fn mismatched_wait_generation_cannot_collect_an_admitted_stage() -> TestResult {
    guarded(async move |f| {
        let run = owner(&f).await?;
        accept(&f, run, change(0, "first")).await?;
        let group = admitted(&f, run, 1, "research").await?;
        let call = waits::park(&f, run, &group, JoinMode::All).await?;
        let child = claim_parent(&f).await?;
        waits::succeed(&f, child, "first result").await?;
        let generation: Uuid =
            query_scalar("SELECT wait_generation FROM run WHERE (application_id,id)=($1,$2)")
                .bind(f.id.0)
                .bind(run.run_id.0)
                .fetch_one(&f.pool)
                .await?;
        let set_generation = |id: Uuid| {
            query(
                "UPDATE workflow_call SET wait_generation=$4
                  WHERE (application_id,parent_run_id,tool_call_id)=($1,$2,$3) AND state='waiting'",
            )
            .bind(f.id.0)
            .bind(run.run_id.0)
            .bind(call)
            .bind(id)
            .execute(&f.pool)
        };
        set_generation(Uuid::now_v7()).await?;
        advance(&f).await?;
        let untouched: bool = query_scalar(
            "SELECT c.sealed_outcome IS NULL AND x.collected_by IS NULL AND r.wait_generation=$4
                 FROM workflow_call c JOIN execution_split_child x
                   ON (x.application_id,x.root_id,x.group_id)=(c.application_id,c.execution_root_id,c.split_group_id)
                 JOIN run r ON (r.application_id,r.id)=(c.application_id,c.parent_run_id)
                 WHERE (c.application_id,c.parent_run_id,c.tool_call_id)=($1,$2,$3)")
        .bind(f.id.0)
        .bind(run.run_id.0)
        .bind(call)
        .bind(generation)
        .fetch_one(&f.pool)
        .await?;
        assert!(untouched);
        assert_eq!(set_generation(generation).await?.rows_affected(), 1);
        let (current, _) = waits::resume(&f, run, call).await?;
        assert_eq!(
            view(&f, current).await?.attempts[0].collection_generation,
            Some(generation)
        );
        finish_tree(&f, current).await
    })
    .await
}

#[tokio::test]
async fn enclosing_rollback_restores_the_frontier_reservations_and_queue() -> TestResult {
    guarded(async move |f| {
        let (run, _) = reservations::tree(&f, 2, 2, 3).await?;
        accept(&f, run, reservations::pair(0)).await?;
        let before = splits::state(&f).await?;
        let mut tx = f.pool.begin().await?;
        let Admission::Applied(provisional) =
            plans::start(&mut tx, f.scope("tenant"), run, 1, "research").await?
        else {
            return Err("provisional admission refused".into());
        };
        tx.rollback().await?;
        assert_eq!(splits::state(&f).await?, before);
        let active = view(&f, run).await?;
        assert_eq!(active.progress.started_stages, 0);
        assert!(active.attempts.is_empty());
        let group = admitted(&f, run, 1, "research").await?;
        assert_eq!(group.key, provisional.key);
        assert_ne!(group.id, provisional.id);
        for sql in [
            "UPDATE execution_plan_stage SET revision=revision+1 WHERE (application_id,group_id)=($1,$2)",
            "DELETE FROM execution_plan_attempt WHERE (application_id,group_id)=($1,$2)",
            "UPDATE execution_split_child SET agent_name='other' WHERE (application_id,group_id)=($1,$2)",
        ] {
            let error = query(sql)
                .bind(f.id.0)
                .bind(group.id)
                .execute(&f.pool)
                .await
                .unwrap_err();
            assert_eq!(
                error
                    .as_database_error()
                    .and_then(sqlx::error::DatabaseError::code)
                    .as_deref(),
                Some("23514")
            );
        }
        for _ in &group.children {
            finish_owner(&f, claim_parent(&f).await?).await?;
        }
        finish_tree(&f, run).await
    })
    .await
}
