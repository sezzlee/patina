use super::{Outcome, Parked, RunFence, TestResult, Tree, admission, allow, caller, setup};
use crate::{
    admin,
    coordination::workflows,
    ledger::splits::{self, JoinMode, SplitTask},
    run::{
        evidence::{self, Access},
        runs,
    },
    session::sessions::{self, ActorScope, CreateSessionOutcome},
    waits::{
        mcp_tasks::{Destination, park_call},
        run_inputs::{self, Decided},
    },
};
use patina_contracts::{
    ApplicationId, WorkflowId,
    v1::{
        AgentSelector, AnswerRunInputRequest, Question, QuestionAnswer, WaitReason,
        WorkflowEventBody, WorkflowInvocation,
    },
};
use serde_json::json;
use sqlx::query;
use uuid::Uuid;

impl Tree {
    pub(super) async fn only_step(&self, id: WorkflowId) -> TestResult<WorkflowInvocation> {
        let page = workflows::list_workflow_invocations(&self.f.pool, self.f.scope(), id, 0, 10)
            .await?
            .ok_or("workflow not visible")?;
        let [step] = page
            .invocations
            .try_into()
            .map_err(|_| "expected a single local step")?;
        Ok(step)
    }

    pub(super) async fn called_workflow(&self, caller: RunFence) -> TestResult<WorkflowId> {
        let step = self.only_step(WorkflowId(self.root)).await?;
        assert_eq!(step.run_id, Some(caller.run_id));
        assert_eq!(step.wait_reason, Some(WaitReason::Workflow));
        assert!(step.pending_inputs.is_empty());
        step.waiting_workflow_id
            .ok_or_else(|| "missing active workflow".into())
    }
}

#[tokio::test]
async fn invocation_exposes_only_current_waiting_workflow() -> TestResult {
    Tree::outer(3, 2, true, async move |tree, caller| {
        let leaf = tree.inner(caller).await?;
        let f = &tree.f;
        let child = tree.called_workflow(caller).await?;
        assert_eq!(tree.only_step(child).await?.run_id, Some(leaf.run_id));
        let detail = admin::runs::find_run_detail(&f.pool, caller.run_id)
            .await?
            .ok_or("missing caller")?;
        assert_eq!(detail.run.waiting_workflow_id, Some(child.0));
        let root = WorkflowId(tree.root);
        let current = tree.only_step(root).await?;
        assert_eq!(
            serde_json::to_value(current)?["waitingWorkflowId"],
            json!(child)
        );

        // Isolate the generation guard while both caller and child are live.
        query(
            "UPDATE workflow_call SET wait_generation=uuidv7()
               WHERE (application_id,parent_run_id,child_workflow_id)=($1,$2,$3)",
        )
        .bind(f.app.0)
        .bind(caller.run_id.0)
        .bind(child.0)
        .execute(&f.pool)
        .await?;
        assert!(tree.only_step(root).await?.waiting_workflow_id.is_none());
        query(
            "UPDATE workflow_call c SET wait_generation=r.wait_generation
               FROM run r WHERE (r.application_id,r.id)=($1,$2)
               AND (c.application_id,c.parent_run_id,c.child_workflow_id)=($1,$2,$3)",
        )
        .bind(f.app.0)
        .bind(caller.run_id.0)
        .bind(child.0)
        .execute(&f.pool)
        .await?;
        assert_eq!(tree.called_workflow(caller).await?, child);
        tree.finish(leaf).await?;
        assert!(tree.only_step(root).await?.waiting_workflow_id.is_none());
        let resumed = tree.resume(caller).await?;
        assert!(
            serde_json::to_value(tree.only_step(root).await?)?
                .get("waitingWorkflowId")
                .is_none()
        );
        tree.finish(resumed).await?;
        tree.close().await
    })
    .await
}

#[tokio::test]
async fn nested_workflow_scope_isolation() -> TestResult {
    Tree::outer(3, 2, true, async move |tree, caller| {
        let leaf = tree.inner(caller).await?;
        let child = tree.called_workflow(caller).await?;
        let f = &tree.f;
        let scope = f.scope();
        let wait = patina_tools::InputWait::Questions(vec![Question::Text {
            header: None,
            question: "Which record?".into(),
        }]);
        assert_eq!(
            park_call(
                &f.pool,
                leaf,
                Uuid::now_v7(),
                "question",
                Destination::Input(&wait)
            )
            .await?,
            Parked::Parked
        );
        let step = tree.only_step(tree.called_workflow(caller).await?).await?;
        assert_eq!(step.run_id, Some(leaf.run_id));
        let input = step.pending_inputs[0].input_id;
        let answer = AnswerRunInputRequest::Answer {
            value: QuestionAnswer::Single("one".into()),
        };
        for foreign in [
            ActorScope {
                application_id: ApplicationId(Uuid::now_v7()),
                ..scope
            },
            ActorScope {
                tenant_id: "other",
                ..scope
            },
            ActorScope {
                actor_id: "other",
                ..scope
            },
        ] {
            for id in [WorkflowId(tree.root), child] {
                assert!(
                    workflows::get_workflow(&f.pool, foreign, id)
                        .await?
                        .is_none()
                );
                assert!(
                    workflows::list_workflow_invocations(&f.pool, foreign, id, 0, 10)
                        .await?
                        .is_none()
                );
                assert!(
                    workflows::list_workflow_events(&f.pool, foreign, id, 0, 10)
                        .await?
                        .is_none()
                );
            }
            assert!(
                evidence::tree(&f.pool, Access::Actor(foreign), tree.root)
                    .await?
                    .is_none()
            );
            assert!(
                run_inputs::detail(&f.pool, foreign, leaf.run_id, input)
                    .await?
                    .is_none()
            );
            assert_eq!(
                run_inputs::answer(&f.pool, foreign, leaf.run_id, input, &answer).await?,
                Decided::NotFound
            );
        }
        assert!(matches!(
            run_inputs::answer(&f.pool, scope, leaf.run_id, input, &answer).await?,
            Decided::Recorded(_)
        ));
        tree.finish(tree.resume(leaf).await?).await?;
        tree.finish(tree.resume(caller).await?).await?;
        tree.close().await
    })
    .await
}

#[tokio::test]
async fn nested_workflow_tree_preserves_parentage() -> TestResult {
    Tree::outer(3, 2, true, async move |tree, caller| {
        let leaf = tree.inner(caller).await?;
        let child = tree.called_workflow(caller).await?;
        let receipt = tree.authorize_call(leaf).await?;
        assert!(matches!(
            tree.settle_call(leaf, receipt).await?,
            Outcome::Applied(_)
        ));
        let f = &tree.f;
        let trace = evidence::tree(&f.pool, Access::Actor(f.scope()), tree.root)
            .await?
            .ok_or("missing root")?;
        assert!(
            evidence::tree(&f.pool, Access::Actor(f.scope()), child.0)
                .await?
                .is_none()
        );
        for (id, name, parent) in [
            (tree.root, "workflow", None),
            (caller.run_id.0, "workflow_step", Some(tree.root)),
            (child.0, "workflow", Some(caller.run_id.0)),
            (leaf.run_id.0, "workflow_step", Some(child.0)),
        ] {
            let spans: Vec<_> = trace
                .spans
                .iter()
                .filter(|s| s.id == id)
                .map(|s| (s.name.as_str(), s.parent_id))
                .collect();
            assert_eq!(spans, [(name, parent)]);
        }
        let chats: Vec<_> = trace.spans.iter().filter(|s| s.name == "chat").collect();
        assert_eq!(chats.len(), 1);
        assert_eq!(chats[0].attributes["patina.run.id"], json!(leaf.run_id));
        let [total] = trace.totals.as_slice() else {
            return Err("expected one credential subtotal".into());
        };
        assert_eq!(
            (total.model_calls, total.input_tokens, total.output_tokens),
            (1, Some(2), Some(1))
        );
        tree.finish(leaf).await?;
        tree.finish(tree.resume(caller).await?).await?;
        tree.close().await
    })
    .await
}

// The ledger permits three edges: agent → called workflow → step → split child.
async fn splitting_caller() -> TestResult<(Tree, RunFence, AgentSelector)> {
    let (f, worker) = setup(3).await?;
    let mut agent = f.agent(&[]);
    agent["definition"]["role"] = json!("research");
    let published = f.publish("research", "agent", &agent).await?;
    let selector = AgentSelector::Catalog {
        id: published.entry_id,
        version: serde_json::from_value(published.version.into())?,
    };
    let agent = serde_json::from_value(caller(&f))?;
    let CreateSessionOutcome::Created(session) =
        sessions::create_agent_session(&f.pool, f.scope(), &agent, None).await?
    else {
        return Err("caller refused".into());
    };
    let mut tx = f.pool.begin().await?;
    allow(&mut tx, &f, session.snapshot_id.ok_or("missing snapshot")?).await?;
    query(
        "UPDATE profile_revision SET settings=jsonb_set(settings,'{callTargets}',
           (settings->'callTargets') || jsonb_build_array($2::text)) WHERE profile_id=$1",
    )
    .bind(&f.profile)
    .bind(&published.digest)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    let input = json!({"kind":"text","text":"work"});
    let runs::AcceptRunOutcome::Accepted(run) =
        runs::accept_run(&f.pool, &admission(&f, session.id, &input)).await?
    else {
        return Err("run refused".into());
    };
    let tree = Tree {
        f,
        worker,
        root: run.run.id.0,
    };
    let parent = tree.claim().await?;
    Ok((tree, parent, selector))
}

async fn claim_split_child(
    tree: &Tree,
    step: RunFence,
    selector: &AgentSelector,
) -> TestResult<RunFence> {
    let f = &tree.f;
    let task = SplitTask {
        agent: "research",
        selector,
        input: "Check the record",
    };
    // The parked caller keeps the only queue slot. A split child needs its own.
    assert_eq!(
        splits::split(&f.pool, step, "check", &[task]).await?,
        Outcome::Busy
    );
    query("UPDATE application SET max_queued_runs=2,max_queued_runs_per_tenant=2 WHERE id=$1")
        .bind(f.app.0)
        .execute(&f.pool)
        .await?;
    let group = match splits::split(&f.pool, step, "check", &[task]).await? {
        Outcome::Applied(group) => group,
        other => return Err(format!("split refused: {other:?}").into()),
    };
    assert_eq!(
        park_call(
            &f.pool,
            step,
            Uuid::now_v7(),
            "join",
            Destination::Children {
                group_id: group.id,
                mode: JoinMode::All
            }
        )
        .await?,
        Parked::Parked
    );
    let child = tree.claim().await?;
    assert_eq!(child.run_id, group.children[0].run_id);
    Ok(child)
}

#[tokio::test]
async fn nested_split_question_routes_to_inner_step() -> TestResult {
    let (tree, parent, selector) = splitting_caller().await?;
    let f = &tree.f;
    let step = tree.inner(parent).await?;
    let child = claim_split_child(&tree, step, &selector).await?;
    let wait = patina_tools::InputWait::Questions(vec![Question::Text {
        header: None,
        question: "Which record?".into(),
    }]);
    assert_eq!(
        park_call(
            &f.pool,
            child,
            Uuid::now_v7(),
            "question",
            Destination::Input(&wait)
        )
        .await?,
        Parked::Parked
    );
    let scope = f.scope();
    let root = runs::find_run(&f.pool, scope, parent.run_id)
        .await?
        .ok_or("missing caller")?;
    assert!(root.pending_inputs.is_empty());
    let inner = WorkflowId(root.waiting_workflow_id.ok_or("missing call")?);
    let owner = tree.only_step(inner).await?;
    assert_eq!(owner.run_id, Some(step.run_id));
    assert_eq!(owner.wait_reason, Some(WaitReason::Children));
    assert!(owner.waiting_workflow_id.is_none());
    let [input] = owner.pending_inputs.as_slice() else {
        return Err("expected one question".into());
    };
    assert_eq!(
        input.origin.as_ref().ok_or("missing origin")?.agent,
        "research"
    );
    let id = input.input_id;
    let events = workflows::list_workflow_events(&f.pool, scope, inner, 0, 100)
        .await?
        .ok_or("missing events")?;
    assert!(events.events.iter().any(
        |e| matches!(&e.body,WorkflowEventBody::InputRequested{path,run_id,input_id,..}
        if *run_id==step.run_id && *input_id==id && path==&owner.path)
    ));
    let answer = AnswerRunInputRequest::Answer {
        value: QuestionAnswer::Single("one".into()),
    };
    for wrong in [parent.run_id, child.run_id] {
        assert!(
            run_inputs::detail(&f.pool, scope, wrong, id)
                .await?
                .is_none()
        );
        assert_eq!(
            run_inputs::answer(&f.pool, scope, wrong, id, &answer).await?,
            Decided::NotFound
        );
    }
    let detail = run_inputs::detail(&f.pool, scope, step.run_id, id)
        .await?
        .ok_or("missing question")?;
    assert_eq!(detail.run_id, step.run_id);
    let Decided::Recorded(receipt) =
        run_inputs::answer(&f.pool, scope, step.run_id, id, &answer).await?
    else {
        return Err("answer refused".into());
    };
    assert_eq!(receipt.run_id, step.run_id);
    assert!(tree.only_step(inner).await?.pending_inputs.is_empty());
    tree.finish(tree.resume(child).await?).await?;
    tree.finish(tree.resume(step).await?).await?;
    tree.finish(tree.resume(parent).await?).await?;
    tree.close().await
}
