use super::{Outcome, Parked, RunFence, TestResult, Tree, Tx, setup};
use crate::{
    coordination::{
        teams,
        workflows::{self, DeleteWorkflowOutcome},
    },
    database::retention,
    execution::{self, FinishState, Finished},
    ledger::{self, provider},
    run::runs,
    waits::{
        mcp_tasks::{Destination, park_call, take_resume},
        run_inputs,
    },
};
use patina_contracts::{
    SessionId, WorkflowId,
    v1::{AnswerRunInputRequest, FailureCode, Question, QuestionAnswer, RunFailure, RunResult},
};
use sqlx::{query, query_as, query_scalar};
use uuid::Uuid;

mod gateway;

impl Tree {
    async fn retryable(
        scenario: impl AsyncFnOnce(Self, RunFence) -> TestResult + 'static,
    ) -> TestResult {
        let (f, worker) = setup(3).await?;
        // Leave capacity for an overlapping replacement so the subtree is the only barrier.
        query(
            "UPDATE application SET root_max_children=2,root_max_descendants=4,
              root_max_invocation_attempts=3,max_active_workflow_runs=2,
              max_active_runs=2,max_active_runs_per_tenant=2 WHERE id=$1",
        )
        .bind(f.app.0)
        .execute(&f.pool)
        .await?;
        Self::admit_outer(f, worker, 2, 2, true, scenario).await
    }

    async fn block_root(&self) -> TestResult<Tx> {
        let mut tx = self.f.pool.begin().await?;
        query("SELECT FROM execution_root WHERE (application_id,id)=($1,$2) FOR NO KEY UPDATE")
            .bind(self.f.app.0)
            .bind(self.root)
            .fetch_one(&mut *tx)
            .await?;
        Ok(tx)
    }

    async fn end(&self, run: RunFence, outcome: Finished) -> TestResult {
        assert_eq!(
            execution::finish_run(&self.f.pool, run, outcome).await?,
            FinishState::Finished
        );
        Ok(())
    }

    async fn timeout(&self, run: RunFence) -> TestResult {
        self.end(
            run,
            Finished::Failed(RunFailure {
                code: FailureCode::ProviderTimeout,
                message: "timeout".into(),
                reason: None,
            }),
        )
        .await?;
        self.tick().await
    }

    async fn outer_state(&self) -> TestResult<(String, i32, Option<String>, i64)> {
        Ok(query_as(
            "SELECT i.status::text,i.attempts,i.failure_code,
                (SELECT count(*) FROM run WHERE (application_id,workflow_id)=($1,$2))
            FROM workflow_invocation i WHERE (i.application_id,i.workflow_id,i.ordinal)=($1,$2,1)",
        )
        .bind(self.f.app.0)
        .bind(self.root)
        .fetch_one(&self.f.pool)
        .await?)
    }

    async fn blocked_retry(&self) -> TestResult {
        assert_eq!(
            self.outer_state().await?,
            ("failed".into(), 1, Some("tool_outcome_uncertain".into()), 1)
        );
        assert!(
            query_scalar::<_, bool>(
                "SELECT status='failed' FROM workflow WHERE (application_id,id)=($1,$2)"
            )
            .bind(self.f.app.0)
            .bind(self.root)
            .fetch_one(&self.f.pool)
            .await?
        );
        Ok(())
    }

    // Seed external operation evidence against a real attempt. A member has
    // no gateway grant and cannot use the lead's to manufacture a write.
    async fn write(&self, leaf: RunFence, state: &str) -> TestResult<Uuid> {
        Ok(query_scalar("INSERT INTO gateway_operation(application_id,run_id,fence,invocation_key,effect,state,
                server_id,connection_id,tool_call_id,tool_name,arguments_sha256,consent_digest)
            VALUES($1,$2,$3,uuidv7(),'write',$4,uuidv7(),uuidv7(),uuidv7(),'save',$5,$5) RETURNING id")
            .bind(self.f.app.0).bind(leaf.run_id.0).bind(leaf.fence).bind(state)
            .bind([0_u8;32].as_slice()).fetch_one(&self.f.pool).await?)
    }

    async fn only_operation(&self, leaf: RunFence, id: Uuid, state: &str) -> TestResult {
        let operations: Vec<(Uuid,Uuid,String)> = query_as(
            "SELECT run_id,id,state::text FROM gateway_operation WHERE (application_id,execution_root_id)=($1,$2)")
            .bind(self.f.app.0).bind(self.root).fetch_all(&self.f.pool).await?;
        assert_eq!(operations, [(leaf.run_id.0, id, state.into())]);
        Ok(())
    }

    async fn decline(&self, leaf: RunFence) -> TestResult<Uuid> {
        let mut tx = self.f.pool.begin().await?;
        let (operation,input) = query_as::<_,(Uuid,Uuid)>(
            "WITH approval AS (
                INSERT INTO run_input(application_id,run_id,id,tool_call_id,wait_generation,origin_attempt_id,
                    origin_fence,source,kind,round,request_key,sealed_request,request_digest,expires_at)
                SELECT $1,$2,uuidv7(),uuidv7(),uuidv7(),a.id,$3,'gateway','approval',1,'save','v1.fixture',$4,
                    now()+interval '1 hour' FROM attempt a JOIN run r ON r.id=a.run_id
                WHERE (r.application_id,a.run_id,a.fence)=($1,$2,$3)
                RETURNING id,tool_call_id
            ) INSERT INTO gateway_operation(application_id,run_id,fence,invocation_key,effect,state,
                input_id,consent_digest,tool_call_id,registration_generation,grant_generation,tool_name,arguments_sha256)
            SELECT $1,$2,$3,uuidv7(),'write','pending',id,$4,tool_call_id,1,1,'save',$4 FROM approval
            RETURNING id,input_id")
            .bind(self.f.app.0).bind(leaf.run_id.0).bind(leaf.fence).bind([0_u8;32].as_slice())
            .fetch_one(&mut *tx).await?;
        query(
            "UPDATE run_input SET state='answered',resolution='decline',sealed_answer='v1.fixture',
                answer_digest=request_digest WHERE (application_id,run_id,id)=($1,$2,$3)",
        )
        .bind(self.f.app.0)
        .bind(leaf.run_id.0)
        .bind(input)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(operation)
    }

    async fn attention(&self, run: RunFence) -> TestResult {
        assert!(query_scalar::<_,bool>(
            "SELECT r.status='needs_attention' AND r.result IS NULL AND r.lease_owner IS NULL
                AND r.wait_generation IS NULL AND e.type='status.changed' AND e.payload->>'status'='needs_attention'
                AND NOT EXISTS(SELECT FROM outbox WHERE run_id=r.id AND topic='run.dispatch')
             FROM run r JOIN run_event e ON (e.application_id,e.run_id,e.seq)=(r.application_id,r.id,r.last_event_seq)
             WHERE (r.application_id,r.execution_root_id,r.id)=($1,$2,$3)")
            .bind(self.f.app.0).bind(self.root).bind(run.run_id.0).fetch_one(&self.f.pool).await?);
        Ok(())
    }

    async fn abandoned(&self, run: RunFence) -> TestResult {
        self.attention(run).await?;
        assert!(
            query_scalar::<_, bool>(
                "SELECT c.state='abandoned' AND c.sealed_outcome IS NULL
               AND EXISTS(SELECT FROM run_event e WHERE (e.application_id,e.run_id)=($1,$2)
                 AND e.type='tool.completed' AND e.payload->>'toolCallId'=c.tool_call_id::text
                 AND e.payload->>'outcome'='uncertain')
               AND NOT EXISTS(SELECT FROM run_event e WHERE (e.application_id,e.run_id)=($1,$2)
                 AND e.type='workflow.call.completed')
             FROM workflow_call c WHERE (c.application_id,c.parent_run_id)=($1,$2)"
            )
            .bind(self.f.app.0)
            .bind(run.run_id.0)
            .fetch_one(&self.f.pool)
            .await?
        );
        assert_eq!(
            execution::finish_run(&self.f.pool, run, success()).await?,
            FinishState::FenceLost
        );
        Ok(())
    }

    async fn expire_attention(&self, count: u64) -> TestResult {
        query(
            "UPDATE run SET attention_at=now()-interval '100 years'
              WHERE (application_id,execution_root_id)=($1,$2) AND status='needs_attention'",
        )
        .bind(self.f.app.0)
        .bind(self.root)
        .execute(&self.f.pool)
        .await?;
        assert_eq!(
            execution::expire_parked_runs(&self.f.pool, Some(self.f.app), 10).await?,
            count
        );
        Ok(())
    }

    async fn no_team_spend(&self) -> TestResult {
        let balance: (bool, bool, i32, bool) = query_as(
            "SELECT NOT EXISTS(SELECT FROM operator_model_call c WHERE
                (c.application_id,c.execution_root_id)=(j.application_id,j.id)),
                (execution_spend(j.application_id,j.id,j.id)#>>'{root,usd}')::numeric=0,
                j.turns_left,j.closed FROM team_job j
             WHERE (j.application_id,j.id)=($1,$2)",
        )
        .bind(self.f.app.0)
        .bind(self.root)
        .fetch_one(&self.f.pool)
        .await?;
        assert_eq!(balance, (true, true, 10, true));
        Ok(())
    }
}

fn success() -> Finished {
    Finished::Succeeded(RunResult::Text {
        text: "42".into(),
        citations: vec![],
    })
}

async fn wait_for_blocked(tx: &mut Tx) -> TestResult {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT FROM pg_locks
             WHERE database = (SELECT oid FROM pg_database WHERE datname = current_database())
               AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))",
        )
        .fetch_one(&mut **tx)
        .await?
        {
            tokio::task::yield_now().await;
        }
        Ok::<_, sqlx::Error>(())
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn outer_retry_waits_for_nested_workflow_quiescence() -> TestResult {
    for uncertain in [false, true] {
        Tree::retryable(async move |tree, caller| {
            let leaf = tree.inner(caller).await?;
            let f = &tree.f;
            let mut tx = f.pool.begin().await?;
            runs::cancel_run_in_transaction(&mut tx, f.app, caller.run_id).await?;
            tx.commit().await?;
            tree.tick().await?;
            assert_eq!(tree.outer_state().await?, ("running".into(), 1, None, 1));
            assert!(execution::run_has_cancel_request(&f.pool, leaf).await?);
            // A new driver must see the same live attempt even if a previous
            // driver persisted a pending retry before observing the grandchild.
            query(
                "UPDATE workflow_invocation SET status='pending',run_id=NULL
               WHERE (application_id,workflow_id,run_id)=($1,$2,$3) RETURNING ordinal",
            )
            .bind(f.app.0)
            .bind(tree.root)
            .bind(caller.run_id.0)
            .fetch_one(&f.pool)
            .await?;
            tree.tick().await?;
            assert_eq!(tree.outer_state().await?, ("pending".into(), 1, None, 1));
            // The outcome of an already sent operation can arrive during drain.
            let operation = if uncertain {
                Some(tree.write(leaf, "sent").await?)
            } else {
                None
            };
            tree.end(leaf, Finished::Cancelled).await?;
            tree.tick().await?;
            tree.tick().await?;
            if let Some(id) = operation {
                tree.attention(leaf).await?;
                tree.blocked_retry().await?;
                tree.only_operation(leaf, id, "sent").await?;
                tree.expire_attention(1).await?;
                return tree.close().await;
            }
            let retry = tree.claim().await?;
            assert_ne!(retry.run_id, caller.run_id);
            assert_eq!(tree.outer_state().await?, ("running".into(), 2, None, 2));
            tree.finish(retry).await?;
            tree.close().await
        })
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn nested_successful_write_blocks_outer_retry() -> TestResult {
    for valid_output in [false, true] {
        Tree::retryable(async move |tree, caller| {
            let leaf = tree.inner(caller).await?;
            let id = tree.write(leaf, "succeeded").await?;
            if valid_output {
                // A conservative retry refusal on the inner invocation is still
                // deliverable when its write has a known outcome.
                tree.timeout(leaf).await?;
                tree.finish(tree.resume(caller).await?).await?;
                assert_eq!(tree.outer_state().await?, ("succeeded".into(), 1, None, 1));
            } else {
                tree.finish(leaf).await?;
                tree.timeout(tree.resume(caller).await?).await?;
                tree.blocked_retry().await?;
            }
            tree.only_operation(leaf, id, "succeeded").await?;
            tree.close().await
        })
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn nested_declined_write_allows_outer_retry() -> TestResult {
    Tree::retryable(async move |tree, caller| {
        let leaf = tree.inner(caller).await?;
        let id = tree.decline(leaf).await?;
        tree.timeout(leaf).await?;
        tree.timeout(tree.resume(caller).await?).await?;
        let retry = tree.claim().await?;
        assert_ne!(retry.run_id, caller.run_id);
        tree.finish(retry).await?;
        assert_eq!(tree.outer_state().await?, ("succeeded".into(), 2, None, 2));
        tree.only_operation(leaf, id, "failed").await?;
        tree.close().await
    })
    .await
}

#[tokio::test]
async fn nested_uncertain_write_cannot_resume_as_ordinary_failure() -> TestResult {
    for expired in [false, true] {
        Tree::retryable(async move |tree, caller| {
            let leaf = tree.inner(caller).await?;
            let id = tree.write(leaf, "sent").await?;
            tree.end(leaf, success()).await?;
            tree.attention(leaf).await?;
            if expired {
                tree.expire_attention(1).await?;
            }
            tree.tick().await?;
            tree.abandoned(caller).await?;
            tree.tick().await?;
            tree.blocked_retry().await?;
            tree.only_operation(leaf, id, "sent").await?;
            tree.expire_attention(if expired { 1 } else { 2 }).await?;
            tree.close().await
        })
        .await?;
    }
    Tree::team(async move |tree, lead, member| {
        let leaf = tree.inner(member).await?;
        let id = tree.write(leaf, "sent").await?;
        tree.end(leaf, Finished::NeedsAttention).await?;
        tree.tick().await?;
        tree.tick().await?;
        tree.attention(leaf).await?;
        tree.abandoned(member).await?;
        tree.abandoned(lead).await?;
        tree.only_operation(leaf, id, "sent").await?;
        tree.expire_attention(3).await?;
        tree.close().await?;
        tree.no_team_spend().await
    })
    .await
}

#[tokio::test]
async fn member_lease_loss_after_nested_write_does_not_replay() -> TestResult {
    for write in [false, true] {
        Tree::team(async move |tree, lead, member| {
            let f = &tree.f;
            let leaf = tree.inner(member).await?;
            let operation = if write {
                Some(tree.write(leaf, "succeeded").await?)
            } else {
                None
            };
            tree.finish(leaf).await?;
            let resumed = tree.resume(member).await?;
            assert_eq!(
                execution::release_for_recovery(&f.pool, resumed).await?,
                execution::LeaseState::Active
            );
            let mut tx = tree.block_root().await?;
            let (released, recovered) = tokio::join!(
                async {
                    wait_for_blocked(&mut tx).await?;
                    tree.tick().await?;
                    tx.commit().await?;
                    TestResult::Ok(())
                },
                execution::recover_ledger_runs(&f.pool, Some(f.app))
            );
            released?;
            assert_eq!(recovered?, 1);
            if let Some(id) = operation {
                tree.attention(resumed).await?;
                tree.tick().await?;
                tree.abandoned(lead).await?;
                tree.only_operation(leaf, id, "succeeded").await?;
                tree.expire_attention(2).await?;
            } else {
                let replay = tree.resume(resumed).await?;
                tree.finish(replay).await?;
                tree.finish(tree.resume(lead).await?).await?;
            }
            assert_eq!(
                query_scalar::<_, i64>(
                    "SELECT count(*) FROM workflow WHERE (application_id,execution_root_id)=($1,$2)"
                )
                .bind(f.app.0)
                .bind(tree.root)
                .fetch_one(&f.pool)
                .await?,
                1
            );
            tree.close().await?;
            tree.no_team_spend().await
        })
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn cancel_outer_workflow_drains_nested_inputs_and_attempts() -> TestResult {
    Tree::retryable(async move |tree, caller| {
        let f = &tree.f;
        let leaf = tree.inner(caller).await?;
        let wait = patina_tools::InputWait::Questions(vec![Question::Text {
            header: None, question: "Which record?".into()
        }]);
        assert_eq!(
            park_call(&f.pool, leaf, Uuid::now_v7(), "question", Destination::Input(&wait)).await?,
            Parked::Parked
        );
        let input = query_scalar("SELECT id FROM run_input WHERE (application_id,run_id)=($1,$2) AND state='open'")
            .bind(f.app.0).bind(leaf.run_id.0).fetch_one(&f.pool).await?;
        // Hold cancellation at its workflow update, after it has stopped
        // the root. Neither a driver nor an answer may wake the inner run.
        let mut tx = f.pool.begin().await?;
        query("SELECT FROM workflow WHERE (application_id,id)=($1,$2) FOR NO KEY UPDATE")
            .bind(f.app.0).bind(tree.root).fetch_one(&mut *tx).await?;
        let response = AnswerRunInputRequest::Answer { value: QuestionAnswer::Single("one".into()) };
        let (cancelled, answered) = tokio::join!(
            workflows::cancel_workflow(&f.pool, f.scope(), WorkflowId(tree.root)),
            async {
                wait_for_blocked(&mut tx).await?;
                tree.tick().await?;
                let (answer, released) = tokio::join!(
                    run_inputs::answer(&f.pool, f.scope(), leaf.run_id, input, &response),
                    tx.commit()
                );
                released?;
                TestResult::Ok(answer?)
            }
        );
        cancelled?.ok_or("missing workflow")?;
        assert!(matches!(answered?, run_inputs::Decided::Closed));
        tree.close().await?;
        tree.tick().await?;
        let counts: (i64, i64, i64, i64, i64) = query_as(
            "SELECT (SELECT count(*) FROM workflow WHERE (application_id,execution_root_id)=($1,$2) AND status='cancelled'),
                    (SELECT count(*) FROM run WHERE (application_id,execution_root_id)=($1,$2) AND status='cancelled'),
                    (SELECT count(*) FROM run_input WHERE (application_id,id)=($1,$3) AND resolution='run_cancelled'),
                    (SELECT count(*) FROM attempt a JOIN run r ON a.run_id=r.id
                       WHERE (r.application_id,r.execution_root_id)=($1,$2) AND a.ended_at IS NULL),
                    (SELECT count(*) FROM run_event e JOIN run r ON (r.application_id,r.id)=(e.application_id,e.run_id)
                       WHERE (r.application_id,r.execution_root_id)=($1,$2) AND e.type='run.cancelled')")
            .bind(f.app.0).bind(tree.root).bind(input).fetch_one(&f.pool).await?;
        assert_eq!(counts, (2, 2, 1, 0, 2));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn cancel_team_root_while_member_waits_on_workflow() -> TestResult {
    Tree::team(async move |tree, lead, member| {
        let f = &tree.f;
        let leaf = tree.inner(member).await?;
        let decision = tree.pending_call(leaf).await?;
        let mut tx = tree.block_root().await?;
        let (cancelled, authorized) = tokio::join!(
            async {
                wait_for_blocked(&mut tx).await?;
                runs::cancel_run_in_transaction(&mut tx, f.app, lead.run_id).await?;
                tx.commit().await?;
                TestResult::Ok(())
            },
            provider::authorize(&f.pool, &decision)
        );
        cancelled?;
        assert!(matches!(authorized?, Outcome::Stopped));
        assert_eq!(execution::finish_run(&f.pool, leaf, success()).await?, FinishState::FenceLost);
        tree.tick().await?;
        tree.end(leaf, Finished::Cancelled).await?;
        tree.close().await?;
        tree.tick().await?;
        assert!(take_resume(&f.pool, member).await?.is_none());
        let counts: (i64, i64, i64) = query_as("SELECT
            (SELECT count(*) FROM workflow_call WHERE (application_id,execution_root_id)=($1,$2) AND state='abandoned'),
            (SELECT count(*) FROM run WHERE (application_id,execution_root_id)=($1,$2) AND status='cancelled'),
            (SELECT count(*) FROM workflow WHERE (application_id,execution_root_id)=($1,$2) AND status='cancelled')")
            .bind(f.app.0).bind(tree.root).fetch_one(&f.pool).await?;
        assert_eq!(counts, (2, 3, 1));
        tree.no_team_spend().await
    })
    .await
}

#[tokio::test]
async fn consumed_nested_workflow_retains_effect_evidence_until_root_close() -> TestResult {
    Tree::retryable(async move |tree, caller| {
        let f = &tree.f;
        let app = Some(f.app);
        let leaf = tree.inner(caller).await?;
        let id = tree.write(leaf, "succeeded").await?;
        tree.finish(leaf).await?;
        let resumed = tree.resume(caller).await?;
        let child: Uuid = query_scalar("UPDATE workflow w SET finished_at=now()-interval '100 years'
              FROM workflow_call c WHERE (w.application_id,w.id)=(c.application_id,c.child_workflow_id)
                AND (c.application_id, c.parent_run_id)=($1, $2) AND c.state='consumed' RETURNING w.id")
            .bind(f.app.0).bind(caller.run_id.0).fetch_one(&f.pool).await?;
        query("UPDATE run SET finished_at=now()-interval '100 years' WHERE (application_id,id)=($1,$2)")
            .bind(f.app.0).bind(leaf.run_id.0).execute(&f.pool).await?;
        assert!(matches!(
            workflows::delete_workflow(&f.pool, f.scope(), WorkflowId(child)).await?,
            DeleteWorkflowOutcome::Running
        ));
        assert_eq!(workflows::delete_expired_workflows(&f.pool, app, 10).await?, 0);
        assert_eq!(retention::purge_expired_run_events(&f.pool, app, 10).await?, 0);
        assert_eq!(retention::delete_expired_runs(&f.pool, app, 10).await?, 0);
        tree.only_operation(leaf, id, "succeeded").await?;
        tree.timeout(resumed).await?;
        tree.blocked_retry().await?;
        tree.close().await?;
        assert_eq!(workflows::delete_expired_workflows(&f.pool, app, 10).await?, 1);
        assert_eq!(retention::purge_expired_run_events(&f.pool, app, 10).await?, 1);
        assert_eq!(retention::delete_expired_runs(&f.pool, app, 10).await?, 1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn revoked_member_cannot_resume_nested_workflow() -> TestResult {
    for ready in [false, true] {
        Tree::team(async move |tree, lead, member| {
            let f = &tree.f;
            let leaf = tree.inner(member).await?;
            let (team, session): (Uuid, Uuid) = query_as(
                "SELECT j.team_id,t.session_id FROM team_turn t JOIN team_job j
                 ON (j.application_id,j.id)=(t.application_id,t.root_id)
                 WHERE (t.application_id,t.run_id)=($1,$2)",
            )
            .bind(f.app.0)
            .bind(member.run_id.0)
            .fetch_one(&f.pool)
            .await?;
            let pending = if ready {
                tree.finish(leaf).await?;
                assert!(
                    query_scalar::<_, bool>(
                        "SELECT state='ready' FROM workflow_call
                     WHERE (application_id,parent_run_id)=($1,$2)"
                    )
                    .bind(f.app.0)
                    .bind(member.run_id.0)
                    .fetch_one(&f.pool)
                    .await?
                );
                None
            } else {
                // The leaf still has a valid lease when its ancestor loses membership.
                Some(tree.pending_call(leaf).await?)
            };
            assert!(teams::revoke(&f.pool, f.scope(), team, SessionId(session)).await?);
            if let Some(decision) = pending {
                assert!(matches!(
                    provider::authorize(&f.pool, &decision).await?,
                    Outcome::Stopped
                ));
                tree.tick().await?;
                tree.end(leaf, Finished::Cancelled).await?;
                ledger::drain(&f.pool, f.scope(), tree.root).await?;
            }
            tree.tick().await?;
            assert!(
                query_scalar::<_, bool>(
                    "SELECT r.status='cancelled' AND c.state='abandoned'
                 FROM run r JOIN workflow_call c
                   ON (c.application_id,c.parent_run_id)=(r.application_id,r.id)
                 WHERE (r.application_id,r.id)=($1,$2)"
                )
                .bind(f.app.0)
                .bind(member.run_id.0)
                .fetch_one(&f.pool)
                .await?
            );
            tree.finish(tree.resume(lead).await?).await?;
            tree.close().await?;
            tree.no_team_spend().await
        })
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn revoked_member_cannot_collect_a_terminal_workflow() -> TestResult {
    for revoke in [false, true] {
        Tree::team(async move |tree, lead, member| {
            let f = &tree.f;
            let leaf = tree.inner(member).await?;
            let (child, team, session) = query_as::<_, (Uuid, Uuid, Uuid)>(
                "SELECT c.child_workflow_id,j.team_id,t.session_id FROM workflow_call c
                 JOIN team_turn t ON (t.application_id,t.run_id)=(c.application_id,c.parent_run_id)
                 JOIN team_job j ON (j.application_id,j.id)=(t.application_id,t.root_id)
                 WHERE (c.application_id,c.parent_run_id)=($1,$2) AND c.state='waiting'")
                .bind(f.app.0).bind(member.run_id.0).fetch_one(&f.pool).await?;
            workflows::cancel_workflow(&f.pool, f.scope(), WorkflowId(child)).await?.ok_or("missing child")?;
            tree.end(leaf, Finished::Cancelled).await?;
            ledger::drain(&f.pool, f.scope(), tree.root).await?;
            assert!(query_scalar::<_, bool>("SELECT w.status='cancelled' AND c.state='waiting'
                FROM workflow w JOIN workflow_call c ON (w.application_id,w.id)=(c.application_id,c.child_workflow_id)
                WHERE (w.application_id,w.id)=($1,$2)")
                .bind(f.app.0).bind(child).fetch_one(&f.pool).await?);
            if revoke {
                let mut tx = tree.block_root().await?;
                let (released, revoked) = tokio::join!(
                    async {
                        wait_for_blocked(&mut tx).await?;
                        workflows::calls::deliver(&f.pool, Some(f.app), 10).await?;
                        tx.commit().await?;
                        TestResult::Ok(())
                    },
                    teams::revoke(&f.pool, f.scope(), team, SessionId(session))
                );
                released?;
                assert!(revoked?);
                tree.tick().await?;
                assert!(query_scalar::<_, bool>("SELECT r.status='cancelled' AND c.state='abandoned' AND c.sealed_outcome IS NULL
                    FROM run r JOIN workflow_call c ON (r.application_id,r.id)=(c.application_id,c.parent_run_id)
                    WHERE (r.application_id,r.id)=($1,$2)")
                    .bind(f.app.0).bind(member.run_id.0).fetch_one(&f.pool).await?);
            } else {
                tree.tick().await?;
                tree.finish(tree.resume(member).await?).await?;
            }
            tree.finish(tree.resume(lead).await?).await?;
            tree.close().await?;
            tree.no_team_spend().await
        })
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn team_cancellation_fences_claimed_member_before_receipt_consumption() -> TestResult {
    Tree::team(async move |tree, lead, member| {
        let f = &tree.f;
        let leaf = tree.inner(member).await?;
        tree.finish(leaf).await?;
        let current = tree.claim().await?;
        assert_eq!(current.run_id, member.run_id);
        assert!(current.fence > member.fence);
        assert!(take_resume(&f.pool, member).await?.is_none());
        let mut tx = tree.block_root().await?;
        let (cancelled, resume) = tokio::join!(
            async {
                    wait_for_blocked(&mut tx).await?;
                    runs::cancel_run_in_transaction(&mut tx, f.app, lead.run_id).await?;
                    tx.commit().await?;
                    TestResult::Ok(())
            },
            take_resume(&f.pool, current)
        );
        cancelled?;
        assert!(resume?.is_none());
        assert!(query_scalar::<_, bool>(
            "SELECT c.state='ready' FROM workflow_call c JOIN run r
             ON (r.application_id, r.id, r.wait_generation)=(c.application_id, c.parent_run_id, c.wait_generation)
             WHERE (r.application_id,r.id,r.fence)=($1,$2,$3) AND r.status='running'"
        ).bind(f.app.0).bind(current.run_id.0).bind(current.fence).fetch_one(&f.pool).await?);
        ledger::drain(&f.pool, f.scope(), tree.root).await?;
        tree.end(current, Finished::Cancelled).await?;
        tree.close().await?;
        tree.no_team_spend().await
    })
    .await
}

#[tokio::test]
async fn oversized_nested_resume_keeps_the_receipt_ready() -> TestResult {
    Tree::outer(3, 2, true, async move |tree, caller| {
        let f = &tree.f;
        let (snapshot, targets) = tree.targets(caller).await?;
        let call = Uuid::now_v7();
        // The hex-sealed checkpoint fits on its own, but not with the returned value.
        let checkpoint = "x".repeat(usize::try_from(crate::run::run_steps::MAX_STEP_BYTES)? / 2 - 1024);
        let destination = Destination::Workflow {
            snapshot,
            index: 0,
            digest: targets[0]["digest"].as_str().ok_or("missing pin")?,
            input: &serde_json::json!({}),
        };
        assert_eq!(park_call(&f.pool, caller, call, &checkpoint, destination).await?, Parked::Parked);
        tree.tick().await?;
        let leaf = tree.claim().await?;
        let result = RunResult::Text {
            text: serde_json::to_string(&"y".repeat(4096))?,
            citations: vec![],
        };
        tree.end(leaf, Finished::Succeeded(result)).await?;
        tree.tick().await?;
        let current = tree.claim().await?;
        assert_eq!(current.run_id, caller.run_id);
        assert!(matches!(take_resume(&f.pool, current).await, Err(crate::StoreError::ResumeTooLarge)));
        assert!(query_scalar::<_, bool>(
            "SELECT c.state='ready' AND NOT r.ledger_unresumable FROM workflow_call c JOIN run r
             ON (r.application_id, r.id, r.wait_generation)=(c.application_id, c.parent_run_id, c.wait_generation)
             WHERE (c.application_id,c.parent_run_id,c.tool_call_id)=($1,$2,$3)"
        ).bind(f.app.0).bind(caller.run_id.0).bind(call).fetch_one(&f.pool).await?);
        tree.end(current, Finished::NeedsAttention).await?;
        tree.tick().await?;
        tree.expire_attention(1).await?;
        tree.close().await
    })
    .await
}
