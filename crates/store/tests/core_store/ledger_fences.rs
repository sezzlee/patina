use super::*;
use patina_contracts::v1::{AnswerRunInputRequest, Question, QuestionAnswer, RunResult};
use patina_store::{
    execution::{self, BoxMutationEvent, FinishState, Finished, LeaseState},
    ledger,
    mcp_tasks::{self, Destination, Parked},
    run_inputs::{self, Decided},
};

fn success() -> Finished {
    Finished::Succeeded(RunResult::Text {
        text: "done".into(),
        citations: Vec::new(),
    })
}

async fn blocker(f: &Fixture, root: Uuid) -> TestResult<sqlx::Transaction<'_, sqlx::Postgres>> {
    let mut tx = f.pool.begin().await?;
    query("SELECT id FROM execution_root WHERE (application_id,id)=($1,$2) FOR NO KEY UPDATE")
        .bind(f.id.0)
        .bind(root)
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}

async fn wait_for_lock(tx: &mut sqlx::PgConnection) -> TestResult {
    tokio::time::timeout(std::time::Duration::from_secs(5),async {
        while !query_scalar::<_,bool>("SELECT EXISTS(SELECT FROM pg_locks WHERE NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))")
            .fetch_one(&mut *tx).await? {tokio::task::yield_now().await;}
        Ok::<_,sqlx::Error>(())
    }).await??;
    Ok(())
}

#[tokio::test]
async fn deadline_rechecked_after_lock_wait_for_authorization_and_success() -> TestResult {
    for finishing in [false, true] {
        let (f, run) = running(false, false).await?;
        let root = run.run_id.0;
        let d = pending(&f, run, request(run)).await?;
        let mut tx = blocker(&f, root).await?;
        let expire = async {
            wait_for_lock(&mut tx).await?;
            query("UPDATE execution_root SET execution_used_us=execution_limit_us-1,running_since=clock_timestamp()
                WHERE (application_id,id)=($1,$2)").bind(f.id.0).bind(root).execute(&mut *tx).await?;
            tx.commit().await?;
            Ok::<_, Box<dyn std::error::Error>>(())
        };
        let (released, denied) = tokio::join!(expire, async {
            if finishing {
                assert_eq!(
                    execution::finish_run(&f.pool, run, success()).await?,
                    FinishState::FenceLost
                );
            } else {
                assert!(matches!(
                    authorize(&f.pool, &d).await?,
                    Outcome::FenceLost | Outcome::Stopped
                ));
            }
            Ok::<_, Box<dyn std::error::Error>>(())
        });
        released?;
        denied?;
        assert_eq!(ledger::sweep(&f.pool, Some(f.id)).await?, 1);
        assert_eq!(liability(&f).await?, (100, 0));
        assert!(query_scalar::<_,bool>("SELECT status='running' AND result IS NULL AND coalesce(model_calls,0)=0 FROM run WHERE (application_id,id)=($1,$2)")
            .bind(f.id.0).bind(root).fetch_one(&f.pool).await?);
    }
    Ok(())
}

#[tokio::test]
async fn cancellation_blocks_queued_send_mutation_admission_and_success_before_drain() -> TestResult
{
    let (f, run) = running(false, false).await?;
    let root = run.run_id.0;
    let d = pending(&f, run, request(run)).await?;
    let Outcome::Applied(receipt) = authorize(&f.pool, &d).await? else {
        return Err("authorization refused".into());
    };
    let mut tx = blocker(&f, root).await?;
    let (cancelled, send) = tokio::join!(
        async {
            wait_for_lock(&mut tx).await?;
            assert_eq!(
                ledger::cancel(&mut tx, f.scope("tenant"), root, root).await?,
                Outcome::Applied(())
            );
            tx.commit().await?;
            Ok::<_, Box<dyn std::error::Error>>(())
        },
        dispatch(&f.pool, run, receipt)
    );
    cancelled?;
    assert_eq!(send?, Outcome::Stopped);
    assert_eq!(
        allocate(&f, root, root, &[child("late", 1)]).await?,
        Outcome::Stopped
    );
    assert_eq!(
        execution::append_box_mutation_event(
            &f.pool,
            run,
            Uuid::now_v7(),
            BoxMutationEvent::Requested,
            &serde_json::json!({})
        )
        .await?,
        LeaseState::CancelRequested
    );
    assert_eq!(
        execution::finish_run(&f.pool, run, success()).await?,
        FinishState::FenceLost
    );
    assert_eq!(
        execution::renew_lease(&f.pool, run, 60000).await?,
        LeaseState::CancelRequested
    );
    ledger::drain(&f.pool, f.scope("tenant"), root).await?;
    assert_eq!(close(&f, root).await?, Outcome::Busy);
    assert_eq!(
        execution::finish_run(&f.pool, run, Finished::Cancelled).await?,
        FinishState::Finished
    );
    ledger::drain(&f.pool, f.scope("tenant"), root).await?;
    assert_eq!(liability(&f).await?, (0, 0));
    assert_eq!(close(&f, root).await?, Outcome::Replayed(()));
    conserved(&f, root).await
}

#[tokio::test]
async fn dispatched_liability_survives_cancellation_until_settlement() -> TestResult {
    let (f, run) = running(false, false).await?;
    let root = run.run_id.0;
    let receipt = start(&f, run, request(run)).await?;
    patina_store::runs::request_run_cancel(&f.pool, f.scope("tenant"), run.run_id).await?;
    ledger::drain(&f.pool, f.scope("tenant"), root).await?;
    assert_eq!(close(&f, root).await?, Outcome::Busy);
    assert_eq!(
        complete(&f, receipt, 3).await?,
        Outcome::Applied(Settlement {
            credit: 4,
            estimated: false
        })
    );
    assert_eq!(
        execution::finish_run(&f.pool, run, Finished::Cancelled).await?,
        FinishState::Finished
    );
    ledger::drain(&f.pool, f.scope("tenant"), root).await?;
    assert_eq!(liability(&f).await?, (0, 4));
    conserved(&f, root).await
}

async fn ask(f: &Fixture, run: RunFence) -> TestResult<Uuid> {
    let wait = patina_tools::InputWait::Questions(vec![Question::Text {
        header: None,
        question: "Which record?".into(),
    }]);
    assert_eq!(
        mcp_tasks::park_call(
            &f.pool,
            run,
            Uuid::now_v7(),
            "checkpoint",
            Destination::Input(&wait)
        )
        .await?,
        Parked::Parked
    );
    Ok(query_scalar(
        "SELECT id FROM run_input WHERE (application_id,run_id)=($1,$2) AND state='open'",
    )
    .bind(f.id.0)
    .bind(run.run_id.0)
    .fetch_one(&f.pool)
    .await?)
}

#[tokio::test]
async fn input_generation_releases_slot_and_only_live_answer_can_wake() -> TestResult {
    for cancel in [false, true] {
        let (f, run) = running(false, false).await?;
        let root = run.run_id.0;
        let input = ask(&f, run).await?;
        assert!(query_scalar::<_,bool>("SELECT n.slot_state IS NULL AND n.wait_kind='human' AND r.human_since IS NOT NULL
            FROM execution_root r JOIN execution_node n ON (r.application_id,r.id)=(n.application_id,n.root_id)
            WHERE (r.application_id,r.id)=($1,$2)").bind(f.id.0).bind(root).fetch_one(&f.pool).await?);
        let mut tx = blocker(&f, root).await?;
        let response = AnswerRunInputRequest::Answer {
            value: QuestionAnswer::Single("one".into()),
        };
        let (released, answer) = tokio::join!(
            async {
                wait_for_lock(&mut tx).await?;
                if cancel {
                    ledger::cancel(&mut tx, f.scope("tenant"), root, root).await?;
                }
                tx.commit().await?;
                Ok::<_, Box<dyn std::error::Error>>(())
            },
            run_inputs::answer(&f.pool, f.scope("tenant"), run.run_id, input, &response)
        );
        released?;
        let answer = answer?;
        assert!(matches!(
            (answer, cancel),
            (Decided::Closed, true) | (Decided::Recorded(_), false)
        ));
        let queued: bool = query_scalar(
            "SELECT status='queued' AND execution_deadline_at>clock_timestamp() FROM run
            WHERE (application_id,id)=($1,$2)",
        )
        .bind(f.id.0)
        .bind(root)
        .fetch_one(&f.pool)
        .await?;
        assert_eq!(queued, !cancel);
    }
    Ok(())
}

#[tokio::test]
async fn expired_lease_returns_one_slot_and_keeps_automated_retry_running() -> TestResult {
    let (f, run) = running(false, false).await?;
    let root = run.run_id.0;
    query("UPDATE run SET durable_fence=fence,step_sequence=1,lease_expires_at=clock_timestamp()-interval '1 second'
        WHERE (application_id,id)=($1,$2)").bind(f.id.0).bind(root).execute(&f.pool).await?;
    assert_eq!(
        execution::recover_ledger_runs(&f.pool, Some(f.id)).await?,
        1
    );
    assert_eq!(
        execution::recover_ledger_runs(&f.pool, Some(f.id)).await?,
        0
    );
    assert!(query_scalar::<_,bool>("SELECT n.slot_state IS NULL AND r.running_since IS NOT NULL
        FROM execution_root r JOIN execution_node n ON (r.application_id,r.id)=(n.application_id,n.root_id)
        WHERE (r.application_id,r.id)=($1,$2)").bind(f.id.0).bind(root).fetch_one(&f.pool).await?);
    assert_eq!(
        execution::renew_lease(&f.pool, run, 60000).await?,
        LeaseState::FenceLost
    );
    Ok(())
}

#[tokio::test]
async fn late_input_expiry_wakes_once_with_a_live_execution_deadline() -> TestResult {
    let (f, run) = running(false, false).await?;
    query("UPDATE run SET input_wait_ms=1 WHERE (application_id,id)=($1,$2)")
        .bind(f.id.0)
        .bind(run.run_id.0)
        .execute(&f.pool)
        .await?;
    let input = ask(&f, run).await?;
    while !query_scalar::<_, bool>(
        "SELECT expires_at<=clock_timestamp() FROM run_input
            WHERE (application_id,run_id,id)=($1,$2,$3)",
    )
    .bind(f.id.0)
    .bind(run.run_id.0)
    .bind(input)
    .fetch_one(&f.pool)
    .await?
    {
        tokio::task::yield_now().await;
    }
    let gate = Barrier::new(2);
    let expire = || async {
        gate.wait().await;
        run_inputs::expire_ledger(&f.pool, Some(f.id)).await
    };
    tokio::try_join!(expire(), expire())?;
    assert!(query_scalar::<_,bool>("SELECT i.state='expired' AND r.status='queued'
            AND r.execution_deadline_at>clock_timestamp() AND e.running_since IS NOT NULL
            AND e.human_since IS NULL AND (SELECT count(*) FROM outbox WHERE run_id=r.id AND topic='run.dispatch')=1
            FROM run r JOIN execution_root e ON (e.application_id,e.id)=(r.application_id,r.execution_root_id)
            JOIN run_input i ON (i.application_id,i.run_id)=(r.application_id,r.id)
            WHERE (r.application_id,r.id,i.id)=($1,$2,$3)")
        .bind(f.id.0).bind(run.run_id.0).bind(input).fetch_one(&f.pool).await?);
    Ok(())
}

#[path = "ledger_authority.rs"]
mod authority;
