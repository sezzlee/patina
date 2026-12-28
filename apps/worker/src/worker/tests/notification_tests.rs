use std::{sync::Arc, time::Duration};

use patina_store::{
    execution::{FinishState, Finished, LeaseState, renew_lease},
    runs::request_run_cancel,
};
use tokio::{
    sync::{Notify, mpsc},
    time::timeout,
};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use zeroize::Zeroizing;

use crate::tests::{Fixture, TestResult};
use crate::worker::WORKFLOW_HINTS;

#[tokio::test]
async fn postgres_notifications_advance_workflow_before_its_next_sweep() -> TestResult {
    use patina_contracts::v1::{RunResult, WorkflowStatus};
    use patina_store::execution::finish_run;
    use patina_store::workflows::get_workflow;
    use serde_json::json;

    let fixture = Fixture::new(None).await?;
    let url = Zeroizing::new(patina_store::test_database::url().await?.to_owned());
    let mut worker = fixture
        .worker()
        .for_application(fixture.app)
        .with_listen_url(Some(url));
    worker.timing.workflow_poll = Duration::from_secs(120);
    let dispatch = Arc::new(Notify::new());
    let (wake, mut hints) = mpsc::channel(WORKFLOW_HINTS);
    let _listener = worker.start_notification_listener(&dispatch, wake);
    let budget = Duration::from_secs(10);
    timeout(budget, hints.recv())
        .await?
        .ok_or("listener stopped")?;
    let agent = json!({
        "type":"inline","definition":{
            "formatVersion":1,"profile":{"id":fixture.profile.0,"revision":1}
        }
    });
    let id = crate::tests::workflows::submit(
        &fixture,
        json!({
            "definition":{"type":"inline","definition":{
                "formatVersion":1,"inputSchema":{},"outputSchema":{},
                "root":{"kind":"agent","id":"review","agent":agent,"prompt":["Read"]}
            }}
        }),
    )
    .await?;
    timeout(budget, hints.recv())
        .await?
        .ok_or("no creation notification")?;
    let _driver = AbortOnDropHandle::new(tokio::spawn(Arc::new(worker).drive_workflows(hints)));
    timeout(budget, async {
        loop {
            dispatch.notified().await;
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT FROM run WHERE application_id=$1 AND workflow_id=$2)",
            )
            .bind(fixture.app.0)
            .bind(id.0)
            .fetch_one(&fixture.pool)
            .await?;
            if exists {
                break;
            }
        }
        let claim = fixture.claim().await?;
        assert_eq!(claim.workflow_id, Some(id));
        let result = RunResult::Text { text: "done".into(), citations: Vec::new() };
        assert_eq!(
            finish_run(&fixture.pool, claim.fence, Finished::Succeeded(result)).await?,
            FinishState::Finished
        );
        loop {
            let workflow = get_workflow(&fixture.pool, fixture.scope(), id)
                .await?
                .ok_or("missing workflow")?;
            if !matches!(workflow.status, WorkflowStatus::Running {}) {
                assert!(matches!(workflow.status, WorkflowStatus::Succeeded { result } if result == "done"));
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?
}

#[tokio::test]
async fn postgres_notifications_wake_dispatch_and_cancel_before_lease_renewal() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let url = Zeroizing::new(patina_store::test_database::url().await?.to_owned());
    let mut worker = fixture.worker().with_listen_url(Some(url));
    worker.timing.lease_ms = 60_000;
    let dispatch = Arc::new(Notify::new());
    let _listener = worker.start_notification_listener(&dispatch, mpsc::channel(1).0);
    let budget = Duration::from_secs(10);
    timeout(budget, dispatch.notified()).await?;

    let id = fixture.enqueue(60_000).await?;
    timeout(budget, dispatch.notified()).await?;
    let claimed = fixture.claim().await?;
    assert_eq!(claimed.fence.run_id, id);
    assert!(matches!(
        renew_lease(&fixture.pool, claimed.fence, worker.timing.lease_ms).await?,
        LeaseState::Active
    ));

    let cancelled = CancellationToken::new();
    let mut hint = worker.cancel_wakeups.subscribe(id);
    let keep_lease = worker.keep_lease(claimed.fence, &cancelled);
    tokio::pin!(keep_lease);
    timeout(budget, async {
        tokio::select! {
            () = &mut keep_lease => Err("lease ended before cancellation".into()),
            result = async {
                assert!(request_run_cancel(&fixture.pool, fixture.scope(), id).await?.is_some());
                hint.changed().await;
                cancelled.cancelled().await;
                Ok(())
            } => {
                result
            }
        }
    })
    .await?
}
