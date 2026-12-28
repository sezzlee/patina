use patina_contracts::RunId;
use patina_store::{
    execution::RunFence,
    run_inputs::{self, Decided},
    sessions::ActorScope,
};
use patina_tools::mcp::{Elicitation, ElicitationAnswer};
use serde_json::{Value, json};
use sqlx::query;
use uuid::Uuid;

use super::{Fixture, TestResult, writing_connection};

fn requests() -> [(String, Elicitation); 2] {
    [
        (
            "ask".to_owned(),
            Elicitation::Form {
                message: "Which repository?".into(),
                schema: json!({"type": "object",
                    "properties": {"repo": {"type": "string"}}, "required": ["repo"]}),
            },
        ),
        (
            "page".to_owned(),
            Elicitation::Url {
                message: "Confirm on the site".into(),
                url: "https://mcp.example/confirm".into(),
                elicitation_id: "e1".into(),
            },
        ),
    ]
}

fn owner(fixture: &Fixture) -> ActorScope<'_> {
    ActorScope {
        application_id: fixture.id,
        tenant_id: "mine",
        actor_id: "actor",
    }
}

fn accept(content: &Value) -> ElicitationAnswer {
    ElicitationAnswer::Accept {
        content: content.as_object().cloned(),
    }
}

async fn decide(
    fixture: &Fixture,
    scope: ActorScope<'_>,
    run: RunId,
    input: Uuid,
    answer: ElicitationAnswer,
) -> TestResult<Decided> {
    use patina_contracts::v1::AnswerRunInputRequest as Answer;
    let answer = match answer {
        ElicitationAnswer::Accept { content } => Answer::Accept { content },
        ElicitationAnswer::Decline => Answer::Decline,
        ElicitationAnswer::Cancel => Answer::Cancel,
    };
    Ok(run_inputs::answer(&fixture.pool, scope, run, input, &answer).await?)
}

async fn asked(fixture: &Fixture, count: usize) -> TestResult<(RunFence, Vec<Uuid>)> {
    let (run, server, _) = writing_connection(fixture).await?;
    if count == 1 {
        query("UPDATE run SET input_wait_ms=5 WHERE (application_id,id)=($1,$2)")
            .bind(fixture.id.0)
            .bind(run.run_id.0)
            .execute(&fixture.pool)
            .await?;
    }
    let requests = requests();
    let wait = patina_tools::InputWait::Elicitation {
        server,
        grant: None,
        definition: [1; 32],
        round: 1,
        asked: patina_tools::mcp::InputRequired {
            state: None,
            requests: requests[..count].to_vec(),
        },
        operation: None,
    };
    assert_eq!(
        patina_store::mcp_tasks::park_call(
            &fixture.pool,
            run,
            Uuid::now_v7(),
            "{}",
            patina_store::mcp_tasks::Destination::Input(&wait)
        )
        .await?,
        patina_store::mcp_tasks::Parked::Parked
    );
    let ids = sqlx::query_scalar(
        "SELECT id FROM run_input WHERE (application_id,run_id)=($1,$2) ORDER BY request_key",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .fetch_all(&fixture.pool)
    .await?;
    Ok((run, ids))
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "the scenario follows successive supervisor claims over one input round"
)]
async fn a_parked_task_asks_its_end_user_once_per_request_and_returns_the_answers_once()
-> TestResult {
    use patina_store::mcp_tasks::{self, Asking, Park, Parked, TaskAnswers};
    use std::time::Duration;

    let fixture = Fixture::new(4, None).await?;
    let (run, server, _) = writing_connection(&fixture).await?;
    let parked = mcp_tasks::park(
        &fixture.pool,
        run,
        Park {
            tool_call_id: Uuid::now_v7(),
            server_id: server,
            server_url: "https://mcp.example/mcp",
            operation_id: None,
            grant_generation: None,
            task_id: "t-1",
            expires_at: None,
            poll_after: Duration::ZERO,
            checkpoint: "{}",
        },
    )
    .await?;
    assert_eq!(parked, Parked::Parked);
    let claim = |owner: &'static str| {
        let pool = fixture.pool.clone();
        let app = fixture.id;
        async move {
            sqlx::query(
                "UPDATE run_mcp_task SET claim_until = clock_timestamp()
                     WHERE (application_id, run_id) = ($1, $2) AND claim_owner IS NOT NULL",
            )
            .bind(app.0)
            .bind(run.run_id.0)
            .execute(&pool)
            .await?;
            let mut claims =
                mcp_tasks::claim_due(&pool, Some(app), owner, 8, Duration::from_secs(60)).await?;
            TestResult::Ok(claims.pop().ok_or("expected a due task")?)
        }
    };
    let requests = requests();
    let first = claim("a").await?;
    assert_eq!(
        mcp_tasks::ask(&fixture.pool, &first, "a", &requests[..1], None).await?,
        Asking::Parked
    );
    let input: Uuid =
        sqlx::query_scalar("SELECT id FROM run_input WHERE (application_id, run_id) = ($1, $2)")
            .bind(fixture.id.0)
            .bind(run.run_id.0)
            .fetch_one(&fixture.pool)
            .await?;
    let run_id = RunId(run.run_id.0);
    let suspended: bool = sqlx::query_scalar(
        "SELECT claim_owner IS NULL AND next_poll_at = 'infinity' FROM run_mcp_task
             WHERE (application_id, run_id) = ($1, $2)",
    )
    .bind(fixture.id.0)
    .bind(run_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(suspended);
    assert!(
        patina_store::mcp_tasks::claim_due(
            &fixture.pool,
            Some(fixture.id),
            "b",
            8,
            Duration::from_secs(60)
        )
        .await?
        .is_empty()
    );
    assert!(
        run_inputs::detail(&fixture.pool, owner(&fixture), run_id, input)
            .await?
            .is_some()
    );
    assert!(matches!(
        decide(
            &fixture,
            owner(&fixture),
            run_id,
            input,
            accept(&json!({"repo": "router"}))
        )
        .await?,
        Decided::Recorded(_)
    ));
    let third = claim("c").await?;
    let TaskAnswers::Answered(answers) = mcp_tasks::answers(&fixture.pool, &third, "c").await?
    else {
        return Err("the answers should be returned once".into());
    };
    assert_eq!(
        answers,
        [("ask".to_owned(), accept(&json!({"repo": "router"})))]
    );
    assert!(matches!(
        mcp_tasks::answers(&fixture.pool, &third, "c").await?,
        TaskAnswers::NoOpenRound
    ));
    let fourth = claim("d").await?;
    assert!(!fourth.asking);
    assert_eq!(
        mcp_tasks::ask(&fixture.pool, &fourth, "d", &requests[..1], None).await?,
        Asking::AlreadyAnswered
    );
    let opened: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM run_input WHERE (application_id, run_id) = ($1, $2)",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(opened, 1);
    Ok(())
}

#[tokio::test]
async fn an_mcp_input_is_answered_only_by_its_end_user_and_only_once() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let (run, ids) = asked(&fixture, 2).await?;
    let run_id = RunId(run.run_id.0);
    let owner = owner(&fixture);
    let stranger = ActorScope {
        tenant_id: "theirs",
        ..owner
    };
    assert!(
        run_inputs::detail(&fixture.pool, stranger, run_id, ids[0])
            .await?
            .is_none()
    );
    let detail = run_inputs::detail(&fixture.pool, owner, run_id, ids[0])
        .await?
        .ok_or("the end user reads their input")?;
    assert!(matches!(
        detail.request,
        patina_contracts::v1::InputRequest::McpElicitation {
            request: patina_contracts::v1::ServerQuestion::Form { .. },
            ..
        }
    ));
    assert!(matches!(
        decide(
            &fixture,
            stranger,
            run_id,
            ids[0],
            accept(&json!({"repo": "x"}))
        )
        .await?,
        Decided::NotFound
    ));
    assert!(matches!(
        decide(&fixture, owner, run_id, ids[0], accept(&json!({"repo": 7}))).await?,
        Decided::Invalid
    ));
    assert!(matches!(
        decide(
            &fixture,
            owner,
            run_id,
            ids[0],
            accept(&json!({"repo": "router"}))
        )
        .await?,
        Decided::Recorded(_)
    ));
    assert!(matches!(
        decide(&fixture, owner, run_id, ids[0], ElicitationAnswer::Decline).await?,
        Decided::Closed
    ));
    assert!(
        matches!(
            decide(&fixture, owner, run_id, ids[1], accept(&json!({}))).await?,
            Decided::Invalid
        ),
        "a page takes no content"
    );
    assert_eq!(
        patina_store::runs::find_run(&fixture.pool, owner, run_id)
            .await?
            .unwrap()
            .pending_inputs
            .len(),
        1
    );
    Ok(())
}
#[tokio::test]
async fn deleting_a_server_closes_inline_inputs_and_retains_the_sealed_url() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let (run, ids) = asked(&fixture, 2).await?;
    let server = sqlx::query_scalar(
        "SELECT server_id FROM run_input WHERE (application_id, run_id, id) = ($1, $2, $3)",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .bind(ids[1])
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(
        patina_store::gateway::external::delete_server(&fixture.pool, fixture.id, server).await?,
        patina_store::gateway::external::ServerDeletion::Deleted
    );
    for id in &ids {
        let detail = run_inputs::detail(&fixture.pool, owner(&fixture), run.run_id, *id)
            .await?
            .unwrap();
        assert_eq!(detail.state, patina_contracts::v1::InputState::Closed);
        if *id == ids[1] {
            assert_eq!(
                serde_json::to_value(detail.request)?["request"]["elicitationId"],
                "e1"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn answers_reach_the_run_once_and_remain_sealed() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let (run, ids) = asked(&fixture, 2).await?;
    let run_id = run.run_id;
    let scope = owner(&fixture);
    let form = accept(&json!({"repo":"router"}));
    let page = ElicitationAnswer::Accept { content: None };
    for (id, answer) in [(ids[0], form.clone()), (ids[1], page.clone())] {
        assert!(matches!(
            decide(&fixture, scope, run_id, id, answer).await?,
            Decided::Recorded(_)
        ));
    }
    // A URL answer retried with explicit null must match the omitted form.
    let retry = serde_json::from_value(json!({"action":"accept","content":null}))?;
    assert!(matches!(
        run_inputs::answer(&fixture.pool, scope, run_id, ids[1], &retry).await?,
        Decided::Recorded(_)
    ));
    let resumed = super::claim(&fixture).await?;
    let response = patina_store::mcp_tasks::take_resume(&fixture.pool, resumed)
        .await?
        .unwrap();
    let patina_tools::InputResult::Elicitation { answers, .. } =
        serde_json::from_str(&response.outcome)?
    else {
        return Err("wrong continuation".into());
    };
    assert_eq!(answers["ask"], form);
    assert_eq!(answers["page"], page);
    assert!(
        patina_store::mcp_tasks::take_resume(&fixture.pool, resumed)
            .await?
            .is_none()
    );
    let sealed: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM run_input WHERE application_id = $1 AND run_id = $2
               AND (sealed_request IS NOT NULL AND sealed_answer IS NOT NULL)",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(sealed, 2);
    Ok(())
}

#[tokio::test]
async fn revoked_forwarding_cancels_the_round_without_disclosing_an_earlier_answer() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let (run, ids) = asked(&fixture, 2).await?;
    assert!(matches!(
        decide(
            &fixture,
            owner(&fixture),
            run.run_id,
            ids[0],
            accept(&json!({"repo":"router"}))
        )
        .await?,
        Decided::Recorded(_)
    ));
    query("UPDATE session SET execution_policy=execution_policy-'approvals'-'gatewayApprovalKind' WHERE application_id=$1 AND id=(SELECT session_id FROM run WHERE application_id=$1 AND id=$2)").bind(fixture.id.0).bind(run.run_id.0).execute(&fixture.pool).await?;
    assert!(matches!(
        decide(
            &fixture,
            owner(&fixture),
            run.run_id,
            ids[1],
            ElicitationAnswer::Decline
        )
        .await?,
        Decided::Closed
    ));
    query("UPDATE application SET allow_approval_forwarding=false WHERE id=$1")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;
    assert!(crate::run_messages::try_claim(&fixture).await?.is_none());
    query("UPDATE application SET allow_approval_forwarding=true WHERE id=$1")
        .bind(fixture.id.0)
        .execute(&fixture.pool)
        .await?;
    let resumed = super::claim(&fixture).await?;
    let response = patina_store::mcp_tasks::take_resume(&fixture.pool, resumed)
        .await?
        .unwrap();
    let patina_tools::InputResult::Elicitation { answers, .. } =
        serde_json::from_str(&response.outcome)?
    else {
        return Err("wrong continuation".into());
    };
    assert_eq!(answers["ask"], ElicitationAnswer::Cancel);
    assert_eq!(answers["page"], ElicitationAnswer::Cancel);
    Ok(())
}

#[tokio::test]
async fn an_expired_input_reaches_the_server_as_a_cancel() -> TestResult {
    let fixture = Fixture::new(4, None).await?;
    let (run, ids) = asked(&fixture, 1).await?;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let (sweep, answer) = tokio::join!(
        run_inputs::expire(&fixture.pool, Some(fixture.id)),
        decide(
            &fixture,
            owner(&fixture),
            run.run_id,
            ids[0],
            ElicitationAnswer::Decline
        )
    );
    sweep?;
    assert!(matches!(answer?, Decided::Closed));
    let resumed = super::claim(&fixture).await?;
    let response = patina_store::mcp_tasks::take_resume(&fixture.pool, resumed)
        .await?
        .unwrap();
    let patina_tools::InputResult::Elicitation { answers, .. } =
        serde_json::from_str(&response.outcome)?
    else {
        return Err("wrong continuation".into());
    };
    assert_eq!(answers["ask"], ElicitationAnswer::Cancel);
    let resolved: Vec<Value> = sqlx::query_scalar(
        "SELECT payload FROM run_event WHERE application_id = $1 AND run_id = $2
               AND type = 'input.resolved'",
    )
    .bind(fixture.id.0)
    .bind(run.run_id.0)
    .fetch_all(&fixture.pool)
    .await?;
    assert_eq!(resolved.len(), 1);
    assert_eq!(resolved[0]["resolution"], "expired");
    Ok(())
}
