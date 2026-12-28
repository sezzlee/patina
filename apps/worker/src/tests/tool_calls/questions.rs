use super::*;

async fn asking_fixture() -> TestResult<Fixture> {
    let fixture = Fixture::new(None).await?;
    query(r#"UPDATE profile_revision SET settings = settings || '{"askUser":true,"sandboxMode":"off"}' WHERE profile_id = $1"#)
        .bind(&fixture.profile.0).execute(&fixture.pool).await?;
    Ok(fixture)
}

#[tokio::test]
async fn unanswered_question_returns_no_answer_to_the_waiting_call() -> TestResult {
    let fixture = asking_fixture().await?;
    let run = fixture.enqueue(60_000).await?;
    query("UPDATE run SET input_wait_ms = 1 WHERE (application_id, id) = ($1, $2)")
        .bind(fixture.app.0)
        .bind(run.0)
        .execute(&fixture.pool)
        .await?;
    let catalog = with_agent_tools(Catalog::new([patina_tools::ask_user::definition()?])?)?;
    let provider = ProviderScript::new(
        &catalog,
        [
            Ok(turn(&[(
                "ask",
                "ask_user",
                json!({"questions":[{"kind":"text","question":"Where?"}]}),
            )])),
            Ok(Message::assistant().with_text("No answer received.")),
        ],
    );
    for resumed in [false, true] {
        let claim = fixture.claim().await?;
        assert_eq!(claim.resumed, resumed);
        fixture
            .worker()
            .supervise(&claim, &CancellationToken::new(), |agent| {
                let provider = &provider;
                async move {
                    agent
                        .execute_for_box(
                            ModelSource::ApiKey(provider),
                            None,
                            RemoteTools::default(),
                        )
                        .await
                }
            })
            .await;
        if !resumed {
            tokio::time::sleep(Duration::from_millis(5)).await;
            patina_store::run_inputs::expire(&fixture.pool, Some(fixture.app)).await?;
        }
    }
    assert_eq!(fixture.snapshot(run).await?.status, "succeeded");
    let responses = provider.responses.lock().unwrap();
    let [(id, false, text)] = responses[0].as_slice() else {
        return Err("expected one tool response".into());
    };
    assert_eq!(id, "ask");
    assert!(text.contains("no_answer"));
    Ok(())
}

#[tokio::test]
async fn ask_user_parks_without_spending_budget_and_resumes_before_steer() -> TestResult {
    for name in ["openai", "anthropic"] {
        ask_and_steer(name).await?;
    }
    Ok(())
}

#[expect(
    clippy::too_many_lines,
    reason = "Follow one question batch and its exact prompt prefix across two workers"
)]
async fn ask_and_steer(name: &'static str) -> TestResult {
    use patina_contracts::v1::{
        AnswerRunInputRequest as Answer, QuestionAnswer, SendRunMessageRequest,
    };
    use patina_store::{
        run_inputs::{self, Decided},
        run_messages,
    };
    let fixture = asking_fixture().await?;
    let run = fixture.enqueue(60_000).await?;
    let first = fixture.claim().await?;
    let catalog = with_agent_tools(Catalog::new([patina_tools::ask_user::definition()?])?)?;
    let mut provider = ProviderScript::new(
        &catalog,
        [
            Ok(turn(&[(
                "ask",
                "ask_user",
                json!({"questions":[
                    {"kind":"text","question":"private question"},
                    {"kind":"choice","question":"Select colors","multiple":true,"options":[{"id":"red","label":"Red"},{"id":"blue","label":"Blue"}]},
                    {"kind":"choice","header":"Size","question":"Which size?","multiple":false,"allowOther":true,
                     "options":[{"id":"s","label":"Small","description":"Compact","recommended":true},{"id":"m","label":"Medium"}]},
                    {"kind":"choice","question":"Extras?","multiple":true,"allowOther":true,
                     "options":[{"id":"box","label":"Box"},{"id":"card","label":"Card"}]}
                ]}),
            )]).with_thinking("private reasoning", "opaque signature")),
            Ok(Message::assistant().with_text("done")),
            Ok(Message::assistant().with_text("next turn")),
        ],
    );
    provider.name = name;
    let provider = &provider;
    fixture
        .worker()
        .supervise(&first, &CancellationToken::new(), |agent| async move {
            agent
                .execute_for_box(ModelSource::ApiKey(provider), None, RemoteTools::default())
                .await
        })
        .await;
    let scope = fixture.scope();
    let ids: Vec<Uuid> = query_scalar("SELECT id FROM run_input WHERE application_id=$1 AND run_id=$2 AND state='open' ORDER BY request_key")
        .bind(fixture.app.0).bind(run.0).fetch_all(&fixture.pool).await?;
    assert_eq!(ids.len(), 4);
    let parked = || {
        query_scalar::<_,i64>("SELECT (extract(epoch FROM paused_budget)*1000000)::bigint FROM run r
        WHERE application_id=$1 AND id=$2 AND status='waiting_mcp_task' AND lease_owner IS NULL AND execution_deadline_at IS NULL
        AND NOT EXISTS (SELECT FROM provider_run_permit WHERE application_id=$1 AND run_id=$2)")
        .bind(fixture.app.0).bind(run.0).fetch_one(&fixture.pool)
    };
    let budget = parked().await?;
    assert!(budget > 0);
    let other = patina_store::sessions::ActorScope {
        application_id: ApplicationId(Uuid::now_v7()),
        ..scope
    };
    let answer = Answer::Answer {
        value: QuestionAnswer::Single("private answer".into()),
    };
    assert!(
        run_inputs::detail(&fixture.pool, other, run, ids[0])
            .await?
            .is_none()
    );
    assert_eq!(
        run_inputs::answer(&fixture.pool, other, run, ids[0], &answer).await?,
        Decided::NotFound
    );
    let receipt = run_inputs::answer(&fixture.pool, scope, run, ids[0], &answer).await?;
    assert!(matches!(receipt, Decided::Recorded(_)));
    assert_eq!(
        run_inputs::answer(&fixture.pool, scope, run, ids[1], &answer).await?,
        Decided::Invalid
    );
    assert!(matches!(
        run_messages::enqueue(
            &fixture.pool,
            scope,
            run,
            "during-input",
            &SendRunMessageRequest {
                text: "after answer".into()
            }
        )
        .await?,
        run_messages::EnqueueOutcome::Accepted(_)
    ));
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(parked().await?, budget);
    for (id, value) in [
        (
            ids[3],
            json!({"source":"mixed","optionIds":["card"],"text":"private extra"}),
        ),
        (ids[2], json!({"source":"custom","text":"s"})),
    ] {
        let reply = serde_json::from_value(json!({"action":"answer","value":value}))?;
        assert!(matches!(
            run_inputs::answer(&fixture.pool, scope, run, id, &reply).await?,
            Decided::Recorded(_)
        ));
    }
    let selection = Answer::Answer {
        value: QuestionAnswer::Multiple(vec!["blue".into()]),
    };
    assert!(matches!(
        run_inputs::answer(&fixture.pool, scope, run, ids[1], &selection).await?,
        Decided::Recorded(_)
    ));
    let restored: i64 = query_scalar("SELECT (extract(epoch FROM execution_deadline_at - clock_timestamp())*1000000)::bigint FROM run WHERE application_id=$1 AND id=$2 AND paused_budget IS NULL")
        .bind(fixture.app.0).bind(run.0).fetch_one(&fixture.pool).await?;
    assert!((budget - 2_000_000..=budget).contains(&restored));
    let interrupted = fixture.claim().await?;
    patina_store::execution::release_for_recovery(&fixture.pool, interrupted.fence).await?;
    recover_expired_runs(&fixture.pool, Some(fixture.app)).await?;
    let second = fixture.claim().await?;
    assert!(second.resumed && second.fence.fence > first.fence.fence);
    fixture
        .worker()
        .supervise(&second, &CancellationToken::new(), |agent| async move {
            agent
                .execute_for_box(ModelSource::ApiKey(provider), None, RemoteTools::default())
                .await
        })
        .await;
    assert_eq!(fixture.snapshot(run).await?.status, "succeeded");
    assert_eq!(
        run_inputs::answer(&fixture.pool, scope, run, ids[0], &answer).await?,
        receipt
    );
    assert_eq!(
        run_inputs::detail(&fixture.pool, scope, run, ids[0])
            .await?
            .unwrap()
            .answer,
        Some(answer)
    );
    let events = fixture.events(run).await?;
    let requested: Vec<_> = events
        .iter()
        .filter(|(_, kind, _)| kind == "tool.requested")
        .collect();
    assert_eq!(requested.len(), 1);
    let completed: Vec<_> = events
        .iter()
        .filter(|(_, kind, _)| kind == "tool.completed")
        .collect();
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].2["outcome"], "succeeded");
    assert_eq!(completed[0].2["toolCallId"], requested[0].2["toolCallId"]);
    let events = serde_json::to_string(&events)?;
    assert!(
        !events.contains("private question")
            && !events.contains("private answer")
            && !events.contains("private extra")
    );
    assert!(matches!(
        fixture
            .submit_input(first.session_id, 60_000, "next", "follow up")
            .await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let next = fixture.claim().await?;
    fixture
        .worker()
        .supervise(&next, &CancellationToken::new(), |agent| async move {
            agent
                .execute_for_box(ModelSource::ApiKey(provider), None, RemoteTools::default())
                .await
        })
        .await;
    assert_eq!(
        fixture.snapshot(next.fence.run_id).await?.status,
        "succeeded"
    );
    let result: Value = serde_json::from_str(&provider.responses.lock().unwrap()[0][0].2)?;
    assert_eq!(
        result["answers"],
        json!([
            {"action":"answer","source":"text","value":"private answer"},
            {"action":"answer","source":"option","value":["blue"]},
            {"action":"answer","source":"custom","value":{"source":"custom","text":"s"}},
            {"action":"answer","source":"mixed","value":{"source":"mixed","optionIds":["card"],"text":"private extra"}}
        ])
    );
    let prompts = provider.prompts.lock().unwrap();
    assert_eq!(prompts.len(), 3);
    for pair in prompts.windows(2) {
        assert!(pair[1].wire.starts_with(&pair[0].wire));
        assert!(pair[1].messages.starts_with(&pair[0].messages));
    }
    let messages = &prompts[1].messages[..prompts[1].messages.len() - 1];
    let call = std::str::from_utf8(&messages[messages.len() - 3])?;
    assert!(call.contains("opaque signature") && call.contains("private question"));
    let result = std::str::from_utf8(&messages[messages.len() - 2])?;
    assert!(result.contains("private answer") && result.contains("blue"));
    let steer: Value = serde_json::from_slice(messages.last().unwrap())?;
    assert_eq!(steer["content"][0]["text"], "after answer");
    Ok(())
}

#[tokio::test]
async fn overlapping_questions_accrue_one_human_wait_outside_active_time() -> TestResult {
    let f = asking_fixture().await?;
    let options = patina_store::runs::RunOptions {
        max_total_input_wait_ms: Some(serde_json::from_value(json!(120_000))?),
        ..Default::default()
    };
    let AcceptRunOutcome::Accepted(accepted) = f
        .submit_with_options(f.session().await?, None, "wait", "ask", options)
        .await?
    else {
        return Err("expected an accepted run".into());
    };
    let run = accepted.run.id;
    let catalog = with_agent_tools(Catalog::new([patina_tools::ask_user::definition()?])?)?;
    let questions = json!({"questions":[{"kind":"text","question":"Where?"},{"kind":"text","question":"When?"}]});
    let provider = ProviderScript::new(
        &catalog,
        [
            Ok(turn(&[("ask", "ask_user", questions)])),
            Ok(Message::assistant().with_text("done")),
        ],
    );
    for resumed in [false, true] {
        let claim = f.claim().await?;
        assert!(matches!(claim.deadline_ms, Some(1..=3_600_000)));
        assert_eq!(claim.resumed, resumed);
        f.worker()
            .supervise(&claim, &CancellationToken::new(), |agent| {
                let provider = &provider;
                async move {
                    agent
                        .execute_for_box(
                            ModelSource::ApiKey(provider),
                            None,
                            RemoteTools::default(),
                        )
                        .await
                }
            })
            .await;
        if !resumed {
            let waiting_since: chrono::DateTime<chrono::Utc> = query_scalar(
                "SELECT human_since FROM execution_root WHERE application_id=$1 AND id=$2",
            )
            .bind(f.app.0)
            .bind(run.0)
            .fetch_one(&f.pool)
            .await?;
            query("UPDATE run_metrics SET active_since=now()-interval '100 seconds',paused_at=paused_at-interval '90 seconds' WHERE application_id=$1 AND run_id=$2")
                .bind(f.app.0).bind(run.0).execute(&f.pool).await?;
            let ids: Vec<Uuid> =
                query_scalar("SELECT id FROM run_input WHERE application_id=$1 AND run_id=$2")
                    .bind(f.app.0)
                    .bind(run.0)
                    .fetch_all(&f.pool)
                    .await?;
            assert_eq!(ids.len(), 2);
            let answer = serde_json::from_value(json!({"action":"answer","value":"now"}))?;
            for id in ids {
                assert!(matches!(
                    patina_store::run_inputs::answer(&f.pool, f.scope(), run, id, &answer).await?,
                    patina_store::run_inputs::Decided::Recorded(_)
                ));
            }
            let measured: bool = query_scalar(
                "SELECT human_wait_used_us>0 AND human_wait_used_us<=extract(epoch FROM clock_timestamp()-$3)*1000000
                AND human_wait_limit_us=120000000
                AND human_since IS NULL AND paused_at IS NULL AND active_since > now()-interval '30 seconds'
                FROM execution_root e JOIN run_metrics m ON (e.application_id,e.id)=(m.application_id,m.run_id)
                WHERE e.application_id=$1 AND e.id=$2",
            )
            .bind(f.app.0)
            .bind(run.0)
            .bind(waiting_since)
            .fetch_one(&f.pool)
            .await?;
            assert!(measured);
        }
    }
    assert_eq!(f.snapshot(run).await?.status, "succeeded");
    Ok(())
}

#[tokio::test]
async fn model_call_limit_after_input_keeps_the_answer_until_resume() -> TestResult {
    let f = asking_fixture().await?;
    query("UPDATE profile_revision SET max_model_calls=1 WHERE profile_id=$1")
        .bind(&f.profile.0)
        .execute(&f.pool)
        .await?;
    let run = f.enqueue(None).await?;
    let catalog = with_agent_tools(Catalog::new([patina_tools::ask_user::definition()?])?)?;
    let provider = ProviderScript::new(
        &catalog,
        [
            Ok(turn(&[(
                "ask",
                "ask_user",
                json!({"questions":[{"kind":"text","question":"Where?"}]}),
            )])),
            Ok(Message::assistant().with_text("Saved the draft.")),
        ],
    );
    for attempt in 0..3 {
        let claim = f.claim().await?;
        f.worker()
            .supervise(&claim, &CancellationToken::new(), |agent| {
                let provider = &provider;
                async move {
                    agent
                        .execute_for_box(
                            ModelSource::ApiKey(provider),
                            None,
                            RemoteTools::default(),
                        )
                        .await
                }
            })
            .await;
        if attempt == 0 {
            let id = query_scalar("SELECT id FROM run_input WHERE application_id=$1 AND run_id=$2")
                .bind(f.app.0)
                .bind(run.0)
                .fetch_one(&f.pool)
                .await?;
            let answer = serde_json::from_value(json!({"action":"answer","value":"here"}))?;
            patina_store::run_inputs::answer(&f.pool, f.scope(), run, id, &answer).await?;
        } else if attempt == 1 {
            assert_eq!(
                f.events(run).await?.last().unwrap().2["limit"]["reason"],
                "model_calls"
            );
            assert_eq!(provider.control_requests.lock().unwrap().len(), 1);
            assert_eq!(
                patina_store::limit_waits::resume(
                    &f.pool,
                    f.scope(),
                    run,
                    "one",
                    patina_contracts::v1::ResumeRunRequest {
                        extra_model_calls: Some(1),
                        extra_usd: None
                    }
                )
                .await?,
                patina_store::limit_waits::Resume::Accepted
            );
        }
    }
    assert_eq!(f.snapshot(run).await?.status, "succeeded");
    assert!(
        provider
            .responses
            .lock()
            .unwrap()
            .iter()
            .flatten()
            .any(|(_, _, s)| s.contains("here"))
    );
    let prompts = provider.prompts.lock().unwrap();
    assert!(prompts[1].wire.starts_with(&prompts[0].wire));
    Ok(())
}
