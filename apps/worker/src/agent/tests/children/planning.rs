use super::*;
use patina_store::execution::{recover_expired_runs, release_for_recovery};
use patina_store::ledger;

async fn planning(
    scenario: impl AsyncFnOnce(Fixture, ClaimedRun) -> TestResult + 'static,
) -> TestResult {
    let (f, mut agent) = configured(true, true, false).await?;
    fleet::run(f.pool.clone(), f.app.0, None, async move {
        enable(&f).await?;
        agent["definition"]["tools"]["planning"] = json!(true);
        let claim = submit(&f, agent).await?;
        let (pool, scope, root) = (f.pool.clone(), f.scope(), claim.fence.run_id.0);
        Box::pin(scenario(f, claim)).await?;
        ledger::drain(&pool, scope, root).await?;
        Ok(())
    })
    .await
}

async fn enable(f: &Fixture) -> TestResult {
    query("UPDATE profile_revision p SET settings=settings||$3 FROM application_profile a
           WHERE (a.application_id,a.profile_id)=($1,$2) AND p.profile_id=a.profile_id AND p.revision=1")
        .bind(f.app.0).bind(&f.profile.0).bind(json!({"planning":true})).execute(&f.pool).await?;
    Ok(())
}

fn amend(base: i64, text: &str) -> Value {
    json!({"baseRevision":base,"startedStages":0,"remaining":[{"id":"review","tasks":[{"id":"read","agent":"writer","task":text}]}]})
}

fn start() -> Value {
    json!({"baseRevision":2,"stage":"review"})
}

async fn recover(f: &Fixture, claim: &ClaimedRun) -> TestResult {
    release_for_recovery(&f.pool, claim.fence).await?;
    assert_eq!(recover_expired_runs(&f.pool, Some(f.app)).await?, 1);
    Ok(())
}

async fn reclaim(f: &Fixture, claim: &ClaimedRun) -> TestResult<ClaimedRun> {
    let next = f.claim().await?;
    assert_eq!(next.fence.run_id, claim.fence.run_id);
    assert!(next.fence.fence > claim.fence.fence);
    Ok(next)
}

async fn resume_interrupted_call(f: &Fixture, claim: &ClaimedRun) -> TestResult {
    use patina_contracts::v1::ResumeRunRequest;
    use patina_store::limit_waits::{Authority, Resume, resume_execution};

    let run = claim.fence.run_id;
    assert_eq!(f.snapshot(run).await?.status, "queued");
    let id = query_scalar(
        "SELECT c.id FROM execution_charge c JOIN execution_root e
           ON (e.application_id,e.id)=(c.application_id,c.root_id)
         WHERE (c.application_id,c.root_id,c.run_id,c.dispatch_fence)=($1,$2,$2,$3)
           AND c.kind='model' AND c.state='estimated' AND e.credit_blocked",
    )
    .bind(f.app.0)
    .bind(run.0)
    .bind(claim.fence.fence)
    .fetch_one(&f.pool)
    .await?;
    let ledger::Outcome::Replayed(receipt) =
        ledger::provider::find_receipt(&f.pool, f.scope(), run.0, id).await?
    else {
        return Err("missing interrupted call receipt".into());
    };

    // The interrupted stream reports usage late but produced no replayable answer.
    let interrupted = Turn {
        text: String::new(),
        assistant: Message::assistant(),
        usage: Some(usage_with_finish(None)),
    };
    assert!(matches!(
        interrupted
            .record_call(&f.pool, receipt.operator_call(), Some(receipt), true, true)
            .await,
        Err(RunError::Limit(LimitReason::Credit, None))
    ));
    let grant = ResumeRunRequest {
        extra_credit: Some(1),
        extra_model_calls: None,
    };
    assert_eq!(
        resume_execution(
            &f.pool,
            f.scope(),
            run.0,
            "resume",
            grant,
            Authority::Application
        )
        .await?,
        Resume::Accepted
    );
    Ok(())
}

#[tokio::test]
async fn disabled_planning_preserves_split_wire_and_rejects_fabricated_calls() -> TestResult {
    let mut baseline = None;
    for (operator, listed) in [(false, false), (true, false), (false, true)] {
        let (f, mut agent) = configured(true, true, false).await?;
        if operator {
            enable(&f).await?;
        }
        if listed {
            agent["definition"]["tools"]["planning"] = json!(true);
        }
        let claim = submit(&f, agent).await?;
        let forged = turn(&[
            ("create", "plan_amend", amend(0, "private")),
            ("start", "plan_start", start()),
            ("read", "plan_read", json!({})),
        ]);
        let requests = play(&f, &claim, "openai", vec![forged, answer("done")]).await;
        assert_eq!(requests.len(), 2);
        let first = &requests[0];
        assert!(first.tools.iter().any(|t| t == "children"));
        assert!(!first.tools.iter().any(|t| t.starts_with("plan_")));
        let body = serde_json::to_vec(&harness_golden::wire_body(&first.wire)?)?;
        assert_eq!(&body, baseline.get_or_insert_with(|| body.clone()));
        assert_eq!(requests[1].last_content().unwrap().content.len(), 3);
        assert!(
            requests[1]
                .last_content()
                .unwrap()
                .content
                .iter()
                .all(|b| b.as_tool_response_text()
                    == Some("no tools available for this name".into()))
        );
        assert_eq!(f.snapshot(claim.fence.run_id).await?.status, "succeeded");
        assert!(
            ledger::plans::by_owner(&f.pool, f.scope(), claim.fence.run_id, None)
                .await?
                .is_none()
        );
    }
    Ok(())
}

// The group key is allocated during admission, after the script starts.
struct JoinProvider(RecordingProvider, &'static str);

#[async_trait]
impl Provider for JoinProvider {
    fn get_name(&self) -> &'static str {
        self.0.name
    }

    async fn stream(
        &self,
        model: &ModelConfig,
        system: &str,
        messages: &[Message],
        tools: &[Tool],
    ) -> Result<MessageStream, ProviderError> {
        if self.0.responses.lock().unwrap().is_empty() {
            let text = messages
                .iter()
                .rev()
                .flat_map(|m| &m.content)
                .find_map(MessageContentBlock::as_tool_response_text)
                .unwrap();
            let group: Value = serde_json::from_str(&text).unwrap();
            assert_eq!(group["indexes"], json!([0]));
            let key = group["key"].as_str().unwrap();
            let wait = turn(&[(self.1, "children", json!({"action":"wait","key":key}))]);
            self.0.responses.lock().unwrap().push_back((
                vec![wait],
                Some(usage_with_finish(
                    (self.0.name == "google").then_some("STOP"),
                )),
            ));
        }
        self.0.stream(model, system, messages, tools).await
    }
}

fn check_revisions(requests: &[RecordedRequest], provider: &str) -> TestResult {
    assert_eq!(requests.len(), 4);
    for name in [
        "plan_amend",
        "plan_read",
        "plan_start",
        "resources",
        "children",
    ] {
        assert!(
            requests[0].tools.iter().any(|tool| tool == name),
            "{provider} missing {name}"
        );
    }
    for (i, revision) in [0, 1, 2, 2].into_iter().enumerate() {
        let note = requests[i].messages.last().unwrap();
        assert!(crate::agent::resources::is_observation(note));
        assert!(
            note.as_concat_text()
                .contains(&format!("Current revision {revision}.")),
            "{provider} request {i}"
        );
    }
    assert_eq!(result(&requests[1])?["revision"], 1);
    assert_eq!(result(&requests[2])?["revision"], 2);
    let resources = result(&requests[3])?;
    assert_eq!(resources["planning"]["reserved"]["children"], 1);
    assert_eq!(resources["planning"]["available"]["amendments"], 5);
    Ok(())
}

async fn prefix(f: Fixture, claim: ClaimedRun, provider: &'static str) -> TestResult {
    let turns = [
        turn(&[("create", "plan_amend", amend(0, "private original"))]),
        turn(&[("replace", "plan_amend", amend(1, "private replacement"))]),
        turn(&[("inspect", "resources", json!({}))]),
    ];
    let response = |m| {
        (
            vec![m],
            Some(usage_with_finish((provider == "google").then_some("STOP"))),
        )
    };
    let mut first = RecordingProvider::new(provider, turns.into_iter().map(response));
    first.pending = Some(tokio::sync::Notify::new());
    let worker = f.worker();
    tokio::select! {
        () = run_with_platform(&worker, &claim, None, &first, false) => return Err("missing request before admission".into()),
        () = first.pending.as_ref().unwrap().notified() => {}
    }
    let mut requests = first.recorded();
    check_revisions(&requests, provider)?;
    recover(&f, &claim).await?;
    resume_interrupted_call(&f, &claim).await?;
    let retry = reclaim(&f, &claim).await?;
    let join = JoinProvider(
        RecordingProvider::new(
            provider,
            [response(turn(&[("begin", "plan_start", start())]))],
        ),
        "join",
    );
    run_with_platform(&worker, &retry, None, &join, false).await;
    let mut replay = join.0.recorded();
    assert_eq!(replay.len(), 2);
    assert_eq!(requests[3].wire, replay[0].wire);
    requests.push(replay.pop().unwrap());
    assert_eq!(
        f.snapshot(claim.fence.run_id).await?.status,
        "waiting_mcp_task"
    );
    let child = f.claim().await?;
    assert_eq!(child.input["text"], "private replacement");
    play(&f, &child, provider, vec![answer("private result")]).await;
    assert_eq!(f.snapshot(child.fence.run_id).await?.status, "succeeded");
    workflows::tick(&f, 1).await?;
    let resumed = reclaim(&f, &retry).await?;
    recover(&f, &resumed).await?;
    let recovered = reclaim(&f, &resumed).await?;
    requests.extend(play(&f, &recovered, provider, vec![answer("merged")]).await);
    assert_eq!(
        result(&requests[5])?["results"][0]["text"],
        "private result"
    );
    assert_eq!(f.snapshot(claim.fence.run_id).await?.status, "succeeded");
    let events = serde_json::to_string(&f.events(claim.fence.run_id).await?)?;
    assert!(!events.contains("private"));
    ledger::drain(&f.pool, f.scope(), claim.fence.run_id.0).await?;
    assert!(matches!(
        f.submit_input(claim.session_id, 60000, "next", "continue")
            .await?,
        AcceptRunOutcome::Accepted(_)
    ));
    let next = f.claim().await?;
    requests.extend(play(&f, &next, provider, vec![answer("done")]).await);
    assert_eq!(requests.len(), 7);
    assert_eq!(f.snapshot(next.fence.run_id).await?.status, "succeeded");
    assert!(
        ledger::plans::by_owner(&f.pool, f.scope(), next.fence.run_id, None)
            .await?
            .is_none()
    );
    ledger::drain(&f.pool, f.scope(), next.fence.run_id.0).await?;
    for pair in requests.windows(2) {
        assert!(pair[1].wire.starts_with(&pair[0].wire), "{provider}");
        assert_eq!(pair[0].tools, pair[1].tools);
    }
    Ok(())
}

#[tokio::test]
async fn revisions_wait_takeover_and_next_turn_keep_the_serialized_prefix() -> TestResult {
    for provider in ["openai", "anthropic", "google"] {
        planning(async move |f, claim| prefix(f, claim, provider).await).await?;
    }
    Ok(())
}

#[tokio::test]
async fn lost_amendment_result_returns_the_original_receipt_after_takeover() -> TestResult {
    planning(lost_result).await
}

async fn lost_result(f: Fixture, claim: ClaimedRun) -> TestResult {
    let worker = f.worker();
    let interrupt = CancellationToken::new();
    let (sent, received) = tokio::sync::oneshot::channel();
    let original = tokio::select! {
        () = worker.supervise(&claim, &interrupt, |agent| async move {
            let short = agent.plan_tool("plan_amend", "short", &amend(0, "oversized"), 128).await?;
            let patina_tools::DispatchOutcome::RejectedWithMessage(text) = short else {
                panic!("oversized receipt committed")
            };
            assert_eq!(serde_json::from_str::<Value>(&text).unwrap()["code"], "result_too_large");
            let result = agent.plan_tool("plan_amend", "stable", &amend(0, "first"), 2048).await?;
            let patina_tools::DispatchOutcome::Succeeded(output) = result else { panic!("amendment refused") };
            sent.send(output.model).unwrap();
            std::future::pending().await
        }) => return Err("missing committed receipt".into()),
        result = received => result?,
    };
    recover(&f, &claim).await?;
    let retry = reclaim(&f, &claim).await?;
    let requests = play(
        &f,
        &retry,
        "openai",
        vec![
            turn(&[("stable", "plan_amend", amend(0, "first"))]),
            turn(&[("different", "plan_amend", amend(0, "different"))]),
            answer("done"),
        ],
    )
    .await;
    assert_eq!(
        requests[1].last_content().unwrap().content[0]
            .as_tool_response_text()
            .unwrap(),
        original
    );
    assert_eq!(result(&requests[2])?["code"], "revision_conflict");
    let events = f.events(claim.fence.run_id).await?;
    assert_eq!(
        events
            .iter()
            .filter(|(_, kind, _)| kind == "plan.created")
            .count(),
        1
    );
    Ok(())
}

#[tokio::test]
async fn excess_capacity_and_unknown_targets_create_no_plan_or_children() -> TestResult {
    planning(refused).await
}

async fn refused(f: Fixture, claim: ClaimedRun) -> TestResult {
    let mut wide = amend(0, "one");
    wide["remaining"][0]["tasks"] = json!(
        (0..3)
            .map(|i| json!({"id":format!("task_{i}"),"agent":"writer","task":"one"}))
            .collect::<Vec<_>>()
    );
    let mut unknown = amend(0, "two");
    unknown["remaining"][0]["tasks"][0]["agent"] = json!("unknown");
    let requests = play(
        &f,
        &claim,
        "openai",
        vec![
            turn(&[("too_many", "plan_amend", wide)]),
            turn(&[("unknown", "plan_amend", unknown)]),
            turn(&[("inspect", "plan_read", json!({}))]),
            answer("done"),
        ],
    )
    .await;
    assert_eq!(
        result(&requests[1])?,
        json!({"status":"rejected","code":"plan_limit_exceeded","dimension":"children","required":3,"available":2})
    );
    assert_eq!(result(&requests[2])?["code"], "target_unavailable");
    assert_eq!(result(&requests[3])?["revision"], 0);
    assert_eq!(
        query_scalar::<_, i64>(
            "SELECT count(*) FROM run WHERE application_id=$1 AND execution_parent_run_id=$2"
        )
        .bind(f.app.0)
        .bind(claim.fence.run_id.0)
        .fetch_one(&f.pool)
        .await?,
        0
    );
    Ok(())
}

#[tokio::test]
async fn stage_pages_round_trip_utf8_and_reject_misaligned_offsets() -> TestResult {
    planning(async move |f, claim| {
        let change = amend(0, &"🦀".repeat(2048));
        let stage = &change["remaining"][0];
        let encoded = serde_json::to_string(stage)?;
        let offset = encoded.floor_char_boundary(8192);
        let page = |id, n| turn(&[(id, "plan_read", json!({"stage":"review","offset":n}))]);
        let requests = play(
            &f,
            &claim,
            "openai",
            vec![
                turn(&[("create", "plan_amend", change.clone())]),
                page("first", 0),
                page("second", offset),
                page("broken", offset - 1),
                answer("done"),
            ],
        )
        .await;
        let first = result(&requests[2])?;
        let second = result(&requests[3])?;
        assert_eq!(first["nextOffset"], offset);
        assert!(second["nextOffset"].is_null());
        assert_eq!(
            serde_json::from_str::<Value>(&format!(
                "{}{}",
                first["text"].as_str().unwrap(),
                second["text"].as_str().unwrap()
            ))?,
            *stage
        );
        assert_eq!(result(&requests[4])?["field"], "offset");
        Ok(())
    })
    .await
}

mod publication;
