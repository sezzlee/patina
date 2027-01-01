use super::*;

async fn assert_parked_events(fixture: &Fixture, id: RunId, outcomes: &[&str]) -> TestResult {
    let events = fixture.events(id).await?;
    let calls = events
        .iter()
        .filter(|(_, kind, _)| kind.starts_with("tool."))
        .collect::<Vec<_>>();
    assert_eq!(calls.len(), 2 * outcomes.len());
    for (pair, outcome) in calls.as_chunks::<2>().0.iter().zip(outcomes) {
        assert_eq!(pair[0].1, "tool.requested");
        assert_eq!(pair[1].1, "tool.completed");
        assert_eq!(pair[0].2["toolCallId"], pair[1].2["toolCallId"]);
        assert_eq!(pair[1].2["outcome"], *outcome);
    }
    assert_eq!(calls[2].2["name"], "bash");
    let transitions: Vec<_> = events
        .iter()
        .filter(|(seq, kind, _)| *seq > calls[2].0 && *seq < calls[3].0 && kind == "status.changed")
        .map(|(_, _, event)| event)
        .collect();
    assert!(!transitions.is_empty());
    for (index, event) in transitions.iter().enumerate() {
        if index % 2 == 0 {
            assert_eq!(event, &&json!({"status":"waiting","waitReason":"box"}));
        } else {
            assert_eq!(event, &&json!({"status":"running"}));
        }
    }
    assert_eq!(transitions.len() % 2, usize::from(outcomes[1] == "failed"));
    Ok(())
}

pub(super) async fn run_native(
    fixture: &Fixture,
    claim: &ClaimedRun,
    provider: &ProviderScript,
    tools: Option<&patina_worker::box_tools::BoxTools<'_>>,
) {
    fixture
        .worker()
        .supervise(claim, &CancellationToken::new(), |agent| async move {
            agent
                .execute_for_box(ModelSource::ApiKey(provider), tools, RemoteTools::default())
                .await
        })
        .await;
}

async fn park_native(fixture: &Fixture) -> TestResult<(ClaimedRun, ProviderScript)> {
    let first = fixture.claim().await?;
    let defs = patina_tools::box_tools::catalog()?
        .into_definitions()
        .collect::<Vec<_>>();
    let catalog = with_agent_tools(Catalog::new(defs)?)?;
    let provider = ProviderScript::new(
        &catalog,
        [
            Ok(turn(&[
                ("bad", "read", json!({"path":"../outside"})),
                ("pending", "bash", json!({"command":"pwd"})),
                ("later", "read", json!({"path":"note.txt"})),
            ])),
            Ok(Message::assistant().with_text("finished")),
        ],
    );
    let id = first.fence.run_id;
    let deadline: chrono::DateTime<chrono::Utc> =
        query_scalar("SELECT execution_deadline_at FROM run WHERE (application_id,id)=($1,$2)")
            .bind(fixture.app.0)
            .bind(id.0)
            .fetch_one(&fixture.pool)
            .await?;
    run_native(fixture, &first, &provider, None).await;
    let waiting:bool = query_scalar("SELECT status='waiting_mcp_task' AND lease_owner IS NULL
        AND box_wait_tool_call_id IS NOT NULL AND box_mutation_in_flight IS NULL AND NOT step_mutation_pending
        AND execution_deadline_at=$3 AND NOT EXISTS (SELECT FROM attempt WHERE run_id=$2 AND ended_at IS NULL)
        AND NOT EXISTS (SELECT FROM provider_run_permit WHERE application_id=$1 AND run_id=$2)
        AND NOT EXISTS (SELECT FROM run_step WHERE application_id=$1 AND run_id=$2 AND kind='tool_intent')
        FROM run WHERE (application_id,id)=($1,$2)")
        .bind(fixture.app.0).bind(id.0).bind(deadline).fetch_one(&fixture.pool).await?;
    let events = fixture.events(id).await?;
    assert!(waiting, "{events:?}");
    assert_eq!(
        events.last().unwrap().2,
        json!({"status":"waiting","waitReason":"box"})
    );
    assert_eq!(events[events.len() - 2].2["name"], "bash");
    Ok((first, provider))
}

pub(super) async fn ready_native(fixture: &Fixture) -> TestResult<ClaimedRun> {
    use patina_store::{
        box_capacity::{BoxHosting, Dispatch},
        execution::claim_with_ready_box,
        test_support::dispatch_run,
    };
    let worker = fixture.registration(true).await?;
    let app = Some(fixture.app);
    assert!(matches!(
        dispatch_run(&fixture.pool, &worker, app, LEASE, QUEUE, None).await?,
        Dispatch::Idle
    ));
    let Dispatch::PrepareBox(candidate) = dispatch_run(
        &fixture.pool,
        &worker,
        app,
        LEASE,
        QUEUE,
        Some(BoxHosting {
            max_lifetime_ms: 600_000,
            named_network: false,
        }),
    )
    .await?
    else {
        return Err("missing box preparation".into());
    };
    assert!(candidate.session_box.is_none());
    let claim = claim_with_ready_box(&fixture.pool, &worker, app, LEASE, QUEUE, candidate.clone())
        .await?
        .ok_or("missing claim")?;
    assert!(
        claim_with_ready_box(&fixture.pool, &worker, app, LEASE, QUEUE, candidate)
            .await?
            .is_none()
    );
    Ok(claim)
}

async fn resume_native(
    fixture: &Fixture,
    first: &ClaimedRun,
    provider: &ProviderScript,
    lose: bool,
) -> TestResult {
    let claim = ready_native(fixture).await?;
    assert_eq!(first.fence.run_id, claim.fence.run_id);
    assert_eq!(first.fence.fence + 1, claim.fence.fence);
    if claim.workflow_id.is_some() {
        use patina_store::session_files::{load_run_workspace, prepare_workspace_upload};
        let snapshot = load_run_workspace(&fixture.pool, claim.fence)
            .await?
            .ok_or("no private workspace")?;
        assert!(snapshot.files.is_empty());
        assert!(
            prepare_workspace_upload(
                &fixture.pool,
                claim.fence,
                snapshot.session,
                &[uuid::Uuid::now_v7()]
            )
            .await?
        );
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    let expected = if lose {
        vec!["bash"]
    } else {
        vec!["bash", "read"]
    };
    let (client, runner) = fake_box_tool_client_for(claim.fence, deadline, expected, lose).await?;
    let client = tokio::sync::Mutex::new(client);
    run_native(
        fixture,
        &claim,
        provider,
        Some(&patina_worker::box_tools::BoxTools::new(&client, deadline)),
    )
    .await;
    drop(client);
    runner.await?;
    let id = claim.fence.run_id;
    let events = fixture.events(id).await?;
    assert_eq!(
        events
            .iter()
            .filter(|(_, kind, _)| kind == "run.started")
            .count(),
        1
    );
    assert_eq!(
        fixture.snapshot(id).await?.status,
        if lose { "needs_attention" } else { "succeeded" },
        "{events:?}"
    );
    let counters: (i32, i32, bool) = query_as(
        "SELECT box_operations, box_trivial_v1, box_opened_at >= box_demanded_at
         FROM run WHERE (application_id,id)=($1,$2)",
    )
    .bind(fixture.app.0)
    .bind(id.0)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(counters, (if lose { 1 } else { 2 }, 1, true));
    if lose {
        assert_parked_events(fixture, id, &["rejected", "uncertain"]).await?;
    } else {
        assert_parked_events(fixture, id, &["rejected", "succeeded", "succeeded"]).await?;
        let prompts = provider.prompts.lock().unwrap();
        assert_eq!(prompts.len(), 2);
        assert!(prompts[1].wire.starts_with(&prompts[0].wire));
    }
    Ok(())
}

#[tokio::test]
async fn on_demand_handover_resumes_one_mutation_and_loss_requires_attention() -> TestResult {
    use patina_store::run_messages;
    for loss in [false, true] {
        let fixture = sandbox_fixture("on_demand").await?;
        let id = fixture.enqueue(60_000).await?;
        let (first, provider) = park_native(&fixture).await?;
        let foreign = Fixture::new(None).await?;
        assert!(
            request_run_cancel(&fixture.pool, foreign.scope(), id)
                .await?
                .is_none()
        );
        let steer = patina_contracts::v1::SendRunMessageRequest {
            text: "after sandbox".into(),
        };
        assert!(matches!(
            run_messages::enqueue(&fixture.pool, fixture.scope(), id, "during-box", &steer).await?,
            run_messages::EnqueueOutcome::Accepted(_)
        ));
        let other = fixture.enqueue(60_000).await?;
        let claim = fixture.claim().await?;
        assert_eq!(claim.fence.run_id, other);
        let plain = ProviderScript::new(
            &with_agent_tools(patina_tools::box_tools::catalog()?)?,
            [Ok(Message::assistant().with_text("plain"))],
        );
        run_native(&fixture, &claim, &plain, None).await;
        assert_eq!(fixture.snapshot(other).await?.status, "succeeded");
        resume_native(&fixture, &first, &provider, loss).await?;
        if !loss {
            let prompts = provider.prompts.lock().unwrap();
            let messages = &prompts[1].messages[..prompts[1].messages.len() - 1];
            let tail: Value = serde_json::from_slice(messages.last().unwrap())?;
            assert_eq!(tail["content"][0]["text"], steer.text);
            assert_eq!(
                String::from_utf8_lossy(&prompts[1].wire)
                    .matches(&steer.text)
                    .count(),
                1
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn on_demand_run_without_a_deadline_claims_its_prepared_box() -> TestResult {
    use patina_store::{
        box_capacity::{BoxHosting, Dispatch},
        test_support::dispatch_run,
    };
    let fixture = sandbox_fixture("on_demand").await?;
    let id = fixture.enqueue(None).await?;
    let (first, provider) = park_native(&fixture).await?;
    let outlasts_minimum: bool = query_scalar(
        "SELECT execution_deadline_at > now() + $3 * interval '1 ms'
         FROM run WHERE (application_id,id)=($1,$2)",
    )
    .bind(fixture.app.0)
    .bind(id.0)
    .bind(patina_store::box_capacity::LEASE_SLICE_MS)
    .fetch_one(&fixture.pool)
    .await?;
    assert!(outlasts_minimum);
    let worker = fixture.registration(true).await?;
    let too_short = dispatch_run(
        &fixture.pool,
        &worker,
        Some(fixture.app),
        LEASE,
        QUEUE,
        Some(BoxHosting {
            max_lifetime_ms: 599_999,
            named_network: false,
        }),
    )
    .await?;
    assert!(matches!(too_short, Dispatch::Idle));
    worker
        .publish_box_capacity(
            &fixture.pool,
            WorkerBoxCapacity {
                sample: None,
                max_run_ms: Some(600_000),
                named_network: false,
                available: Some(true),
            },
            60_000,
        )
        .await?;
    assert_eq!(
        fail_unhostable_box_runs(&fixture.pool, Some(fixture.app)).await?,
        0
    );
    resume_native(&fixture, &first, &provider, false).await
}

#[tokio::test]
async fn on_demand_cancel_or_expiry_closes_the_unsent_call() -> TestResult {
    for cancel in [true, false] {
        let fixture = sandbox_fixture("on_demand").await?;
        let id = fixture.enqueue(60_000).await?;
        park_native(&fixture).await?;
        if cancel {
            request_run_cancel(&fixture.pool, fixture.scope(), id)
                .await?
                .ok_or("missing waiter")?;
            assert_eq!(fixture.snapshot(id).await?.status, "cancelled");
        } else {
            query("UPDATE execution_root SET execution_used_us=execution_limit_us WHERE (application_id,id)=($1,$2)")
                .bind(fixture.app.0)
                .bind(id.0)
                .execute(&fixture.pool)
                .await?;
            assert_eq!(
                patina_store::ledger::sweep(&fixture.pool, Some(fixture.app)).await?,
                1
            );
            patina_store::ledger::drain(&fixture.pool, fixture.scope(), id.0).await?;
            assert_eq!(
                fixture.snapshot(id).await?.failure_code.as_deref(),
                Some("resource_exhausted")
            );
        }
        assert_parked_events(&fixture, id, &["rejected", "failed"]).await?;
    }
    Ok(())
}

#[tokio::test]
async fn on_demand_declares_job_tools_unless_the_session_disables_them() -> TestResult {
    let fixture = sandbox_fixture("on_demand").await?;
    for (policy, enabled) in [
        (None, true),
        (Some(json!({"version":1,"tools":{"native":"none"}})), false),
    ] {
        let id = fixture.enqueue_with_policy(60_000, policy.as_ref()).await?;
        let claim = fixture.claim().await?;
        let local = if enabled {
            patina_tools::box_tools::catalog()?
        } else {
            Catalog::default()
        };
        let names = local
            .provider_tools()
            .into_iter()
            .map(|tool| tool.name.to_string())
            .collect::<Vec<_>>();
        if enabled {
            assert_eq!(
                names,
                [
                    "bash",
                    "edit",
                    "glob",
                    "grep",
                    "job_status",
                    "job_stop",
                    "job_wait",
                    "read",
                    "write"
                ]
            );
        }
        let mut steps = Vec::new();
        if !enabled {
            steps.push(Ok(turn(&[
                ("status", "job_status", json!({})),
                ("wait", "job_wait", json!({"id":"job_1","wait_ms":1})),
                ("stop", "job_stop", json!({"id":"job_1"})),
            ])));
        }
        steps.push(Ok(Message::assistant().with_text("ready")));
        let provider = ProviderScript::new(&with_agent_tools(local)?, steps);
        run_native(&fixture, &claim, &provider, None).await;
        if !enabled {
            assert_events(&fixture, id, &["rejected"; 3]).await?;
        }
        assert_eq!(fixture.snapshot(id).await?.status, "succeeded");
    }
    Ok(())
}

#[tokio::test]
async fn off_omits_native_definitions_and_rejects_a_forged_command() -> TestResult {
    let fixture = sandbox_fixture("off").await?;
    let id = fixture.enqueue(60_000).await?;
    let claim = fixture.claim().await?;
    let provider = ProviderScript::new(
        &with_agent_tools(Catalog::default())?,
        [
            Ok(turn(&[("forged", "bash", json!({"command":"pwd"}))])),
            Ok(Message::assistant().with_text("no shell")),
        ],
    );
    run_native(&fixture, &claim, &provider, None).await;
    assert_events(&fixture, id, &["rejected"]).await?;
    assert_eq!(fixture.snapshot(id).await?.status, "succeeded");
    Ok(())
}

#[tokio::test]
async fn on_demand_workflow_uses_private_workspace_and_retires_its_prefix() -> TestResult {
    use patina_store::workflows::{delete_workflow, list_workflow_invocations};
    let fixture = sandbox_fixture("on_demand").await?;
    query(r#"UPDATE profile_revision SET settings=settings || '{"sessionBox":true}' WHERE profile_id=$1"#)
        .bind(&fixture.profile.0).execute(&fixture.pool).await?;
    let id = workflows::submit(
        &fixture,
        json!({"definition":{"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},"root":{
        "kind":"agent","id":"step","agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile.0,"revision":1}}},"prompt":["calculate"]}}}}),
    )
    .await?;
    workflows::tick(&fixture, 1).await?;
    let (first, provider) = park_native(&fixture).await?;
    let page = list_workflow_invocations(&fixture.pool, fixture.scope(), id, 0, 10)
        .await?
        .ok_or("no page")?;
    assert_eq!(
        page.invocations[0].wait_reason,
        Some(patina_contracts::v1::WaitReason::Box)
    );
    resume_native(&fixture, &first, &provider, false).await?;
    workflows::tick(&fixture, 2).await?;
    delete_workflow(&fixture.pool, fixture.scope(), id).await?;
    let cleanup = patina_store::session_files::next_session_file_cleanup(
        &fixture.pool,
        Some(fixture.app),
        None,
    )
    .await?
    .ok_or("missing retired prefix")?;
    assert_eq!(cleanup.session_id(), first.session_id);
    cleanup.finish().await?;
    Ok(())
}

#[tokio::test]
async fn manifest_signal_appends_only_for_upload_and_replacement() -> TestResult {
    use patina_store::session_files::prepare_session_file_upload;
    let fixture = sandbox_fixture("on_demand").await?;
    let session = fixture.session().await?;
    let provider = ProviderScript::new(
        &with_agent_tools(patina_tools::box_tools::catalog()?)?,
        (0..4).map(|_| Ok(Message::assistant().with_text("plain"))),
    );
    for index in 0..4_u8 {
        if matches!(index, 1 | 3) {
            prepare_session_file_upload(
                &fixture.pool,
                fixture.scope(),
                session,
                "book.xlsx".to_owned().try_into()?,
                10,
            )
            .await?
            .unwrap()
            .record([index; 32])
            .await?
            .unwrap();
        }
        fixture
            .submit_input(session, 60_000, &format!("turn-{index}"), "ignore files")
            .await?;
        let claim = fixture.claim().await?;
        run_native(&fixture, &claim, &provider, None).await;
        assert_eq!(
            fixture.snapshot(claim.fence.run_id).await?.status,
            "succeeded"
        );
    }
    let prompts = provider.prompts.lock().unwrap();
    assert_eq!(prompts.len(), 4);
    for pair in prompts.windows(2) {
        assert!(pair[1].wire.starts_with(&pair[0].wire));
    }
    let counts = prompts
        .iter()
        .map(|prompt| {
            String::from_utf8_lossy(&prompt.wire)
                .matches("book.xlsx")
                .count()
        })
        .collect::<Vec<_>>();
    assert_eq!(counts, [0, 1, 1, 2]);
    Ok(())
}

#[tokio::test]
async fn on_demand_crashes_on_either_side_of_consumption_keep_the_call_open() -> TestResult {
    let fixture = sandbox_fixture("on_demand").await?;
    let id = fixture.enqueue(60_000).await?;
    let (mut previous, provider) = park_native(&fixture).await?;
    for consumed in [false, true] {
        let claim = ready_native(&fixture).await?;
        if consumed {
            let saved = patina_store::mcp_tasks::take_resume(&fixture.pool, claim.fence)
                .await?
                .ok_or("missing continuation")?;
            assert!(saved.box_call);
        }
        query("UPDATE run SET lease_expires_at=now() WHERE (application_id,id,fence)=($1,$2,$3)")
            .bind(fixture.app.0)
            .bind(id.0)
            .bind(claim.fence.fence)
            .execute(&fixture.pool)
            .await?;
        assert_eq!(
            patina_store::execution::recover_expired_runs(&fixture.pool, Some(fixture.app)).await?,
            1
        );
        assert_eq!(fixture.snapshot(id).await?.status, "waiting_mcp_task");
        previous.fence.fence = claim.fence.fence + 1;
    }
    resume_native(&fixture, &previous, &provider, false).await
}

#[tokio::test]
async fn on_demand_preparation_uses_remaining_budget_and_counts_only_current_failures() -> TestResult
{
    use patina_store::{
        box_capacity::{BoxHosting, Dispatch, record_box_start_failure, release_box_preparation},
        test_support::dispatch_run,
    };
    let fixture = sandbox_fixture("on_demand").await?;
    let id = fixture.enqueue(60_000).await?;
    park_native(&fixture).await?;
    query("UPDATE execution_root SET execution_used_us=execution_limit_us-20000000 WHERE (application_id,id)=($1,$2)").bind(fixture.app.0).bind(id.0).execute(&fixture.pool).await?;
    query("UPDATE run SET execution_deadline_at=now()+interval '20 seconds' WHERE (application_id,id)=($1,$2)")
        .bind(fixture.app.0).bind(id.0).execute(&fixture.pool).await?;
    let worker = fixture.registration(true).await?;
    let dispatch = || {
        dispatch_run(
            &fixture.pool,
            &worker,
            Some(fixture.app),
            LEASE,
            QUEUE,
            Some(BoxHosting {
                max_lifetime_ms: 30_000,
                named_network: false,
            }),
        )
    };
    for attempt in 0..=4 {
        let Dispatch::PrepareBox(candidate) = dispatch().await? else {
            return Err("no preparation".into());
        };
        assert!(matches!(dispatch().await?, Dispatch::Idle));
        match attempt {
            0 => release_box_preparation(&fixture.pool, &candidate).await?,
            1 => {
                query("UPDATE run SET box_preparation_expires_at=now() WHERE (application_id,id)=($1,$2)")
                    .bind(fixture.app.0).bind(id.0).execute(&fixture.pool).await?;
                query("UPDATE execution_node SET slot_expires_at=now() WHERE (application_id,id)=($1,$2)").bind(fixture.app.0).bind(id.0).execute(&fixture.pool).await?;
            }
            _ => record_box_start_failure(&fixture.pool, &candidate).await?,
        }
        record_box_start_failure(&fixture.pool, &candidate).await?;
        assert_eq!(
            fixture.snapshot(id).await?.status,
            if attempt == 4 {
                "failed"
            } else {
                "waiting_mcp_task"
            }
        );
    }
    assert_parked_events(&fixture, id, &["rejected", "failed"]).await
}

#[tokio::test]
async fn on_demand_stages_a_large_gateway_result_before_any_box_opens() -> TestResult {
    use patina_object_store::ObjectStore;
    use patina_store::run_results::{FindResult, find};
    use patina_worker::box_tools::{BoxTools, DurableResults};
    let fixture = sandbox_fixture("on_demand").await?;
    let id = fixture.enqueue(60_000).await?;
    let claim = fixture.claim().await?;
    let objects = MemoryObjects::default();
    let tools = BoxTools::deferred(Some(DurableResults {
        pool: &fixture.pool,
        objects: &objects,
        run: claim.fence,
        session: claim.session_id,
    }));
    let catalog = tool_catalog(false, 2048, 128);
    let provider = ProviderScript::new(
        &catalog,
        [
            Ok(turn(&[(
                "order",
                "test_tool",
                json!({"argument":"orders"}),
            )])),
            Ok(Message::assistant().with_text("done")),
        ],
    );
    let dispatcher = GatewayDelivery(Some(&tools));
    fixture
        .worker()
        .supervise(&claim, &CancellationToken::new(), |agent| async move {
            agent
                .execute_with_tools(ModelSource::ApiKey(&provider), &catalog, &dispatcher)
                .await
        })
        .await;
    assert_eq!(fixture.snapshot(id).await?.status, "succeeded");
    let staged:bool=query_scalar("SELECT box_opened_at IS NULL AND box_demanded_at IS NULL FROM run WHERE (application_id,id)=($1,$2)")
        .bind(fixture.app.0).bind(id.0).fetch_one(&fixture.pool).await?;
    assert!(staged);
    fixture
        .submit_input(claim.session_id, 60_000, "followup", "read orders")
        .await?;
    let next = fixture.claim().await?;
    let FindResult::Found(records) = find(&fixture.pool, next.fence, next.session_id, None).await?
    else {
        return Err("saved reference missing after handover".into());
    };
    assert_eq!(records.len(), 1);
    assert_eq!(
        objects.get(&records[0].object_key).await?.unwrap().as_ref(),
        gateway_result_fixture().as_bytes()
    );
    Ok(())
}
