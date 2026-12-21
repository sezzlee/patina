use super::*;
use crate::tests::subscription::{Server, response};
use hyper::StatusCode;
use patina_providers::{ApiKey, ApiKeyProvider, build_worker_api_key_provider_at};
use patina_store::ledger::{Amounts, Dimension, Limits, Outcome, RootAdmission, admit_root};
use sqlx::{query, query_as};
use std::sync::atomic::AtomicUsize;

async fn ledger_run(f: &Fixture, limit: i64) -> TestResult<ClaimedRun> {
    let session = f.session().await?;
    query("UPDATE application SET execution_policy_version='root-ledger-v1',root_service_limit=100,service_input_token_rate=1,service_output_token_rate=1,
        root_execution_limit_us=60000000,root_wall_limit_us=3600000000,root_max_depth=2,root_max_parallel=1
        WHERE id=$1").bind(f.app.0).execute(&f.pool).await?;
    let mut tx = f.pool.begin().await?;
    let input = RootAdmission {
        session,
        key: "test",
        request_digest: b"request",
        policy_digest: b"policy",
        authority_digest: b"owner",
        experiment_variant: None,
        profile: Limits {
            amounts: Amounts::from([
                (Dimension::ModelAttempts, limit),
                (Dimension::ModelTurns, 1),
            ]),
            ..Limits::default()
        },
        request: Limits::default(),
    };
    let Outcome::Applied(id) = admit_root(&mut tx, f.scope(), &input).await? else {
        return Err("root refused".into());
    };
    query("WITH inserted AS (INSERT INTO run(application_id,id,session_id,idempotency_key,request_digest,input,max_output_tokens,
        execution_policy_version,execution_node_id,deadline_ms,status,fence,lease_owner,lease_expires_at)
        VALUES ($1,$2,$3,'test',sha256('request'::bytea),'{}',32,'root-ledger-v1',$2,60000,
                'running',1,'fixture',clock_timestamp()+interval '5 minutes') RETURNING id,fence,lease_owner)
        INSERT INTO attempt(run_id,fence,worker_id) SELECT id,fence,lease_owner FROM inserted")
        .bind(f.app.0).bind(id.0).bind(session.0).execute(&mut *tx).await?;
    let claim = patina_store::ledger::Transition::Claim {
        fence: 1,
        until: chrono::Utc::now() + chrono::TimeDelta::minutes(5),
        prepared: None,
    };
    assert_eq!(
        patina_store::ledger::transition(&mut tx, f.scope(), id.0, id.0, claim).await?,
        Outcome::Applied(())
    );
    tx.commit().await?;
    let mut claim = provider_request_tests::schema_run("gpt-5.5", "medium");
    claim.execution_policy_version = patina_store::execution::ROOT_LEDGER.into();
    claim.fence.application_id = f.app;
    claim.fence.run_id = id;
    claim.session_id = session;
    Ok(claim)
}

async fn assert_fallback_parked(
    f: &Fixture,
    claim: &ClaimedRun,
    result: Result<Turn, RunError>,
) -> TestResult {
    let Err(refusal) = result else {
        return Err("fallback exceeded the model attempt cap".into());
    };
    let parked = f
        .worker()
        .settle_park(claim.fence, Err(refusal), true, None)
        .await;
    assert!(matches!(parked, Err(RunError::Parked)));
    let event = f
        .events(claim.fence.run_id)
        .await?
        .pop()
        .ok_or("missing limit wait")?;
    assert_eq!(event.1, "status.changed");
    assert_eq!(
        event.2,
        json!({"status":"waiting","waitReason":"limit","limit":{"reason":"model_calls"}})
    );
    Ok(())
}

async fn fallback(limit: i64) -> TestResult {
    let f = Fixture::new(None).await?;
    let claim = ledger_run(&f, limit).await?;
    let app = f.app.0;
    let pool = f.pool.clone();
    let sends = Arc::new(AtomicUsize::new(0));
    let counter = sends.clone();
    let server = Server::serve(
        tokio::net::TcpListener::bind(("127.0.0.1", 0)).await?,
        move |_, _| {
            let pool = pool.clone();
            let number = counter.fetch_add(1, Ordering::SeqCst) + 1;
            async move {
                let (current,total):(i64,i64)=query_as("SELECT count(*) FILTER (WHERE c.state='dispatched'),count(*)
                FROM execution_charge c JOIN operator_model_call o ON (o.application_id,o.id)=(c.application_id,c.operator_call_id)
                WHERE c.application_id=$1 AND o.recovery_estimated_input_tokens=10")
                .bind(app).fetch_one(&pool).await.unwrap();
                assert_eq!(current, 1);
                assert_eq!(usize::try_from(total).unwrap(), number);
                if number == 1 {
                    response(
                        StatusCode::BAD_REQUEST,
                        "application/json",
                        r#"{"error":{"type":"invalid_request_error","message":"encrypted content could not be verified"}}"#,
                    )
                } else {
                    response(
                        StatusCode::OK,
                        "text/event-stream",
                        concat!(
                            "data: {\"type\":\"response.output_text.delta\",\"sequence_number\":1,\"item_id\":\"msg_1\",\"output_index\":0,\"content_index\":0,\"delta\":\"Hello\"}\n\n",
                            "data: {\"type\":\"response.completed\",\"sequence_number\":2,\"response\":{\"id\":\"resp_1\",\"object\":\"response\",\"status\":\"completed\",\"model\":\"gpt-5.5\",\"usage\":{\"input_tokens\":2,\"output_tokens\":1,\"total_tokens\":3}}}\n\n"
                        ),
                    )
                }
            }
        },
    );
    let provider = build_worker_api_key_provider_at(
        ApiKeyProvider::OpenAi,
        &server.base,
        ApiKey::new("fixture"),
    )?;
    let agent = AgentRun {
        pool: &f.pool,
        run: &claim,
        cancellation: CancellationToken::new(),
        handover: &CancellationToken::new(),
        tool_cancel_grace: Duration::ZERO,
        ready: None,
        box_mutation: BoxMutation::default(),
        deadline: None,
        context_trimming: ContextTrimming::default(),
        interrupted: Interrupted::default(),
        objects: None,
        test_context_limit: None,
    };
    let mut config = ModelConfig::new("gpt-5.5");
    config.max_tokens = Some(32);
    for created in 0..limit {
        let mut message = Message::user().with_text("Hello");
        message.created = created;
        let request = ModelRequest {
            context_remaining: None,
            generation: Purpose::Main.generation(claim.fence, 1, ""),
            input_estimate: 10,
            config: &config,
            instructions: "",
            messages: &[message],
            tools: &[],
        };

        let result = agent
            .stream_step(
                &ModelSource::ApiKey(provider.as_ref()),
                &request,
                &mut UsageTotals::default(),
                None,
                None,
            )
            .await;
        if limit == 1 {
            assert_fallback_parked(&f, &claim, result).await?;
        } else {
            assert!(matches!(result,Ok(turn) if turn.text=="Hello"));
        }
    }
    assert_eq!(sends.load(Ordering::SeqCst), usize::try_from(limit)?);
    let rows:Vec<(i64,String,i64)>=query_as("SELECT c.provider_attempt_number,c.state,a.settled FROM execution_charge c
        JOIN execution_charge_amount a ON (a.application_id,a.root_id,a.charge_id)=(c.application_id,c.root_id,c.id)
        WHERE c.application_id=$1 AND a.dimension='credit' ORDER BY c.provider_attempt_number")
        .bind(app).fetch_all(&f.pool).await?;
    assert_eq!(rows[0], (1, "void".into(), 0));
    assert_eq!(rows.len(), usize::try_from(limit)?);
    if limit == 2 {
        assert_eq!(rows[1], (2, "measured".into(), 3));
    }
    Ok(())
}

#[tokio::test]
async fn every_send_has_a_committed_receipt_and_replay_sends_nothing() -> TestResult {
    fallback(2).await
}

#[tokio::test]
async fn refused_fallback_never_reaches_the_provider() -> TestResult {
    fallback(1).await
}

#[tokio::test]
async fn capped_unpriced_model_fails_before_sending() -> TestResult {
    let f = Fixture::new(None).await?;
    query("UPDATE application SET monthly_budget_usd=1,max_web_search='off' WHERE id=$1")
        .bind(f.app.0)
        .execute(&f.pool)
        .await?;
    let id = f.enqueue(60_000).await?;
    let claim = f.claim().await?;
    let provider = RecordingProvider::new(
        "openai",
        [(
            vec![Message::assistant().with_text("unexpected")],
            Some(usage_with_finish(Some("stop"))),
        )],
    );
    run_with_platform(&f.worker(), &claim, None, &provider, false).await;
    assert!(provider.recorded().is_empty());
    assert_eq!(
        f.snapshot(id).await?.failure_code.as_deref(),
        Some("unpriced_model")
    );
    Ok(())
}

#[tokio::test]
async fn dispatch_uses_the_pinned_model_and_respects_revocation() -> TestResult {
    use patina_store::admin::applications::{UpdateApplication, update_application};
    let f = Fixture::new(None).await?;
    let registration = f.registration(true).await?;
    let defaults = json!({"executionPolicyVersion":"root-ledger-v2","rootDefaults":{

        "limits":{"executionMs":60000,"wallMs":120_000,"maxParallel":1,
                  "maxModelAttempts":4,"maxModelTurns":3}
    }});
    assert!(matches!(
        update_application(&f.pool, f.app, serde_json::from_value(defaults)?).await?,
        UpdateApplication::Updated(_)
    ));
    let result = dispatch_before_and_after_revocation(&f).await;
    registration.expire(&f.pool).await?;
    let [before, after] = result?;
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].config.model_name, "scripted");
    assert!(after.is_empty());
    Ok(())
}

async fn dispatch_before_and_after_revocation(
    f: &Fixture,
) -> TestResult<[Vec<RecordedRequest>; 2]> {
    // The scripted model has no output price for metered search.
    let policy = json!({"version":1,"tools":{
        "native":"none","gateway":{"mode":"allowlist","tools":[]},"webSearch":{"mode":"off"}
    }});
    let mut dispatches = [Vec::new(), Vec::new()];
    for revoke in [false, true] {
        f.enqueue_with_policy(60_000, Some(&policy)).await?;
        let claim = f.claim().await?;
        assert_eq!(claim.model.as_deref(), Some("scripted"));
        if revoke {
            query("DELETE FROM application_profile WHERE application_id=$1 AND profile_id=$2")
                .bind(f.app.0)
                .bind(&f.profile.0)
                .execute(&f.pool)
                .await?;
        }
        let provider = RecordingProvider::new(
            "openai",
            [(
                vec![Message::assistant().with_text("done")],
                Some(usage_with_finish(Some("stop"))),
            )],
        );
        run_with_platform(&f.worker(), &claim, None, &provider, false).await;
        dispatches[usize::from(revoke)] = provider.recorded();
    }
    Ok(dispatches)
}

// Only seed the future admission records. Dispatch and replay use real leases.
async fn shared_root(f: &Fixture) -> TestResult<uuid::Uuid> {
    use patina_runtime::authority::{Authority, Choice, Subject};
    let session = f.session().await?;
    let id = uuid::Uuid::now_v7();
    let authority = Authority {
        subject: Subject::Agent {
            catalog: None,
            digest: "test".into(),
        },
        profile: f.profile.0.clone(),
        revision: 1,
        model: "scripted-usd".into(),
        choice: Choice::Profile,
        credential: Some(format!("apikey:{}", f.profile.0)),
        credential_id: Some(
            sqlx::query_scalar("SELECT id::text FROM provider_key WHERE name=$1")
                .bind(&f.profile.0)
                .fetch_one(&f.pool)
                .await?,
        ),
        tiers: std::collections::BTreeMap::new(),
        destinations: std::collections::BTreeSet::new(),
        permissions: patina_runtime::authority::Permissions::default(),
    };
    let mut tx = f.pool.begin().await?;
    query("INSERT INTO execution_root(application_id,id,tenant_id,actor_id,kind,policy_version,ledger_format,policy_digest,
            max_usd,wall_deadline_at,execution_limit_us,max_depth,max_parallel)
        VALUES($1,$2,'tenant','actor','run','root-ledger-v2',2,'policy',1,now()+interval '1 hour',60000000,2,1)")
        .bind(f.app.0).bind(id).execute(&mut *tx).await?;
    query("INSERT INTO execution_node(application_id,root_id,id,kind,depth,admission_key,request_digest,run_id,
          state,depth_ceiling,parallel_ceiling,authority_digest)
        VALUES ($1,$2,$2,'run',0,'test','request',$2,'open',2,1,$3)")
        .bind(f.app.0).bind(id).bind(authority.digest()?.as_slice()).execute(&mut *tx).await?;
    query("INSERT INTO execution_authority(application_id,root_id,node_id,format_version,effective,authority_digest)
        VALUES($1,$2,$2,2,$3,$4)").bind(f.app.0).bind(id).bind(sqlx::types::Json(&authority)).bind(authority.digest()?.as_slice()).execute(&mut *tx).await?;
    query("INSERT INTO run(application_id,id,session_id,idempotency_key,request_digest,input,max_output_tokens,
        execution_policy_version,execution_node_id,deadline_ms)
        VALUES($1,$2,$3,'test',sha256('request'::bytea),$4,32000,'root-ledger-v2',$2,60000)")
        .bind(f.app.0).bind(id).bind(session.0).bind(json!({"kind":"text","text":"hello"})).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(id)
}

#[tokio::test]
async fn shared_budget_dispatches_large_output_parks_and_replays_the_answer_after_resume()
-> TestResult {
    use patina_store::{
        execution::claim_run,
        limit_waits::{Resume, resume},
    };
    let f = Fixture::new(None).await?;
    price_scripted(&f).await?;
    let id = shared_root(&f).await?;
    let worker = f.registration(true).await?;
    query("UPDATE worker_registration SET adapters=jsonb_set(adapters,'{patina}',adapters->'patina' ||
        '{\"executionLedgerFormats\":[2],\"maintenanceLedgerFormats\":[2]}'::jsonb) WHERE instance_id=$1")
        .bind(worker.instance_id).execute(&f.pool).await?;
    let claim = || claim_run(&f.pool, &worker, Some(f.app), 60000, 60000);
    let run = claim().await?.ok_or("missing claim")?;
    let provider = RecordingProvider::new(
        "openai",
        [(
            vec![Message::assistant().with_text("done")],
            Some(usage_with_finish(Some("stop"))),
        )],
    );
    run_with_platform(&f.worker(), &run, None, &provider, false).await;
    assert_eq!(provider.recorded().len(), 1);
    let charges = patina_store::ledger::charges(&f.pool, f.app, id).await?;
    assert_eq!(charges[0].cost_usd.as_deref(), Some("12"));
    let event = f
        .events(run.fence.run_id)
        .await?
        .pop()
        .ok_or("missing park")?;
    assert_eq!(event.2["limit"]["reason"], "usd");
    let grant = patina_contracts::v1::ResumeRunRequest {
        extra_usd: Some(20.0),
        extra_model_calls: None,
    };
    assert_eq!(
        resume(&f.pool, f.scope(), run.fence.run_id, "grant", grant).await?,
        Resume::Accepted
    );
    let resumed = claim().await?.ok_or("no resumed claim")?;
    run_with_platform(&f.worker(), &resumed, None, &provider, false).await;
    assert_eq!(f.snapshot(run.fence.run_id).await?.status, "succeeded");
    assert!(provider.recorded().is_empty());
    worker.expire(&f.pool).await?;
    Ok(())
}
