use super::*;
use sqlx::{query, query_as};

async fn setup(max_usd: i64, depth: i32) -> TestResult<(Fixture, ClaimedRun)> {
    use patina_store::admin::applications::{UpdateApplication, update_application};
    let f = Fixture::new(None).await?;
    let registration = f.registration(true).await?;
    let defaults = json!({"executionPolicyVersion":"root-ledger-v2","rootDefaults":{

        "limits":{"maxUsd":max_usd,"executionMs":60000,"wallMs":120_000,"maxParallel":1,"maxDepth":depth,
                  "maxModelAttempts":8,"maxModelTurns":8}
    }});
    assert!(matches!(
        update_application(&f.pool, f.app, serde_json::from_value(defaults)?).await?,
        UpdateApplication::Updated(_)
    ));
    query("UPDATE profile_revision SET settings=settings || $2 WHERE profile_id=$1 AND revision=1")
        .bind(&f.profile.0)
        .bind(json!({"delegate":true,"callModels":["scripted"]}))
        .execute(&f.pool)
        .await?;
    query("UPDATE application SET max_web_search='off' WHERE id=$1")
        .bind(f.app.0)
        .execute(&f.pool)
        .await?;
    price_scripted(&f).await?;
    f.enqueue(60_000).await?;
    let claim = f.claim().await?;
    registration.expire(&f.pool).await?;
    Ok((f, claim))
}

#[tokio::test]
async fn monthly_budget_reached_after_claim_prevents_dispatch() -> TestResult {
    let (f, claim) = setup(100, 1).await?;
    query("WITH updated AS (UPDATE application SET monthly_budget_usd=1 WHERE id=$1 RETURNING id)
        INSERT INTO operator_reported_usage(application_id,idempotency_key,request_digest,service,quantity,unit,cost_usd,occurred_at)
        SELECT id,'usage',sha256('usage'::bytea),'search',1,'call',1,now() FROM updated")
        .bind(f.app.0).execute(&f.pool).await?;
    let provider = RecordingProvider::new("openai", [answer("unexpected")]);
    run_with_platform(&f.worker(), &claim, None, &provider, false).await;
    assert!(provider.recorded().is_empty());
    let events = f.events(claim.fence.run_id).await?;
    assert_eq!(
        events.last().unwrap().2["limit"]["reason"],
        "application_budget"
    );
    Ok(())
}

#[tokio::test]
async fn measured_spend_stops_delegate_before_child_start() -> TestResult {
    for monthly in [true, false] {
        let (f, claim) = setup(if monthly { 100 } else { 12 }, 1).await?;
        if monthly {
            query("UPDATE application SET monthly_budget_usd=12 WHERE id=$1")
                .bind(f.app.0)
                .execute(&f.pool)
                .await?;
        }
        let provider = RecordingProvider::new("openai", [request(), answer("unexpected")]);
        run_with_platform(&f.worker(), &claim, None, &provider, false).await;
        assert_eq!(provider.recorded().len(), 1);
        let events = f.events(claim.fence.run_id).await?;
        assert_eq!(
            events.last().unwrap().2["limit"]["reason"],
            if monthly { "application_budget" } else { "usd" }
        );
        assert!(!events.iter().any(|e| e.1 == "subagent.started"));
        let state:(i64,i64,i64,i64)=query_as("SELECT
            (SELECT count(*) FROM execution_node WHERE application_id=$1 AND parent_id IS NOT NULL),
            (SELECT count(*) FROM execution_allocation WHERE application_id=$1 AND dimension='credit'),
            (SELECT count(*) FROM execution_charge_amount WHERE application_id=$1 AND dimension='credit'),
            (SELECT count(*) FROM credit_reservation WHERE application_id=$1)")
            .bind(f.app.0).fetch_one(&f.pool).await?;
        assert_eq!(state, (0, 0, 0, 0));
    }
    Ok(())
}

fn request() -> (Vec<Message>, Option<ProviderUsage>) {
    (
        vec![
            Message::assistant().with_tool_request(
                "ask",
                Ok(CallToolRequestParams::new("delegate")
                    .with_arguments(json!({"task":"solve"}).as_object().unwrap().clone())),
            ),
        ],
        Some(usage_with_finish(Some("tool_calls"))),
    )
}

fn answer(text: &str) -> (Vec<Message>, Option<ProviderUsage>) {
    (
        vec![Message::assistant().with_text(text)],
        Some(usage_with_finish(Some("stop"))),
    )
}

#[tokio::test]
async fn delegate_shares_spend_and_delivers_once() -> TestResult {
    let (f, claim) = setup(37, 1).await?;
    let provider = RecordingProvider::new(
        "openai",
        [request(), answer("private result"), answer("done")],
    );
    run_with_platform(&f.worker(), &claim, None, &provider, false).await;
    let requests = provider.recorded();
    assert_eq!(requests.len(), 3);
    assert!(format!("{:?}", requests[1].messages).contains("root spend: 12 of 37 USD"));
    assert!(!requests[1].tools.iter().any(|n| n == "delegate"));
    assert_eq!(
        format!("{:?}", requests[2].messages)
            .matches("private result")
            .count(),
        1
    );
    let events = f.events(claim.fence.run_id).await?;
    let started = events.iter().find(|e| e.1 == "subagent.started").unwrap();
    assert_eq!(events.iter().filter(|e| e.1 == "spend.updated").count(), 3);
    let node = serde_json::from_value(started.2["executionNodeId"].clone())?;
    let totals: (i64, i64, i64) = query_as(
        "SELECT count(*),sum((SELECT cost_usd FROM operator_model_call o WHERE (o.application_id,o.id)=(execution_charge.application_id,execution_charge.operator_call_id)))::bigint,
            (SELECT count(*) FROM execution_allocation WHERE application_id=$1 AND node_id=$2)
            FROM execution_charge WHERE application_id=$1 AND node_id=$2 AND kind='model'",
    )
    .bind(f.app.0)
    .bind(node)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(totals, (1, 12, 0));
    let view = patina_store::ledger::resource_snapshot(
        &f.pool,
        patina_store::ledger::Reader::Actor(f.scope()),
        claim.fence.run_id.0,
        Some(node),
    )
    .await?
    .unwrap();
    assert_eq!(view.resources.spend.node.usd.to_bits(), 12_f64.to_bits());
    assert_eq!(view.resources.spend.root.usd.to_bits(), 36_f64.to_bits());
    assert_eq!(view.resources.work.depth, 1);
    Ok(())
}

use patina_contracts::v1::ResumeRunRequest;
use patina_store::limit_waits::{Authority, Resume, resume_execution};

fn grant(amount: i32) -> ResumeRunRequest {
    ResumeRunRequest {
        extra_usd: Some(f64::from(amount)),
        extra_model_calls: None,
    }
}

fn private_read() -> (Vec<Message>, Option<ProviderUsage>) {
    (
        vec![
            Message::assistant()
                .with_text("private draft")
                .with_tool_request(
                    "report",
                    Ok(CallToolRequestParams::new("report_problem").with_arguments(
                        json!({"category":"other","message":"example"})
                            .as_object()
                            .unwrap()
                            .clone(),
                    )),
                )
                .with_tool_request(
                    "nested",
                    Ok(CallToolRequestParams::new("delegate")
                        .with_arguments(json!({"task":"recurse"}).as_object().unwrap().clone())),
                ),
        ],
        Some(usage_with_finish(Some("tool_calls"))),
    )
}

#[tokio::test]
async fn delegate_overshoot_waits_for_payoff_then_continues_both_once() -> TestResult {
    let (f, claim) = setup(19, 1).await?;
    let run = claim.fence.run_id;
    let provider = RecordingProvider::new("openai", [request(), private_read()]);
    run_with_platform(&f.worker(), &claim, None, &provider, false).await;
    let before = provider.recorded();
    assert_eq!(before.len(), 2);
    assert!(before[1].tools.iter().any(|tool| tool == "report_problem"));
    assert!(format!("{:?}", before[1].messages).contains("root spend: 12 of 19 USD"));
    let waits = || {
        sqlx::query_scalar::<_,i64>("SELECT count(*) FROM execution_node n JOIN run r
            ON (r.application_id,r.id,r.wait_generation)=(n.application_id,n.run_id,n.wait_generation)
            WHERE n.application_id=$1 AND n.wait_kind='limit' AND r.limit_wait->>'reason'='usd'")
            .bind(f.app.0).fetch_one(&f.pool)
    };
    assert_eq!(waits().await?, 2);
    let top_up = async |key: &str, amount| {
        resume_execution(
            &f.pool,
            f.scope(),
            run.0,
            key,
            grant(amount),
            Authority::Application,
        )
        .await
    };
    assert_eq!(
        top_up("pay", 5).await?,
        Resume::WaitingOnUsd { replayed: false }
    );
    assert_eq!(waits().await?, 2);
    assert_eq!(top_up("continue", 25).await?, Resume::Accepted);
    assert_eq!(top_up("continue", 25).await?, Resume::Replayed);
    assert_eq!(waits().await?, 0);
    let next = f.claim().await?;
    let provider = RecordingProvider::new("openai", [answer("solution"), answer("done")]);
    run_with_platform(&f.worker(), &next, None, &provider, false).await;
    let after = provider.recorded();
    assert_eq!(after.len(), 2);
    assert!(after[0].wire.starts_with(&before[1].wire));
    let visible = patina_store::events::list_run_events(&f.pool, f.app, run, 0, 100).await?;
    assert!(visible.iter().any(|e| e.r#type == "problem.reported"
        && e.payload == json!({"category":"other","message":"example"})));
    let private = format!("{:?}", after[0].messages);
    assert!(private.contains("Problem reported.") && private.contains("no tools available"));
    assert!(private.contains("root spend: 24 of 49 USD"));
    let parent = format!("{:?}", after[1].messages);
    assert!(parent.contains("solution") && !parent.contains("private draft"));
    let row = f.snapshot(run).await?;
    assert_eq!(row.status, "succeeded");
    assert_eq!((row.input_tokens, row.output_tokens), (Some(32), Some(16)));
    let events = f.events(run).await?;
    for kind in [
        "subagent.started",
        "subagent.finished",
        "tool.completed",
        "problem.reported",
    ] {
        assert_eq!(events.iter().filter(|e| e.1 == kind).count(), 1, "{kind}");
    }
    let finish = events.iter().find(|e| e.1 == "subagent.finished").unwrap();
    assert_eq!(
        finish.2["costUsd"]
            .as_str()
            .unwrap()
            .parse::<f64>()?
            .to_bits(),
        24_f64.to_bits()
    );
    Ok(())
}

#[tokio::test]
async fn delegate_depth_refusal_creates_no_child() -> TestResult {
    let (f, claim) = setup(100, 0).await?;
    let provider = RecordingProvider::new("openai", [request(), answer("done")]);
    run_with_platform(&f.worker(), &claim, None, &provider, false).await;
    assert!(format!("{:?}", provider.recorded()[1].messages).contains("call_depth_exceeded"));
    let state: (i64, i64, i64) = query_as(
        "SELECT
            (SELECT count(*) FROM execution_node WHERE application_id=$1 AND kind='delegate'),
            (SELECT count(*) FROM run_event WHERE application_id=$1 AND type='subagent.started'),
            (SELECT sum(consumed)::bigint FROM execution_counter WHERE application_id=$1)",
    )
    .bind(f.app.0)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(state, (0, 0, 0));
    Ok(())
}

async fn reconcile_late_delegate_answer(
    f: &Fixture,
    run: patina_contracts::RunId,
    receipt: patina_store::ledger::provider::Receipt,
) -> TestResult {
    let resources = || {
        patina_store::ledger::resource_snapshot(
            &f.pool,
            patina_store::ledger::Reader::Actor(f.scope()),
            run.0,
            None,
        )
    };
    let recovered = resources().await?.ok_or("missing recovered root")?;
    assert_eq!(
        recovered.root_limit,
        Some(patina_contracts::v1::LimitReason::Usd)
    );
    let spend = recovered.resources.spend;
    assert_eq!(spend.max_usd, Some(100.0));
    // Two completed calls cost $12 each. The lost delegate send is priced at $1 per prompt token.
    assert_eq!(
        spend.root.usd.to_bits(),
        (24.0 + spend.root.estimated_usd).to_bits()
    );
    assert!(spend.root.usd >= 101.0);
    let increase = |key| {
        resume_execution(
            &f.pool,
            f.scope(),
            run.0,
            key,
            grant(1),
            Authority::Application,
        )
    };
    assert_eq!(
        increase("blocked").await?,
        Resume::WaitingOnUsd { replayed: false }
    );
    let turn = Turn {
        text: "late answer".into(),
        assistant: Message::assistant().with_text("late answer"),
        usage: Some(usage_with_finish(Some("stop"))),
    };
    for _ in 0..2 {
        assert!(
            turn.record_call(
                &f.pool,
                receipt.operator_call(),
                Some(receipt),
                false,
                false
            )
            .await
            .is_ok()
        );
    }
    let corrected = resources().await?.ok_or("missing corrected root")?;
    assert_eq!(corrected.root_limit, None);
    let spend = corrected.resources.spend;
    assert_eq!(spend.max_usd, Some(101.0));
    assert_eq!(spend.root.estimated_usd.to_bits(), 0);
    assert_eq!(spend.root.usd.to_bits(), 36_f64.to_bits());
    assert_eq!(
        increase("blocked").await?,
        Resume::WaitingOnUsd { replayed: true }
    );
    assert_eq!(increase("after-correction").await?, Resume::Conflict);
    Ok(())
}

#[tokio::test]
async fn delegate_crash_after_dispatch_bills_late_response_and_replays_private_tools_once()
-> TestResult {
    use patina_store::{
        execution::{recover_ledger_runs, release_for_recovery},
        ledger::{Outcome, provider::find_receipt},
    };
    let (f, claim) = setup(100, 1).await?;
    let run = claim.fence.run_id;
    let mut provider = RecordingProvider::new("openai", [request(), private_read()]);
    provider.pending = Some(tokio::sync::Notify::new());
    let worker = f.worker();
    let mut execution = Box::pin(run_with_platform(&worker, &claim, None, &provider, false));
    tokio::select! {
        ()=&mut execution=>return Err("delegate did not dispatch".into()),
        ()=provider.pending.as_ref().unwrap().notified()=>{}
    }
    drop(execution);
    let id=sqlx::query_scalar("SELECT id FROM execution_charge WHERE application_id=$1 AND purpose='delegate' AND state='dispatched'")
            .bind(f.app.0).fetch_one(&f.pool).await?;
    release_for_recovery(&f.pool, claim.fence).await?;
    assert_eq!(recover_ledger_runs(&f.pool, Some(f.app)).await?, 1);
    let Outcome::Replayed(receipt) = find_receipt(&f.pool, f.scope(), run.0, id).await? else {
        return Err("missing receipt".into());
    };
    reconcile_late_delegate_answer(&f, run, receipt).await?;
    let retry = f.claim().await?;
    let after = RecordingProvider::new("openai", [answer("done")]);
    run_with_platform(&worker, &retry, None, &after, false).await;
    let requests = after.recorded();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        format!("{:?}", requests[0].messages)
            .matches("late answer")
            .count(),
        1
    );
    let events = f.events(run).await?;
    for kind in [
        "subagent.started",
        "subagent.finished",
        "tool.completed",
        "problem.reported",
    ] {
        assert_eq!(events.iter().filter(|e| e.1 == kind).count(), 1, "{kind}");
    }
    let totals:(i64,i64,i64)=query_as("SELECT count(*),sum((SELECT cost_usd FROM operator_model_call o WHERE (o.application_id,o.id)=(execution_charge.application_id,execution_charge.operator_call_id)))::bigint,
            (SELECT count(*) FROM run_tool_evidence WHERE application_id=$1 AND delegation_id IS NOT NULL)
            FROM execution_charge WHERE application_id=$1 AND kind='model' AND purpose='delegate'")
            .bind(f.app.0).fetch_one(&f.pool).await?;
    assert_eq!(totals, (2, 24, 2));
    assert_eq!(f.snapshot(run).await?.status, "succeeded");
    Ok(())
}

#[tokio::test]
async fn delegate_cancellation_stops_the_live_child() -> TestResult {
    let (f, claim) = setup(100, 1).await?;
    let run = claim.fence.run_id;
    let mut provider = RecordingProvider::new("openai", [request()]);
    provider.pending = Some(tokio::sync::Notify::new());
    let worker = f.worker();
    let execution = Box::pin(run_with_platform(&worker, &claim, None, &provider, false));
    let cancel = async {
        provider.pending.as_ref().unwrap().notified().await;
        let holds: i64 =
            sqlx::query_scalar("SELECT count(*) FROM delegation_credit WHERE application_id=$1")
                .bind(f.app.0)
                .fetch_one(&f.pool)
                .await?;
        assert_eq!(holds, 0);
        assert!(
            patina_store::runs::request_run_cancel(&f.pool, f.scope(), run)
                .await?
                .is_some()
        );
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let ((), cancelled) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(execution, cancel)
    })
    .await?;
    cancelled?;
    assert_eq!(provider.recorded().len(), 2);
    assert_eq!(f.snapshot(run).await?.status, "cancelled");
    patina_store::ledger::drain(&f.pool, f.scope(), run.0).await?;
    let completed: bool = sqlx::query_scalar(
            "SELECT completed_at IS NOT NULL FROM execution_node WHERE application_id=$1 AND kind='delegate'")
            .bind(f.app.0).fetch_one(&f.pool).await?;
    assert!(completed);
    Ok(())
}
