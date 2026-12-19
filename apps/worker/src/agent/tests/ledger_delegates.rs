use super::*;
use sqlx::{query, query_as};

use patina_contracts::v1::FundingMode::{self, Metered, ServiceFunded};

async fn setup(mode: FundingMode, credit: i64, depth: i32) -> TestResult<(Fixture, ClaimedRun)> {
    use patina_store::admin::applications::{UpdateApplication, update_application};
    let f = Fixture::new(None).await?;
    let registration = f.registration(true).await?;
    let defaults = json!({"executionPolicyVersion":"root-ledger-v2","rootDefaults":{
        "serviceLimit":credit,"serviceInputTokenRate":1,"serviceOutputTokenRate":1,
        "limits":{"credit":credit,"executionMs":60000,"wallMs":120_000,"maxParallel":1,"maxDepth":depth,
                  "maxModelAttempts":8,"maxModelTurns":8}
    }});
    assert!(matches!(
        update_application(&f.pool, f.app, serde_json::from_value(defaults)?).await?,
        UpdateApplication::Updated(_)
    ));
    query("UPDATE profile_revision SET settings=settings || $2 WHERE profile_id=$1 AND revision=1")
        .bind(&f.profile.0)
        .bind(json!({"delegate":true,"callModels":["scripted"],"background":true}))
        .execute(&f.pool)
        .await?;
    query("UPDATE application SET max_web_search='off' WHERE id=$1")
        .bind(f.app.0)
        .execute(&f.pool)
        .await?;
    if matches!(mode, Metered) {
        query("INSERT INTO credit_allocation(application_id,tenant_id,revision,ceiling,
               max_attempt_charge,input_token_rate,output_token_rate,declared_provider_overshoot,revoked)
               VALUES ($1,'tenant',1,$2,1,1,1,0,false)")
            .bind(f.app.0).bind(credit).execute(&f.pool).await?;
    }
    f.enqueue(60_000).await?;
    let claim = f.claim().await?;
    registration.expire(&f.pool).await?;
    Ok((f, claim))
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

#[test]
fn ledger_opt_in_delegate_shares_credit_and_delivers_once() -> TestResult {
    crate::tests::ledger_guards::run(async {
        let (f, claim) = setup(Metered, 37, 1).await?;
        let provider = RecordingProvider::new(
            "openai",
            [request(), answer("private result"), answer("done")],
        );
        run_with_platform(&f.worker(), &claim, None, &provider, false).await;
        let requests = provider.recorded();
        assert_eq!(requests.len(), 3);
        assert!(
            format!("{:?}", requests[1].messages).contains("root budget remaining: 25 credits")
        );
        assert!(!requests[1].tools.iter().any(|n| n == "delegate"));
        assert_eq!(
            format!("{:?}", requests[2].messages)
                .matches("private result")
                .count(),
            1
        );
        let events = f.events(claim.fence.run_id).await?;
        let started = events.iter().find(|e| e.1 == "subagent.started").unwrap();
        assert!(started.2.get("reservedCredits").is_none());
        let node = serde_json::from_value(started.2["executionNodeId"].clone())?;
        let totals: (i64, i64, i64) = query_as(
            "SELECT count(*),sum(measured_credit)::bigint,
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
            None,
        )
        .await?
        .unwrap();
        assert!(matches!(view.resources.credit.mode, Metered));
        assert_eq!(view.resources.credit.root_consumed, 36);
        assert_eq!(view.resources.work.depth, 1);
        Ok(())
    })
}

use patina_contracts::v1::ResumeRunRequest;
use patina_store::limit_waits::{Authority, Resume, resume_execution};

fn grant(amount: i64) -> ResumeRunRequest {
    ResumeRunRequest {
        extra_credit: Some(amount),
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

#[test]
fn ledger_opt_in_delegate_overshoot_waits_for_payoff_then_continues_both_once() -> TestResult {
    crate::tests::ledger_guards::run(async {
        let (f, claim) = setup(ServiceFunded, 19, 1).await?;
        let run = claim.fence.run_id;
        let provider = RecordingProvider::new("openai", [request(), private_read()]);
        run_with_platform(&f.worker(), &claim, None, &provider, false).await;
        let before = provider.recorded();
        assert_eq!(before.len(), 2);
        assert!(
            format!("{:?}", before[1].messages).contains("root budget remaining: 7 service units")
        );
        let waits = || {
            sqlx::query_scalar::<_,i64>("SELECT count(*) FROM execution_node n JOIN run r
            ON (r.application_id,r.id,r.wait_generation)=(n.application_id,n.run_id,n.wait_generation)
            WHERE n.application_id=$1 AND n.wait_kind='limit' AND r.limit_wait->>'reason'='credit'")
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
            Resume::WaitingOnCredit { replayed: false }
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
        let private = format!("{:?}", after[0].messages);
        assert!(private.contains("Problem reported.") && private.contains("no tools available"));
        assert!(private.contains("root budget remaining: 25 service units"));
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
        assert_eq!(finish.2["costCredits"], 24);
        Ok(())
    })
}

#[test]
fn ledger_opt_in_delegate_depth_refusal_creates_no_child() -> TestResult {
    crate::tests::ledger_guards::run(async {
        let (f, claim) = setup(ServiceFunded, 100, 0).await?;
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
    })
}

#[test]
fn ledger_opt_in_delegate_crash_after_dispatch_bills_late_response_and_replays_private_tools_once()
-> TestResult {
    crate::tests::ledger_guards::run(async {
        use patina_store::{
            execution::{recover_ledger_runs, release_for_recovery},
            ledger::{Outcome, provider::find_receipt},
        };
        let (f, claim) = setup(ServiceFunded, 100, 1).await?;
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
        assert_eq!(
            resume_execution(
                &f.pool,
                f.scope(),
                run.0,
                "blocked",
                grant(1),
                Authority::Application
            )
            .await?,
            Resume::Conflict
        );
        let turn = Turn {
            text: "late answer".into(),
            assistant: Message::assistant().with_text("late answer"),
            usage: Some(usage_with_finish(Some("stop"))),
        };
        for _ in 0..2 {
            assert!(matches!(
                turn.record_call(
                    &f.pool,
                    receipt.operator_call(),
                    Some(receipt),
                    false,
                    false
                )
                .await,
                Err(RunError::Limit(LimitReason::Credit, None))
            ));
        }
        assert_eq!(
            resume_execution(
                &f.pool,
                f.scope(),
                run.0,
                "continue",
                grant(1),
                Authority::Application
            )
            .await?,
            Resume::Accepted
        );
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
        let totals:(i64,i64,i64)=query_as("SELECT count(*),sum(measured_credit)::bigint,
            (SELECT count(*) FROM run_tool_evidence WHERE application_id=$1 AND delegation_id IS NOT NULL)
            FROM execution_charge WHERE application_id=$1 AND kind='model' AND purpose='delegate'")
            .bind(f.app.0).fetch_one(&f.pool).await?;
        assert_eq!(totals, (2, 24, 2));
        assert_eq!(f.snapshot(run).await?.status, "succeeded");
        Ok(())
    })
}

#[test]
fn ledger_opt_in_delegate_cancellation_stops_the_live_child() -> TestResult {
    crate::tests::ledger_guards::run(async {
        let (f, claim) = setup(Metered, 100, 1).await?;
        let run = claim.fence.run_id;
        let mut provider = RecordingProvider::new("openai", [request()]);
        provider.pending = Some(tokio::sync::Notify::new());
        let worker = f.worker();
        let execution = Box::pin(run_with_platform(&worker, &claim, None, &provider, false));
        let cancel = async {
            provider.pending.as_ref().unwrap().notified().await;
            let holds: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM delegation_credit WHERE application_id=$1",
            )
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
    })
}
