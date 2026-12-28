use super::*;

#[tokio::test]
async fn read_errors_follow_retry_catch_and_null_fallback() -> TestResult {
    for catch in [false, true] {
        let (f, calls, _server, mut workflow) = scripted_fixture(
            Effect::Read,
            "",
            None,
            Some(json!({"isError":true,"content":[]})),
        )
        .await?;
        let step = &mut workflow["definition"]["root"];
        let attempts = if catch { 2 } else { 1 };
        step["retry"] =
            json!({"maxAttempts":attempts,"initialDelayMs":10,"backoffRate":1,"maxDelayMs":10});
        if catch {
            step["catch"] = json!([{"codes":["tool_gateway_unavailable"],"then":{"kind":"value","id":"fallback","value":{"kind":"literal","value":"handled"}}}]);
        } else {
            step["onFailure"] = json!("null");
        }
        let id = submit_direct(&f, workflow).await?;
        drive_now(&f).await?;
        for attempt in 0..attempts {
            if attempt > 0 {
                query("SELECT pg_sleep(greatest(0,extract(epoch FROM retry_at-clock_timestamp()))) FROM workflow_invocation WHERE application_id=$1 AND workflow_id=$2 AND status='pending'").bind(f.app.0).bind(id.0).execute(&f.pool).await?;
                drive_now(&f).await?;
            }
            dispatch_direct(&f, &f.claim().await?).await?;
            drive_now(&f).await?;
        }
        let done = get_workflow(&f.pool, f.scope(), id)
            .await?
            .ok_or("workflow missing")?;
        assert!(
            matches!(done.status,WorkflowStatus::Succeeded{result} if result==if catch {json!("handled")} else {Value::Null})
        );
        assert_eq!(calls.load(Ordering::SeqCst), usize::try_from(attempts)?);
        let failed:i64=query_scalar("SELECT count(*) FROM gateway_operation WHERE application_id=$1 AND effect='read' AND state='failed'")
            .bind(f.app.0).fetch_one(&f.pool).await?;
        assert_eq!(failed, attempts);
    }
    Ok(())
}

#[tokio::test]
async fn declared_output_limit_controls_direct_reads() -> TestResult {
    direct_results(Effect::Read).await
}
#[tokio::test]
async fn declared_output_limit_controls_approved_writes() -> TestResult {
    direct_results(Effect::Write).await
}

async fn direct_results(effect: Effect) -> TestResult {
    for size in [1024, 16_385, 20_480, 32_769, 262_144] {
        let expected = json!({"data":"x".repeat(size-11)});
        assert_eq!(expected.to_string().len(), size);
        let response = json!({"content":[],"structuredContent":expected});
        let (f, calls, _server, mut workflow) =
            scripted_fixture(effect, "", None, Some(response)).await?;
        let step = &mut workflow["definition"]["root"];
        step["maxOutputBytes"] = json!(if size == 262_144 { 262_144 } else { 32_768 });
        step["outputSchema"] = json!({"type":if size==1024 {"array"}else{"object"}});
        if size == 262_144 {
            *step = json!({"kind":"sequence","id":"all","steps":[step,{"kind":"value","id":"end","value":{"kind":"literal","value":"ok"}}]});
        }
        let invalid = matches!(size, 1024 | 32_769);
        let id = submit_direct(&f, workflow).await?;
        tick(&f, 1).await?;
        let run = f.claim().await?;
        dispatch_direct(&f, &run).await?;
        if effect == Effect::Write {
            tool_calls::answer_write(
                &f,
                run.fence.run_id,
                patina_contracts::v1::AnswerRunInputRequest::Approve,
            )
            .await?;
            dispatch_direct(&f, &f.claim().await?).await?;
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let state: String = query_scalar(
            "SELECT state FROM gateway_operation WHERE application_id=$1 AND run_id=$2",
        )
        .bind(f.app.0)
        .bind(run.fence.run_id.0)
        .fetch_one(&f.pool)
        .await?;
        assert_eq!(
            state,
            if invalid && effect == Effect::Read {
                "failed"
            } else {
                "succeeded"
            }
        );
        let result = f.snapshot(run.fence.run_id).await?;
        if invalid {
            assert_eq!(result.failure_code.as_deref(), Some("invalid_tool_output"));
        } else {
            assert_eq!(
                result.status, "succeeded",
                "size={size}, failure={:?}",
                result.failure_code
            );
        }
        tick(&f, 2).await?;
        if invalid && effect == Effect::Read {
            let retry = f.claim().await?;
            assert_ne!(retry.fence.run_id, run.fence.run_id);
            dispatch_direct(&f, &retry).await?;
            tick(&f, 3).await?;
            assert_eq!(calls.load(Ordering::SeqCst), 2);
        }
        let done = get_workflow(&f.pool, f.scope(), id)
            .await?
            .ok_or("missing workflow")?;
        if invalid {
            assert!(
                matches!(done.status,WorkflowStatus::Failed{failure} if failure.code==patina_contracts::v1::WorkflowFailureCode::InvalidToolOutput)
            );
        } else if size == 262_144 {
            let bytes: i32 = query_scalar(
                "SELECT octet_length(result->>'text') FROM run WHERE application_id=$1 AND id=$2",
            )
            .bind(f.app.0)
            .bind(run.fence.run_id.0)
            .fetch_one(&f.pool)
            .await?;
            assert_eq!(bytes, 262_144);
            assert!(
                matches!(done.status,WorkflowStatus::Succeeded{result} if result==json!("ok")),
                "max result"
            );
        } else {
            assert!(matches!(done.status,WorkflowStatus::Succeeded{result} if result==expected));
        }
    }
    Ok(())
}
