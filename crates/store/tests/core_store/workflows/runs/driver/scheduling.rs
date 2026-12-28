use super::*;

#[tokio::test]
async fn deferred_branch_and_retry_retain_the_original_workflow_and_agent() -> TestResult {
    use patina_store::catalog::{Publication, Publisher, publish};
    use patina_store::workflows::{SubmitWorkflowOutcome, submit_workflow};

    let (fixture, _) = setup().await?;
    let profile = fixture.profile.0.clone();
    let agent_body = |role: &str, revision: i32| {
        json!({
            "kind":"agent","definition":{"formatVersion":1,"role":role,
                "profile":{"id":profile,"revision":revision},"limits":{"maxOutputTokens":64}}
        })
    };
    let create = |name: &str, body: Value| -> TestResult<Publication> {
        Ok(Publication::Create(serde_json::from_value(
            json!({"name":name,"displayName":name,"body":body}),
        )?))
    };
    let agent = publish(
        &fixture.pool,
        fixture.id,
        "agent",
        Publisher::Operator,
        create("reviewer", agent_body("Original", 1))?,
    )
    .await?;
    let workflow_body = |version: i32| {
        json!({
            "kind":"workflow","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},
                "root":{"kind":"sequence","id":"root","steps":[
                    {"kind":"agent","id":"decide","prompt":["Proceed?"],"outputSchema":{"type":"boolean"},
                     "agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":profile,"revision":1}}}},
                    {"kind":"if","id":"check","condition":{"kind":"step","id":"decide","path":[]},
                     "whenTrue":{"kind":"agent","id":"review","prompt":["Review"],
                        "agent":{"type":"catalog","id":agent.entry_id,"version":version}}}
                ]}
            }
        })
    };
    let workflow = publish(
        &fixture.pool,
        fixture.id,
        "workflow",
        Publisher::Operator,
        create("check", workflow_body(1))?,
    )
    .await?;
    let mut wire = submission(&fixture);
    wire["definition"] = json!({"type":"catalog","id":workflow.entry_id,"version":1});
    wire["limits"]["maxAttempts"] = json!(2);
    let request = serde_json::from_value(wire)?;
    let id = accept(&fixture, &request).await?;
    let mut scenario = Scenario {
        fixture,
        id,
        now: Utc::now() + TimeDelta::seconds(1),
    };
    scenario.tick().await?;
    let first = scenario.claim().await?;
    scenario.finish(&first, answer("true".into())).await?;
    let f = &scenario.fixture;
    query(
        "INSERT INTO profile_revision(profile_id,revision,adapter_kind,adapter,capabilities,
           settings,deadline_ms,max_output_tokens)
           SELECT profile_id,2,'agent','patina','{}','{}',1000,128 FROM application_profile
           WHERE application_id=$1 AND profile_id=$2",
    )
    .bind(f.id.0)
    .bind(&f.profile.0)
    .execute(&f.pool)
    .await?;
    for (key, entry, body) in [
        ("agent2", agent.entry_id, agent_body("Changed", 2)),
        ("workflow2", workflow.entry_id, workflow_body(2)),
    ] {
        publish(
            &f.pool,
            f.id,
            key,
            Publisher::Operator,
            Publication::Version(entry, serde_json::from_value(json!({"body":body}))?),
        )
        .await?;
    }
    let SubmitWorkflowOutcome::Replayed(replayed) =
        submit_workflow(&f.pool, f.scope("tenant"), "key", &request, Utc::now()).await?
    else {
        return Err("published version displaced the original receipt".into());
    };
    assert_eq!(replayed.id, id);
    for outcome in [timeout(), answer("done".into())] {
        scenario.tick().await?;
        let claim = scenario.claim().await?;
        assert_eq!(claim.instructions, Some(json!({"system":"Original"})));
        assert_eq!(claim.max_output_tokens, 64);
        scenario.finish(&claim, outcome).await?;
    }
    scenario.tick().await?;
    assert!(
        matches!(scenario.terminal(3).await?.status,WorkflowStatus::Succeeded{result} if result=="done")
    );
    Ok(())
}

#[tokio::test]
async fn stale_batch_time_cannot_complete_an_expired_workflow() -> TestResult {
    let (fixture, _) = setup().await?;
    let mut wire = submission(&fixture);
    wire["definition"]["definition"]["root"] =
        json!({"kind":"value","id":"leaf","value":{"kind":"literal","value":1}});
    let id = accept(&fixture, &serde_json::from_value(wire)?).await?;
    let now = patina_store::workflows::database_now(&fixture.pool).await?;
    query("UPDATE workflow SET deadline_at=$3::timestamptz + interval '10 milliseconds' WHERE application_id=$1 AND id=$2")
        .bind(fixture.id.0).bind(id.0).bind(now).execute(&fixture.pool).await?;
    query("SELECT pg_sleep(greatest(0,extract(epoch FROM deadline_at-clock_timestamp()))) FROM workflow WHERE application_id=$1 AND id=$2")
        .bind(fixture.id.0).bind(id.0).execute(&fixture.pool).await?;
    let s = Scenario { fixture, id, now };
    assert_eq!(s.advance().await?, 1);
    assert!(
        matches!(s.terminal(0).await?.status, WorkflowStatus::Failed { failure }
            if failure.code == WorkflowFailureCode::DeadlineExceeded)
    );
    let events: Vec<String> = query_scalar(
        "SELECT type FROM workflow_event WHERE application_id=$1 AND workflow_id=$2
         AND type IN ('workflow.failed','workflow.succeeded')",
    )
    .bind(s.fixture.id.0)
    .bind(s.id.0)
    .fetch_all(&s.fixture.pool)
    .await?;
    assert_eq!(events, ["workflow.failed"]);
    Ok(())
}

#[tokio::test]
async fn workflow_expiry_cascades_but_runs_keep_their_own_retention() -> TestResult {
    use patina_store::{
        retention::{delete_expired_runs, delete_pending_session_batch, purge_expired_run_events},
        workflows::delete_expired_workflows,
    };
    let mut scenario = Scenario::new(agent()).await?;
    scenario.tick().await?;
    scenario
        .finish(&scenario.claim().await?, answer("{}".into()))
        .await?;
    scenario.tick().await?;
    scenario.terminal(1).await?;
    let fixture = &scenario.fixture;
    let pool = &fixture.pool;
    let app = Some(fixture.id);
    assert_eq!(delete_expired_workflows(pool, app, 1).await?, 0);
    query("UPDATE workflow SET finished_at = now() - interval '100 years' WHERE application_id = $1 AND id = $2")
        .bind(fixture.id.0).bind(scenario.id.0).execute(pool).await?;
    let (other, _) = setup().await?;
    assert_eq!(delete_expired_workflows(pool, Some(other.id), 1).await?, 0);
    assert_eq!(delete_expired_workflows(pool, app, 1).await?, 1);
    let counts: (i64, i64, i64) = query_as(
        "SELECT
        (SELECT count(*) FROM workflow_event WHERE application_id=$1 AND workflow_id=$2),
        (SELECT count(*) FROM workflow_invocation WHERE application_id=$1 AND workflow_id=$2),
        (SELECT count(*) FROM run WHERE application_id=$1 AND workflow_id=$2)",
    )
    .bind(fixture.id.0)
    .bind(scenario.id.0)
    .fetch_one(pool)
    .await?;
    assert_eq!(counts, (0, 0, 1));
    assert!(!delete_pending_session_batch(pool, app, 1, 1).await?);
    assert_eq!(delete_expired_runs(pool, app, 1).await?, 0);
    query("UPDATE run SET finished_at = now() - interval '100 years' WHERE application_id = $1 AND workflow_id = $2")
        .bind(fixture.id.0).bind(scenario.id.0).execute(pool).await?;
    assert_eq!(purge_expired_run_events(pool, app, 1).await?, 1);
    assert_eq!(delete_expired_runs(pool, app, 1).await?, 1);
    assert!(delete_pending_session_batch(pool, app, 1, 1).await?);
    Ok(())
}
