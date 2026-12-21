use super::steps::{answer, call, done, inline, nested_fleet, result, tick};
use super::*;
use patina_contracts::{
    SessionId,
    v1::{CreateTeam, Team},
};
use patina_store::{
    PolicyRefusal,
    catalog::{CatalogError, Refusal},
    ledger,
    runs::AcceptRunOutcome,
    teams,
};
use sqlx::{query, query_scalar};

fn planner(f: &Fixture) -> Value {
    json!({"type":"inline","definition":{"formatVersion":1,"role":"Planner",
        "profile":{"id":f.profile,"revision":1}}})
}

fn request(lead: &Value, member: &Value) -> CreateTeam {
    serde_json::from_value(json!({
        "members":[
            {"name":"lead","agent":lead,"send":true,"wake":true,"assign":true},
            {"name":"member","agent":member,"send":true,"wake":false,"assign":false}
        ],
        "limits":{"maxParallel":1,"maxMessages":2,"maxTasks":2,"maxTurns":12,
                  "credits":100_000,"durationMs":60000}
    }))
    .unwrap()
}

async fn start(f: &Fixture, session: SessionId, key: &str) -> TestResult<ClaimedRun> {
    let AcceptRunOutcome::Accepted(accepted) =
        f.submit_input(session, 60000, key, "Review").await?
    else {
        return Err("team job refused".into());
    };
    assert!(
        query_scalar::<_, bool>(
            "SELECT ledger_format=2 AND requires_nested_workflow IS TRUE AND max_parallel=1
         FROM execution_root WHERE (application_id,id)=($1,$2)"
        )
        .bind(f.app.0)
        .bind(accepted.run.id.0)
        .fetch_one(&f.pool)
        .await?
    );
    let lead = f.claim().await?;
    assert_eq!(lead.fence.run_id, accepted.run.id);
    Ok(lead)
}

#[tokio::test]
async fn team_creation_accepts_pinned_workflow_member_on_ready_v2_fleet() -> TestResult {
    let (f, _, v) = quote_session().await?;
    let plan = request(&planner(&f), &quote_agent(&f, v.entry_id));
    nested_fleet::run(f.pool.clone(), f.app.0, None, async move {
        let team = teams::create(&f.pool, f.scope(), &plan).await?;
        let session = team.members[0].session_id;
        let old = f.registration(true).await?;
        query(
            "UPDATE worker_registration
               SET adapters=adapters #- '{patina,nestedWorkflowVersion}',draining=true
               WHERE instance_id=$1",
        )
        .bind(old.instance_id)
        .execute(&f.pool)
        .await?;
        let creation = teams::create(&f.pool, f.scope(), &plan).await;
        let submission = f.submit_input(session, 60000, "run", "Review").await;
        let readiness = patina_store::admin::readiness::check(&f.pool).await;
        old.expire(&f.pool).await?;
        assert!(matches!(
            creation,
            Err(CatalogError::Refused(Refusal::WorkersUpdating))
        ));
        assert!(matches!(
            submission?,
            AcceptRunOutcome::PolicyRefused(PolicyRefusal::VersionUnavailable)
        ));
        assert!(
            readiness?
                .applications
                .iter()
                .any(|a| a.application_id == f.app
                    && a.blockers.iter().any(|b| b.contains("team members")))
        );
        assert_eq!(
            query_scalar::<_, i64>("SELECT count(*) FROM team WHERE application_id=$1")
                .bind(f.app.0)
                .fetch_one(&f.pool)
                .await?,
            1
        );
        // Retry the same submission after the incompatible worker leaves.
        let lead = start(&f, session, "run").await?;
        let (_, targets) = patina_store::workflows::workflow_targets(&f.pool, lead.fence)
            .await?
            .ok_or("lead pins missing")?;
        assert_eq!(targets, json!([]));
        answer(&f, &lead, vec![done()]).await?;
        ledger::drain(&f.pool, f.scope(), lead.fence.run_id.0).await?;
        // The remaining lead has no pins. The next job can run without the fleet gate.
        assert!(teams::revoke(&f.pool, f.scope(), team.id, team.members[1].session_id).await?);
        let AcceptRunOutcome::Accepted(next) =
            f.submit_input(session, 60000, "later", "Review").await?
        else {
            return Err("later team job refused".into());
        };
        assert!(
            query_scalar::<_, bool>(
                "SELECT requires_nested_workflow IS NOT TRUE FROM execution_root
             WHERE (application_id,id)=($1,$2)"
            )
            .bind(f.app.0)
            .bind(next.run.id.0)
            .fetch_one(&f.pool)
            .await?
        );
        answer(&f, &f.claim().await?, vec![done()]).await?;
        ledger::drain(&f.pool, f.scope(), next.run.id.0).await?;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn legacy_team_creation_and_later_jobs_refuse_workflow_members() -> TestResult {
    let (f, _, v) = quote_session().await?;
    let plan = request(&planner(&f), &quote_agent(&f, v.entry_id));
    nested_fleet::run(f.pool.clone(), f.app.0, None, async move {
        let team = teams::create(&f.pool, f.scope(), &plan).await?;
        for version in ["legacy-v1", "root-ledger-v1"] {
            query("UPDATE application SET execution_policy_version=$2 WHERE id=$1")
                .bind(f.app.0)
                .bind(version)
                .execute(&f.pool)
                .await?;
            assert!(matches!(
                (version, teams::create(&f.pool, f.scope(), &plan).await),
                (
                    "legacy-v1",
                    Err(CatalogError::Refused(Refusal::Unsupported))
                ) | (
                    "root-ledger-v1",
                    Err(CatalogError::Refused(Refusal::LedgerTeam))
                )
            ));
            assert!(matches!(
                f.submit(team.members[0].session_id, 60000).await?,
                AcceptRunOutcome::PolicyRefused(PolicyRefusal::VersionUnavailable)
            ));
        }
        Ok(())
    })
    .await
}

async fn scenario(
    f: Fixture,
    plan: CreateTeam,
    check: impl AsyncFnOnce(Fixture, Team, ClaimedRun) -> TestResult + 'static,
) -> TestResult {
    let team = teams::create(&f.pool, f.scope(), &plan).await?;
    allow_targets(&f, team.members[1].session_id).await?;
    nested_fleet::run(f.pool.clone(), f.app.0, None, async move {
        let lead = start(&f, team.members[0].session_id, "first").await?;
        let root = lead.fence.run_id;
        let pool = f.pool.clone();
        let scope = f.scope();
        check(f, team, lead).await?;
        ledger::drain(&pool, scope, root.0).await?;
        Ok(())
    })
    .await
}

async fn assign(f: &Fixture, lead: &ClaimedRun) -> TestResult<ClaimedRun> {
    let provider = RecordingProvider::new(
        "openai",
        [(
            vec![turn(&[
                (
                    "assign",
                    "team",
                    json!({"action":"assign","member":"member","text":"Check"}),
                ),
                ("join", "team", json!({"action":"wait"})),
            ])],
            Some(usage_with_finish(None)),
        )],
    );
    workflow_turn_with_small_context(&f.worker(), lead, &provider).await;
    assert_eq!(
        f.snapshot(lead.fence.run_id).await?.status,
        "waiting_mcp_task"
    );
    f.claim().await
}

async fn resume(f: &Fixture, run: &ClaimedRun) -> TestResult<ClaimedRun> {
    let next = f.claim().await?;
    assert_eq!(next.fence.run_id, run.fence.run_id);
    assert!(next.fence.fence > run.fence.fence);
    Ok(next)
}

#[tokio::test]
async fn lead_joins_member_waiting_on_workflow_with_one_slot() -> TestResult {
    let (f, _, _) = quote_session().await?;
    let mut member = planner(&f);
    member["definition"]["role"] = json!("Reviewer");
    let leaf = json!({"type":"inline","definition":{"formatVersion":1,"role":"Writer",
        "profile":{"id":f.profile,"revision":1}}});
    let workflow = inline(&json!({"kind":"agent","id":"write","agent":leaf,"prompt":["Write"]}));
    member["definition"]["tools"] = json!({"workflows":[workflow]});
    let plan = request(&planner(&f), &member);
    scenario(f, plan, async move |f, team, lead| {
        let member = assign(&f, &lead).await?;
        assert_eq!(member.session_id, team.members[1].session_id);
        let before = call(&f, &member).await;
        tick(&f).await?;
        for run in [&lead, &member] {
            assert_eq!(
                f.snapshot(run.fence.run_id).await?.status,
                "waiting_mcp_task"
            );
        }
        let step = f.claim().await?;
        assert!(step.workflow_id.is_some() && step.team_root_id.is_none());
        let leaf = answer(&f, &step, vec![Message::assistant().with_text("draft")]).await?;
        assert!(!leaf[0].tools.iter().any(|t| t == "team"));
        let after = answer(
            &f,
            &resume(&f, &member).await?,
            vec![Message::assistant().with_text("reviewed")],
        )
        .await?;
        assert!(before[1].wire.starts_with(&before[0].wire));
        assert!(after[0].wire.starts_with(&before[1].wire));
        assert_eq!(
            serde_json::from_str::<Value>(&result(&after[0].messages))?,
            json!({"status":"succeeded","result":"draft"})
        );
        let joined = answer(&f, &resume(&f, &lead).await?, vec![done()]).await?;
        let tasks: Value = serde_json::from_str(&result(&joined[0].messages))?;
        assert_eq!(tasks[0]["runId"], json!(member.fence.run_id));
        assert_eq!(tasks[0]["text"], "reviewed");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn member_workflow_rejects_same_agent_across_revisions() -> TestResult {
    let (f, _, _) = quote_session().await?;
    let (entry, _) = publish_review_cycle(&f).await?;
    let plan = request(
        &planner(&f),
        &json!({"type":"catalog","id":entry,"version":2}),
    );
    scenario(f, plan, async move |f, _, lead| {
        let member = assign(&f, &lead).await?;
        call(&f, &member).await;
        let log = answer(&f, &resume(&f, &member).await?, vec![done()]).await?;
        assert_eq!(
            result(&log[0].messages),
            "The workflow would repeat a workflow or agent in this branch."
        );
        assert_eq!(
            query_scalar::<_, i64>("SELECT count(*) FROM workflow WHERE application_id=$1")
                .bind(f.app.0)
                .fetch_one(&f.pool)
                .await?,
            0
        );
        answer(&f, &resume(&f, &lead).await?, vec![done()]).await?;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn team_wake_uses_its_own_pinned_workflow() -> TestResult {
    let (f, _, v) = quote_session().await?;
    let plan = request(&planner(&f), &quote_agent(&f, v.entry_id));
    Box::pin(scenario(f, plan, async move |f, _, lead| {
        let member = assign(&f, &lead).await?;
        answer(
            &f,
            &member,
            vec![Message::assistant().with_text("prior finding")],
        )
        .await?;
        answer(&f, &resume(&f, &lead).await?, vec![done()]).await?;
        ledger::drain(&f.pool, f.scope(), lead.fence.run_id.0).await?;
        publish(
            &f.pool,
            f.app,
            "updated",
            Publisher::Application,
            Publication::Version(
                v.entry_id,
                serde_json::from_value(json!({"body":quote(99)}))?,
            ),
        )
        .await?;
        let next = start(&f, lead.session_id, "later").await?;
        let mail = json!({"action":"send","member":"member","text":"Check again"});
        let sent = answer(&f, &next, vec![turn(&[("mail", "team", mail)]), done()]).await?;
        let delivery: Value = serde_json::from_str(&result(&sent[1].messages))?;
        let wake = f.claim().await?;
        assert_eq!(delivery["delivery"], "wake");
        assert_eq!(delivery["runId"], json!(wake.fence.run_id));
        assert_eq!(wake.session_id, member.session_id);
        assert_eq!(wake.team_root_id, Some(next.fence.run_id));
        let before = call(&f, &wake).await;
        assert!(
            before[0]
                .messages
                .iter()
                .any(|m| m.as_concat_text().contains("prior finding"))
        );
        let page: Value = serde_json::from_str(&result(&before[1].messages))?;
        assert_eq!(page["tools"][0]["version"], 1);
        tick(&f).await?;
        let log = answer(&f, &resume(&f, &wake).await?, vec![done()]).await?;
        assert_eq!(
            serde_json::from_str::<Value>(&result(&log[0].messages))?,
            json!({"status":"succeeded","result":42})
        );
        let balances = sqlx::query_as::<_, (i64, i64)>(
            "SELECT parent.consumed,child.consumed FROM execution_counter parent
             JOIN execution_counter child USING(application_id,root_id,dimension)
             WHERE (parent.application_id,parent.root_id,parent.node_id,child.node_id)
                =($1,$2,$2,$3) AND parent.dimension='workflow_calls'",
        )
        .bind(f.app.0)
        .bind(next.fence.run_id.0)
        .bind(wake.fence.run_id.0)
        .fetch_one(&f.pool)
        .await?;
        assert_eq!(balances, (1, 1));
        ledger::drain(&f.pool, f.scope(), next.fence.run_id.0).await?;
        Ok(())
    }))
    .await
}

#[tokio::test]
async fn team_and_workflow_waits_keep_independent_allowances() -> TestResult {
    let (f, _, v) = quote_session().await?;
    query("UPDATE application SET root_max_workflow_calls=20 WHERE id=$1")
        .bind(f.app.0)
        .execute(&f.pool)
        .await?;
    let agent = quote_agent(&f, v.entry_id);
    let plan = request(&agent, &agent);
    scenario(f, plan, async move |f, _, lead| {
        let member = assign(&f, &lead).await?;
        let peer = call(&f, &member).await;
        tick(&f).await?;
        answer(&f, &resume(&f, &member).await?, vec![done()]).await?;
        let joined = resume(&f, &lead).await?;
        let own = call(&f, &joined).await;
        let page = |log: &[RecordedRequest]| {
            serde_json::from_str::<Value>(&result(&log[1].messages)).unwrap()
        };
        assert_ne!(
            page(&peer)["tools"][0]["ref"],
            page(&own)["tools"][0]["ref"]
        );
        tick(&f).await?;
        let after = answer(&f, &resume(&f, &joined).await?, vec![done()]).await?;
        for (request, calls, attempts) in [
            (&peer[0], 16, 1000),
            (&own[0], 16, 1000),
            (&after[0], 15, 900),
        ] {
            let note = request.messages.last().unwrap().as_concat_text();
            assert!(
                note.contains(&format!("Workflow calls remaining {calls}.")),
                "{note}"
            );
            assert!(
                note.contains(&format!("This run can reserve {attempts} more attempts")),
                "{note}"
            );
        }
        let counts: (i64, i64, i64) = sqlx::query_as(
            "SELECT count(*) FILTER (WHERE member_tasks IS NOT NULL AND reserved_attempts=0),
                    count(*) FILTER (WHERE child_workflow_id IS NOT NULL
                                     AND reserved_attempts=100),
                    (SELECT consumed FROM execution_counter
                     WHERE (application_id,root_id,node_id,dimension)=($1,$2,$2,'workflow_calls'))
             FROM workflow_call WHERE (application_id,execution_root_id)=($1,$2)
               AND state='consumed'",
        )
        .bind(f.app.0)
        .bind(lead.fence.run_id.0)
        .fetch_one(&f.pool)
        .await?;
        assert_eq!(counts, (1, 2, 2));
        Ok(())
    })
    .await
}

async fn check_quote(f: &Fixture, run: &ClaimedRun, version: i32, price: i32) -> TestResult {
    let requests = call(f, run).await;
    let page: Value = serde_json::from_str(&result(&requests[1].messages))?;
    assert_eq!(page["tools"][0]["version"], version);
    tick(f).await?;
    tick(f).await?;
    let resumed = resume(f, run).await?;
    let replies = answer(f, &resumed, vec![done()]).await?;
    assert_eq!(
        serde_json::from_str::<Value>(&result(&replies[0].messages))?,
        json!({"status":"succeeded","result":price})
    );
    Ok(())
}

#[tokio::test]
async fn step_and_member_keep_independent_workflow_pins_across_rollback() -> TestResult {
    let (f, _, first) = quote_session().await?;
    let second = publish(
        &f.pool,
        f.app,
        "changed",
        Publisher::Application,
        Publication::Version(
            first.entry_id,
            serde_json::from_value(json!({"body":quote(99)}))?,
        ),
    )
    .await?;
    // Both grants belong in the authority digest pinned at step admission.
    query(
        "UPDATE profile_revision p SET settings=settings||$3 FROM application_profile a
         WHERE (a.application_id,a.profile_id)=($1,$2) AND p.profile_id=a.profile_id AND p.revision=1",
    )
    .bind(f.app.0)
    .bind(&f.profile.0)
    .bind(json!({"callTargets":[first.digest,second.digest]}))
    .execute(&f.pool)
    .await?;
    nested_fleet::run(f.pool.clone(), f.app.0, None, async move {
        let caller = steps::outer(&f, first.entry_id);
        let id =
            crate::tests::workflows::submit(&f, json!({"definition":caller,"input":{}})).await?;
        let mut member = quote_agent(&f, first.entry_id);
        member["definition"]["tools"]["workflows"][0]["version"] = json!(second.version);
        let team = teams::create(&f.pool, f.scope(), &request(&planner(&f), &member)).await?;
        steps::restore_first(&f, &first).await?;
        tick(&f).await?;
        let step = f.claim().await?;
        assert_eq!(step.workflow_id, Some(id));
        check_quote(&f, &step, 1, 42).await?;
        steps::succeeded(&f, id).await?;
        ledger::drain(&f.pool, f.scope(), id.0).await?;

        let lead = start(&f, team.members[0].session_id, "job").await?;
        let member = assign(&f, &lead).await?;
        assert_eq!(member.session_id, team.members[1].session_id);
        check_quote(&f, &member, 2, 99).await?;
        answer(&f, &resume(&f, &lead).await?, vec![done()]).await?;
        ledger::drain(&f.pool, f.scope(), lead.fence.run_id.0).await?;
        Ok(())
    })
    .await
}
