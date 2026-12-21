use super::super::{nested_workflow::commit_when_blocking, splits};
use super::*;
use patina_store::{
    PolicyRefusal,
    execution::{LeaseState, WorkerRegistration, append_run_event},
    runs::accept_run_in_transaction,
    sessions::{AdmissionLock, lock_application_for_admission},
    teams,
    workflows::{self, SubmitWorkflowOutcome},
};

async fn tools(f: &Fixture, run: RunFence, expected: LeaseState) -> TestResult {
    for name in ["plan_read", "plan_amend", "plan_start"] {
        let request = json!({"toolCallId":Uuid::now_v7(),"name":name,"input":{}});
        assert_eq!(
            append_run_event(&f.pool, run, "tool.requested", &request).await?,
            expected
        );
    }
    Ok(())
}

async fn configured(f: &Fixture) -> TestResult<Value> {
    let (target, digest) = splits::agent(f, "reader", 1).await?;
    splits::allow(f, &[digest]).await?;
    planner(f, &target).await
}

async fn settings(f: &Fixture, values: Value) -> TestResult {
    query("UPDATE profile_revision p SET settings=settings || $3 FROM application_profile a
           WHERE (a.application_id,a.profile_id)=($1,$2) AND p.profile_id=a.profile_id AND p.revision=1")
        .bind(f.id.0).bind(&f.profile.0).bind(values).execute(&f.pool).await?;
    Ok(())
}

#[tokio::test]
async fn planning_tools_require_a_bound_execution_authority() -> TestResult {
    for policy in [execution::LEGACY, execution::ROOT_LEDGER] {
        guarded(async move |f| {
            query("UPDATE application SET execution_policy_version=$2 WHERE id=$1")
                .bind(f.id.0)
                .bind(policy)
                .execute(&f.pool)
                .await?;
            let run = queue_session(&f, f.session("tenant").await?).await?;
            tools(&f, run, LeaseState::CancelRequested).await?;
            finish_owner(&f, run).await?;
            if policy == execution::ROOT_LEDGER {
                close_root(&f, run).await?;
            }
            Ok(())
        })
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn planning_needs_both_opt_ins_split_and_an_allowed_named_child() -> TestResult {
    for missing in [
        "profile", "agent", "split", "children", "target", "model", "none",
    ] {
        guarded(async move |f| {
            let mut agent = configured(&f).await?;
            match missing {
                "profile" => settings(&f, json!({"planning":false})).await?,
                "agent" => {
                    agent["definition"]["tools"]
                        .as_object_mut()
                        .unwrap()
                        .remove("planning");
                }
                "split" => settings(&f, json!({"split":false})).await?,
                "children" => agent["definition"]["tools"]["children"] = json!([]),
                "target" => settings(&f, json!({"callTargets":[]})).await?,
                "model" => settings(&f, json!({"callModels":["peer"]})).await?,
                _ => (),
            }
            let run = queue(&f, agent).await?;
            if missing == "none" {
                tools(&f, run, LeaseState::Active).await?;
                accept(&f, run, change(0, "allowed")).await?;
            } else {
                tools(&f, run, LeaseState::CancelRequested).await?;
                assert!(
                    matches!(
                        submit(&f, run, change(0, "denied")).await?,
                        Outcome::AuthorityExceeded
                    ),
                    "{missing}"
                );
            }
            cleanup(&f, run).await
        })
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn child_amends_its_own_plan_and_cannot_start_its_parents_stage() -> TestResult {
    guarded(async move |f| {
        let (parent, target) = reservations::tree(&f, 8, 4, 12).await?;
        let first = accept(&f, parent, change(0, "parent")).await?;
        let task = splits::task("reader", &target, "parent");
        let direct = splits::start(&f, parent, &[task]).await?;
        // A direct split with the same name cannot advance the plan without attempts.
        let error = query(
            "INSERT INTO execution_plan_stage(application_id,root_id,plan_id,stage_id,revision,group_id)
             VALUES ($1,$2,$3,'research',1,$4)",
        )
        .bind(f.id.0)
        .bind(parent.run_id.0)
        .bind(first.plan_id)
        .bind(direct.id)
        .execute(&f.pool)
        .await
        .unwrap_err();
        assert_eq!(
            error.as_database_error().and_then(sqlx::error::DatabaseError::code).as_deref(),
            Some("23514")
        );
        let child = claim_parent(&f).await?;
        assert!(matches!(
            submit(&f, child, change(1, "overwrite")).await?,
            Outcome::NotFound
        ));
        let local = accept(&f, child, change(0, "child")).await?;
        assert_ne!(local.plan_id, first.plan_id);
        accept(&f, child, change(1, "new")).await?;
        assert_eq!(
            start(&f, child, first.revision, "research").await?,
            ledger::Outcome::Conflict
        );
        assert_eq!(read(&f, parent, None).await?.receipt, first);
        assert_eq!(
            read(&f, child, None).await?.definition,
            change(1, "new").remaining
        );
        let group = admitted(&f, child, 2, "research").await?;
        let leaf = claim_parent(&f).await?;
        assert_eq!(leaf.run_id, group.children[0].run_id);
        assert_eq!(stages::text(&f, leaf).await?, "new");
        assert!(stages::view(&f, parent).await?.attempts.is_empty());
        finish_owner(&f, leaf).await?;
        ledger::drain(&f.pool, f.scope("tenant"), parent.run_id.0).await?;
        finish_owner(&f, child).await?;
        ledger::drain(&f.pool, f.scope("tenant"), parent.run_id.0).await?;
        cleanup(&f, parent).await
    })
    .await
}

#[tokio::test]
async fn revoked_team_member_cannot_amend_or_replay_after_reading() -> TestResult {
    guarded(async move |f| {
        let agent = configured(&f).await?;
        settings(&f,json!({"askUser":true})).await?;
        let peer = json!({"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1}}});
        let request = serde_json::from_value(json!({
            "members":[
                {"name":"lead","agent":agent,"assign":true,"send":true,"wake":true},
                {"name":"peer","agent":peer,"assign":false,"send":false,"wake":false}
            ],
            "limits":{"maxParallel":2,"maxMessages":2,"maxTasks":2,"maxTurns":10,"credits":100,"durationMs":120_000}
        }))?;
        let team = teams::create(&f.pool, f.scope("tenant"), &request).await?;
        let id = team.members[0].session_id;
        let run = queue_session(&f, id).await?;
        let initial = change(0, "before");
        let key = initial.operation_key;
        let first = accept(&f, run, initial).await?;
        let run = stages::join_one(&f, run,stages::Enclosing::Team(team.id)).await?;
        ledger::drain(&f.pool, f.scope("tenant"), run.run_id.0).await?;
        let base = read(&f, run, None).await?.receipt.revision;
        assert!(teams::revoke(&f.pool, f.scope("tenant"), team.id, id).await?);
        for change in [
            Change { started_stages: 1, ..change(base, "after") },
            Change {
                operation_key: key,
                ..change(0, "before")
            },
        ] {
            assert!(matches!(submit(&f, run, change).await?, Outcome::FenceLost));
        }
        assert_eq!(read(&f, run, None).await?.receipt, first);
        cleanup(&f, run).await
    })
    .await
}

#[tokio::test]
async fn planning_downgrade_serializes_with_first_authority_before_any_amendment() -> TestResult {
    let f = Fixture::new(4, None).await?;
    let old = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 1,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    fleet::run_with_workers(f.pool.clone(), f.id.0, None, &[old.instance_id], async move {
        let id = session(&f, configured(&f).await?).await?;
        let input = json!({"kind":"text","text":"go"});
        let mut request = f.admission(id, "race", &[1; 32], &input);
        request.deadline_ms = Some(120_000);
        old.heartbeat(&f.pool, 120_000).await?;
        let mut downgrade = f.pool.begin().await?;
        query("UPDATE worker_registration SET adapters=adapters #- '{patina,planningVersion}',draining=true WHERE instance_id=$1")
                .bind(old.instance_id).execute(&mut *downgrade).await?;
        let mut tx = f.pool.begin().await?;
        lock_application_for_admission(&mut tx, f.id, AdmissionLock::Exclusive).await?;
        let (commit, outcome) = tokio::join!(
            commit_when_blocking(downgrade),
            accept_run_in_transaction(&mut tx, &request)
        );
        commit?;
        assert!(matches!(
            outcome?,
            AcceptRunOutcome::PolicyRefused(PolicyRefusal::VersionUnavailable)
        ));
        tx.commit().await?;
        assert!(
            !query_scalar::<_, bool>(
                "SELECT EXISTS(SELECT FROM execution_root WHERE application_id=$1)"
            )
            .bind(f.id.0)
            .fetch_one(&f.pool)
            .await?
        );

        old.expire(&f.pool).await?;
        let mut tx = f.pool.begin().await?;
        lock_application_for_admission(&mut tx, f.id, AdmissionLock::Exclusive).await?;
        let AcceptRunOutcome::Accepted(accepted) = accept_run_in_transaction(&mut tx, &request).await?
        else {
            return Err("compatible admission refused".into());
        };
        let renew = || {
            query("UPDATE worker_registration SET expires_at=clock_timestamp()+interval '2 minutes' WHERE instance_id=$1")
                .bind(old.instance_id).execute(&f.pool)
        };
        let (commit, outcome) = tokio::join!(commit_when_blocking(tx), renew());
        commit?;
        assert_eq!(
            outcome
                .unwrap_err()
                .as_database_error()
                .and_then(sqlx::error::DatabaseError::constraint),
            Some("require_planning_worker")
        );
        let run = claim_parent(&f).await?;
        assert_eq!(run.run_id, accepted.run.id);
        cleanup(&f, run).await?;
        renew().await?;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn workflow_pins_planning_before_the_step_and_preserves_a_pin_without_it() -> TestResult {
    for enabled in [false, true] {
        guarded(async move |f| {
            let agent = configured(&f).await?;
            settings(&f, json!({"planning":enabled,"askUser":true})).await?;
            query("UPDATE application SET max_active_workflow_runs=4 WHERE id=$1")
                .bind(f.id.0)
                .execute(&f.pool)
                .await?;
            let request = serde_json::from_value(json!({
                "definition":{"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},
                    "root":{"kind":"agent","id":"step","agent":agent,"prompt":["Read"]}}},
                "limits":{"maxInvocations":1,"maxParallel":1},
                "deadlineAt":(chrono::Utc::now()+chrono::Duration::hours(1)).to_rfc3339_opts(chrono::SecondsFormat::Millis,true)
            }))?;
            let SubmitWorkflowOutcome::Accepted(workflow) = workflows::submit_workflow(
                &f.pool,
                f.scope("tenant"),
                "pin",
                &request,
                chrono::Utc::now(),
            )
            .await?
            else {
                return Err("workflow admission refused".into());
            };
            let root = workflow.id.0;
            assert!(query_scalar::<_,bool>("SELECT e.requires_planning AND NOT (a.effective#>'{permissions,rights}' ? 'amend_own_plan')
                        FROM execution_root e JOIN execution_authority a ON (a.application_id,a.root_id,a.node_id)=(e.application_id,e.id,e.id)
                        WHERE (e.application_id,e.id)=($1,$2)").bind(f.id.0).bind(root).fetch_one(&f.pool).await?);
            // Emulate a pre-upgrade binding whose resolved digest lacks the new grant.
            settings(&f, json!({"planning":true})).await?;
            let tick = async || {
                workflows::advance_due_workflows(
                    &f.pool,
                    Some(f.id),
                    workflows::database_now(&f.pool).await?,
                    10,
                    std::time::Duration::ZERO,
                )
                .await
            };
            tick().await?;
            let run = claim_parent(&f).await?;
            let run = if enabled {
                accept(&f, run, change(0, "step")).await?;
                let current = stages::join_one(&f, run,stages::Enclosing::Workflow(workflow.id)).await?;
                ledger::drain(&f.pool, f.scope("tenant"), root).await?;
                current
            } else {
                assert!(matches!(
                    submit(&f, run, change(0, "denied")).await?,
                    Outcome::AuthorityExceeded
                ));
                run
            };
            workflows::cancel_workflow(&f.pool, f.scope("tenant"), workflow.id).await?;
            finish_owner(&f, run).await?;
            tick().await?;
            ledger::drain(&f.pool, f.scope("tenant"), root).await?;
            Ok(())
        })
        .await?;
    }
    Ok(())
}
