use crate::{
    DB_TIMEOUT,
    common::{Fixture, TestResult},
    wait_for_row_waiters,
};
use patina_contracts::v1::{RunResult, Team};
use patina_store::{
    admin::applications::{UpdateApplication, update_application},
    execution::{self, FinishState, Finished, RunFence, WorkerRegistration},
    ledger::{self, Outcome, provider},
    runs::{self, AcceptRunOutcome},
    teams::{self, Assignments, Reply},
};
use serde_json::{Value, json};
use sqlx::{query, query_as, query_scalar};
use uuid::Uuid;

struct Job {
    f: Fixture,
    team: Team,
    worker: WorkerRegistration,
    lead: RunFence,
}

impl Job {
    async fn new(send: bool, wake: bool, depth: i32) -> TestResult<Self> {
        Self::with_limits(send, wake, depth, 3, 2).await
    }

    async fn with_limits(
        send: bool,
        wake: bool,
        depth: i32,
        parallel: i32,
        tasks: i32,
    ) -> TestResult<Self> {
        let f = Fixture::new(8, None).await?;
        let members = Self::members(&f, send, wake);
        Self::start(f, depth, parallel, tasks, members).await
    }

    fn members(f: &Fixture, send: bool, wake: bool) -> Value {
        let member = |name: &str| {
            json!({"name":name,"agent":{"type":"inline","definition":{
            "formatVersion":1,"profile":{"id":f.profile,"revision":1}}},
            "send":name!="lead" || send,"wake":name!="lead" || wake,"assign":true})
        };
        json!([member("lead"), member("a"), member("b"), member("c")])
    }

    async fn start(
        f: Fixture,
        depth: i32,
        parallel: i32,
        tasks: i32,
        members: Value,
    ) -> TestResult<Self> {
        let worker = WorkerRegistration {
            instance_id: Uuid::now_v7(),
            slots: 8,
            provider_key_id: None,
            subscriptions_resolved: false,
        };
        worker.heartbeat(&f.pool, 120_000).await?;
        query("UPDATE profile_revision SET deadline_ms=120000,settings=settings||$2 WHERE profile_id=$1")
            .bind(&f.profile.0).bind(json!({"callModels":["fixture"]})).execute(&f.pool).await?;
        let config = json!({"executionPolicyVersion":"root-ledger-v2","rootDefaults":{
            "serviceLimit":1000,"serviceInputTokenRate":1,"serviceOutputTokenRate":1,
            "limits":{"credit":100,"maxParallel":parallel,"maxDepth":depth,"executionMs":120_000,"wallMs":240_000,"maxModelAttempts":20,"maxModelTurns":20}
        }});
        assert!(matches!(
            update_application(&f.pool, f.id, serde_json::from_value(config)?).await?,
            UpdateApplication::Updated(_)
        ));
        let team=teams::create(&f.pool,f.scope("tenant"),&serde_json::from_value(json!({
            "members":members,
            "limits":{"maxParallel":3,"maxMessages":2,"maxTasks":tasks,"maxTurns":10,"credits":100,"durationMs":120_000}
        }))?).await?;
        let lead = start_lead(&f, &worker, &team, "job").await?;
        Ok(Self {
            f,
            team,
            worker,
            lead,
        })
    }

    async fn counts(&self) -> TestResult<(i64, i64, i64, i64, i64)> {
        Ok(query_as("SELECT (SELECT count(*) FROM run WHERE application_id=$1),
             (SELECT count(*) FROM team_message WHERE application_id=$1),
             (SELECT count(*) FROM execution_charge WHERE application_id=$1),
             (SELECT consumed FROM execution_counter WHERE (application_id,node_id,dimension)=($1,$2,'tasks')),
             (SELECT consumed FROM execution_counter WHERE (application_id,node_id,dimension)=($1,$2,'messages'))")
             .bind(self.f.id.0).bind(self.lead.run_id.0).fetch_one(&self.f.pool).await?)
    }

    async fn command(&self, run: RunFence, key: &str, action: &str, to: &str) -> TestResult<Reply> {
        Ok(teams::command(
            &self.f.pool,
            run,
            key,
            &json!({"action":action,"member":to,"text":"question"}),
        )
        .await?)
    }
    async fn accepted(
        &self,
        run: RunFence,
        key: &str,
        action: &str,
        to: &str,
    ) -> TestResult<Value> {
        match self.command(run, key, action, to).await? {
            Reply::Data(data) => Ok(data),
            Reply::Refused(reason) => Err(reason.into()),
            _ => Err("missing receipt".into()),
        }
    }
    async fn finish(&self, run: RunFence) -> TestResult {
        let result = RunResult::Text {
            text: "done".into(),
            citations: vec![],
        };
        assert_eq!(
            execution::finish_run(&self.f.pool, run, Finished::Succeeded(result)).await?,
            FinishState::Finished
        );
        Ok(())
    }
}

pub(super) async fn assigned_member(
    f: Fixture,
    selector: &patina_contracts::v1::AgentSelector,
) -> TestResult<(Fixture, RunFence)> {
    let mut members = Job::members(&f, true, true);
    members[1]["agent"] = json!(selector);
    let j = Job::start(f, 3, 3, 2, members).await?;
    j.accepted(j.lead, "task", "assign", "a").await?;
    let member = claim(&j.f, &j.worker).await?;
    j.worker.expire(&j.f.pool).await?;
    Ok((j.f, member))
}

async fn start_lead(
    f: &Fixture,
    worker: &WorkerRegistration,
    team: &Team,
    key: &str,
) -> TestResult<RunFence> {
    let input = json!({"kind":"text","text":"test"});
    let mut request = f.admission(team.members[0].session_id, key, &[1; 32], &input);
    request.deadline_ms = Some(120_000);
    let AcceptRunOutcome::Accepted(a) = runs::accept_run(&f.pool, &request).await? else {
        return Err("root refused".into());
    };
    let lead = claim(f, worker).await?;
    assert_eq!(a.run.id, lead.run_id);
    Ok(lead)
}

async fn claim(f: &Fixture, worker: &WorkerRegistration) -> TestResult<RunFence> {
    Ok(
        execution::claim_run(&f.pool, worker, Some(f.id), 120_000, 120_000)
            .await?
            .ok_or("missing claim")?
            .fence,
    )
}

fn request(run: RunFence, step: i64) -> provider::Request<'static> {
    use patina_store::costs::{CallCreditEstimate, Purpose};
    provider::Request {
        generation: Purpose::TeamTurn.generation(run, step, ""),
        delegation: None,
        model: "fixture",
        subscription: false,
        estimate: CallCreditEstimate {
            input_tokens: i64::MAX,
            output_tokens: i64::MAX,
            search_microusd: 0,
        },
        context_remaining: None,
        checkpoint: b"turn",
    }
}

async fn pending(
    pool: &sqlx::PgPool,
    run: RunFence,
    step: i64,
) -> TestResult<Box<provider::Decision>> {
    let Outcome::Applied(provider::Checkpoint::Pending(decision)) =
        provider::checkpoint(pool, run, request(run, step)).await?
    else {
        return Err("checkpoint refused".into());
    };
    Ok(decision)
}

async fn authorize(pool: &sqlx::PgPool, run: RunFence, step: i64) -> TestResult<provider::Receipt> {
    let decision = pending(pool, run, step).await?;
    let Outcome::Applied(receipt) = provider::authorize(pool, &decision).await? else {
        return Err("authorization refused".into());
    };
    Ok(receipt)
}

#[tokio::test]
async fn team_spawn_and_authorization_lock_turn_before_job() -> TestResult {
    let j = Job::new(true, true, 3).await?;
    let pool = &j.f.pool;
    let root = j.lead.run_id.0;
    let decision = pending(pool, j.lead, 1).await?;
    let mut barrier = pool.begin().await?;
    query("SELECT FROM team_job WHERE (application_id,id)=($1,$2) FOR NO KEY UPDATE")
        .bind(j.f.id.0)
        .bind(root)
        .fetch_one(&mut *barrier)
        .await?;

    let assign = |name| json!({"action":"assign","member":name,"text":"report"});
    let calls = [("1", &assign("a")), ("2", &assign("b"))];
    let spawn = Box::pin(async {
        assert!(matches!(
            teams::assign_batch(pool, j.lead, &calls).await?,
            Assignments::Accepted(_)
        ));
        Ok::<_, Box<dyn std::error::Error>>(())
    });
    // Spawn owns exclusive application admission, so authorization queues behind it.
    let race = async {
        wait_for_row_waiters(&mut barrier, 1).await?;
        let probe = async {
            wait_for_row_waiters(&mut barrier, 2).await?;
            let turn = query(
                "SELECT FROM team_turn WHERE (application_id,run_id)=($1,$2)
                 FOR NO KEY UPDATE SKIP LOCKED",
            )
            .bind(j.f.id.0)
            .bind(root)
            .fetch_optional(&mut *barrier)
            .await?;
            assert!(
                turn.is_none(),
                "spawn reached the job without the lead turn"
            );
            let unlocked: Vec<String> = query_scalar(
                "SELECT name FROM team_member WHERE (application_id,team_id)=($1,$2)
                 AND name IN ('lead','a','b') FOR NO KEY UPDATE SKIP LOCKED",
            )
            .bind(j.f.id.0)
            .bind(j.team.id)
            .fetch_all(&mut *barrier)
            .await?;
            assert!(unlocked.is_empty(), "unlocked batch members {unlocked:?}");
            barrier.rollback().await?;
            Ok::<_, Box<dyn std::error::Error>>(())
        };
        let (result, checked) = tokio::join!(provider::authorize(pool, &decision), probe);
        checked?;
        assert!(matches!(result?, Outcome::Applied(_)));
        Ok(())
    };
    tokio::time::timeout(DB_TIMEOUT, async { tokio::try_join!(spawn, race) }).await??;
    j.worker.expire(pool).await?;
    Ok(())
}

#[tokio::test]
async fn team_root_close_and_authorization_lock_job_before_budget() -> TestResult {
    let f = Fixture::new(8, None).await?;
    patina_store::credits::publish_allocation(
        &f.pool,
        f.id,
        "tenant",
        &patina_contracts::v1::AllocationPolicy {
            revision: 1,
            ceiling: 200,
            max_attempt_charge: 7,
            input_token_rate: 1,
            output_token_rate: 1,
            declared_provider_overshoot: 0,
            revoked: false,
        },
    )
    .await?;
    let members = Job::members(&f, true, true);
    let j = Job::start(f, 3, 3, 2, members).await?;
    let pool = &j.f.pool;
    j.finish(j.lead).await?;
    let other = start_lead(&j.f, &j.worker, &j.team, "next").await?;
    let root = j.lead.run_id.0;
    let mut barrier = pool.begin().await?;
    query(
        "SELECT FROM credit_budget WHERE application_id=$1 AND tenant_id='tenant'
           AND held=200 FOR NO KEY UPDATE",
    )
    .bind(j.f.id.0)
    .fetch_one(&mut *barrier)
    .await?;

    let close = async {
        let mut tx = pool.begin().await?;
        assert_eq!(
            ledger::close_root(&mut tx, j.f.scope("tenant"), root).await?,
            Outcome::Applied(())
        );
        tx.commit().await?;
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let probe = async {
        wait_for_row_waiters(&mut barrier, 2).await?;
        let unlocked: Vec<Uuid> = query_scalar(
            "SELECT id FROM team_job WHERE application_id=$1 AND id IN ($2,$3)
             FOR NO KEY UPDATE SKIP LOCKED",
        )
        .bind(j.f.id.0)
        .bind(root)
        .bind(other.run_id.0)
        .fetch_all(&mut *barrier)
        .await?;
        assert!(
            unlocked.is_empty(),
            "jobs still unlocked at the budget {unlocked:?}"
        );
        barrier.rollback().await?;
        Ok(())
    };
    tokio::time::timeout(DB_TIMEOUT, async {
        tokio::try_join!(close, authorize(pool, other, 1), probe)
    })
    .await??;
    j.worker.expire(pool).await?;
    Ok(())
}

pub(super) async fn settle(
    pool: &sqlx::PgPool,
    sent: provider::Receipt,
) -> TestResult<Outcome<provider::Settlement>> {
    use patina_contracts::admin::ModelCallUsage;
    use patina_store::costs::{Completion, WebSearchUsage};
    Ok(provider::settle(
        pool,
        sent,
        provider::Observation::Usage {
            usage: &ModelCallUsage {
                input_tokens: Some(8),
                output_tokens: Some(3),
                ..Default::default()
            },
            search: WebSearchUsage::default(),
            estimated_output: None,
            completion: Completion::default(),
            response: Some(b"response"),
        },
    )
    .await?)
}

#[tokio::test]
async fn team_delivery_ignores_split_waits() -> TestResult {
    use patina_store::mcp_tasks::{Destination, Parked, park_call};

    let j = Job::new(true, true, 3).await?;
    let call = Uuid::now_v7();
    assert_eq!(
        park_call(
            &j.f.pool,
            j.lead,
            call,
            "checkpoint",
            Destination::Member(false)
        )
        .await?,
        Parked::Parked
    );
    // Keep the real parked generation but replace the immediately deliverable empty member join.
    query("WITH split AS (
               INSERT INTO execution_split(application_id,root_id,parent_run_id,group_key,request_digest)
               VALUES ($1,$2,$2,'empty',sha256('empty'::bytea)) RETURNING id
           )
           UPDATE workflow_call SET member_tasks=NULL,split_group_id=split.id,split_tasks='{}'
           FROM split WHERE (application_id,parent_run_id,tool_call_id)=($1,$2,$3)")
        .bind(j.f.id.0).bind(j.lead.run_id.0).bind(call).execute(&j.f.pool).await?;
    super::assert_split_waiting(&j.f, j.lead.run_id).await?;
    j.worker.expire(&j.f.pool).await?;
    Ok(())
}

#[tokio::test]
async fn pending_assignments_currently_count_against_root_parallelism_across_a_join() -> TestResult
{
    use patina_store::ledger::{Spawn, SpawnLimits, SpawnParent, Work, spawn_batch};
    use patina_store::mcp_tasks::{Destination, Parked, park_call, take_resume};
    // Nested joins will revisit whether a waiting lead's pending assignments count.
    let j = Job::with_limits(true, true, 3, 2, 4).await?;
    let pool = &j.f.pool;
    let first = j.accepted(j.lead, "first", "assign", "a").await?;
    j.accepted(j.lead, "second", "assign", "b").await?;
    assert_eq!(
        park_call(
            pool,
            j.lead,
            Uuid::now_v7(),
            "checkpoint",
            Destination::Member(true)
        )
        .await?,
        Parked::Parked
    );
    let a = claim(&j.f, &j.worker).await?;
    let target = j
        .team
        .members
        .iter()
        .find(|m| m.name == "c")
        .ok_or("missing member")?;
    let request = Spawn {
        key: "nested",
        work: Work::TeamAssignment(target.session_id),
        input: &json!({"kind":"text","text":"report"}),
        restrictions: &patina_runtime::authority::Restrictions::default(),
        limits: SpawnLimits::default(),
    };
    let mut tx = pool.begin().await?;
    assert_eq!(
        spawn_batch(
            &mut tx,
            j.f.scope("tenant"),
            j.lead.run_id.0,
            SpawnParent::Run(a),
            &[request]
        )
        .await?,
        Outcome::Busy
    );
    tx.rollback().await?;
    let b = claim(&j.f, &j.worker).await?;
    let done = if first["id"] == json!(a.run_id) { a } else { b };
    j.finish(done).await?;
    patina_store::workflows::advance_due_workflows(
        pool,
        Some(j.f.id),
        chrono::Utc::now(),
        16,
        std::time::Duration::from_millis(1),
    )
    .await?;
    let lead = claim(&j.f, &j.worker).await?;
    assert_eq!(lead.run_id, j.lead.run_id);
    take_resume(pool, lead)
        .await?
        .ok_or("missing join result")?;
    j.accepted(lead, "third", "assign", "a").await?;
    assert!(matches!(
        j.command(lead, "fourth", "assign", "c").await?,
        Reply::Refused("Member busy or parallel limit reached.")
    ));
    j.worker.expire(pool).await?;
    Ok(())
}

#[tokio::test]
async fn team_lead_and_assignee_cannot_call_their_own_agent() -> TestResult {
    let f = Fixture::new(8, None).await?;
    let agent = |role: &str| {
        json!({"type":"inline","definition":{"formatVersion":1,
            "profile":{"id":f.profile,"revision":1},"model":"fixture","role":role}})
    };
    let lead = agent("lead");
    let assignee = agent("assignee");
    let targets = [
        patina_runtime::workflow::canonical_digest("patina/agent/v1", &lead["definition"])?,
        patina_runtime::workflow::canonical_digest("patina/agent/v1", &assignee["definition"])?,
    ];
    query("UPDATE profile_revision SET settings=settings||$2 WHERE profile_id=$1 AND revision=1")
        .bind(&f.profile.0)
        .bind(json!({"callTargets":targets}))
        .execute(&f.pool)
        .await?;
    let members = json!([
        {"name":"lead","agent":lead,"assign":true,"send":true,"wake":true},
        {"name":"a","agent":assignee,"assign":true,"send":true,"wake":true}
    ]);
    let j = Job::start(f, 3, 3, 2, members).await?;
    j.accepted(j.lead, "task", "assign", "a").await?;
    let member = claim(&j.f, &j.worker).await?;
    for (parent, target) in [(j.lead, lead), (member, assignee)] {
        let call = ledger::Call {
            key: "self",
            target: &serde_json::from_value(target)?,
            input: &json!({"kind":"text","text":"repeat"}),
            restrictions: patina_runtime::authority::Restrictions::default(),
            shares: ledger::Amounts::new(),
        };
        let mut tx = j.f.pool.begin().await?;
        let outcome =
            ledger::spawn(&mut tx, j.f.scope("tenant"), j.lead.run_id.0, parent, &call).await?;
        tx.commit().await?;
        assert_eq!(outcome, Outcome::CallCycle);
        assert_eq!(j.counts().await?.0, 2);
    }
    j.worker.expire(&j.f.pool).await?;
    Ok(())
}

#[tokio::test]
async fn resumed_member_only_pauses_the_clock_when_the_last_running_turn_stops() -> TestResult {
    use patina_contracts::v1::LimitReason;
    use patina_store::{limit_waits, mcp_tasks::Parked};

    let j = Job::new(true, true, 3).await?;
    let f = &j.f;
    j.accepted(j.lead, "task", "assign", "a").await?;
    let member = claim(f, &j.worker).await?;
    let running = async || {
        query_scalar::<_, bool>(
            "SELECT running_since IS NOT NULL FROM execution_root WHERE (application_id,id)=($1,$2)",
        )
        .bind(f.id.0)
        .bind(j.lead.run_id.0)
        .fetch_one(&f.pool)
        .await
    };
    assert_eq!(
        limit_waits::park(
            &f.pool,
            member,
            LimitReason::RateLimit,
            Some(chrono::Utc::now())
        )
        .await?,
        Parked::Parked
    );
    assert_eq!(limit_waits::maintain(&f.pool, Some(f.id), 1).await?, 1);
    assert!(running().await?);
    j.finish(j.lead).await?;
    assert!(!running().await?);
    let next = claim(f, &j.worker).await?;
    assert_eq!(next.run_id, member.run_id);
    assert!(running().await?);
    j.finish(next).await?;
    j.worker.expire(&f.pool).await?;
    Ok(())
}

#[tokio::test]
async fn team_atomic_batch_and_crash_replay_preserve_receipts_and_charges() -> TestResult {
    let j = Job::new(true, true, 3).await?;
    let f = &j.f;
    let assign = |name| json!({"action":"assign","member":name,"text":"report"});
    let calls = [
        ("1", &assign("a")),
        ("2", &assign("b")),
        ("3", &assign("c")),
    ];
    assert!(matches!(
        teams::assign_batch(&f.pool, j.lead, &calls).await?,
        Assignments::Refused("Team execution limit reached.")
    ));
    assert_eq!(j.counts().await?, (1, 0, 0, 0, 0));
    // The second key conflicts with a session already taken in the savepoint.
    let same_target = [("1", &assign("a")), ("2", &assign("a"))];
    assert!(matches!(
        teams::assign_batch(&f.pool, j.lead, &same_target).await?,
        Assignments::Refused("Member busy or parallel limit reached.")
    ));
    assert_eq!(j.counts().await?, (1, 0, 0, 0, 0));
    let sent = authorize(&f.pool, j.lead, 1).await?;
    assert_eq!(
        provider::dispatch(&f.pool, j.lead, sent).await?,
        Outcome::Applied(())
    );
    assert!(matches!(settle(&f.pool, sent).await?, Outcome::Applied(_)));
    let tasks = |lead| teams::assign_batch(&f.pool, lead, &calls[..2]);
    let Assignments::Accepted(first) = tasks(j.lead).await? else {
        return Err("tasks refused".into());
    };
    let wake = j.accepted(j.lead, "1", "send", "c").await?;
    assert_eq!(wake["delivery"], "wake");
    assert!(wake["runId"].is_string());
    let inbox = j.accepted(j.lead, "busy", "send", "a").await?;
    assert_eq!(inbox["delivery"], "inbox");
    assert_eq!(j.counts().await?, (4, 2, 5, 2, 2));
    execution::release_for_recovery(&f.pool, j.lead).await?;
    execution::recover_expired_runs(&f.pool, Some(f.id)).await?;
    assert!(matches!(
        j.command(j.lead, "1", "send", "c").await?,
        Reply::Refused(_)
    ));
    // The recovered lead re-enters the fair queue behind earlier outbox entries.
    let mut lead = claim(f, &j.worker).await?;
    for _ in 0..3 {
        if lead.run_id == j.lead.run_id {
            break;
        }
        j.finish(lead).await?;
        lead = claim(f, &j.worker).await?;
    }
    assert_eq!(lead.run_id, j.lead.run_id);
    assert!(
        matches!(provider::checkpoint(&f.pool,lead,request(lead,1)).await?,
            Outcome::Replayed(provider::Checkpoint::Completed(bytes)) if bytes==b"response")
    );
    assert!(matches!(tasks(lead).await?,Assignments::Accepted(ids) if ids==first));
    assert_eq!(j.accepted(lead, "1", "send", "c").await?, wake);
    assert_eq!(j.accepted(lead, "busy", "send", "a").await?, inbox);
    assert!(matches!(
        j.command(lead, "1", "send", "b").await?,
        Reply::Refused("Idempotency key already used.")
    ));
    assert_eq!(j.counts().await?, (4, 2, 5, 2, 2));
    let credit: i64 = query_scalar(
        "SELECT measured_credit FROM execution_charge WHERE application_id=$1 AND kind='model'",
    )
    .bind(f.id.0)
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(credit, 11);
    j.worker.expire(&f.pool).await?;
    Ok(())
}

#[tokio::test]
async fn team_wake_refusal_leaves_no_mail_but_inbox_only_send_survives() -> TestResult {
    for wake in [true, false] {
        let j = Job::new(true, wake, 0).await?;
        let reply = j.command(j.lead, "mail", "send", "a").await?;
        if wake {
            assert!(matches!(
                reply,
                Reply::Refused("Wake refused. Message not sent.")
            ));
            assert_eq!(j.counts().await?, (1, 0, 0, 0, 0));
        } else {
            assert!(matches!(reply,Reply::Data(data) if data["delivery"]=="inbox"));
            assert_eq!(j.counts().await?, (1, 1, 1, 0, 1));
        }
        j.worker.expire(&j.f.pool).await?;
    }
    Ok(())
}

#[tokio::test]
async fn team_member_cannot_regain_send_or_wake_an_ancestor() -> TestResult {
    for send in [false, true] {
        let j = Job::new(send, true, 3).await?;
        j.accepted(j.lead, "task", "assign", "a").await?;
        j.finish(j.lead).await?;
        let member = claim(&j.f, &j.worker).await?;
        if send {
            assert!(matches!(
                j.command(member, "cycle", "send", "lead").await?,
                Reply::Refused("Wake would repeat an ancestor team member. Message not sent.")
            ));
            assert_eq!(j.counts().await?, (2, 0, 1, 1, 0));
            let receipt = j.accepted(member, "other", "send", "b").await?;
            let child = Uuid::parse_str(receipt["runId"].as_str().unwrap())?;
            let view = ledger::resource_snapshot(
                &j.f.pool,
                ledger::Reader::Actor(j.f.scope("tenant")),
                j.lead.run_id.0,
                Some(child),
                None,
            )
            .await?
            .unwrap();
            assert_eq!(view.resources.work.depth, 2);
            assert_eq!(view.resources.credit.root_reserved, 100);
            let parent: Uuid = query_scalar(
                "SELECT parent_id FROM execution_node WHERE application_id=$1 AND id=$2",
            )
            .bind(j.f.id.0)
            .bind(child)
            .fetch_one(&j.f.pool)
            .await?;
            assert_eq!(parent, member.run_id.0);
        } else {
            assert!(matches!(
                j.command(member, "denied", "send", "b").await?,
                Reply::Refused("Sending messages is not permitted.")
            ));
            assert_eq!(j.counts().await?, (2, 0, 1, 1, 0));
        }
        j.worker.expire(&j.f.pool).await?;
    }
    Ok(())
}

#[tokio::test]
async fn team_cancel_or_revoke_stops_descendants_but_keeps_inflight_usage() -> TestResult {
    for stop in ["root", "sender", "member"] {
        let j = Job::new(true, true, 3).await?;
        let f = &j.f;
        let pool = &f.pool;
        j.accepted(j.lead, "task", "assign", "a").await?;
        j.finish(j.lead).await?;
        let sender = claim(f, &j.worker).await?;
        j.accepted(sender, "mail", "send", "b").await?;
        j.finish(sender).await?;
        let run = claim(f, &j.worker).await?;
        let sent = authorize(pool, run, 1).await?;
        assert_eq!(
            provider::dispatch(pool, run, sent).await?,
            Outcome::Applied(())
        );
        let pending = authorize(pool, run, 2).await?;
        if stop == "root" {
            runs::request_run_cancel(pool, f.scope("tenant"), j.lead.run_id)
                .await?
                .ok_or("lead hidden")?;
        } else {
            let session = j.team.members[if stop == "sender" { 1 } else { 2 }].session_id;
            assert!(teams::revoke(pool, f.scope("tenant"), j.team.id, session).await?);
        }
        assert_eq!(
            provider::dispatch(pool, run, pending).await?,
            Outcome::Stopped
        );
        let measured = provider::Settlement {
            credit: 11,
            estimated: false,
        };
        assert_eq!(settle(pool, sent).await?, Outcome::Applied(measured));
        assert!(matches!(settle(pool, sent).await?, Outcome::Replayed(_)));
        ledger::drain(pool, f.scope("tenant"), j.lead.run_id.0).await?;
        assert!(execution::run_has_cancel_request(pool, run).await?);
        let view = ledger::resource_snapshot(
            pool,
            ledger::Reader::Actor(f.scope("tenant")),
            j.lead.run_id.0,
            None,
            None,
        )
        .await?
        .unwrap();
        assert_eq!(view.resources.credit.root_consumed, 11);
        j.worker.expire(pool).await?;
    }
    Ok(())
}

#[tokio::test]
async fn team_failed_or_cancelled_lead_stops_siblings_and_a_nested_wake() -> TestResult {
    use patina_contracts::v1::{FailureCode, RunFailure};
    for cancel in [false, true] {
        let j = Job::new(true, true, 3).await?;
        let f = &j.f;
        let pool = &f.pool;
        j.accepted(j.lead, "task", "assign", "a").await?;
        j.accepted(j.lead, "other", "assign", "b").await?;
        let member = claim(f, &j.worker).await?;
        j.accepted(member, "wake", "send", "c").await?;
        if cancel {
            runs::request_run_cancel(pool, f.scope("tenant"), j.lead.run_id)
                .await?
                .ok_or("lead hidden")?;
        } else {
            let failure = RunFailure {
                code: FailureCode::Internal,
                message: "failed".into(),
                reason: None,
            };
            assert_eq!(
                execution::finish_run(pool, j.lead, Finished::Failed(failure)).await?,
                FinishState::Finished
            );
        }
        assert!(matches!(
            j.command(member, "late", "send", "b").await?,
            Reply::Refused(_)
        ));
        ledger::drain(pool, f.scope("tenant"), j.lead.run_id.0).await?;
        let stopped: i64 = query_scalar(
            "SELECT count(*) FROM run WHERE application_id=$1 AND id<>$2
                AND (cancel_requested_at IS NOT NULL OR status='cancelled')",
        )
        .bind(f.id.0)
        .bind(j.lead.run_id.0)
        .fetch_one(pool)
        .await?;
        assert_eq!(stopped, 3);
        j.worker.expire(pool).await?;
    }
    Ok(())
}

#[tokio::test]
async fn readiness_reports_unauthorized_team_members() -> TestResult {
    let job = Job::new(true, true, 3).await?;
    let f = &job.f;
    for (destinations, blocked) in [(json!(["fixture"]), false), (json!([]), true)] {
        query("UPDATE profile_revision SET settings=jsonb_set(settings,'{callModels}',$2) WHERE profile_id=$1 AND revision=1")
            .bind(&f.profile.0).bind(destinations).execute(&f.pool).await?;
        let entry = patina_store::admin::readiness::check(&f.pool)
            .await?
            .applications
            .into_iter()
            .find(|row| row.application_id == f.id)
            .ok_or("missing readiness result")?;
        assert_eq!(
            entry.blockers.iter().any(|s| s.starts_with("Team ")),
            blocked,
            "{:?}",
            entry.blockers
        );
    }
    Ok(())
}

pub(super) async fn pending_agent(
    f: &Fixture,
    run: RunFence,
    step: i64,
) -> TestResult<Box<provider::Decision>> {
    let mut request = request(run, step);
    request.generation = patina_store::costs::Purpose::Main.generation(run, step, "");
    let Outcome::Applied(provider::Checkpoint::Pending(d)) =
        provider::checkpoint(&f.pool, run, request).await?
    else {
        return Err("agent checkpoint refused".into());
    };
    Ok(d)
}

pub(super) async fn authorize_agent(
    f: &Fixture,
    run: RunFence,
    step: i64,
) -> TestResult<provider::Receipt> {
    let d = pending_agent(f, run, step).await?;
    let Outcome::Applied(receipt) = provider::authorize(&f.pool, &d).await? else {
        return Err("agent authorization refused".into());
    };
    Ok(receipt)
}

async fn splitting_team(parallel: i32) -> TestResult<(Job, patina_contracts::v1::AgentSelector)> {
    let f = Fixture::new(8, None).await?;
    let (target, digest) = super::splits::agent(&f, "researcher", 1).await?;
    super::splits::allow(&f, &[digest]).await?;
    let members = Job::members(&f, true, true);
    Ok((Job::start(f, 3, parallel, 2, members).await?, target))
}

#[tokio::test]
async fn split_question_belongs_to_the_member_not_the_team_lead() -> TestResult {
    use super::splits::{start, task, waits::ask};
    let f = Fixture::new(8, None).await?;
    let (target, digest) = super::splits::agent(&f, "researcher", 1).await?;
    super::splits::allow(&f, &[digest]).await?;
    query("UPDATE profile_revision p SET settings=settings||$3 FROM application_profile a
           WHERE (a.application_id,a.profile_id)=($1,$2) AND p.profile_id=a.profile_id AND p.revision=1")
        .bind(f.id.0).bind(&f.profile.0).bind(json!({"askUser":true})).execute(&f.pool).await?;
    let members = Job::members(&f, true, true);
    let j = Job::start(f, 3, 3, 2, members).await?;
    let f = &j.f;
    j.accepted(j.lead, "task", "assign", "a").await?;
    let member = claim(f, &j.worker).await?;
    start(f, member, &[task("check", &target, "research")]).await?;
    ask(f, claim(f, &j.worker).await?).await?;
    let scope = f.scope("tenant");
    let team = teams::get(&f.pool, scope, j.team.id)
        .await?
        .ok_or("missing team")?;
    let mut active = team.members.iter().filter_map(|m| m.active_run.as_ref());
    let turn = active
        .clone()
        .find(|r| r.run_id == member.run_id)
        .ok_or("missing member")?;
    let input = &turn.pending_inputs[0];
    assert_eq!(
        input.origin.as_ref().ok_or("missing origin")?.agent,
        "researcher"
    );
    let lead = active
        .find(|r| r.run_id == j.lead.run_id)
        .ok_or("missing lead")?;
    assert!(lead.pending_inputs.is_empty());
    assert!(
        patina_store::run_inputs::detail(&f.pool, scope, lead.run_id, input.input_id)
            .await?
            .is_none()
    );
    j.worker.expire(&f.pool).await?;
    Ok(())
}

#[tokio::test]
async fn one_slot_team_member_splits_while_lead_waits() -> TestResult {
    use super::splits::{start, task, waits::park};
    use patina_store::mcp_tasks::{Destination, Parked, park_call, take_resume};
    let (j, target) = splitting_team(1).await?;
    let f = &j.f;
    let assignment = j.accepted(j.lead, "task", "assign", "a").await?;
    let lead_call = Uuid::now_v7();
    assert_eq!(
        park_call(
            &f.pool,
            j.lead,
            lead_call,
            "lead",
            Destination::Member(false)
        )
        .await?,
        Parked::Parked
    );
    let member = claim(f, &j.worker).await?;
    assert_eq!(assignment["id"], json!(member.run_id));
    let group = start(f, member, &[task("check", &target, "research")]).await?;
    let join = park(f, member, &group, ledger::splits::JoinMode::All).await?;
    let child = claim(f, &j.worker).await?;
    assert_eq!(child.run_id, group.children[0].run_id);
    j.finish(child).await?;
    for (owner, call) in [(member, join), (j.lead, lead_call)] {
        super::advance(f).await?;
        let next = claim(f, &j.worker).await?;
        assert_eq!(next.run_id, owner.run_id);
        assert_eq!(
            take_resume(&f.pool, next)
                .await?
                .ok_or("missing turn")?
                .tool_call_id,
            call
        );
        j.finish(next).await?;
    }
    j.worker.expire(&f.pool).await?;
    Ok(())
}

#[tokio::test]
async fn team_turns_count_split_descendant_calls_and_refunds() -> TestResult {
    use super::splits::{start, task};
    let (j, target) = splitting_team(2).await?;
    let f = &j.f;
    let group = start(f, j.lead, &[task("check", &target, "research")]).await?;
    let child = claim(f, &j.worker).await?;
    assert_eq!(child.run_id, group.children[0].run_id);
    let turns = async || {
        query_as::<_,(i32,i64,i64,i64)>(
        "SELECT j.turns_left,a.free,a.pending,a.consumed FROM team_job j JOIN execution_allocation a
          ON (a.application_id,a.root_id,a.node_id)=(j.application_id,j.execution_root_id,j.id)
         WHERE (j.application_id,j.id,a.dimension)=($1,$2,'model_turns')")
        .bind(f.id.0).bind(j.lead.run_id.0).fetch_one(&f.pool).await
    };
    assert_eq!(turns().await?, (10, 10, 0, 0));
    let sent = authorize_agent(f, child, 1).await?;
    assert_eq!(turns().await?, (9, 9, 1, 0));
    assert_eq!(
        provider::dispatch(&f.pool, child, sent).await?,
        Outcome::Applied(())
    );
    assert!(matches!(settle(&f.pool, sent).await?, Outcome::Applied(_)));
    authorize_agent(f, child, 2).await?;
    assert_eq!(turns().await?, (8, 8, 1, 1));
    j.finish(child).await?;
    for count in [1, 0] {
        assert_eq!(
            provider::recover_abandoned(&f.pool, f.id, child.run_id).await?,
            count
        );
        assert_eq!(turns().await?, (9, 9, 0, 1));
    }
    j.worker.expire(&f.pool).await?;
    Ok(())
}
