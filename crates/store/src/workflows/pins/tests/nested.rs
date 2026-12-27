use super::{Fixture, TestResult, constant, step, workflow};
use crate::{
    catalog,
    execution::{self, FinishState, Finished, RunFence, WorkerRegistration},
    ledger::{self, Dimension, Outcome, Spawn, SpawnLimits, SpawnParent, Work},
    mcp_tasks::{Destination, Parked, park_call, take_resume},
    runs,
    sessions::{self, AdmissionLock, CreateSessionOutcome},
    workflows::{self, CallRefusal, SubmitWorkflowOutcome},
};
use chrono::{DateTime, DurationRound, TimeDelta, Utc};
use patina_contracts::v1::{RunResult, SubmitWorkflowRequest};
use serde_json::{Value, json};
use sqlx::{Postgres, Transaction, query, query_as, query_scalar};
use uuid::Uuid;

#[path = "../../../../tests/common/nested_fleet.rs"]
pub(super) mod nested_fleet;
mod recovery;
mod visibility;
#[path = "../../../../tests/common/workflow_gateway.rs"]
mod workflow_gateway;

type Tx = Transaction<'static, Postgres>;

struct Tree {
    f: Fixture,
    worker: WorkerRegistration,
    root: Uuid,
}

async fn setup(depth: i32) -> TestResult<(Fixture, WorkerRegistration)> {
    let f = Fixture::new().await?;
    let worker = f.register().await?;
    query("UPDATE application SET root_max_depth=$2,root_max_parallel=1,max_active_runs=1,
                max_active_runs_per_tenant=1,max_active_workflow_runs=1,
                max_queued_runs=1,max_queued_runs_per_tenant=1,
                root_max_children=1,root_max_descendants=3,root_max_invocation_attempts=2,
                root_max_workflow_calls=1,root_execution_limit_us=120000000,root_wall_limit_us=240000000
           WHERE id=$1")
        .bind(f.app.0).bind(depth).execute(&f.pool).await?;
    Ok((f, worker))
}

fn caller(f: &Fixture) -> Value {
    let mut leaf = f.agent(&[]);
    leaf["definition"]["profile"]["revision"] = json!(2);
    let inner = workflow(&step("finish", &leaf));
    let mut gateway = inner.clone();
    gateway["definition"]["root"]["id"] = json!("gated");
    gateway["definition"]["root"]["gateway"] = json!(true);
    f.agent(&[inner, constant("value"), gateway])
}

async fn allow(tx: &mut Tx, f: &Fixture, snapshot: Uuid) -> TestResult {
    query("UPDATE profile_revision p SET settings=p.settings||jsonb_build_object(
             'callTargets',(SELECT jsonb_agg(digest) FROM execution_snapshot_definition
                            WHERE (application_id,snapshot_id)=($1,$2)), 'askUser',true)
             || CASE WHEN p.revision=1 THEN '{\"resourceLimits\":{\"executionMs\":45000,\"wallMs\":90000}}'::jsonb ELSE '{}'::jsonb END
           FROM application_profile a WHERE (a.application_id,a.profile_id)=($1,$3) AND p.profile_id=a.profile_id")
        .bind(f.app.0).bind(snapshot).bind(&f.profile).execute(&mut **tx).await?;
    Ok(())
}

impl Tree {
    async fn mark(&self, tx: &mut Tx) -> TestResult {
        // Other tests leave live registrations. Limit the fleet view to this worker
        // only for the marker's admission check, after normal root funding.
        query("SELECT set_config('test.worker',$1::uuid::text,true)")
            .bind(self.worker.instance_id)
            .execute(&mut **tx)
            .await?;
        query(
            "CREATE TEMP VIEW worker_registration AS SELECT * FROM public.worker_registration
               WHERE instance_id=current_setting('test.worker')::uuid",
        )
        .execute(&mut **tx)
        .await?;
        assert_eq!(
            ledger::mark_nested_workflow_root(tx, self.f.scope(), self.root).await?,
            Outcome::Applied(())
        );
        query("DROP VIEW pg_temp.worker_registration")
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    async fn outer(
        depth: i32,
        invocations: i32,
        marked: bool,
        scenario: impl AsyncFnOnce(Self, RunFence) -> TestResult + 'static,
    ) -> TestResult {
        let (f, worker) = setup(depth).await?;
        Self::admit_outer(f, worker, invocations, 1, marked, scenario).await
    }

    async fn admit_outer(
        f: Fixture,
        worker: WorkerRegistration,
        invocations: i32,
        attempts: i32,
        marked: bool,
        scenario: impl AsyncFnOnce(Self, RunFence) -> TestResult + 'static,
    ) -> TestResult {
        let now = workflows::database_now(&f.pool).await?;
        let request: SubmitWorkflowRequest = serde_json::from_value(json!({
            "definition":workflow(&step("caller",&caller(&f))),"input":{},
            "limits":{"maxAttempts":attempts,"maxParallel":1,"maxInvocations":invocations},
            "deadlineAt":(now+TimeDelta::minutes(5)).to_rfc3339_opts(chrono::SecondsFormat::Millis,true)
        }))?;
        Self::admit_request(f, worker, request, now, marked, scenario).await
    }

    async fn admit_request(
        f: Fixture,
        worker: WorkerRegistration,
        request: SubmitWorkflowRequest,
        now: DateTime<Utc>,
        marked: bool,
        scenario: impl AsyncFnOnce(Self, RunFence) -> TestResult + 'static,
    ) -> TestResult {
        let listed = if let Some(grant) = &request.tool_gateway {
            let SubmitWorkflowOutcome::CatalogRequired(pending) =
                workflows::submit_workflow(&f.pool, f.scope(), "outer", &request, now).await?
            else {
                return Err("missing listing".into());
            };
            Some(
                pending
                    .list(
                        &patina_tools::mcp::user_catalog::CatalogCache::default(),
                        grant,
                    )
                    .await?,
            )
        } else {
            None
        };
        let mut tx = f.pool.begin().await?;
        sessions::lock_application_for_admission(&mut tx, f.app, AdmissionLock::Exclusive).await?;
        let plan = catalog::resolve_workflow(&mut tx, f.app, &request.definition).await?;
        allow(&mut tx, &f, plan.id).await?;
        let SubmitWorkflowOutcome::Accepted(outer) = workflows::admit_resolved(
            &mut tx,
            f.scope(),
            "outer",
            &request,
            plan,
            now,
            listed.as_ref(),
        )
        .await?
        else {
            return Err("outer workflow refused".into());
        };
        let tree = Self {
            f,
            worker,
            root: outer.id.0,
        };
        if marked {
            tree.mark(&mut tx).await?;
        }
        nested_fleet::run(tree.f.pool.clone(), tree.f.app.0, tree.root, async move {
            tx.commit().await?;
            tree.tick().await?;
            let run = tree.claim().await?;
            scenario(tree, run).await
        })
        .await
    }

    async fn tick(&self) -> TestResult {
        let now = workflows::database_now(&self.f.pool).await?;
        workflows::advance_due_workflows(
            &self.f.pool,
            Some(self.f.app),
            now,
            10,
            std::time::Duration::ZERO,
        )
        .await?;
        Ok(())
    }

    async fn claim(&self) -> TestResult<RunFence> {
        let claim = execution::claim_run(
            &self.f.pool,
            &self.worker,
            Some(self.f.app),
            120_000,
            120_000,
        )
        .await?
        .ok_or("missing claim")?;
        assert!(claim.pinned.is_some());
        Ok(claim.fence)
    }

    async fn finish(&self, run: RunFence) -> TestResult {
        let answer = RunResult::Text {
            text: "42".into(),
            citations: vec![],
        };
        assert_eq!(
            execution::finish_run(&self.f.pool, run, Finished::Succeeded(answer)).await?,
            FinishState::Finished
        );
        self.tick().await
    }

    async fn resume(&self, caller: RunFence) -> TestResult<RunFence> {
        let run = self.claim().await?;
        assert_eq!(run.run_id, caller.run_id);
        assert!(run.fence > caller.fence);
        take_resume(&self.f.pool, run)
            .await?
            .ok_or("missing checkpoint")?;
        Ok(run)
    }

    async fn close(&self) -> TestResult {
        ledger::drain(&self.f.pool, self.f.scope(), self.root).await?;
        self.worker.expire(&self.f.pool).await?;
        assert!(
            query_scalar::<_, bool>(
                "SELECT state='closed' FROM execution_root WHERE (application_id,id)=($1,$2)"
            )
            .bind(self.f.app.0)
            .bind(self.root)
            .fetch_one(&self.f.pool)
            .await?
        );
        Ok(())
    }

    async fn targets(&self, run: RunFence) -> TestResult<(Uuid, Value)> {
        workflows::workflow_targets(&self.f.pool, run)
            .await?
            .ok_or_else(|| "missing workflow targets".into())
    }

    async fn park(&self, run: RunFence, index: i32) -> TestResult<Parked> {
        let (snapshot, targets) = self.targets(run).await?;
        let digest = targets[usize::try_from(index)?]["digest"]
            .as_str()
            .ok_or("missing pin")?;
        Ok(park_call(
            &self.f.pool,
            run,
            Uuid::now_v7(),
            "checkpoint",
            Destination::Workflow {
                snapshot,
                index,
                digest,
                input: &json!({}),
            },
        )
        .await?)
    }

    async fn inner(&self, run: RunFence) -> TestResult<RunFence> {
        assert_eq!(self.park(run, 0).await?, Parked::Parked);
        self.tick().await?;
        let leaf = self.claim().await?;
        assert_ne!(leaf.run_id, run.run_id);
        Ok(leaf)
    }

    async fn counters(&self) -> TestResult<Vec<(i64, i64, i64, i64, i64)>> {
        Ok(query_as(
            "SELECT max(consumed) FILTER (WHERE dimension='children'),
            max(consumed) FILTER (WHERE dimension='descendants'),
            max(consumed) FILTER (WHERE dimension='workflow_calls'),
            max(consumed) FILTER (WHERE dimension='invocations'),
            max(consumed) FILTER (WHERE dimension='invocation_attempts')
            FROM execution_node n JOIN execution_counter c
              ON (c.application_id,c.root_id,c.node_id)=(n.application_id,n.root_id,n.id)
            WHERE (n.application_id,n.root_id)=($1,$2) GROUP BY n.depth,n.id ORDER BY n.depth,n.id",
        )
        .bind(self.f.app.0)
        .bind(self.root)
        .fetch_all(&self.f.pool)
        .await?)
    }
}

#[tokio::test]
async fn nested_workflow_charges_each_ancestor_once() -> TestResult {
    Tree::outer(3, 2, true, async move |tree, caller| {
        let leaf = tree.inner(caller).await?;
        assert_eq!(
            tree.counters().await?,
            [
                (1, 3, 1, 2, 2),
                (1, 2, 1, 1, 1),
                (1, 1, 0, 1, 1),
                (0, 0, 0, 0, 0)
            ]
        );
        tree.finish(leaf).await?;
        tree.finish(tree.resume(caller).await?).await?;
        tree.close().await
    })
    .await
}

#[tokio::test]
async fn nested_workflow_refuses_exhausted_outer_invocations_before_park() -> TestResult {
    Tree::outer(3, 1, true, async move |tree, caller| {
        refused_spawn(
            &tree,
            caller,
            SpawnLimits::default(),
            Outcome::AllocationExceeded(Dimension::Invocations),
        )
        .await?;
        assert_eq!(
            tree.park(caller, 0).await?,
            Parked::WorkflowRefused(CallRefusal::Invocations)
        );
        assert_eq!(tree.counters().await?, [(1, 1, 0, 1, 1), (0, 0, 0, 0, 0)]);
        assert!(
            query_scalar::<_, bool>(
                "SELECT status='running' AND wait_generation IS NULL
        AND NOT EXISTS(SELECT FROM workflow_call WHERE application_id=$1 AND parent_run_id=$2)
        AND NOT EXISTS(SELECT FROM workflow WHERE application_id=$1 AND execution_parent_run_id=$2)
        AND NOT EXISTS(SELECT FROM run_agent_checkpoint WHERE application_id=$1 AND run_id=$2)
        AND NOT EXISTS(SELECT FROM run_step WHERE application_id=$1 AND run_id=$2 AND kind='park')
        AND NOT EXISTS(SELECT FROM execution_charge WHERE application_id=$1 AND node_id=$2)
        FROM run WHERE (application_id,id)=($1,$2)"
            )
            .bind(tree.f.app.0)
            .bind(caller.run_id.0)
            .fetch_one(&tree.f.pool)
            .await?
        );
        // A value-only workflow consumes no invocations and can still park this fence.
        assert_eq!(tree.park(caller, 1).await?, Parked::Parked);
        tree.tick().await?;
        tree.finish(tree.resume(caller).await?).await?;
        tree.close().await
    })
    .await
}

#[tokio::test]
async fn unmarked_step_cannot_discover_or_call_its_pins() -> TestResult {
    Tree::outer(3, 2, false, async move |tree, caller| {
        let f = &tree.f;
        assert!(
            workflows::workflow_targets(&f.pool, caller)
                .await?
                .is_none()
        );
        let (snapshot,digest):(Uuid,String)=query_as("SELECT x.id,x.manifest->'stepWorkflows'->(w.definition_identity->>'digest')#>>'{caller,0,digest}'
            FROM workflow w JOIN execution_snapshot x ON (x.application_id,x.id)=(w.application_id,w.snapshot_id)
            WHERE (w.application_id,w.id)=($1,$2)")
            .bind(f.app.0).bind(tree.root).fetch_one(&f.pool).await?;
        assert_eq!(
            park_call(
                &f.pool,
                caller,
                Uuid::now_v7(),
                "checkpoint",
                Destination::Workflow {
                    snapshot,
                    index: 0,
                    digest: &digest,
                    input: &json!({})
                }
            )
            .await?,
            Parked::WorkflowRefused(CallRefusal::Unavailable)
        );
        tree.finish(caller).await?;
        tree.close().await
    })
    .await
}

#[tokio::test]
async fn depth_three_allows_step_but_depth_two_only_value() -> TestResult {
    for depth in [2, 3] {
        Tree::outer(depth, 2, true, async move |tree, caller| {
            if depth == 2 {
                assert_eq!(
                    tree.park(caller, 0).await?,
                    Parked::WorkflowRefused(CallRefusal::Depth)
                );
                assert_eq!(tree.park(caller, 1).await?, Parked::Parked);
                tree.tick().await?;
            } else {
                let leaf = tree.inner(caller).await?;
                tree.finish(leaf).await?;
            }
            tree.finish(tree.resume(caller).await?).await?;
            tree.close().await
        })
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn nested_call_replay_does_not_charge_twice() -> TestResult {
    Tree::outer(3, 2, true, async move |tree, caller| {
        let (snapshot, targets) = tree.targets(caller).await?;
        let digest = targets[0]["digest"].as_str().ok_or("missing digest")?;
        let key = Uuid::now_v7();
        let input = json!({});
        assert_eq!(
            park_call(
                &tree.f.pool,
                caller,
                key,
                "checkpoint",
                Destination::Workflow {
                    snapshot,
                    index: 0,
                    digest,
                    input: &input
                }
            )
            .await?,
            Parked::Parked
        );
        let child:Uuid=query_scalar("SELECT child_workflow_id FROM workflow_call WHERE (application_id,parent_run_id,tool_call_id)=($1,$2,$3)")
            .bind(tree.f.app.0).bind(caller.run_id.0).bind(key).fetch_one(&tree.f.pool).await?;
        let mut tx = tree.f.pool.begin().await?;
        let request = Spawn {
            key: &key.to_string(),
            work: Work::WorkflowCall {
                snapshot,
                index: 0,
                digest,
            },
            input: &input,
            restrictions: &patina_runtime::authority::Restrictions::default(),
            limits: SpawnLimits {
                invocations: Some(100),
                ..SpawnLimits::default()
            },
        };
        assert_eq!(
            ledger::spawn_batch(
                &mut tx,
                tree.f.scope(),
                tree.root,
                SpawnParent::Run(caller),
                &[request]
            )
            .await?,
            Outcome::Replayed(vec![child])
        );
        tx.commit().await?;
        assert_eq!(
            tree.counters().await?,
            [(1, 2, 1, 1, 1), (1, 1, 1, 0, 0), (0, 0, 0, 0, 0)]
        );
        tree.tick().await?;
        tree.finish(tree.claim().await?).await?;
        tree.finish(tree.resume(caller).await?).await?;
        tree.close().await
    })
    .await
}

async fn refused_spawn(
    tree: &Tree,
    caller: RunFence,
    limits: SpawnLimits,
    expected: Outcome<Vec<Uuid>>,
) -> TestResult {
    let (snapshot, targets) = tree.targets(caller).await?;
    let digest = targets[0]["digest"].as_str().ok_or("missing digest")?;
    let mut tx = tree.f.pool.begin().await?;
    let request = Spawn {
        key: "try",
        work: Work::WorkflowCall {
            snapshot,
            index: 0,
            digest,
        },
        input: &json!({}),
        restrictions: &patina_runtime::authority::Restrictions::default(),
        limits,
    };
    assert_eq!(
        ledger::spawn_batch(
            &mut tx,
            tree.f.scope(),
            tree.root,
            SpawnParent::Run(caller),
            &[request]
        )
        .await?,
        expected
    );
    tx.commit().await?;
    assert_eq!(tree.counters().await?, [(1, 1, 0, 1, 1), (0, 0, 0, 0, 0)]);
    Ok(())
}

#[tokio::test]
async fn nested_call_requires_remaining_descendants_and_attempts_on_the_outer_workflow()
-> TestResult {
    for (descendants, attempts, exhausted) in [
        (2, 2, Dimension::Descendants),
        (3, 1, Dimension::InvocationAttempts),
    ] {
        let (f, worker) = setup(3).await?;
        query("UPDATE application SET root_max_descendants=$2, root_max_invocation_attempts=$3 WHERE id=$1")
            .bind(f.app.0).bind(descendants).bind(attempts).execute(&f.pool).await?;
        Tree::admit_outer(f, worker, 2, 1, true, async move |tree, caller| {
            refused_spawn(
                &tree,
                caller,
                SpawnLimits::default(),
                Outcome::AllocationExceeded(exhausted),
            )
            .await?;
            tree.finish(caller).await?;
            tree.close().await
        })
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn nested_call_checks_the_new_subtree_before_charging() -> TestResult {
    Tree::outer(3, 2, true, async move |tree, caller| {
        for (limits, expected) in [
            (
                SpawnLimits {
                    depth: Some(2),
                    ..Default::default()
                },
                Outcome::DepthExceeded,
            ),
            (
                SpawnLimits {
                    children: Some(0),
                    ..Default::default()
                },
                Outcome::AllocationExceeded(Dimension::Children),
            ),
            (
                SpawnLimits {
                    descendants: Some(0),
                    ..Default::default()
                },
                Outcome::AllocationExceeded(Dimension::Descendants),
            ),
            (
                SpawnLimits {
                    invocation_attempts: Some(0),
                    ..Default::default()
                },
                Outcome::AllocationExceeded(Dimension::InvocationAttempts),
            ),
        ] {
            refused_spawn(&tree, caller, limits, expected).await?;
        }
        tree.finish(caller).await?;
        tree.close().await
    })
    .await
}

#[tokio::test]
async fn nested_workflow_deadline_never_extends_root() -> TestResult {
    use crate::run_inputs::{self, Decided};
    use patina_contracts::v1::{AnswerRunInputRequest, Question, QuestionAnswer};
    Tree::outer(3, 2, true, async move |tree, caller| {
        let f = &tree.f;
        let (root_wall,wall,deadline):(DateTime<Utc>,DateTime<Utc>,DateTime<Utc>)=query_as(
            "SELECT e.wall_deadline_at,n.wall_deadline_at,r.execution_deadline_at
             FROM execution_root e JOIN execution_node n ON (n.application_id,n.root_id)=(e.application_id,e.id)
             JOIN run r ON (r.application_id,r.id)=(n.application_id,n.run_id)
             WHERE (e.application_id,e.id,n.id)=($1,$2,$3)")
            .bind(f.app.0).bind(tree.root).bind(caller.run_id.0).fetch_one(&f.pool).await?;
        assert!(deadline < wall && wall < root_wall);
        let leaf = tree.inner(caller).await?;
        let deadlines = async || {
            query_as::<_,(DateTime<Utc>,DateTime<Utc>,DateTime<Utc>)>(
            "SELECT w.deadline_at,n.wall_deadline_at,r.execution_deadline_at
             FROM run r JOIN workflow w ON (w.application_id,w.id)=(r.application_id,r.workflow_id)
             JOIN execution_node n ON (n.application_id,n.root_id,n.id)=(r.application_id,r.execution_root_id,r.id)
             WHERE (r.application_id,r.id)=($1,$2)")
            .bind(f.app.0).bind(leaf.run_id.0).fetch_one(&f.pool).await
        };
        let truncated = wall.duration_trunc(TimeDelta::milliseconds(1))?;
        assert_eq!(deadlines().await?, (truncated, wall, deadline));
        let wait = patina_tools::InputWait::Questions(vec![Question::Text {
            header: None,
            question: "Which record?".into(),
        }]);
        assert_eq!(
            park_call(
                &f.pool,
                leaf,
                Uuid::now_v7(),
                "checkpoint",
                Destination::Input(&wait)
            )
            .await?,
            Parked::Parked
        );
        let input=query_scalar("SELECT i.id FROM run_input i JOIN execution_root e ON e.application_id=i.application_id
              WHERE (i.application_id,i.run_id,e.id)=($1,$2,$3) AND i.state='open' AND e.human_since IS NOT NULL AND e.running_since IS NULL")
            .bind(f.app.0).bind(leaf.run_id.0).bind(tree.root).fetch_one(&f.pool).await?;
        let answer = AnswerRunInputRequest::Answer {
            value: QuestionAnswer::Single("one".into()),
        };
        assert!(matches!(
            run_inputs::answer(&f.pool, f.scope(), leaf.run_id, input, &answer).await?,
            Decided::Recorded(_)
        ));
        let resumed = tree.resume(leaf).await?;
        let (workflow_wall, leaf_wall, after) = deadlines().await?;
        assert_eq!((workflow_wall, leaf_wall), (truncated, wall));
        let paused: i64 = query_scalar(
            "SELECT human_wait_used_us FROM execution_root WHERE (application_id,id)=($1,$2)",
        )
        .bind(f.app.0)
        .bind(tree.root)
        .fetch_one(&f.pool)
        .await?;
        assert_eq!(after, wall.min(deadline + TimeDelta::microseconds(paused)));
        tree.finish(resumed).await?;
        tree.finish(tree.resume(caller).await?).await?;
        tree.close().await
    })
    .await
}

fn admission<'a>(
    f: &Fixture,
    session: patina_contracts::SessionId,
    input: &'a Value,
) -> runs::RunAdmission<'a> {
    runs::RunAdmission {
        application_id: f.app,
        session_id: session,
        idempotency_key: "job",
        request_digest: &[1; 32],
        include_receipt: true,
        input,
        instructions: None,
        output_schema: None,
        deadline_ms: Some(60_000),
        max_output_tokens: 128,
        model: None,
        weight: 1,
        unsupported_limit: None,
        options: runs::RunOptions::default(),
    }
}

#[tokio::test]
async fn pinned_chat_session_rechecks_the_fleet_and_marks_the_run_root() -> TestResult {
    let (f, worker) = setup(3).await?;
    nested_fleet::run(f.pool.clone(), f.app.0, None, async move {
        let outer = workflow(&step("caller", &f.agent(&[constant("inner")])));
        let selector = serde_json::from_value(f.agent(&[outer]))?;
        let CreateSessionOutcome::Created(session) =
            sessions::create_agent_session(&f.pool, f.scope(), &selector, None).await?
        else {
            return Err("session refused".into());
        };
        let old = f.register().await?;
        query(
            "UPDATE worker_registration SET adapters=adapters #- '{patina,nestedWorkflowVersion}'
               WHERE instance_id=$1",
        )
        .bind(old.instance_id)
        .execute(&f.pool)
        .await?;
        let input = json!({"kind":"text","text":"work"});
        let request = admission(&f, session.id, &input);
        let refused = runs::accept_run(&f.pool, &request).await;
        let mut problems = Vec::new();
        let readiness = ledger::authority::readiness::targets(
            &mut *f.pool.acquire().await?,
            f.app,
            &mut problems,
        )
        .await;
        old.expire(&f.pool).await?;
        readiness?;
        assert!(problems.iter().any(|msg| msg.contains("worker fleet")));
        assert!(matches!(
            refused?,
            runs::AcceptRunOutcome::PolicyRefused(crate::PolicyRefusal::VersionUnavailable)
        ));
        let runs::AcceptRunOutcome::Accepted(accepted) =
            runs::accept_run(&f.pool, &request).await?
        else {
            return Err("nested root refused".into());
        };
        let id = accepted.run.id;
        assert!(f.marked(id.0).await?);
        runs::request_run_cancel(&f.pool, f.scope(), id).await?;
        ledger::drain(&f.pool, f.scope(), id.0).await?;
        worker.expire(&f.pool).await?;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn unrelated_queued_root_still_blocks_the_nested_attempt() -> TestResult {
    Tree::outer(3, 2, true, async move |tree, caller| {
        let f = &tree.f;
        let selector = serde_json::from_value(f.agent(&[]))?;
        let CreateSessionOutcome::Created(other) =
            sessions::create_agent_session(&f.pool, f.scope(), &selector, None).await?
        else {
            return Err("unrelated session refused".into());
        };
        let input = json!({"kind":"text","text":"work"});
        let runs::AcceptRunOutcome::Accepted(accepted) =
            runs::accept_run(&f.pool, &admission(f, other.id, &input)).await?
        else {
            return Err("unrelated run refused".into());
        };
        assert_eq!(tree.park(caller, 0).await?, Parked::Parked);
        tree.tick().await?;
        assert_eq!(
            tree.counters().await?,
            [(1, 2, 1, 1, 1), (1, 1, 1, 0, 0), (0, 0, 0, 0, 0)]
        );
        let queued = tree.claim().await?;
        assert_eq!(queued.run_id, accepted.run.id);
        tree.finish(queued).await?;
        tree.finish(tree.claim().await?).await?;
        tree.finish(tree.resume(caller).await?).await?;
        tree.close().await
    })
    .await
}

impl Tree {
    async fn create_team(f: &Fixture) -> TestResult<patina_contracts::v1::Team> {
        use crate::teams;
        query("UPDATE application SET tool_gateway_name='fixture',tool_gateway_url='https://gateway.example/mcp' WHERE id=$1")
            .bind(f.app.0).execute(&f.pool).await?;
        let pending = crate::gateway::catalog::pending_discovery(&f.pool, f.app)
            .await?
            .ok_or("missing gateway registration")?;
        crate::gateway::catalog::record_discovery(
            &f.pool,
            f.app,
            pending.registration,
            pending.revision,
            Some(&[]),
        )
        .await?;
        let team=teams::create(&f.pool,f.scope(),&serde_json::from_value(json!({
            "members":[
                {"name":"lead","agent":f.agent(&[]),"assign":true,"send":true,"wake":true},
                {"name":"caller","agent":caller(f),"assign":false,"send":true,"wake":false}],
            "limits":{"maxParallel":1,"maxTasks":1,"maxMessages":2,"maxTurns":10,"durationMs":120_000}
        }))?).await?;
        Ok(team)
    }

    async fn team(
        scenario: impl AsyncFnOnce(Self, RunFence, RunFence) -> TestResult + 'static,
    ) -> TestResult {
        use crate::teams;
        let (f, worker) = setup(3).await?;
        let team = Self::create_team(&f).await?;
        let mut tx = f.pool.begin().await?;
        let snapshot = query_scalar(
            "SELECT s.snapshot_id FROM team_member m JOIN session s
             ON (s.application_id,s.id)=(m.application_id,m.session_id)
             WHERE (m.application_id,m.team_id,m.name)=($1,$2,'caller')",
        )
        .bind(f.app.0)
        .bind(team.id)
        .fetch_one(&mut *tx)
        .await?;
        allow(&mut tx, &f, snapshot).await?;
        tx.commit().await?;
        let session = team
            .members
            .iter()
            .find(|m| m.name == "lead")
            .ok_or("missing lead")?
            .session_id;
        let grant = serde_json::from_value(
            json!({"mode":"fenced-v1","token":"fixture-only","productFence":7,"grantGeneration":2}),
        )?;
        nested_fleet::run(f.pool.clone(), f.app.0, None, async move {
            let input = json!({"kind":"text","text":"work"});
            let request = admission(&f, session, &input);
            let tools = runs::RequestedTools {
                gateway: Some(&grant),
                ..Default::default()
            };
            let runs::AcceptRunOutcome::Accepted(accepted) =
                runs::accept_run_with_tools(&f.pool, &request, tools).await?
            else {
                return Err("lead admission refused".into());
            };
            let tree = Self {
                f,
                worker,
                root: accepted.run.id.0,
            };
            assert!(tree.f.marked(tree.root).await?);
            let lead = tree.claim().await?;
            assert!(
                crate::gateway::live_gateway(&tree.f.pool, lead)
                    .await?
                    .is_some()
            );
            let teams::Reply::Data(assignment) = teams::command(
                &tree.f.pool,
                lead,
                "assign",
                &json!({"action":"assign","member":"caller","text":"review"}),
            )
            .await?
            else {
                return Err("assignment refused".into());
            };
            assert_eq!(
                park_call(
                    &tree.f.pool,
                    lead,
                    Uuid::now_v7(),
                    "join",
                    Destination::Member(false)
                )
                .await?,
                Parked::Parked
            );
            let caller = tree.claim().await?;
            assert_eq!(assignment["id"], json!(caller.run_id));
            scenario(tree, lead, caller).await
        })
        .await
    }
}

#[tokio::test]
async fn member_workflow_cannot_borrow_lead_gateway_grant() -> TestResult {
    Tree::team(async move |tree, lead, member| {
        assert!(
            crate::gateway::live_gateway(&tree.f.pool, member)
                .await?
                .is_none()
        );
        assert_eq!(
            tree.park(member, 2).await?,
            Parked::WorkflowRefused(CallRefusal::Authority)
        );
        // The same agent without a gateway requirement can use the sole slot.
        let attempt = tree.inner(member).await?;
        let f = &tree.f;
        let waiting = runs::find_run(&f.pool, f.scope(), member.run_id)
            .await?
            .ok_or("missing member")?;
        let child = waiting.waiting_workflow_id.ok_or("missing workflow link")?;
        let inner = workflows::list_workflow_invocations(&f.pool, f.scope(), child.into(), 0, 10)
            .await?
            .ok_or("missing workflow")?;
        assert_eq!(inner.invocations[0].run_id, Some(attempt.run_id));
        assert!(
            runs::find_run(&f.pool, f.scope(), lead.run_id)
                .await?
                .ok_or("missing lead")?
                .waiting_workflow_id
                .is_none()
        );
        tree.finish(attempt).await?;
        tree.finish(tree.resume(member).await?).await?;
        tree.finish(tree.resume(lead).await?).await?;
        tree.close().await
    })
    .await
}

impl Tree {
    async fn pending_call(
        &self,
        attempt: RunFence,
    ) -> TestResult<Box<crate::ledger::provider::Decision>> {
        use crate::{costs::Purpose, ledger::provider};
        let f = &self.f;
        let request = provider::Request {
            generation: Purpose::Main.generation(attempt, 1, ""),
            delegation: None,
            model: "fixture",
            subscription: false,
            recovery_input: Some(2),
            context_remaining: None,
            checkpoint: b"request",
        };
        let Outcome::Applied(provider::Checkpoint::Pending(decision)) =
            provider::checkpoint(&f.pool, attempt, request).await?
        else {
            return Err("checkpoint refused".into());
        };
        Ok(decision)
    }

    async fn authorize_call(
        &self,
        attempt: RunFence,
    ) -> TestResult<crate::ledger::provider::Receipt> {
        let decision = self.pending_call(attempt).await?;
        let Outcome::Applied(receipt) =
            ledger::provider::authorize(&self.f.pool, &decision).await?
        else {
            return Err("authorization refused".into());
        };
        Ok(receipt)
    }

    async fn settle_call(
        &self,
        attempt: RunFence,
        receipt: crate::ledger::provider::Receipt,
    ) -> TestResult<Outcome<crate::ledger::provider::Settlement>> {
        use crate::{
            costs::{Completion, WebSearchUsage},
            ledger::provider,
        };
        use patina_contracts::admin::ModelCallUsage;
        let f = &self.f;
        assert_eq!(
            provider::dispatch(&f.pool, attempt, receipt).await?,
            Outcome::Applied(())
        );
        let usage = ModelCallUsage {
            input_tokens: Some(2),
            output_tokens: Some(1),
            ..Default::default()
        };
        let observed = provider::Observation::Usage {
            usage: &usage,
            search: WebSearchUsage::default(),
            estimated_output: None,
            completion: Completion::default(),
            response: Some(b"answer"),
        };
        Ok(provider::settle(&f.pool, receipt, observed).await?)
    }
}

#[tokio::test]
async fn member_workflow_uses_team_turns_without_funding() -> TestResult {
    use crate::ledger::provider;
    Tree::team(async move |tree, lead, member| {
        let f = &tree.f;
        let attempt = tree.inner(member).await?;
        let balances = async || {
            query_as::<_,(i64,i32,i64)>(
                "SELECT
                (SELECT coalesce(sum(input_tokens+output_tokens),0)::bigint FROM operator_model_call WHERE application_id=$1),j.turns_left,
                (SELECT count(*) FROM team_turn WHERE (application_id,root_id)=($1,$2))
             FROM team_job j WHERE (j.application_id,j.id)=($1,$2)")
            .bind(f.app.0).bind(tree.root).fetch_one(&f.pool).await
        };
        assert_eq!(balances().await?, (0, 10, 2));
        let receipt = tree.authorize_call(attempt).await?;
        assert_eq!(balances().await?, (0, 9, 2));
        assert_eq!(
            tree.settle_call(attempt, receipt).await?,
            Outcome::Applied(provider::Settlement {
                estimated: false
            })
        );
        assert_eq!(balances().await?, (3, 9, 2));
        tree.finish(attempt).await?;
        tree.finish(tree.resume(member).await?).await?;
        tree.finish(tree.resume(lead).await?).await?;
        tree.close().await?;
        assert_eq!(balances().await?, (3, 9, 2));
        Ok(())
    })
    .await
}
