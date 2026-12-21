use crate::common::{Fixture, TestResult};
use patina_contracts::{SessionId, WorkflowId};
use patina_runtime::authority::{Authority, Choice, Permissions, Restrictions, Right, Subject};
use patina_store::{
    execution::{RunFence, WorkerRegistration, claim_run},
    ledger::{self, Dimension, Outcome, Spawn, SpawnLimits, SpawnParent, Work, spawn_batch},
};
use serde_json::{Value, json};
use sqlx::{query, query_scalar, types::Json};
use uuid::Uuid;

#[derive(Clone, Copy, Debug)]
enum Kind {
    Call,
    Attempt,
    Delegate,
    Assignment,
    Wake,
}

struct Tree {
    f: Fixture,
    id: Uuid,
    parent: SpawnParent,
    snapshot: Uuid,
    lead: patina_contracts::v1::AgentSelector,
    sessions: Vec<SessionId>,
    input: Vec<Value>,
    kind: Kind,
    restrictions: Restrictions,
}

pub(super) async fn claim_parent(f: &Fixture) -> TestResult<RunFence> {
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 10,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    worker.heartbeat(&f.pool, 120_000).await?;
    let claim = claim_run(&f.pool, &worker, Some(f.id), 120_000, 120_000).await;
    worker.expire(&f.pool).await?;
    Ok(claim?.ok_or("missing parent claim")?.fence)
}

impl Tree {
    async fn new(kind: Kind) -> TestResult<Self> {
        Self::seed(Fixture::new(32, None).await?, kind, None, vec![]).await
    }

    // Simulate the future root writer only. Operational ownership comes from
    // the real worker claim or the persisted workflow event sequence.
    #[expect(
        clippy::too_many_lines,
        reason = "Seed one future-format root and its pinned dependencies in one transaction"
    )]
    async fn seed(
        f: Fixture,
        kind: Kind,
        step: Option<&str>,
        mut extra_rights: Vec<Right>,
    ) -> TestResult<Self> {
        let app = f.id.0;
        let id = Uuid::now_v7();
        let team = Uuid::now_v7();
        let snapshot = Uuid::now_v7();
        let mut sessions = vec![];
        for _ in 0..4 {
            sessions.push(f.session("tenant").await?);
        }
        let agent =
            json!({"formatVersion":1,"profile":{"id":f.profile.0,"revision":1},"model":"fixture"});
        let mut lead_body = agent.clone();
        let planning = extra_rights.contains(&Right::AmendOwnPlan);
        if planning {
            let (reader, digest) = super::splits::agent(&f, "reader", 1).await?;
            lead_body["tools"] =
                super::plans::planner(&f, &reader).await?["definition"]["tools"].take();
            extra_rights.push(Right::Call(digest));
        }
        let lead_digest =
            patina_runtime::workflow::canonical_digest("patina/agent/v1", &lead_body)?;
        let lead = serde_json::from_value(json!({"type":"inline","definition":lead_body}))?;
        let identity = json!({"type":"inline","digest":"flow"});
        let mut targets = json!({"cycle":{"kind":"agent","agent":{"type":"inline","digest":lead_digest},"profile":agent["profile"]},"step":{"kind":"agent","agent":{"type":"inline","digest":"step"},"profile":agent["profile"]}});
        let lead_subject = Subject::Agent {
            catalog: None,
            digest: lead_digest,
        };
        let (root_kind, subject) = match kind {
            Kind::Assignment | Kind::Wake => (
                "team_job",
                lead_subject
                    .into_member(team.to_string(), sessions[0].0.to_string())
                    .ok_or("missing lead agent")?,
            ),
            Kind::Attempt => (
                "workflow",
                Subject::Workflow {
                    catalog: None,
                    digest: "flow".into(),
                },
            ),
            _ => ("run", lead_subject),
        };
        let mut authority = Authority {
            subject,
            profile: f.profile.0.clone(),
            revision: 1,
            model: "fixture".into(),
            choice: Choice::Profile,
            credential: None,
            credential_id: None,
            tiers: std::collections::BTreeMap::new(),
            destinations: ["fixture".into()].into(),
            permissions: Permissions {
                rights: [
                    Right::Delegate,
                    Right::Call("flow".into()),
                    Right::Call("step".into()),
                    Right::Coordinate("assign".into()),
                    Right::Coordinate("wake".into()),
                    Right::Coordinate("send".into()),
                ]
                .into(),
                ..Permissions::default()
            },
        };
        authority.permissions.rights.extend(extra_rights);
        let mut tx = f.pool.begin().await?;
        let mut step_agent = agent.clone();
        if let Some(profile) = step {
            step_agent["profile"]["id"] = json!(profile);
            targets["step"]["profile"] = step_agent["profile"].clone();
        }
        query("UPDATE application SET root_max_workflow_calls=2,root_max_invocation_attempts=$3,
            root_max_tasks=2,root_max_messages=2,root_max_children=$2,max_active_workflow_runs=10 WHERE id=$1")
            .bind(app).bind(if matches!(kind,Kind::Delegate){2}else{10}).bind(if matches!(kind,Kind::Attempt){2}else{10}).execute(&mut *tx).await?;
        query("UPDATE profile_revision SET deadline_ms=120000 WHERE profile_id=$1")
            .bind(&f.profile.0)
            .execute(&mut *tx)
            .await?;
        let body = json!({"formatVersion":1,"inputSchema":{},"outputSchema":{},
            "root":{"kind":"agent","id":"step","agent":{"type":"inline","definition":step_agent},"prompt":["act"]}});
        query("INSERT INTO execution_snapshot(application_id,id,digest,manifest) VALUES ($1,$2,'pin',$3)")
            .bind(app).bind(snapshot).bind(json!({"targets":[{"digest":"flow","identity":identity,"targets":targets,"body":body}]}))
            .execute(&mut *tx).await?;
        let budget =
            patina_store::credits::lock_current_credit_budget(&mut tx, f.id, "tenant", None)
                .await?;
        if let Some(b) = &budget {
            query("UPDATE credit_budget SET held=held+100 WHERE (application_id,tenant_id,period_start)=($1,'tenant',$2)")
                .bind(app).bind(b.period_start).execute(&mut *tx).await?;
        }
        query("INSERT INTO execution_root(application_id,id,tenant_id,actor_id,kind,policy_version,ledger_format,policy_digest,
            funding_kind,reserved_credit,service_input_token_rate,service_output_token_rate,period_start,allocation_revision,wall_deadline_at,execution_limit_us,max_depth,max_parallel)
            VALUES($1,$2,'tenant','actor',$3,'root-ledger-v2',2,'policy',CASE WHEN $4::date IS NULL THEN 'service' ELSE 'tenant' END,100,
            CASE WHEN $4 IS NULL THEN 1 END,CASE WHEN $4 IS NULL THEN 1 END,$4,$5,now()+interval '1 day',120000000,3,CASE WHEN $3='team_job' THEN 2 ELSE 8 END)")
            .bind(app).bind(id).bind(root_kind).bind(budget.as_ref().map(|b|b.period_start)).bind(budget.map(|b|b.allocation.revision)).execute(&mut *tx).await?;
        query("INSERT INTO execution_node(application_id,root_id,id,kind,depth,admission_key,request_digest,run_id,workflow_id,
            state,depth_ceiling,parallel_ceiling,authority_digest,wall_deadline_at)
            SELECT application_id,id,id,kind,0,'lead',policy_digest,CASE WHEN kind<>'workflow' THEN id END,
                CASE WHEN kind='workflow' THEN id END,'open',max_depth,max_parallel,$3,wall_deadline_at
            FROM execution_root WHERE (application_id,id)=($1,$2)")
            .bind(app).bind(id).bind(&authority.digest()?[..]).execute(&mut *tx).await?;
        query("INSERT INTO execution_authority(application_id,root_id,node_id,format_version,effective,authority_digest)
            VALUES($1,$2,$2,2,$3,$4)").bind(app).bind(id).bind(Json(&authority)).bind(&authority.digest()?[..]).execute(&mut *tx).await?;
        query("INSERT INTO execution_allocation(application_id,root_id,node_id,dimension,ceiling,granted,free)
            VALUES($1,$2,$2,'credit',100,100,100)").bind(app).bind(id).execute(&mut *tx).await?;
        let mut input = vec![json!({"kind":"text","text":"start"}); 3];
        if root_kind == "workflow" {
            query("INSERT INTO workflow(application_id,id,tenant_id,actor_id,accepted_key,digest,request,max_invocations,
                max_parallel,max_attempts,deadline_at,due_at,rust_owned,execution_policy_version,execution_node_id,snapshot_id,definition_identity,targets)
                VALUES($1,$2,'tenant','actor','flow',sha256('flow'),'{}',10,8,2,now()+interval '1 hour',now(),true,'root-ledger-v2',$2,$3,$4,$5)")
                .bind(app).bind(id).bind(snapshot).bind(&identity).bind(&targets).execute(&mut *tx).await?;
            for (i, path) in ["a", "b", "c"].into_iter().enumerate() {
                input[i] = json!({"path":path,"nodeId":"step","target":{"kind":"agent","definition":agent},"input":"act","gateway":false,"retry":{"maxAttempts":2}});
                query("INSERT INTO workflow_invocation(application_id,workflow_id,path,ordinal,node_id,profile_id,profile_revision,
                    request,request_digest,snapshot_id,target_identity)
                    VALUES($1,$2,$3,$4,'step',$5,1,$6,sha256('step'),$7,$8)")
                    .bind(app).bind(id).bind(path).bind(i32::try_from(i+1)?).bind(&f.profile.0).bind(&input[i]).bind(snapshot)
                    .bind(&targets["step"]).execute(&mut *tx).await?;
            }
        } else {
            if root_kind == "team_job" {
                let limits = patina_contracts::v1::TeamLimits {
                    max_parallel: 8,
                    max_tasks: 4,
                    max_messages: 4,
                    max_turns: 20,
                    duration_ms: 3_600_000,
                    credits: 100,
                };
                query("INSERT INTO team(application_id,id,tenant_id,actor_id,limits) VALUES($1,$2,'tenant','actor',$3)")
                    .bind(app).bind(team).bind(Json(limits)).execute(&mut *tx).await?;
                for s in &sessions {
                    query("UPDATE session SET agent_body=$3 WHERE (application_id,id)=($1,$2)")
                        .bind(app)
                        .bind(s.0)
                        .bind(&agent)
                        .execute(&mut *tx)
                        .await?;
                    query("INSERT INTO team_member(application_id,team_id,session_id,name,can_assign,can_send,can_wake)
                        VALUES($1,$2,$3,$3::uuid::text,true,true,true)").bind(app).bind(team).bind(s.0).execute(&mut *tx).await?;
                }
                query("INSERT INTO team_job(application_id,team_id,id,turns_left,deadline_at,execution_root_id,execution_node_id)
                    VALUES($1,$2,$3,20,now()+interval '1 hour',$3,$3)").bind(app).bind(team).bind(id).execute(&mut *tx).await?;
                query("INSERT INTO team_turn(application_id,root_id,run_id,session_id) VALUES($1,$2,$2,$3)").bind(app).bind(id).bind(sessions[0].0).execute(&mut *tx).await?;
            } else {
                query("UPDATE session SET snapshot_id=$3 WHERE (application_id,id)=($1,$2)")
                    .bind(app)
                    .bind(sessions[0].0)
                    .bind(snapshot)
                    .execute(&mut *tx)
                    .await?;
            }
            if planning {
                query("UPDATE session SET agent_body=$3 WHERE (application_id,id)=($1,$2)")
                    .bind(app)
                    .bind(sessions[0].0)
                    .bind(&lead_body)
                    .execute(&mut *tx)
                    .await?;
            }
            query("INSERT INTO run(application_id,id,session_id,idempotency_key,request_digest,input,max_output_tokens,
                execution_policy_version,execution_node_id,deadline_ms,snapshot_id,execution_digest)
                SELECT $1,$2,id,'lead',sha256('lead'),'{}',128,'root-ledger-v2',$2,120000,snapshot_id,sha256('lead')
                FROM session WHERE (application_id,id)=($1,$3)").bind(app).bind(id).bind(sessions[0].0).execute(&mut *tx).await?;
        }
        tx.commit().await?;
        let parent = if root_kind == "workflow" {
            SpawnParent::Workflow {
                id: WorkflowId(id),
                generation: 0,
            }
        } else {
            Self::claim(&f).await?
        };
        Ok(Self {
            f,
            id,
            kind,
            parent,
            input,
            sessions,
            lead,
            snapshot,
            restrictions: Restrictions::default(),
        })
    }

    async fn claim(f: &Fixture) -> TestResult<SpawnParent> {
        Ok(SpawnParent::Run(claim_parent(f).await?))
    }

    fn request(&self, i: usize) -> Spawn<'_> {
        let key = ["a", "b", "c"][i];
        let work = match self.kind {
            Kind::Delegate => Work::Delegate,
            Kind::Assignment => Work::TeamAssignment(self.sessions[i + 1]),
            Kind::Wake => Work::TeamWake(self.sessions[i + 1]),
            Kind::Call => Work::WorkflowCall {
                snapshot: self.snapshot,
                index: 0,
                digest: "flow",
            },
            Kind::Attempt => Work::WorkflowAttempt {
                path: key,
                attempt: 1,
            },
        };
        Spawn {
            key,
            work,
            input: &self.input[i],
            restrictions: &self.restrictions,
            limits: SpawnLimits::default(),
        }
    }

    async fn submit(
        &self,
        parent: SpawnParent,
        requests: &[Spawn<'_>],
    ) -> TestResult<Outcome<Vec<Uuid>>> {
        let mut tx = self.f.pool.begin().await?;
        let result =
            spawn_batch(&mut tx, self.f.scope("tenant"), self.id, parent, requests).await?;
        tx.commit().await?;
        Ok(result)
    }

    async fn state(&self) -> TestResult<Value> {
        Ok(query_scalar("SELECT jsonb_build_array(
            (SELECT jsonb_agg(to_jsonb(e) ORDER BY id) FROM execution_root e WHERE application_id=$1),
            (SELECT count(*) FROM execution_node WHERE application_id=$1),
            (SELECT count(*) FROM execution_authority WHERE application_id=$1),
            (SELECT jsonb_agg(to_jsonb(c) ORDER BY node_id,dimension) FROM execution_counter c WHERE application_id=$1),
            (SELECT jsonb_agg(to_jsonb(a) ORDER BY node_id,dimension) FROM execution_allocation a WHERE application_id=$1),
            (SELECT count(*) FROM execution_charge WHERE application_id=$1),
            (SELECT count(*) FROM submission_receipt WHERE application_id=$1),
            (SELECT count(*) FROM session WHERE application_id=$1),
            (SELECT count(*) FROM run WHERE application_id=$1),
            (SELECT count(*) FROM run_event WHERE application_id=$1),
            (SELECT count(*) FROM workflow WHERE application_id=$1),
            (SELECT count(*) FROM workflow_event WHERE application_id=$1),
            (SELECT sum(attempts) FROM workflow_invocation WHERE application_id=$1),
            (SELECT count(*) FROM team_turn WHERE application_id=$1),
            (SELECT count(*) FROM team_message WHERE application_id=$1))")
            .bind(self.f.id.0).fetch_one(&self.f.pool).await?)
    }
}

const KINDS: [Kind; 5] = [
    Kind::Delegate,
    Kind::Call,
    Kind::Attempt,
    Kind::Assignment,
    Kind::Wake,
];

#[tokio::test]
async fn last_refusal_rolls_back_the_entire_batch_even_if_the_caller_commits() -> TestResult {
    for kind in KINDS {
        let t = Tree::new(kind).await?;
        let initial = t.state().await?;
        let submit = async |last| t.submit(t.parent, &[t.request(0), last]).await;
        let denied = Restrictions {
            model: Some("unknown".into()),
            ..Restrictions::default()
        };
        let mut item = t.request(1);
        item.restrictions = &denied;
        assert_eq!(submit(item).await?, Outcome::AuthorityExceeded, "{kind:?}");
        assert_eq!(t.state().await?, initial);
        let mut item = t.request(1);
        item.limits.depth = Some(0);
        assert_eq!(submit(item).await?, Outcome::DepthExceeded, "{kind:?}");
        assert_eq!(t.state().await?, initial);
        if matches!(kind, Kind::Assignment | Kind::Wake) {
            let mut item = t.request(1);
            item.work = if matches!(kind, Kind::Assignment) {
                Work::TeamAssignment(t.sessions[0])
            } else {
                Work::TeamWake(t.sessions[0])
            };
            assert_eq!(submit(item).await?, Outcome::CallCycle);
            assert_eq!(t.state().await?, initial);
        }
        if matches!(kind, Kind::Call | Kind::Delegate) {
            // A workflow and a private delegate cannot themselves initiate a
            // recursive call. A second request can repeat the calling agent.
            let shares = ledger::Amounts::new();
            let mut item = t.request(1);
            item.work = Work::Agent {
                target: &t.lead,
                shares: &shares,
            };
            assert_eq!(
                t.submit(t.parent, &[t.request(0), item]).await?,
                Outcome::CallCycle
            );
            assert_eq!(t.state().await?, initial);
        }
        let dimension = match kind {
            Kind::Delegate => Dimension::Children,
            Kind::Call => Dimension::WorkflowCalls,
            Kind::Attempt => Dimension::InvocationAttempts,
            Kind::Assignment => Dimension::Tasks,
            Kind::Wake => Dimension::Messages,
        };
        assert_eq!(
            t.submit(t.parent, &[t.request(0), t.request(1), t.request(2)])
                .await?,
            Outcome::AllocationExceeded(dimension)
        );
        assert_eq!(t.state().await?, initial);
        let Outcome::Applied(ids) = t.submit(t.parent, &[t.request(0), t.request(1)]).await? else {
            return Err("valid batch refused".into());
        };
        assert_eq!(ids.len(), 2);
        assert_ne!(ids[0], ids[1]);
    }
    Ok(())
}

#[tokio::test]
async fn a_lost_fence_foreign_scope_stop_or_expiry_cannot_leave_a_receipt() -> TestResult {
    let other = Fixture::new(4, None).await?;
    for kind in KINDS {
        let t = Tree::new(kind).await?;
        let initial = t.state().await?;
        let batch = [t.request(0)];
        let stale = match t.parent {
            SpawnParent::Run(mut fence) => {
                fence.fence += 1;
                SpawnParent::Run(fence)
            }
            SpawnParent::Workflow { id, generation } => SpawnParent::Workflow {
                id,
                generation: generation + 1,
            },
        };
        assert_eq!(t.submit(stale, &batch).await?, Outcome::FenceLost);
        let mut tx = t.f.pool.begin().await?;
        assert_eq!(
            spawn_batch(&mut tx, other.scope("tenant"), t.id, t.parent, &batch).await?,
            Outcome::NotFound
        );
        tx.commit().await?;
        assert_eq!(t.state().await?, initial);
        let mut tx = t.f.pool.begin().await?;
        query("UPDATE execution_root SET execution_used_us=execution_limit_us WHERE (application_id,id)=($1,$2)")
            .bind(t.f.id.0).bind(t.id).execute(&mut *tx).await?;
        assert_eq!(
            spawn_batch(&mut tx, t.f.scope("tenant"), t.id, t.parent, &batch).await?,
            Outcome::Stopped
        );
        tx.rollback().await?;
        let mut tx = t.f.pool.begin().await?;
        assert_eq!(
            ledger::cancel(&mut tx, t.f.scope("tenant"), t.id, t.id).await?,
            Outcome::Applied(())
        );
        tx.commit().await?;
        let stopped = t.state().await?;
        assert_eq!(t.submit(t.parent, &batch).await?, Outcome::Stopped);
        assert_eq!(t.state().await?, stopped);
    }
    Ok(())
}

#[tokio::test]
async fn a_replay_never_spends_the_last_unit_and_racing_batches_spend_it_once() -> TestResult {
    for kind in KINDS {
        let t = Tree::new(kind).await?;
        let a = [t.request(0)];
        let Outcome::Applied(ids) = t.submit(t.parent, &a).await? else {
            return Err("initial admission refused".into());
        };
        let before = t.state().await?;
        assert_eq!(t.submit(t.parent, &a).await?, Outcome::Replayed(ids));
        let different = json!({"kind":"text","text":"changed"});
        let changed = Spawn {
            input: &different,
            ..t.request(0)
        };
        assert_eq!(t.submit(t.parent, &[changed]).await?, Outcome::Conflict);
        assert_eq!(
            t.submit(t.parent, &[t.request(0), t.request(1)]).await?,
            Outcome::Conflict
        );
        assert_eq!(
            t.submit(t.parent, &[t.request(1), t.request(1)]).await?,
            Outcome::Conflict
        );
        assert_eq!(t.state().await?, before);
        let parent = match t.parent {
            SpawnParent::Workflow { id, generation } => SpawnParent::Workflow {
                id,
                generation: generation + 1,
            },
            run @ SpawnParent::Run(_) => run,
        };
        let b = [t.request(1)];
        let c = [t.request(2)];
        let (left, right) = tokio::try_join!(t.submit(parent, &b), t.submit(parent, &c))?;
        let ((Outcome::Applied(_), refusal) | (refusal, Outcome::Applied(_))) = (left, right)
        else {
            return Err("no winner".into());
        };
        assert!(
            matches!(refusal, Outcome::AllocationExceeded(_) | Outcome::FenceLost),
            "{kind:?}: {refusal:?}"
        );
        let counts: (i64,i64,i64,i64,i64,i64)=sqlx::query_as(
            "SELECT (SELECT count(*) FROM execution_node WHERE (application_id,root_id)=($1,$2) AND parent_id=$2),
                (SELECT count(*) FROM execution_charge WHERE (application_id,root_id)=($1,$2)),
                (SELECT consumed FROM execution_counter WHERE (application_id,root_id,node_id,dimension)=($1,$2,$2,'children')),
                (SELECT consumed FROM execution_counter WHERE (application_id,root_id,node_id,dimension)=($1,$2,$2,'descendants')),
                (SELECT free FROM execution_allocation WHERE (application_id,root_id,node_id,dimension)=($1,$2,$2,'credit')),
                (SELECT count(*) FROM execution_allocation WHERE (application_id,root_id)=($1,$2) AND node_id<>root_id)")
            .bind(t.f.id.0).bind(t.id).fetch_one(&t.f.pool).await?;
        assert_eq!(counts, (2, 2, 2, 2, 100, 0), "{kind:?}");
    }
    Ok(())
}

#[tokio::test]
async fn workflow_attempts_check_the_callers_ancestors_and_the_workflows_own_ceiling() -> TestResult
{
    use patina_runtime::workflow::{InvocationTarget, WorkflowInvocationRequest};
    use patina_store::workflows::record_workflow_invocations;
    let t = Tree::new(Kind::Call).await?;
    let mut call = t.request(0);
    call.limits.descendants = Some(2);
    let Outcome::Applied(nodes) = t.submit(t.parent, &[call]).await? else {
        return Err("call refused".into());
    };
    let id = WorkflowId(nodes[0]);
    let agent = serde_json::from_value(
        json!({"formatVersion":1,"profile":{"id":t.f.profile.0,"revision":1},"model":"fixture"}),
    )?;
    let invocations = ["step", "cycle", "step", "step"]
        .into_iter()
        .enumerate()
        .map(|(i, node_id)| WorkflowInvocationRequest {
            path: format!("branch-{i}"),
            node_id,
            target: InvocationTarget::Agent { definition: &agent },
            input: "act".into(),
            gateway: false,
            retry: None,
            routes_failure: false,
            output_schema: None,
            limits: None,
            label: None,
            phase: None,
        })
        .collect::<Vec<_>>();
    record_workflow_invocations(&t.f.pool, t.f.id, id, &invocations, chrono::Utc::now()).await?;
    let inputs = serde_json::to_value(&invocations)?;
    let step = |i: usize| Spawn {
        key: &invocations[i].path,
        work: Work::WorkflowAttempt {
            path: &invocations[i].path,
            attempt: 1,
        },
        input: &inputs[i],
        restrictions: &t.restrictions,
        limits: SpawnLimits::default(),
    };
    let generation =
        query_scalar("SELECT last_event_seq FROM workflow WHERE (application_id,id)=($1,$2)")
            .bind(t.f.id.0)
            .bind(id.0)
            .fetch_one(&t.f.pool)
            .await?;
    let parent = SpawnParent::Workflow { id, generation };
    let initial = t.state().await?;
    assert_eq!(
        t.submit(parent, &[step(0), step(1)]).await?,
        Outcome::CallCycle
    );
    assert_eq!(
        t.submit(parent, &[step(0), step(2), step(3)]).await?,
        Outcome::AllocationExceeded(Dimension::Descendants)
    );
    assert_eq!(t.state().await?, initial);
    let Outcome::Applied(ids) = t.submit(parent, &[step(2), step(0)]).await? else {
        return Err("steps refused".into());
    };
    assert_eq!(
        t.submit(parent, &[step(0), step(2)]).await?,
        Outcome::Replayed(vec![ids[1], ids[0]])
    );
    let root_counts: Vec<(String, i64)> = sqlx::query_as(
        "SELECT dimension,consumed FROM execution_counter
        WHERE (application_id,root_id,node_id)=($1,$2,$2) AND consumed>0 ORDER BY dimension",
    )
    .bind(t.f.id.0)
    .bind(t.id)
    .fetch_all(&t.f.pool)
    .await?;
    assert_eq!(
        root_counts,
        vec![
            ("children".into(), 1),
            ("descendants".into(), 3),
            ("invocation_attempts".into(), 2),
            ("invocations".into(), 2),
            ("workflow_calls".into(), 1)
        ]
    );
    Ok(())
}

#[tokio::test]
async fn recorded_paths_cannot_exceed_the_workflows_own_invocation_limit() -> TestResult {
    let t = Tree::new(Kind::Attempt).await?;
    query("UPDATE workflow SET max_invocations=1 WHERE (application_id,id)=($1,$2)")
        .bind(t.f.id.0)
        .bind(t.id)
        .execute(&t.f.pool)
        .await?;
    let before = t.state().await?;
    assert_eq!(
        t.submit(t.parent, &[t.request(0), t.request(1)]).await?,
        Outcome::AllocationExceeded(Dimension::Invocations)
    );
    assert_eq!(t.state().await?, before);
    assert!(matches!(
        t.submit(t.parent, &[t.request(1)]).await?,
        Outcome::Applied(_)
    ));
    Ok(())
}

#[tokio::test]
async fn a_retry_uses_a_new_node_but_the_same_logical_invocation() -> TestResult {
    let t = Tree::new(Kind::Attempt).await?;
    let Outcome::Applied(first) = t.submit(t.parent, &[t.request(0)]).await? else {
        return Err("step refused".into());
    };
    // Model the driver's pending retry after harvest of a failed attempt. It
    // retains the first attempt number and the logical identity written by
    // admission; a retry is admitted only once the earlier attempt has ended.
    query("UPDATE run SET status='failed',failure_code='interrupted',failure_message='Interrupted.',finished_at=clock_timestamp() WHERE (application_id,id)=($1,$2)")
        .bind(t.f.id.0).bind(first[0]).execute(&t.f.pool).await?;
    query("UPDATE workflow_invocation SET status='pending',run_id=NULL WHERE (application_id,workflow_id,run_id)=($1,$2,$3)")
        .bind(t.f.id.0).bind(t.id).bind(first[0]).execute(&t.f.pool).await?;
    let retry = Spawn {
        key: "retry",
        work: Work::WorkflowAttempt {
            path: "a",
            attempt: 2,
        },
        ..t.request(0)
    };
    let parent = SpawnParent::Workflow {
        id: WorkflowId(t.id),
        generation: 1,
    };
    let Outcome::Applied(second) = t.submit(parent, &[retry]).await? else {
        return Err("retry refused".into());
    };
    assert_ne!(first, second);
    let same:bool=query_scalar("SELECT count(*)=2 AND count(DISTINCT logical_work_id)=1 AND max(attempt_number)=2
        AND min(depth)=max(depth) FROM execution_node WHERE (application_id,root_id,parent_id)=($1,$2,$2)")
        .bind(t.f.id.0).bind(t.id).fetch_one(&t.f.pool).await?;
    assert!(same);
    let used: Vec<i64> = query_scalar(
        "SELECT consumed FROM execution_counter WHERE (application_id,root_id,node_id)=($1,$2,$2)
        AND dimension IN ('invocations','invocation_attempts') ORDER BY dimension",
    )
    .bind(t.f.id.0)
    .bind(t.id)
    .fetch_all(&t.f.pool)
    .await?;
    assert_eq!(used, [2, 1]);
    Ok(())
}

#[tokio::test]
async fn format_and_delegate_binding_are_immutable_and_the_child_cannot_take_credit() -> TestResult
{
    let t = Tree::new(Kind::Delegate).await?;
    let Outcome::Applied(ids) = t.submit(t.parent, &[t.request(0)]).await? else {
        return Err("delegate refused".into());
    };
    let SpawnParent::Run(run) = t.parent else {
        return Err("missing parent".into());
    };
    let binding: (Uuid,i32,Json<Authority>)=sqlx::query_as("SELECT n.run_id,n.admission_fence,a.effective
        FROM execution_node n JOIN execution_authority a ON (a.application_id,a.root_id,a.node_id)=(n.application_id,n.root_id,n.id)
        WHERE (n.application_id,n.root_id,n.id)=($1,$2,$3)")
        .bind(t.f.id.0).bind(t.id).bind(ids[0]).fetch_one(&t.f.pool).await?;
    assert_eq!((binding.0, binding.1), (t.id, run.fence));
    assert_eq!(binding.2.subject, Subject::Delegate);
    assert!(binding.2.permissions.rights.is_empty());
    for sql in [
        "UPDATE execution_root SET ledger_format=1 WHERE (application_id,id)=($1,$2)",
        "UPDATE execution_node SET admission_fence=admission_fence+1 WHERE (application_id,root_id)=($1,$2) AND kind='delegate'",
        "UPDATE execution_authority SET effective='{}' WHERE (application_id,root_id)=($1,$2) AND node_id<>root_id",
        "INSERT INTO execution_allocation(application_id,root_id,node_id,dimension,ceiling,granted,free)
         SELECT application_id,root_id,id,'credit',1,1,1 FROM execution_node WHERE (application_id,root_id)=($1,$2) AND kind='delegate'",
    ] {
        let err = query(sql)
            .bind(t.f.id.0)
            .bind(t.id)
            .execute(&t.f.pool)
            .await
            .unwrap_err();
        assert_eq!(
            err.as_database_error()
                .and_then(sqlx::error::DatabaseError::code)
                .as_deref(),
            Some("23514")
        );
    }
    Ok(())
}

#[tokio::test]
async fn an_assignment_keeps_its_task_charge_when_a_parallel_slot_is_reused() -> TestResult {
    use ledger::Transition;
    let t = Tree::new(Kind::Assignment).await?;
    let Outcome::Applied(ids) = t.submit(t.parent, &[t.request(0), t.request(1)]).await? else {
        return Err("assignments refused".into());
    };
    let change = async |node, event| {
        let mut tx = t.f.pool.begin().await?;
        let result = ledger::transition(&mut tx, t.f.scope("tenant"), t.id, node, event).await?;
        tx.commit().await?;
        Ok::<_, Box<dyn std::error::Error>>(result)
    };
    let prepare = Transition::Prepare {
        fence: 1,
        until: chrono::Utc::now() + chrono::TimeDelta::minutes(2),
    };
    let (a, b) = tokio::try_join!(change(ids[0], prepare), change(ids[1], prepare))?;
    let (winner, other) = match (a, b) {
        (Outcome::Applied(()), Outcome::Busy) => (ids[0], ids[1]),
        (Outcome::Busy, Outcome::Applied(())) => (ids[1], ids[0]),
        _ => return Err("the running lead leaves one slot".into()),
    };
    assert_eq!(
        change(winner, Transition::Release { fence: 1 }).await?,
        Outcome::Applied(())
    );
    assert_eq!(change(other, prepare).await?, Outcome::Applied(()));
    assert_eq!(
        t.submit(t.parent, &[t.request(2)]).await?,
        Outcome::AllocationExceeded(Dimension::Tasks)
    );
    Ok(())
}

#[tokio::test]
async fn a_direct_gateway_attempt_without_a_live_grant_rolls_back_its_agent_sibling() -> TestResult
{
    let t = Tree::new(Kind::Attempt).await?;
    let target =
        json!({"kind":"tool","name":"lookup","generation":1,"effect":"read","schemaDigest":"pin"});
    let request = json!({"nodeId":"lookup","path":"b","target":{"kind":"tool","contract":{"name":"lookup","inputSchema":{"type":"object"}}},"input":"{}"});
    query("WITH flow AS (UPDATE workflow SET targets=jsonb_set(targets,'{lookup}',$3) WHERE (application_id,id)=($1,$2))
        UPDATE workflow_invocation SET profile_id=NULL,profile_revision=NULL,node_id='lookup',target_identity=$3,request=$4
        WHERE (application_id,workflow_id,path)=($1,$2,'b')")
        .bind(t.f.id.0).bind(t.id).bind(target).bind(&request).execute(&t.f.pool).await?;
    let before = t.state().await?;
    let direct = Spawn {
        input: &request,
        ..t.request(1)
    };
    assert_eq!(
        t.submit(t.parent, &[t.request(0), direct]).await?,
        Outcome::AuthorityExceeded
    );
    assert_eq!(before, t.state().await?);
    Ok(())
}

enum Revocation {
    Profile,
    Approval,
}

async fn register_lookup(f: &Fixture) -> TestResult<Right> {
    let app = f.id.0;
    let registration = query_scalar("UPDATE application SET tool_gateway_name='fixture',
        tool_gateway_url='https://gateway.invalid/mcp' WHERE id=$1 RETURNING gateway_registration_generation")
        .bind(app).fetch_one(&f.pool).await?;
    query("INSERT INTO mcp_server_policy(application_id,registration_generation) VALUES ($1,$2)")
        .bind(app)
        .bind(registration)
        .execute(&f.pool)
        .await?;
    let definition = query_scalar(
        "INSERT INTO mcp_tool_policy(application_id,original_name,definition,enabled)
        VALUES ($1,'lookup','{\"readOnly\":true,\"inputSchema\":{}}',true)
        RETURNING encode(sha256(convert_to(definition::text,'UTF8')),'hex')",
    )
    .bind(app)
    .fetch_one(&f.pool)
    .await?;
    Ok(Right::Gateway {
        registration,
        tool: "lookup".into(),
        write: false,
        definition,
    })
}

#[tokio::test]
async fn workflow_inherits_gateway_writes_only_within_parent_permissions() -> TestResult {
    for (parent_grants, requested) in [(true, true), (true, false), (false, true)] {
        let f = Fixture::new(32, None).await?;
        query("UPDATE application SET gateway_owns_writes=true WHERE id=$1")
            .bind(f.id.0)
            .execute(&f.pool)
            .await?;
        let grants = |enabled: bool| enabled.then_some(Right::GatewayWrites);
        let t = Tree::seed(
            f,
            Kind::Call,
            None,
            grants(parent_grants).into_iter().collect(),
        )
        .await?;
        let mut permissions = Permissions::default();
        permissions.rights.insert(Right::Call("step".into()));
        permissions.rights.extend(grants(requested));
        let restrictions = Restrictions {
            permissions: Some(permissions),
            ..Restrictions::default()
        };
        let call = Spawn {
            restrictions: &restrictions,
            ..t.request(0)
        };
        let outcome = t.submit(t.parent, &[call]).await?;
        if !parent_grants {
            assert!(matches!(outcome, Outcome::AuthorityExceeded));
            continue;
        }
        let Outcome::Applied(nodes) = outcome else {
            return Err("workflow call refused".into());
        };
        let Json(child): Json<Authority> = query_scalar(
            "SELECT effective FROM execution_authority WHERE (application_id,root_id,node_id)=($1,$2,$3)",
        ).bind(t.f.id.0).bind(t.id).bind(nodes[0]).fetch_one(&t.f.pool).await?;
        assert_eq!(child.permissions.gateway_write_right(), grants(requested));
    }
    Ok(())
}

async fn revoked_caller(change: Revocation, gateway: bool) -> TestResult {
    let f = Fixture::new(32, None).await?;
    query("UPDATE application SET allow_approval_forwarding=true WHERE id=$1")
        .bind(f.id.0)
        .execute(&f.pool)
        .await?;
    // Only the caller retains approval forwarding. The child needs just its
    // own target, and an agent step uses a separately granted profile.
    let (step, right) = if gateway {
        (None, register_lookup(&f).await?)
    } else {
        let profile = Fixture::new(4, None).await?.profile;
        query("INSERT INTO application_profile(application_id,profile_id) VALUES ($1,$2)")
            .bind(f.id.0)
            .bind(&profile.0)
            .execute(&f.pool)
            .await?;
        (Some(profile.0), Right::Call("step".into()))
    };
    let t = Tree::seed(
        f,
        Kind::Call,
        step.as_deref(),
        vec![Right::ForwardApproval, right.clone()],
    )
    .await?;
    let restrictions = Restrictions {
        permissions: Some(Permissions {
            // The pinned plan includes an agent step even when the probe
            // below seeds a gateway. Neither needs ForwardApproval.
            rights: [right, Right::Call("step".into())].into(),
            ..Permissions::default()
        }),
        ..Restrictions::default()
    };
    let call = Spawn {
        restrictions: &restrictions,
        ..t.request(0)
    };
    let Outcome::Applied(nodes) = t.submit(t.parent, &[call]).await? else {
        return Err("call refused".into());
    };
    let id = WorkflowId(nodes[0]);
    let request = json!({"path":"step","nodeId":"step","target":{"kind":"agent","definition":{
        "formatVersion":1,"profile":{"id":step,"revision":1},"model":"fixture"}},
        "input":"act","gateway":false});
    let (parent, probe) = if gateway {
        // A gateway step cannot initiate another workflow. With live authority
        // the call reaches target lookup, which rejects this parent.
        (gateway_step(&t, id).await?, t.request(1))
    } else {
        query("INSERT INTO workflow_invocation(application_id,workflow_id,path,ordinal,node_id,profile_id,profile_revision,
            request,request_digest,snapshot_id,target_identity)
            SELECT application_id,id,'step',1,'step',$3,1,$4,sha256('step'),snapshot_id,targets->'step'
            FROM workflow WHERE (application_id,id)=($1,$2)")
            .bind(t.f.id.0).bind(id.0).bind(&step).bind(&request).execute(&t.f.pool).await?;
        let generation =
            query_scalar("SELECT last_event_seq FROM workflow WHERE (application_id,id)=($1,$2)")
                .bind(t.f.id.0)
                .bind(id.0)
                .fetch_one(&t.f.pool)
                .await?;
        (
            SpawnParent::Workflow { id, generation },
            Spawn {
                work: Work::WorkflowAttempt {
                    path: "step",
                    attempt: 1,
                },
                input: &request,
                ..t.request(1)
            },
        )
    };
    check_revocation(&t, parent, probe, change).await
}

async fn check_revocation(
    t: &Tree,
    parent: SpawnParent,
    probe: Spawn<'_>,
    change: Revocation,
) -> TestResult {
    let node = match parent {
        SpawnParent::Run(fence) => fence.run_id.0,
        SpawnParent::Workflow { id, .. } => id.0,
    };
    let batch = [probe];
    let scope = t.f.scope("tenant");
    let mut tx = t.f.pool.begin().await?;
    assert!(matches!(
        ledger::deadline(&mut tx, scope, t.id, node).await?,
        Outcome::Applied(_)
    ));
    let control = spawn_batch(&mut tx, scope, t.id, parent, &batch).await?;
    if matches!(parent, SpawnParent::Run(_)) {
        assert_eq!(control, Outcome::NotFound);
    } else {
        assert!(matches!(control, Outcome::Applied(_)), "{control:?}");
    }
    tx.rollback().await?;
    let changed = match change {
        Revocation::Profile => query("DELETE FROM application_profile WHERE (application_id,profile_id)=($1,$2)")
            .bind(t.f.id.0).bind(&t.f.profile.0).execute(&t.f.pool).await?,
        Revocation::Approval => query("UPDATE application SET allow_approval_forwarding=false WHERE id=$1 AND allow_approval_forwarding")
            .bind(t.f.id.0).execute(&t.f.pool).await?,
    };
    assert_eq!(changed.rows_affected(), 1);
    let before = t.state().await?;
    assert_eq!(t.submit(parent, &batch).await?, Outcome::AuthorityExceeded);
    assert_eq!(t.state().await?, before);
    let mut tx = t.f.pool.begin().await?;
    assert_eq!(
        ledger::deadline(&mut tx, scope, t.id, node).await?,
        Outcome::Stopped
    );
    tx.commit().await?;
    Ok(())
}

// Seed an existing direct step. The worker claims it normally. No tool is
// executed and the opaque grant is never opened by the liveness check.
async fn gateway_step(t: &Tree, workflow: WorkflowId) -> TestResult<SpawnParent> {
    let app = t.f.id.0;
    let run = Uuid::now_v7();
    let mut tx = t.f.pool.begin().await?;
    let Json(mut binding): Json<Authority> = query_scalar(
        "SELECT effective FROM execution_authority
        WHERE (application_id,root_id,node_id)=($1,$2,$3)",
    )
    .bind(app)
    .bind(t.id)
    .bind(workflow.0)
    .fetch_one(&mut *tx)
    .await?;
    binding.subject = Subject::Gateway;
    binding.destinations.clear();
    let digest = binding.digest()?;
    query("INSERT INTO execution_node(application_id,root_id,id,parent_id,kind,depth,admission_key,request_digest,
        state,depth_ceiling,parallel_ceiling,authority_digest,wall_deadline_at,run_id,workflow_id,
        logical_work_id,attempt_number,max_attempts,admission_fence)
        SELECT n.application_id,n.root_id,$3,n.id,'workflow_step',n.depth+1,'lookup',sha256('lookup'),
           'open',n.depth_ceiling,n.parallel_ceiling,$4,n.wall_deadline_at,$3,n.id,uuidv7(),1,1,w.last_event_seq
        FROM workflow w JOIN execution_node n ON (n.application_id,n.root_id,n.id)=
             (w.application_id,w.execution_root_id,w.execution_node_id)
        WHERE (w.application_id,w.id)=($1,$2)")
        .bind(app).bind(workflow.0).bind(run).bind(&digest[..]).execute(&mut *tx).await?;
    query("INSERT INTO execution_authority(application_id,root_id,node_id,format_version,effective,authority_digest)
           VALUES ($1,$2,$3,2,$4,$5)")
        .bind(app).bind(t.id).bind(run).bind(Json(binding)).bind(&digest[..]).execute(&mut *tx).await?;
    let target = json!({"kind":"tool","contract":{"name":"lookup","inputSchema":{}}});
    query(
        "INSERT INTO session(application_id,id,tenant_id,actor_id,workflow_id,gateway_target)
        VALUES($1,$2,'tenant','actor',$3,$4)",
    )
    .bind(app)
    .bind(run)
    .bind(workflow.0)
    .bind(&target)
    .execute(&mut *tx)
    .await?;
    query("INSERT INTO run(application_id,id,session_id,idempotency_key,request_digest,input,max_output_tokens,
        execution_node_id,workflow_id,workflow_step_ordinal,workflow_step_attempt,deadline_ms,
        gateway_version,gateway_product_fence,gateway_grant_generation,gateway_fenced_token,gateway_token_digest)
        VALUES($1,$2,$2,'lookup',sha256('lookup'),'{}',1,$2,$3,1,1,120000,1,1,1,'fixture',sha256('fixture'))")
        .bind(app).bind(run).bind(workflow.0).execute(&mut *tx).await?;
    query("INSERT INTO workflow_invocation(application_id,workflow_id,path,ordinal,node_id,request,request_digest,
        logical_work_id,attempts,status,run_id)
        SELECT application_id,workflow_id,'lookup',1,'lookup',$4,request_digest,logical_work_id,1,'running',run_id
        FROM execution_node WHERE (application_id,root_id,id)=($1,$2,$3)")
        .bind(app).bind(t.id).bind(run).bind(json!({"target":target})).execute(&mut *tx).await?;
    tx.commit().await?;
    Tree::claim(&t.f).await
}

#[tokio::test]
async fn workflow_stops_when_caller_loses_profile() -> TestResult {
    revoked_caller(Revocation::Profile, false).await
}

#[tokio::test]
async fn workflow_stops_when_caller_loses_approval_forwarding() -> TestResult {
    revoked_caller(Revocation::Approval, false).await
}

#[tokio::test]
async fn gateway_stops_when_caller_loses_profile() -> TestResult {
    revoked_caller(Revocation::Profile, true).await
}

#[tokio::test]
async fn gateway_stops_when_caller_loses_approval_forwarding() -> TestResult {
    revoked_caller(Revocation::Approval, true).await
}

#[path = "ledger_budget.rs"]
mod budget;

#[tokio::test]
async fn delegate_rejects_additional_rights_without_admission() -> TestResult {
    let t = Tree::new(Kind::Delegate).await?;
    let before = t.state().await?;
    for right in [
        Right::Delegate,
        Right::AmendOwnPlan,
        Right::Sandbox,
        Right::Workspace,
        Right::ForwardApproval,
        Right::GatewayWrites,
        Right::Diagnose,
        Right::Gateway {
            registration: 1,
            tool: "lookup".into(),
            write: false,
            definition: "other".into(),
        },
    ] {
        let restrictions = Restrictions {
            permissions: Some(Permissions {
                rights: [right].into(),
                ..Permissions::default()
            }),
            ..Restrictions::default()
        };
        let request = Spawn {
            restrictions: &restrictions,
            ..t.request(0)
        };
        assert_eq!(
            t.submit(t.parent, &[request]).await?,
            Outcome::AuthorityExceeded
        );
        assert_eq!(t.state().await?, before);
    }
    Ok(())
}

#[tokio::test]
async fn unrelated_edges_and_nested_workflow_expansion_respect_reserved_descendants() -> TestResult
{
    use super::plans::{accept, change};
    for (kind, room) in [
        (Kind::Delegate, 1),
        (Kind::Assignment, 1),
        (Kind::Wake, 1),
        (Kind::Call, 1),
        (Kind::Call, 2),
    ] {
        super::plans::guarded(async move |f| {
            query("UPDATE application SET root_max_descendants=$2 WHERE id=$1")
                .bind(f.id.0)
                .bind(room)
                .execute(&f.pool)
                .await?;
            let t = Tree::seed(f, kind, None, vec![Right::Split, Right::AmendOwnPlan]).await?;
            let SpawnParent::Run(owner) = t.parent else {
                return Err("missing owner".into());
            };
            accept(&t.f, owner, change(0, "future")).await?;
            let before = t.state().await?;
            assert_eq!(
                t.submit(t.parent, &[t.request(0)]).await?,
                Outcome::AllocationExceeded(Dimension::Descendants),
                "{kind:?}, room={room}"
            );
            assert_eq!(t.state().await?, before);
            let mut tx = t.f.pool.begin().await?;
            ledger::cancel(&mut tx, t.f.scope("tenant"), t.id, t.id).await?;
            tx.commit().await?;
            super::plans::cleanup(&t.f, owner).await
        })
        .await?;
    }
    Ok(())
}
