use super::*;
use patina_contracts::{
    RunId,
    admin::ModelCallUsage,
    v1::{LimitReason, ResumeRunRequest},
};
use patina_store::{
    costs::{CallCreditEstimate, Completion, Purpose, WebSearchUsage},
    execution::RunFence,
    ledger::{Reader, provider::*, resource_snapshot},
    limit_waits::{Resume, park, resume},
    mcp_tasks::Parked,
};

fn request(run: RunFence, step: i64) -> Request<'static> {
    Request {
        generation: Purpose::Main.generation(run, step, ""),
        delegation: None,
        model: "fixture",
        subscription: false,
        estimate: CallCreditEstimate {
            input_tokens: 1,
            output_tokens: 1,
            search_microusd: 0,
        },
        checkpoint: b"request",
        context_remaining: None,
    }
}

impl Tree {
    fn lead_run(&self) -> RunFence {
        let SpawnParent::Run(run) = self.parent else {
            panic!("expected run")
        };
        run
    }

    async fn member_run(&self) -> TestResult<RunFence> {
        assert!(matches!(
            self.submit(self.parent, &[self.request(0)]).await?,
            Outcome::Applied(_)
        ));
        let SpawnParent::Run(run) = Self::claim(&self.f).await? else {
            return Err("missing member".into());
        };
        Ok(run)
    }

    async fn send(&self, run: RunFence, input: Request<'_>) -> TestResult<Receipt> {
        let pool = &self.f.pool;
        let Outcome::Applied(Checkpoint::Pending(d)) = checkpoint(pool, run, input).await? else {
            return Err("checkpoint refused".into());
        };
        let Outcome::Applied(receipt) = authorize(pool, &d).await? else {
            return Err("authorization refused".into());
        };
        assert_eq!(dispatch(pool, run, receipt).await?, Outcome::Applied(()));
        Ok(receipt)
    }

    async fn observe(
        &self,
        receipt: Receipt,
        tokens: Option<i64>,
    ) -> TestResult<Outcome<Settlement>> {
        let usage = ModelCallUsage {
            input_tokens: tokens,
            output_tokens: Some(1),
            ..Default::default()
        };
        Ok(settle(
            &self.f.pool,
            receipt,
            Observation::Usage {
                usage: &usage,
                search: WebSearchUsage::default(),
                estimated_output: None,
                completion: Completion::default(),
                response: Some(b"response"),
            },
        )
        .await?)
    }
}

#[tokio::test]
async fn shared_credit_overshoot_blocks_spawns_and_dispatch_but_keeps_inflight_usage() -> TestResult
{
    let t = Tree::new(Kind::Assignment).await?;
    let root = t.lead_run();
    let member = t.member_run().await?;
    let pool = &t.f.pool;
    let first = t.send(root, request(root, 1)).await?;
    let second = t.send(member, request(member, 1)).await?;
    let Outcome::Applied(Checkpoint::Pending(d)) =
        checkpoint(pool, member, request(member, 2)).await?
    else {
        return Err("decision refused".into());
    };
    let Outcome::Applied(unsent) = authorize(pool, &d).await? else {
        return Err("authorization refused".into());
    };
    assert_eq!(
        t.observe(first, Some(104)).await?,
        Outcome::Applied(Settlement {
            credit: 105,
            estimated: false
        })
    );
    assert_eq!(
        dispatch(pool, member, unsent).await?,
        Outcome::AllocationExceeded(Dimension::Credit)
    );
    assert_eq!(
        t.submit(t.parent, &[t.request(1)]).await?,
        Outcome::AllocationExceeded(Dimension::Credit)
    );
    assert_eq!(
        park(pool, root, LimitReason::Credit, None).await?,
        Parked::Parked
    );
    assert_eq!(
        t.observe(second, Some(6)).await?,
        Outcome::Applied(Settlement {
            credit: 7,
            estimated: false
        })
    );
    let scope = t.f.scope("tenant");
    for (run, overshoot) in [(root, "5"), (member, "7")] {
        let view = resource_snapshot(pool, Reader::Actor(scope), run.run_id.0, None, None)
            .await?
            .ok_or("missing view")?;
        assert_eq!(view.resources.credit.root_consumed, 112);
        assert_eq!(view.resources.credit.local_available, 0);
        assert!(view.exhaustion.is_some());
        let charges = ledger::charges(pool, t.f.id, run.run_id.0).await?;
        let charge = charges
            .iter()
            .find(|c| c.settled.is_some())
            .ok_or("missing settlement")?;
        assert_eq!(charge.reserved, 0);
        assert_eq!(charge.overshoot, overshoot);
    }
    assert_eq!(
        park(pool, member, LimitReason::Credit, None).await?,
        Parked::Parked
    );
    let grant = ResumeRunRequest {
        extra_credit: Some(20),
        extra_model_calls: None,
    };
    assert_eq!(
        resume(pool, scope, member.run_id, "grant", grant).await?,
        Resume::InvalidDelta
    );
    assert_eq!(
        resume(
            pool,
            scope,
            root.run_id,
            "grant",
            ResumeRunRequest {
                extra_credit: None,
                ..grant
            }
        )
        .await?,
        Resume::InvalidDelta
    );
    let amend = || resume(pool, scope, root.run_id, "grant", grant);
    let (a, b) = tokio::try_join!(amend(), amend())?;
    assert!(matches!(
        (a, b),
        (Resume::Accepted, Resume::Replayed) | (Resume::Replayed, Resume::Accepted)
    ));
    let queued:i64=query_scalar("SELECT count(*) FROM run WHERE application_id=$1 AND status='queued' AND limit_wait IS NULL").bind(t.f.id.0).fetch_one(pool).await?;
    assert_eq!(queued, 2);
    let view = resource_snapshot(pool, Reader::Actor(scope), t.id, None, None)
        .await?
        .ok_or("missing root")?;
    assert_eq!(view.resources.credit.root_reserved, 120);
    assert_eq!(view.resources.credit.root_available, 8);
    assert_eq!(view.resources.credit.outstanding_overshoot, Some(0));
    assert_eq!(view.resources.credit.root_consumed, 112);
    Ok(())
}

#[tokio::test]
async fn shared_budget_recovers_an_unknown_send_and_bills_late_evidence_once() -> TestResult {
    let t = Tree::new(Kind::Assignment).await?;
    let member = t.member_run().await?;
    let receipt = t.send(member, request(member, 1)).await?;
    let pool = &t.f.pool;
    query("UPDATE run SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE (application_id,id)=($1,$2)")
        .bind(t.f.id.0).bind(member.run_id.0).execute(pool).await?;
    assert_eq!(
        patina_store::execution::recover_ledger_runs(pool, Some(t.f.id)).await?,
        1
    );
    assert_eq!(
        t.submit(t.parent, &[t.request(1)]).await?,
        Outcome::AllocationExceeded(Dimension::Credit)
    );
    let scope = t.f.scope("tenant");
    let Outcome::Replayed(reloaded) = find_receipt(pool, scope, t.id, receipt.id()).await? else {
        return Err("lost receipt".into());
    };
    assert_eq!(
        t.observe(reloaded, Some(6)).await?,
        Outcome::Applied(Settlement {
            credit: 7,
            estimated: false
        })
    );
    assert_eq!(
        t.observe(receipt, Some(88)).await?,
        Outcome::Replayed(Settlement {
            credit: 7,
            estimated: false
        })
    );
    let view = resource_snapshot(pool, Reader::Actor(scope), t.id, None, None)
        .await?
        .ok_or("missing root")?;
    assert_eq!(view.resources.credit.root_consumed, 7);
    Ok(())
}

#[tokio::test]
async fn shared_budget_unknown_usage_is_unsettled_and_blocks_even_a_root_grant() -> TestResult {
    let t = Tree::new(Kind::Delegate).await?;
    let root = t.lead_run();
    let receipt = t.send(root, request(root, 1)).await?;
    assert!(matches!(t.observe(receipt,None).await?,Outcome::Applied(s) if s.estimated));
    let pool = &t.f.pool;
    let charges = ledger::charges(pool, t.f.id, t.id).await?;
    assert_eq!(charges[0].settled, None);
    assert_eq!(
        t.submit(t.parent, &[t.request(0)]).await?,
        Outcome::AllocationExceeded(Dimension::Credit)
    );
    assert_eq!(
        park(pool, root, LimitReason::Credit, None).await?,
        Parked::Parked
    );
    let grant = ResumeRunRequest {
        extra_credit: Some(1),
        extra_model_calls: None,
    };
    assert_eq!(
        resume(pool, t.f.scope("tenant"), RunId(t.id), "grant", grant).await?,
        Resume::Conflict
    );
    Ok(())
}

#[tokio::test]
async fn shared_budget_cancel_stops_the_lineage_and_preserves_the_last_charge() -> TestResult {
    use patina_store::execution::{LeaseState, renew_lease};
    let t = Tree::new(Kind::Assignment).await?;
    let member = t.member_run().await?;
    let pool = &t.f.pool;
    let receipt = t.send(member, request(member, 1)).await?;
    let scope = t.f.scope("tenant");
    let mut tx = pool.begin().await?;
    assert_eq!(
        ledger::cancel(&mut tx, scope, t.id, t.id).await?,
        Outcome::Applied(())
    );
    tx.commit().await?;
    assert_eq!(
        renew_lease(pool, member, 60000).await?,
        LeaseState::CancelRequested
    );
    assert!(matches!(
        checkpoint(pool, member, request(member, 2)).await?,
        Outcome::Stopped
    ));
    assert_eq!(t.submit(t.parent, &[t.request(1)]).await?, Outcome::Stopped);
    ledger::drain(pool, scope, t.id).await?;
    assert_eq!(
        t.observe(receipt, Some(100)).await?,
        Outcome::Applied(Settlement {
            credit: 101,
            estimated: false
        })
    );
    let grant = ResumeRunRequest {
        extra_credit: Some(1),
        extra_model_calls: None,
    };
    assert_eq!(
        resume(pool, scope, RunId(t.id), "grant", grant).await?,
        Resume::Conflict
    );
    Ok(())
}

#[tokio::test]
async fn shared_budget_workflow_siblings_settle_concurrently_and_pause_one_clock() -> TestResult {
    let t = Tree::new(Kind::Attempt).await?;
    let pool = &t.f.pool;
    assert!(matches!(
        t.submit(t.parent, &[t.request(0), t.request(1)]).await?,
        Outcome::Applied(_)
    ));
    let SpawnParent::Run(a) = Tree::claim(&t.f).await? else {
        return Err("missing claim".into());
    };
    let SpawnParent::Run(b) = Tree::claim(&t.f).await? else {
        return Err("missing claim".into());
    };
    let mut huge = request(a, 1);
    huge.estimate.output_tokens = i64::MAX;
    let first = t.send(a, huge).await?;
    let second = t.send(b, request(b, 1)).await?;
    let (first_result, second_result) =
        tokio::try_join!(t.observe(first, Some(59)), t.observe(second, Some(60)))?;
    assert_eq!(
        first_result,
        Outcome::Applied(Settlement {
            credit: 60,
            estimated: false
        })
    );
    assert_eq!(
        second_result,
        Outcome::Applied(Settlement {
            credit: 61,
            estimated: false
        })
    );
    let excess:i64=query_scalar("SELECT sum(observed_overshoot)::bigint FROM execution_charge WHERE (application_id,root_id)=($1,$2)").bind(t.f.id.0).bind(t.id).fetch_one(pool).await?;
    assert_eq!(excess, 21);
    let paused: bool = query_scalar(
        "SELECT running_since IS NULL AND human_since IS NULL AND execution_used_us>0
       FROM execution_root WHERE (application_id,id)=($1,$2)",
    )
    .bind(t.f.id.0)
    .bind(t.id)
    .fetch_one(pool)
    .await?;
    assert!(paused);
    for run in [a, b] {
        assert_eq!(
            park(pool, run, LimitReason::Credit, None).await?,
            Parked::Parked
        );
    }
    let grant = |key, amount| {
        patina_store::limit_waits::resume_workflow_root(
            pool,
            t.f.scope("tenant"),
            WorkflowId(t.id),
            key,
            credit(amount),
        )
    };
    let queued = || {
        query_scalar::<_,i64>("SELECT count(*) FROM run WHERE (application_id,execution_root_id)=($1,$2) AND status='queued'").bind(t.f.id.0).bind(t.id).fetch_one(pool)
    };
    assert_eq!(
        grant("exact", 21).await?,
        Resume::WaitingOnCredit { replayed: false }
    );
    assert_eq!(
        grant("exact", 21).await?,
        Resume::WaitingOnCredit { replayed: true }
    );
    let view = resource_snapshot(
        pool,
        Reader::Actor(t.f.scope("tenant")),
        a.run_id.0,
        None,
        None,
    )
    .await?
    .ok_or("missing attempt")?;
    assert_eq!(view.resources.credit.outstanding_overshoot, Some(0));
    assert_eq!(view.resources.credit.root_available, 0);
    assert!(view.exhaustion.is_some());
    assert_eq!(queued().await?, 0);
    assert_eq!(grant("grant", 10).await?, Resume::Accepted);
    assert_eq!(grant("grant", 10).await?, Resume::Replayed);
    assert_eq!(queued().await?, 2);

    Ok(())
}

#[tokio::test]
async fn shared_budget_delegate_cancel_leaves_its_owner_live() -> TestResult {
    let t = Tree::new(Kind::Delegate).await?;
    let pool = &t.f.pool;
    let root = t.lead_run();
    let Outcome::Applied(ids) = t.submit(t.parent, &[t.request(0)]).await? else {
        return Err("delegate refused".into());
    };
    let child = ids[0];
    let mut delegated = request(root, 1);
    delegated.delegation = Some(child);
    let receipt = t.send(root, delegated).await?;
    let mut tx = pool.begin().await?;
    assert_eq!(
        ledger::cancel(&mut tx, t.f.scope("tenant"), t.id, child).await?,
        Outcome::Applied(())
    );
    tx.commit().await?;
    assert!(matches!(
        checkpoint(pool, root, delegated).await?,
        Outcome::Stopped
    ));
    t.observe(receipt, Some(4)).await?;
    let own = t.send(root, request(root, 1)).await?;
    t.observe(own, Some(9)).await?;
    let view = resource_snapshot(pool, Reader::Actor(t.f.scope("tenant")), t.id, None, None)
        .await?
        .ok_or("missing view")?;
    assert_eq!(view.resources.credit.root_available, 85);
    Ok(())
}

#[tokio::test]
async fn shared_budget_charges_only_authorized_tenant_funding_and_resumes_a_lone_child()
-> TestResult {
    let t = metered_tree().await?;
    let member = t.member_run().await?;
    let pool = &t.f.pool;
    let budget = || {
        sqlx::query_as::<_,(i64,i64)>("SELECT held,committed FROM credit_budget WHERE application_id=$1 AND tenant_id='tenant'").bind(t.f.id.0).fetch_one(pool)
    };
    let receipt = t.send(member, request(member, 1)).await?;
    assert_eq!(budget().await?, (100, 0));
    assert_eq!(
        t.observe(receipt, Some(110)).await?,
        Outcome::Applied(Settlement {
            credit: 111,
            estimated: false
        })
    );
    assert_eq!(budget().await?, (0, 100));
    let projection:(i64,i64,i64)=sqlx::query_as("SELECT held,committed,observed_overshoot::bigint FROM model_call_credit WHERE (application_id,run_id)=($1,$2)").bind(t.f.id.0).bind(member.run_id.0).fetch_one(pool).await?;
    assert_eq!(projection, (0, 100, 11));
    assert_eq!(
        park(pool, member, LimitReason::Credit, None).await?,
        Parked::Parked
    );
    let grant = |n| {
        resume(
            pool,
            t.f.scope("tenant"),
            RunId(t.id),
            "grant",
            ResumeRunRequest {
                extra_credit: Some(n),
                extra_model_calls: None,
            },
        )
    };
    assert_eq!(grant(26).await?, Resume::InsufficientCredit);
    assert_eq!(grant(20).await?, Resume::Accepted);
    assert_eq!(budget().await?, (9, 111));
    let accounting =
        patina_store::credits::find_run_accounting(pool, t.f.scope("tenant"), member.run_id)
            .await?
            .ok_or("missing child projection")?;
    assert_eq!(accounting.committed, 111);
    assert_eq!(accounting.observed_provider_overshoot, "0");
    assert!(matches!(Tree::claim(&t.f).await?,SpawnParent::Run(r) if r.run_id==member.run_id));
    Ok(())
}

#[tokio::test]
async fn shared_budget_resume_leaves_provider_wait_to_operator() -> TestResult {
    use patina_store::limit_waits::{Authority as ResumeAuthority, resume_with_authority};
    for lead_limited in [false, true] {
        let t = Tree::new(Kind::Assignment).await?;
        let root = t.lead_run();
        let member = t.member_run().await?;
        let (provider_wait, spending) = if lead_limited {
            (root, member)
        } else {
            (member, root)
        };
        let pool = &t.f.pool;
        let scope = t.f.scope("tenant");
        assert_eq!(
            park(pool, provider_wait, LimitReason::ProviderCredit, None).await?,
            Parked::Parked
        );
        let receipt = t.send(spending, request(spending, 1)).await?;
        t.observe(receipt, Some(99)).await?;
        assert_eq!(
            park(pool, spending, LimitReason::Credit, None).await?,
            Parked::Parked
        );
        let empty = ResumeRunRequest {
            extra_credit: None,
            extra_model_calls: None,
        };
        assert_eq!(
            resume(
                pool,
                scope,
                root.run_id,
                "grant",
                ResumeRunRequest {
                    extra_credit: Some(10),
                    ..empty
                }
            )
            .await?,
            Resume::Accepted
        );
        assert_eq!(
            resume(pool, scope, provider_wait.run_id, "probe", empty).await?,
            Resume::OperatorRequired
        );
        assert_eq!(
            resume_with_authority(
                pool,
                scope,
                provider_wait.run_id,
                "probe",
                empty,
                ResumeAuthority::Operator
            )
            .await?,
            Resume::Accepted
        );
    }
    Ok(())
}

#[tokio::test]
async fn shared_budget_cancel_workflow_drains_queued_attempt_before_closing() -> TestResult {
    let t = Tree::new(Kind::Attempt).await?;
    let pool = &t.f.pool;
    let scope = t.f.scope("tenant");
    let Outcome::Applied(ids) = t.submit(t.parent, &[t.request(0)]).await? else {
        return Err("attempt refused".into());
    };
    patina_store::workflows::cancel_workflow(pool, scope, WorkflowId(t.id))
        .await?
        .ok_or("missing workflow")?;
    ledger::drain(pool, scope, t.id).await?;
    let closed: bool = query_scalar(
        "SELECT w.status='cancelled' AND r.status='cancelled' AND e.state='closed'
      FROM execution_root e JOIN workflow w ON (w.application_id,w.id)=(e.application_id,e.id)
      JOIN run r ON (r.application_id,r.execution_root_id)=(e.application_id,e.id)
      WHERE (e.application_id,e.id,r.id)=($1,$2,$3)",
    )
    .bind(t.f.id.0)
    .bind(t.id)
    .bind(ids[0])
    .fetch_one(pool)
    .await?;
    assert!(closed);
    Ok(())
}

#[tokio::test]
async fn shared_budget_team_clock_tracks_human_wait_when_other_work_is_limited() -> TestResult {
    use ledger::{Transition, Wait, transition};
    let t = Tree::new(Kind::Assignment).await?;
    let root = t.lead_run();
    let member = t.member_run().await?;
    let pool = &t.f.pool;
    let scope = t.f.scope("tenant");
    let generation = Uuid::now_v7();
    let mut tx = pool.begin().await?;
    let human = Transition::Park {
        fence: i64::from(member.fence),
        generation,
        wait: Wait::Human {
            expires_at: chrono::Utc::now() + chrono::TimeDelta::minutes(5),
        },
    };
    assert_eq!(
        transition(&mut tx, scope, t.id, member.run_id.0, human).await?,
        Outcome::Applied(())
    );
    tx.commit().await?;
    let clock = || {
        sqlx::query_as::<_,(bool,bool,i64,i64,chrono::DateTime<chrono::Utc>)>(
        "SELECT running_since IS NOT NULL,human_since IS NOT NULL,execution_used_us,human_wait_used_us,wall_deadline_at
          FROM execution_root WHERE (application_id,id)=($1,$2)").bind(t.f.id.0).bind(t.id).fetch_one(pool)
    };
    let before = clock().await?;
    assert!(before.0 && !before.1);
    assert_eq!(
        park(pool, root, LimitReason::ProviderCredit, None).await?,
        Parked::Parked
    );
    let paused = clock().await?;
    assert!(!paused.0 && paused.1);
    let mut tx = pool.begin().await?;
    assert_eq!(
        transition(
            &mut tx,
            scope,
            t.id,
            member.run_id.0,
            Transition::Wake { generation }
        )
        .await?,
        Outcome::Applied(())
    );
    tx.commit().await?;
    let after = clock().await?;
    assert!(after.0 && !after.1);
    assert_eq!(after.2, paused.2);
    assert!(after.3 > before.3);
    assert_eq!(after.4, before.4);
    Ok(())
}

#[tokio::test]
async fn shared_budget_grant_before_sibling_parks_does_not_strand_its_continuation() -> TestResult {
    let t = Tree::new(Kind::Assignment).await?;
    let root = t.lead_run();
    let member = t.member_run().await?;
    let pool = &t.f.pool;
    let receipt = t.send(root, request(root, 1)).await?;
    t.observe(receipt, Some(99)).await?;
    assert!(matches!(
        checkpoint(pool, member, request(member, 1)).await?,
        Outcome::AllocationExceeded(Dimension::Credit)
    ));
    assert_eq!(
        park(pool, root, LimitReason::Credit, None).await?,
        Parked::Parked
    );
    assert_eq!(
        resume(
            pool,
            t.f.scope("tenant"),
            root.run_id,
            "grant",
            ResumeRunRequest {
                extra_credit: Some(5),
                extra_model_calls: None
            }
        )
        .await?,
        Resume::Accepted
    );
    assert_eq!(
        park(pool, member, LimitReason::Credit, None).await?,
        Parked::Parked
    );
    let queued: bool = query_scalar(
        "SELECT status='queued' AND limit_wait IS NULL FROM run WHERE (application_id,id)=($1,$2)",
    )
    .bind(t.f.id.0)
    .bind(member.run_id.0)
    .fetch_one(pool)
    .await?;
    assert!(queued);
    Ok(())
}

#[tokio::test]
async fn shared_budget_only_root_can_extend_shared_attempts_for_a_waiting_member() -> TestResult {
    let t = Tree::new(Kind::Assignment).await?;
    let pool = &t.f.pool;
    let member = t.member_run().await?;
    query("INSERT INTO execution_allocation(application_id,root_id,node_id,dimension,ceiling,granted,free)
        VALUES($1,$2,$2,'model_attempts',1,1,1)").bind(t.f.id.0).bind(t.id).execute(pool).await?;
    let first = t.send(member, request(member, 1)).await?;
    t.observe(first, Some(4)).await?;
    let Outcome::Applied(Checkpoint::Pending(d)) =
        checkpoint(pool, member, request(member, 2)).await?
    else {
        return Err("missing decision".into());
    };
    assert!(matches!(
        authorize(pool, &d).await?,
        Outcome::AllocationExceeded(Dimension::ModelAttempts)
    ));
    assert_eq!(
        park(pool, member, LimitReason::ModelCalls, None).await?,
        Parked::Parked
    );
    let grant = ResumeRunRequest {
        extra_credit: None,
        extra_model_calls: Some(2),
    };
    let scope = t.f.scope("tenant");
    assert_eq!(
        resume(pool, scope, member.run_id, "calls", grant).await?,
        Resume::InvalidDelta
    );
    assert_eq!(
        resume(pool, scope, RunId(t.id), "calls", grant).await?,
        Resume::Accepted
    );
    let SpawnParent::Run(resumed) = Tree::claim(&t.f).await? else {
        return Err("missing member".into());
    };
    assert_eq!(resumed.run_id, member.run_id);
    let second = t.send(resumed, request(resumed, 2)).await?;
    t.observe(second, Some(4)).await?;
    let view = resource_snapshot(pool, Reader::Actor(scope), t.id, None, None)
        .await?
        .ok_or("missing view")?;
    assert_eq!(view.resources.work.remaining_model_attempts, Some(1));
    assert_eq!(view.resources.credit.root_available, 90);
    Ok(())
}

async fn metered_tree() -> TestResult<Tree> {
    let f = Fixture::new(32, None).await?;
    patina_store::credits::publish_allocation(
        &f.pool,
        f.id,
        "tenant",
        &patina_contracts::v1::AllocationPolicy {
            revision: 1,
            ceiling: 125,
            max_attempt_charge: 7,
            input_token_rate: 1,
            output_token_rate: 1,
            declared_provider_overshoot: 0,
            revoked: false,
        },
    )
    .await?;
    Tree::seed(f, Kind::Assignment, None, vec![]).await
}

fn credit(amount: i64) -> ResumeRunRequest {
    ResumeRunRequest {
        extra_credit: Some(amount),
        extra_model_calls: None,
    }
}

impl Tree {
    async fn overspend_four(&self) -> TestResult {
        let root = self.lead_run();
        let first = self.send(root, request(root, 1)).await?;
        self.observe(first, Some(89)).await?;
        let view = resource_snapshot(
            &self.f.pool,
            Reader::Actor(self.f.scope("tenant")),
            self.id,
            None,
            None,
        )
        .await?
        .ok_or("missing view")?;
        assert_eq!(view.resources.credit.root_available, 10);
        let last = self.send(root, request(root, 2)).await?;
        self.observe(last, Some(13)).await?;
        assert_eq!(
            park(&self.f.pool, root, LimitReason::Credit, None).await?,
            Parked::Parked
        );
        Ok(())
    }

    async fn top_up(&self, key: &str, amount: i64) -> TestResult<Resume> {
        Ok(resume(
            &self.f.pool,
            self.f.scope("tenant"),
            RunId(self.id),
            key,
            credit(amount),
        )
        .await?)
    }

    async fn balance(&self) -> TestResult<(i64, i64, i64, bool)> {
        Ok(sqlx::query_as(
            "SELECT b.held,b.committed,e.credit_overshoot,
            r.status='waiting_mcp_task' AND r.limit_wait->>'reason'='credit'
            FROM execution_root e JOIN credit_budget b USING (application_id,tenant_id,period_start)
            JOIN run r ON (r.application_id,r.id)=(e.application_id,e.id)
            WHERE (e.application_id,e.id)=($1,$2)",
        )
        .bind(self.f.id.0)
        .bind(self.id)
        .fetch_one(&self.f.pool)
        .await?)
    }
}

#[tokio::test]
async fn shared_budget_payoff_leaves_only_the_remainder_and_wakes_once() -> TestResult {
    let t = Tree::new(Kind::Delegate).await?;
    t.overspend_four().await?;
    assert_eq!(t.top_up("grant", 50).await?, Resume::Accepted);
    assert_eq!(t.top_up("grant", 50).await?, Resume::Replayed);
    let view = resource_snapshot(
        &t.f.pool,
        Reader::Actor(t.f.scope("tenant")),
        t.id,
        None,
        None,
    )
    .await?
    .ok_or("missing root")?;
    let c = view.resources.credit;
    assert_eq!(
        (
            c.root_reserved,
            c.root_consumed,
            c.root_available,
            c.local_available
        ),
        (150, 104, 46, 46)
    );
    assert!(view.exhaustion.is_none());
    let queued:i64=query_scalar("SELECT count(*) FROM run_event WHERE (application_id,run_id)=($1,$2) AND payload->>'status'='queued'").bind(t.f.id.0).bind(t.id).fetch_one(&t.f.pool).await?;
    assert_eq!(queued, 1);
    Ok(())
}

#[tokio::test]
async fn shared_budget_partial_payoff_commits_three_and_keeps_the_wait() -> TestResult {
    let t = metered_tree().await?;
    t.overspend_four().await?;
    assert_eq!(t.balance().await?, (0, 100, 4, true));
    assert_eq!(
        t.top_up("partial", 3).await?,
        Resume::WaitingOnCredit { replayed: false }
    );
    assert_eq!(t.balance().await?, (0, 103, 1, true));
    let detail = patina_store::admin::runs::find_run_detail(&t.f.pool, RunId(t.id))
        .await?
        .ok_or("missing admin run")?;
    assert_eq!(
        detail.run.limit_wait.map(|wait| wait.0.reason),
        Some(LimitReason::Credit)
    );
    let view = resource_snapshot(
        &t.f.pool,
        Reader::Actor(t.f.scope("tenant")),
        t.id,
        None,
        None,
    )
    .await?
    .ok_or("missing root")?;
    let c = view.resources.credit;
    assert_eq!(
        (
            c.root_reserved,
            c.root_consumed,
            c.root_available,
            c.local_available
        ),
        (103, 104, 0, 0)
    );
    assert_eq!(c.outstanding_overshoot, Some(1));
    let charges = ledger::charges(&t.f.pool, t.f.id, t.id).await?;
    let last = charges
        .iter()
        .find(|c| c.settled == Some(14))
        .ok_or("missing last charge")?;
    assert_eq!(last.overshoot, "4");
    assert_eq!(last.outstanding_overshoot.as_deref(), Some("1"));
    assert!(view.exhaustion.is_some());
    Ok(())
}

#[tokio::test]
async fn shared_budget_partial_payoff_replays_without_paying_twice() -> TestResult {
    let t = metered_tree().await?;
    t.overspend_four().await?;
    let (first, second) = tokio::try_join!(t.top_up("partial", 3), t.top_up("partial", 3))?;
    assert!(matches!(
        (first, second),
        (
            Resume::WaitingOnCredit { replayed: false },
            Resume::WaitingOnCredit { replayed: true }
        ) | (
            Resume::WaitingOnCredit { replayed: true },
            Resume::WaitingOnCredit { replayed: false }
        )
    ));
    assert_eq!(t.balance().await?, (0, 103, 1, true));
    assert_eq!(t.top_up("partial", 4).await?, Resume::IdempotencyConflict);
    assert_eq!(t.top_up("more", 5).await?, Resume::Accepted);
    assert_eq!(
        t.top_up("partial", 3).await?,
        Resume::WaitingOnCredit { replayed: true }
    );
    assert_eq!(t.balance().await?, (4, 104, 0, false));
    Ok(())
}
