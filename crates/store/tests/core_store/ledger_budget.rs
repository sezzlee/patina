// file-length-exemption: Budget tests build related runs under one root to check shared charges and wakeups.
use super::*;
use patina_contracts::{
    RunId,
    admin::ModelCallUsage,
    v1::{LimitReason, ResumeRunRequest},
};
use patina_store::{
    costs::{Completion, Purpose, WebSearchUsage},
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
        recovery_input: Some(1),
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
#[expect(
    clippy::too_many_lines,
    reason = "Trace both dispatched calls and each idempotent ceiling increase through settlement"
)]
async fn shared_usd_overshoot_blocks_spawns_and_dispatch_but_keeps_inflight_usage() -> TestResult {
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
        Outcome::Applied(Settlement { estimated: false })
    );
    assert_eq!(
        dispatch(pool, member, unsent).await?,
        Outcome::AllocationExceeded(Dimension::Usd)
    );
    assert_eq!(
        t.submit(t.parent, &[t.request(1)]).await?,
        Outcome::AllocationExceeded(Dimension::Usd)
    );
    assert_eq!(
        park(pool, root, LimitReason::Usd, None).await?,
        Parked::Parked
    );
    assert_eq!(
        t.observe(second, Some(6)).await?,
        Outcome::Applied(Settlement { estimated: false })
    );
    let scope = t.f.scope("tenant");
    for (run, cost) in [(root, "105"), (member, "7")] {
        let view = resource_snapshot(pool, Reader::Actor(scope), run.run_id.0, None)
            .await?
            .ok_or("missing view")?;
        assert_eq!(view.resources.spend.root.usd.to_bits(), 112_f64.to_bits());
        assert_eq!(
            view.resources.spend.overshoot_usd.to_bits(),
            12_f64.to_bits()
        );
        assert_eq!(view.root_limit, Some(LimitReason::Usd));
        assert_eq!(
            view.resources
                .spend
                .root
                .tokens
                .api_key
                .unwrap()
                .input_tokens,
            110
        );
        assert_eq!(view.resources.spend.node.usd.to_string(), cost);
        let charges = ledger::charges(pool, t.f.id, run.run_id.0).await?;
        let charge = charges
            .iter()
            .find(|c| c.cost_usd.is_some())
            .ok_or("missing settlement")?;
        assert_eq!(charge.cost_usd.as_deref(), Some(cost));
    }
    assert_eq!(
        park(pool, member, LimitReason::Usd, None).await?,
        Parked::Parked
    );
    let grant = ResumeRunRequest {
        extra_usd: Some(20.0),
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
                extra_usd: None,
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
    let view = resource_snapshot(pool, Reader::Actor(scope), t.id, None)
        .await?
        .ok_or("missing root")?;
    assert_eq!(view.resources.spend.max_usd, Some(120.0));
    assert_eq!(view.resources.spend.overshoot_usd.to_bits(), 0);
    assert_eq!(view.resources.spend.root.usd.to_bits(), 112_f64.to_bits());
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
    let estimate = resource_snapshot(pool, Reader::Actor(t.f.scope("tenant")), t.id, None)
        .await?
        .ok_or("missing recovered root")?
        .resources
        .spend
        .root;
    assert_eq!(estimate.estimated_usd.to_bits(), 1_f64.to_bits());
    assert_eq!(estimate.usd.to_bits(), estimate.estimated_usd.to_bits());
    let scope = t.f.scope("tenant");
    let Outcome::Replayed(reloaded) = find_receipt(pool, scope, t.id, receipt.id()).await? else {
        return Err("lost receipt".into());
    };
    assert_eq!(
        t.observe(reloaded, Some(6)).await?,
        Outcome::Applied(Settlement { estimated: false })
    );
    assert_eq!(
        t.observe(receipt, Some(88)).await?,
        Outcome::Replayed(Settlement { estimated: false })
    );
    let view = resource_snapshot(pool, Reader::Actor(scope), t.id, None)
        .await?
        .ok_or("missing root")?;
    assert_eq!(view.resources.work.used_model_attempts, Some(1));
    assert_eq!(view.resources.work.used_model_turns, Some(1));
    assert_eq!(view.resources.spend.root.usd.to_bits(), 7_f64.to_bits());
    Ok(())
}

#[tokio::test]
async fn empty_usage_after_server_error_counts_only_against_configured_limits() -> TestResult {
    for (max, monthly, expected) in [
        (None, None, None),
        (Some(2), None, Some(Dimension::Usd)),
        (None, Some(2), Some(Dimension::ApplicationBudget)),
    ] {
        let t = Tree::new(Kind::Delegate).await?;
        let pool = &t.f.pool;
        query("UPDATE execution_root SET max_usd=$3 WHERE (application_id,id)=($1,$2)")
            .bind(t.f.id.0)
            .bind(t.id)
            .bind(max)
            .execute(pool)
            .await?;
        query("UPDATE application SET monthly_budget_usd=$2 WHERE id=$1")
            .bind(t.f.id.0)
            .bind(monthly)
            .execute(pool)
            .await?;
        let run = t.lead_run();
        let mut req = request(run, 1);
        req.recovery_input = Some(2);
        let receipt = t.send(run, req).await?;
        // A 5xx after dispatch follows finish_error's empty-usage path.
        let result = settle_for_worker(
            pool,
            receipt,
            Observation::Usage {
                usage: &ModelCallUsage::default(),
                search: WebSearchUsage::default(),
                estimated_output: None,
                completion: Completion::default(),
                response: None,
            },
        )
        .await?;
        if let Some(limit) = expected {
            assert_eq!(result, Outcome::AllocationExceeded(limit));
            assert!(
                matches!(checkpoint(pool,run,request(run,2)).await?,Outcome::AllocationExceeded(d) if d==limit)
            );
        } else {
            assert!(matches!(result,Outcome::Applied(s) if s.estimated));
            assert!(matches!(
                checkpoint(pool, run, request(run, 2)).await?,
                Outcome::Applied(Checkpoint::Pending(_))
            ));
        }
        let view = resource_snapshot(pool, Reader::Actor(t.f.scope("tenant")), t.id, None)
            .await?
            .ok_or("missing root")?
            .resources
            .spend;
        assert_eq!(view.root.usd.to_bits(), 2_f64.to_bits());
        assert_eq!(view.root.estimated_usd.to_bits(), 2_f64.to_bits());
        assert_eq!(
            view.application_budget.map(|b| b.spent_usd),
            monthly.map(f64::from)
        );
        if let Some(limit) = expected {
            let reason = if limit == Dimension::Usd {
                LimitReason::Usd
            } else {
                LimitReason::ApplicationBudget
            };
            assert_eq!(park(pool, run, reason, None).await?, Parked::Parked);
            assert_eq!(
                patina_store::limit_waits::maintain(pool, Some(t.f.id), 1).await?,
                0
            );
        }
        assert!(matches!(t.observe(receipt,Some(0)).await?,Outcome::Applied(s) if !s.estimated));
        let exact = resource_snapshot(pool, Reader::Actor(t.f.scope("tenant")), t.id, None)
            .await?
            .ok_or("missing corrected root")?
            .resources
            .spend;
        assert_eq!(exact.root.estimated_usd.to_bits(), 0);
        assert_eq!(exact.root.usd.to_bits(), 1_f64.to_bits());
        if expected.is_some() {
            assert_eq!(
                patina_store::limit_waits::maintain(pool, Some(t.f.id), 1).await?,
                1
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn readiness_checks_allowed_api_key_models_under_a_usd_limit() -> TestResult {
    let f = Fixture::new(1, None).await?;
    crate::ledger::price_fixture(&f.pool).await?;
    query(
        "UPDATE profile_revision p SET allowed_models=ARRAY['gpt-4o','test-unpriced-override']
           FROM application_profile a WHERE (a.application_id,a.profile_id)=($1,$2)
           AND (p.profile_id,p.revision)=(a.profile_id,1)",
    )
    .bind(f.id.0)
    .bind(&f.profile.0)
    .execute(&f.pool)
    .await?;
    for capped in [false, true] {
        query("UPDATE application SET monthly_budget_usd=CASE WHEN $2 THEN 10 END WHERE id=$1")
            .bind(f.id.0)
            .bind(capped)
            .execute(&f.pool)
            .await?;
        let row = patina_store::admin::readiness::check(&f.pool)
            .await?
            .applications
            .into_iter()
            .find(|r| r.application_id == f.id)
            .ok_or("missing readiness result")?;
        let prices: Vec<_> = row
            .blockers
            .iter()
            .filter(|s| s.contains("unpriced API key"))
            .collect();
        assert_eq!(prices.len(), usize::from(capped));
        if capped {
            assert!(prices[0].contains("openai/test-unpriced-override"));
        }
    }
    Ok(())
}

#[tokio::test]
async fn unpriced_model_requires_a_price_only_under_a_usd_limit() -> TestResult {
    let f = Fixture::new(4, None).await?;
    let model = "no-such-price-for-this-test";
    query(
        "UPDATE profile_revision p SET settings=settings||$3,deadline_ms=120000 FROM application_profile a
         WHERE (a.application_id,a.profile_id)=($1,$2) AND (p.profile_id,p.revision)=(a.profile_id,1)",
    )
    .bind(f.id.0)
    .bind(&f.profile.0)
    .bind(json!({"model":model}))
    .execute(&f.pool)
    .await?;
    let session = f.session("tenant").await?;
    let input = json!({"kind":"text","text":"test"});
    let mut admission = f.admission(session, "unpriced", &[1; 32], &input);
    admission.deadline_ms = Some(120_000);
    patina_store::runs::accept_run(&f.pool, &admission).await?;
    let run = claim_parent(&f).await?;
    let mut req = request(run, 1);
    req.model = model;
    let Outcome::Applied(Checkpoint::Pending(d)) = checkpoint(&f.pool, run, req).await? else {
        return Err("missing decision".into());
    };
    for monthly in [true, false] {
        query("UPDATE application SET monthly_budget_usd=CASE WHEN $2 THEN 10 END WHERE id=$1")
            .bind(f.id.0)
            .bind(monthly)
            .execute(&f.pool)
            .await?;
        query("UPDATE execution_root SET max_usd=CASE WHEN NOT $3 THEN 10 END WHERE (application_id,id)=($1,$2)")
            .bind(f.id.0).bind(run.run_id.0).bind(monthly).execute(&f.pool).await?;
        assert!(matches!(
            authorize(&f.pool, &d).await?,
            Outcome::UnpricedModel
        ));
        assert!(
            ledger::charges(&f.pool, f.id, run.run_id.0)
                .await?
                .is_empty()
        );
    }
    query("UPDATE execution_root SET max_usd=NULL WHERE (application_id,id)=($1,$2)")
        .bind(f.id.0)
        .bind(run.run_id.0)
        .execute(&f.pool)
        .await?;
    let Outcome::Applied(receipt) = authorize(&f.pool, &d).await? else {
        return Err("uncapped request refused".into());
    };
    query("UPDATE application SET monthly_budget_usd=10 WHERE id=$1")
        .bind(f.id.0)
        .execute(&f.pool)
        .await?;
    assert_eq!(
        dispatch(&f.pool, run, receipt).await?,
        Outcome::UnpricedModel
    );
    query("UPDATE application SET monthly_budget_usd=NULL WHERE id=$1")
        .bind(f.id.0)
        .execute(&f.pool)
        .await?;
    assert_eq!(dispatch(&f.pool, run, receipt).await?, Outcome::Applied(()));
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
        Outcome::Applied(Settlement { estimated: false })
    );
    let grant = ResumeRunRequest {
        extra_usd: Some(1.0),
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
    let huge = request(a, 1);
    let first = t.send(a, huge).await?;
    let second = t.send(b, request(b, 1)).await?;
    let (first_result, second_result) =
        tokio::try_join!(t.observe(first, Some(59)), t.observe(second, Some(60)))?;
    assert_eq!(
        first_result,
        Outcome::Applied(Settlement { estimated: false })
    );
    assert_eq!(
        second_result,
        Outcome::Applied(Settlement { estimated: false })
    );
    let spend = resource_snapshot(pool, Reader::Actor(t.f.scope("tenant")), t.id, None)
        .await?
        .ok_or("missing root")?
        .resources
        .spend;
    assert_eq!(spend.overshoot_usd.to_bits(), 21_f64.to_bits());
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
            park(pool, run, LimitReason::Usd, None).await?,
            Parked::Parked
        );
    }
    let grant = |key, amount| {
        patina_store::limit_waits::resume_workflow_root(
            pool,
            t.f.scope("tenant"),
            WorkflowId(t.id),
            key,
            usd(amount),
        )
    };
    let queued = || {
        query_scalar::<_,i64>("SELECT count(*) FROM run WHERE (application_id,execution_root_id)=($1,$2) AND status='queued'").bind(t.f.id.0).bind(t.id).fetch_one(pool)
    };
    assert_eq!(
        grant("exact", 21).await?,
        Resume::WaitingOnUsd { replayed: false }
    );
    assert_eq!(
        grant("exact", 21).await?,
        Resume::WaitingOnUsd { replayed: true }
    );
    let view = resource_snapshot(pool, Reader::Actor(t.f.scope("tenant")), a.run_id.0, None)
        .await?
        .ok_or("missing attempt")?;
    assert_eq!(view.resources.spend.overshoot_usd.to_bits(), 0);
    assert_eq!(view.root_limit, Some(LimitReason::Usd));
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
    query(
        "INSERT INTO execution_allocation(application_id,root_id,node_id,dimension,mode)
           VALUES ($1,$2,$2,'model_attempts','unmetered')",
    )
    .bind(t.f.id.0)
    .bind(t.id)
    .execute(pool)
    .await?;
    let initial = resource_snapshot(pool, Reader::Actor(t.f.scope("tenant")), t.id, None)
        .await?
        .ok_or("missing root")?
        .resources
        .work;
    assert_eq!(
        initial.model_attempts_mode,
        patina_contracts::v1::CounterMode::Unmetered
    );
    assert_eq!(initial.used_model_attempts, Some(0));
    assert!(
        serde_json::to_value(initial)?
            .get("usedModelTurns")
            .is_none()
    );
    let idle = resource_snapshot(pool, Reader::Actor(t.f.scope("tenant")), t.id, Some(child))
        .await?
        .ok_or("missing delegate")?
        .resources
        .work;
    assert_eq!(idle.used_model_attempts, Some(0));
    assert_eq!(idle.used_model_turns, None);
    let rejected = t.send(root, delegated).await?;
    settle(pool, rejected, Observation::Rejected).await?;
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
    let view = resource_snapshot(pool, Reader::Actor(t.f.scope("tenant")), t.id, None)
        .await?
        .ok_or("missing view")?;
    assert_eq!(view.resources.work.used_model_attempts, Some(3));
    assert_eq!(view.resources.work.used_model_turns, Some(2));
    let node = resource_snapshot(pool, Reader::Actor(t.f.scope("tenant")), t.id, Some(child))
        .await?
        .ok_or("missing delegate")?
        .resources
        .work;
    assert_eq!(node.used_model_attempts, Some(2));
    assert_eq!(node.used_model_turns, Some(1));
    assert_eq!(view.resources.spend.root.usd.to_bits(), 15_f64.to_bits());
    Ok(())
}

#[tokio::test]
async fn shared_usd_ceiling_resumes_a_lone_child() -> TestResult {
    let t = Tree::new(Kind::Assignment).await?;
    let member = t.member_run().await?;
    let pool = &t.f.pool;
    let receipt = t.send(member, request(member, 1)).await?;

    assert_eq!(
        t.observe(receipt, Some(110)).await?,
        Outcome::Applied(Settlement { estimated: false })
    );
    assert_eq!(
        park(pool, member, LimitReason::Usd, None).await?,
        Parked::Parked
    );
    assert_eq!(t.top_up("grant", 20).await?, Resume::Accepted);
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
            park(pool, spending, LimitReason::Usd, None).await?,
            Parked::Parked
        );
        let empty = ResumeRunRequest {
            extra_usd: None,
            extra_model_calls: None,
        };
        assert_eq!(
            resume(
                pool,
                scope,
                root.run_id,
                "grant",
                ResumeRunRequest {
                    extra_usd: Some(10.0),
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
        Outcome::AllocationExceeded(Dimension::Usd)
    ));
    assert_eq!(
        park(pool, root, LimitReason::Usd, None).await?,
        Parked::Parked
    );
    assert_eq!(
        resume(
            pool,
            t.f.scope("tenant"),
            root.run_id,
            "grant",
            ResumeRunRequest {
                extra_usd: Some(5.0),
                extra_model_calls: None
            }
        )
        .await?,
        Resume::Accepted
    );
    assert_eq!(
        park(pool, member, LimitReason::Usd, None).await?,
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
        extra_usd: None,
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
    let view = resource_snapshot(pool, Reader::Actor(scope), t.id, None)
        .await?
        .ok_or("missing view")?;
    assert_eq!(view.resources.work.remaining_model_attempts, Some(1));
    assert_eq!(view.resources.spend.root.usd.to_bits(), 10_f64.to_bits());
    Ok(())
}

fn usd(amount: i32) -> ResumeRunRequest {
    ResumeRunRequest {
        extra_usd: Some(f64::from(amount)),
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
        )
        .await?
        .ok_or("missing view")?;
        assert_eq!(view.resources.spend.root.usd.to_bits(), 90_f64.to_bits());
        let last = self.send(root, request(root, 2)).await?;
        self.observe(last, Some(13)).await?;
        assert_eq!(
            park(&self.f.pool, root, LimitReason::Usd, None).await?,
            Parked::Parked
        );
        Ok(())
    }

    async fn top_up(&self, key: &str, amount: i32) -> TestResult<Resume> {
        Ok(resume(
            &self.f.pool,
            self.f.scope("tenant"),
            RunId(self.id),
            key,
            usd(amount),
        )
        .await?)
    }

    async fn balance(&self) -> TestResult<(i64, i64, i64, bool)> {
        Ok(sqlx::query_as(
            "SELECT e.max_usd::bigint, (execution_spend(e.application_id,e.id,e.id)#>>'{root,usd}')::bigint,
            (execution_spend(e.application_id,e.id,e.id)->>'overshootUsd')::bigint,
            r.status='waiting_mcp_task' AND r.limit_wait->>'reason'='usd'
            FROM execution_root e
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
    let view = resource_snapshot(&t.f.pool, Reader::Actor(t.f.scope("tenant")), t.id, None)
        .await?
        .ok_or("missing root")?;
    assert_eq!(view.resources.spend.max_usd, Some(150.0));
    assert_eq!(view.resources.spend.root.usd.to_bits(), 104_f64.to_bits());
    assert!(view.exhaustion.is_none());
    let queued:i64=query_scalar("SELECT count(*) FROM run_event WHERE (application_id,run_id)=($1,$2) AND payload->>'status'='queued'").bind(t.f.id.0).bind(t.id).fetch_one(&t.f.pool).await?;
    assert_eq!(queued, 1);
    Ok(())
}

#[tokio::test]
async fn shared_budget_partial_payoff_commits_three_and_keeps_the_wait() -> TestResult {
    let t = Tree::new(Kind::Assignment).await?;
    t.overspend_four().await?;
    assert_eq!(t.balance().await?, (100, 104, 4, true));
    assert_eq!(
        t.top_up("partial", 3).await?,
        Resume::WaitingOnUsd { replayed: false }
    );
    assert_eq!(t.balance().await?, (103, 104, 1, true));
    let detail = patina_store::admin::runs::find_run_detail(&t.f.pool, RunId(t.id))
        .await?
        .ok_or("missing admin run")?;
    assert_eq!(
        detail.run.limit_wait.map(|wait| wait.0.reason),
        Some(LimitReason::Usd)
    );
    let view = resource_snapshot(&t.f.pool, Reader::Actor(t.f.scope("tenant")), t.id, None)
        .await?
        .ok_or("missing root")?;
    assert_eq!(view.resources.spend.max_usd, Some(103.0));
    assert_eq!(
        view.resources.spend.overshoot_usd.to_bits(),
        1_f64.to_bits()
    );
    assert_eq!(view.root_limit, Some(LimitReason::Usd));
    Ok(())
}

#[tokio::test]
async fn shared_budget_partial_payoff_replays_without_paying_twice() -> TestResult {
    let t = Tree::new(Kind::Assignment).await?;
    t.overspend_four().await?;
    let (first, second) = tokio::try_join!(t.top_up("partial", 3), t.top_up("partial", 3))?;
    assert!(matches!(
        (first, second),
        (
            Resume::WaitingOnUsd { replayed: false },
            Resume::WaitingOnUsd { replayed: true }
        ) | (
            Resume::WaitingOnUsd { replayed: true },
            Resume::WaitingOnUsd { replayed: false }
        )
    ));
    assert_eq!(t.balance().await?, (103, 104, 1, true));
    assert_eq!(t.top_up("partial", 4).await?, Resume::IdempotencyConflict);
    assert_eq!(t.top_up("more", 5).await?, Resume::Accepted);
    assert_eq!(
        t.top_up("partial", 3).await?,
        Resume::WaitingOnUsd { replayed: true }
    );
    assert_eq!(t.balance().await?, (108, 104, 0, false));
    Ok(())
}

#[tokio::test]
async fn monthly_budget_blocks_authorized_dispatch_and_new_children_at_equality() -> TestResult {
    let t = Tree::new(Kind::Assignment).await?;
    let pool = &t.f.pool;
    let root = t.lead_run();
    query("UPDATE application SET monthly_budget_usd=7 WHERE id=$1")
        .bind(t.f.id.0)
        .execute(pool)
        .await?;
    let sent = t.send(root, request(root, 1)).await?;
    assert_eq!(dispatch(pool, root, sent).await?, Outcome::Replayed(()));
    let Outcome::Applied(Checkpoint::Pending(d)) = checkpoint(pool, root, request(root, 2)).await?
    else {
        return Err("missing decision".into());
    };
    let Outcome::Applied(unsent) = authorize(pool, &d).await? else {
        return Err("missing receipt".into());
    };
    t.observe(sent, Some(6)).await?;
    assert_eq!(
        dispatch(pool, root, unsent).await?,
        Outcome::AllocationExceeded(Dimension::ApplicationBudget)
    );
    assert_eq!(
        t.submit(t.parent, &[t.request(0)]).await?,
        Outcome::AllocationExceeded(Dimension::ApplicationBudget)
    );
    let payload: serde_json::Value = query_scalar(
        "SELECT payload FROM run_event WHERE (application_id,run_id,type)=($1,$2,'spend.updated')",
    )
    .bind(t.f.id.0)
    .bind(t.id)
    .fetch_one(pool)
    .await?;
    assert_eq!(payload["spend"]["root"]["usd"].as_f64(), Some(7.0));
    assert_eq!(
        payload["spend"]["applicationBudget"]["spentUsd"].as_f64(),
        Some(7.0)
    );
    assert_eq!(
        payload["spend"]["applicationBudget"]["monthlyBudgetUsd"].as_f64(),
        Some(7.0)
    );
    assert_eq!(
        payload["spend"]["node"]["tokens"]["apiKey"]["inputTokens"],
        6
    );
    query("UPDATE application SET monthly_budget_usd=8 WHERE id=$1")
        .bind(t.f.id.0)
        .execute(pool)
        .await?;
    assert_eq!(dispatch(pool, root, unsent).await?, Outcome::Applied(()));
    Ok(())
}

#[tokio::test]
async fn shared_root_records_subscription_tokens_without_usd() -> TestResult {
    let t = Tree::new(Kind::Assignment).await?;
    let pool = &t.f.pool;
    let run = t.lead_run();
    let call = t.send(run, request(run, 1)).await?;
    // Exercise the persisted credential classification independently of provider selection.
    query("UPDATE operator_model_call SET credential_kind='subscription',catalog_prices=NULL,price_revision_id=NULL
          WHERE (application_id,execution_charge_id)=($1,$2)").bind(t.f.id.0).bind(call.id()).execute(pool).await?;
    assert!(matches!(t.observe(call, None).await?, Outcome::Applied(s) if s.estimated));
    let provisional = resource_snapshot(pool, Reader::Actor(t.f.scope("tenant")), t.id, None)
        .await?
        .ok_or("missing root")?
        .resources
        .spend
        .root;
    assert_eq!(provisional.usd.to_bits(), 0);
    assert_eq!(provisional.estimated_usd.to_bits(), 0);
    assert!(matches!(
        t.observe(call, Some(13)).await?,
        Outcome::Applied(_)
    ));
    let view = resource_snapshot(pool, Reader::Actor(t.f.scope("tenant")), t.id, None)
        .await?
        .ok_or("missing root")?;
    for total in [view.resources.spend.root, view.resources.spend.node] {
        let tokens = total.tokens.subscription.ok_or("missing subscription")?;
        assert_eq!((tokens.input_tokens, tokens.output_tokens), (13, 1));
        assert!(total.tokens.api_key.is_none());
        assert_eq!(total.usd.to_bits(), 0);
    }
    Ok(())
}

#[tokio::test]
async fn application_wait_rechecks_the_budget_before_waking() -> TestResult {
    use patina_store::limit_waits::maintain;
    let t = Tree::new(Kind::Assignment).await?;
    let pool = &t.f.pool;
    let root = t.lead_run();
    let receipt = t.send(root, request(root, 1)).await?;
    query("UPDATE application SET monthly_budget_usd=1 WHERE id=$1")
        .bind(t.f.id.0)
        .execute(pool)
        .await?;
    t.observe(receipt, Some(5)).await?;
    assert_eq!(
        park(pool, root, LimitReason::ApplicationBudget, None).await?,
        Parked::Parked
    );
    assert_eq!(maintain(pool, Some(t.f.id), 10).await?, 0);
    assert_eq!(t.top_up("run-only", 10).await?, Resume::Conflict);
    query("UPDATE application SET monthly_budget_usd=7 WHERE id=$1")
        .bind(t.f.id.0)
        .execute(pool)
        .await?;
    assert_eq!(maintain(pool, Some(t.f.id), 10).await?, 1);
    assert_eq!(maintain(pool, Some(t.f.id), 10).await?, 0);
    let ready: bool = query_scalar(
        "SELECT status='queued' AND limit_wait IS NULL FROM run WHERE (application_id,id)=($1,$2)",
    )
    .bind(t.f.id.0)
    .bind(t.id)
    .fetch_one(pool)
    .await?;
    assert!(ready);
    Ok(())
}
