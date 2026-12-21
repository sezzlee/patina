use super::*;
use patina_store::{
    catalog::{Publication, Publisher, publish},
    execution::{self, Finished, RunFence, WorkerRegistration},
    ledger::{
        self,
        plans::{self, Change},
    },
    sessions::ActorScope,
};

#[path = "../../../../crates/store/tests/common/nested_fleet.rs"]
mod fleet;

fn scope(f: &Fixture) -> ActorScope<'static> {
    ActorScope {
        application_id: ApplicationId(f.app),
        tenant_id: TENANT,
        actor_id: ACTOR,
    }
}

async fn claim(f: &Fixture) -> TestResult<RunFence> {
    let worker = WorkerRegistration {
        instance_id: Uuid::now_v7(),
        slots: 4,
        provider_key_id: None,
        subscriptions_resolved: false,
    };
    worker.heartbeat(&f.pool, 120_000).await?;
    let claim = execution::claim_run(
        &f.pool,
        &worker,
        Some(ApplicationId(f.app)),
        120_000,
        120_000,
    )
    .await;
    worker.expire(&f.pool).await?;
    Ok(claim?.ok_or("missing owner")?.fence)
}

async fn create_tree(f: &Fixture) -> TestResult<RunFence> {
    let mut tools = json!({});
    let mut targets = vec![];
    for name in ["leaf", "reader"] {
        let entry=publish(&f.pool,ApplicationId(f.app),name,Publisher::Operator,
            Publication::Create(serde_json::from_value(json!({
                "name":name,"displayName":name,"body":{"kind":"agent","definition":{
                    "formatVersion":1,"profile":{"id":f.profile,"revision":1},"model":"fixture","role":name,"tools":tools
                }}
            }))?)).await?;
        targets.push(entry.digest);
        tools = json!({"planning":true,"children":[{"name":"reader","purpose":"Review","id":entry.entry_id,"version":entry.version}]});
    }
    query("UPDATE profile_revision p SET settings=settings||$2,deadline_ms=120000
          FROM application_profile a WHERE (a.application_id,a.profile_id)=($3,$1)
          AND p.profile_id=a.profile_id AND p.revision=1")
        .bind(&f.profile).bind(json!({"planning":true,"split":true,"callTargets":targets,"callModels":["fixture"],"modelTiers":{"fixture":1}}))
        .bind(f.app)
        .execute(&f.pool).await?;
    let session = f.agent(json!({"tools":tools})).await?;
    let run = f
        .submit(session.id("id"), "plan", "", prompt("private owner input"))
        .await?;
    assert_eq!(run.status, StatusCode::ACCEPTED, "{}", run.json);
    let owner = claim(f).await?;
    assert_eq!(owner.run_id.0.to_string(), run.id("runId"));
    Ok(owner)
}

async fn amend(f: &Fixture, owner: RunFence, base: i64, text: &str) -> TestResult<Uuid> {
    let mut tx = f.pool.begin().await?;
    let result=plans::write(&mut tx,scope(f),owner,Change{
        operation_key:Uuid::now_v7(),base_revision:base,started_stages:0,snapshot_id:None,
        remaining:serde_json::from_value(json!({"formatVersion":1,"stages":[{"id":"research","tasks":[{"id":"read","agent":"reader","task":text}]}]}))?,
    }).await?;
    let plans::Outcome::Applied(receipt) = result else {
        return Err(format!("plan refused: {result:?}").into());
    };
    tx.commit().await?;
    Ok(receipt.plan_id)
}

async fn check_scope(f: &Fixture, root: Uuid, plan: Uuid) -> TestResult {
    let (_, foreign) = application(&f.pool).await?;
    for suffix in [
        String::new(),
        format!("/{plan}"),
        format!("/{plan}/revisions"),
        format!("/{plan}/revisions/1"),
    ] {
        let path = format!("/v1/executions/{root}/plans{suffix}");
        for (key, tenant, actor) in [
            (&foreign, TENANT, ACTOR),
            (&f.key, "elsewhere", ACTOR),
            (&f.key, TENANT, "elsewhere"),
        ] {
            let reply = call(
                &f.router,
                Request::get(&path)
                    .header("authorization", format!("Bearer {key}"))
                    .header("patina-tenant", tenant)
                    .header("patina-actor", actor),
                None,
            )
            .await?;
            reply.assert_error(
                StatusCode::NOT_FOUND,
                "not_found",
                "The execution, plan or revision was not found.",
            );
        }
        assert_eq!(
            call(&f.router, Request::get(&path), None).await?.status,
            StatusCode::UNAUTHORIZED
        );
    }
    Ok(())
}

async fn check_operator(f: &Fixture, root: Uuid, plan: Uuid, child: Uuid) -> TestResult {
    let router = patina_api::router_with_admin(
        f.pool.clone(),
        std::time::Duration::from_millis(500),
        Some("plan-admin-test-key"),
    );
    let path = format!("/admin/v1/applications/{}/executions/{root}/plans", f.app);
    let admin = async |path: &str| {
        call(
            &router,
            Request::get(path).header("authorization", "Bearer plan-admin-test-key"),
            None,
        )
        .await
    };
    let detail = admin(&format!("{path}/{plan}")).await?;
    assert_eq!(detail.status, StatusCode::OK, "{}", detail.json);
    assert_eq!(detail.json["history"][1]["steps"][0]["change"], "changed");
    assert_eq!(
        detail.json["progress"]["attempts"][0]["childNodeId"],
        json!(child)
    );
    let run = admin(&format!("/admin/v1/runs/{child}")).await?;
    assert_eq!(run.status, StatusCode::OK);
    assert_eq!(run.json["input"], Value::Null);
    for response in [admin(&path).await?, detail] {
        assert_eq!(response.headers["cache-control"], "no-store");
        for hidden in [
            "private",
            "credential",
            "permissions",
            "instructions",
            "callTargets",
        ] {
            assert!(!response.json.to_string().contains(hidden), "{hidden}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn execution_plan_reads_scope_paginate_and_redact_operator_history() -> TestResult {
    let f = Fixture::new().await?;
    fleet::run(f.pool.clone(), f.app, None, async move {
        let owner = create_tree(&f).await?;
        let root = owner.run_id.0;
        let plan = amend(&f, owner, 0, "private original").await?;
        assert_eq!(amend(&f, owner, 1, "private replacement").await?, plan);
        let mut tx = f.pool.begin().await?;
        assert!(matches!(
            plans::start(&mut tx, scope(&f), owner, 2, "research").await?,
            ledger::Outcome::Applied(_)
        ));
        tx.commit().await?;
        let child = claim(&f).await?;
        let other = amend(&f, child, 0, "private child").await?;
        check_scope(&f, root, plan).await?;
        check_operator(&f, root, plan, child.run_id.0).await?;
        let get = async |suffix: &str| {
            call(
                &f.router,
                f.request("GET", &format!("/v1/executions/{root}/plans{suffix}")),
                None,
            )
            .await
        };
        let first = get("?limit=1").await?;
        assert_eq!(first.headers["cache-control"], "no-store");
        let mut ids = [plan, other];
        ids.sort();
        assert_eq!(first.json["nextAfter"], json!(ids[0]));
        assert_eq!(first.json["plans"][0]["planId"], json!(ids[0]));
        let second = get(&format!("?after={}&limit=1", ids[0])).await?;
        assert_eq!(second.json["plans"][0]["planId"], json!(ids[1]));
        assert_eq!(second.json["nextAfter"], Value::Null);
        let detail = get(&format!("/{plan}")).await?;
        assert_eq!(
            detail.json["revision"]["stages"][0]["tasks"][0]["task"],
            "private replacement"
        );
        assert_eq!(detail.json["progress"]["attempts"][0]["startedRevision"], 2);
        assert!(!detail.json.to_string().contains("credential"));
        let history = format!("/{plan}/revisions");
        let page = get(&format!("{history}?limit=1")).await?;
        assert_eq!(page.json["nextAfter"], 1);
        assert_eq!(page.json["revisions"][0]["revision"], 1);
        let last = get(&format!("{history}?after=1&limit=1")).await?;
        assert_eq!(last.json["revisions"][0]["revision"], 2);
        assert_eq!(last.json["nextAfter"], Value::Null);
        assert_eq!(
            get(&format!("{history}/1")).await?.json["stages"][0]["tasks"][0]["task"],
            "private original"
        );
        assert_eq!(
            get(&format!("{history}/3")).await?.status,
            StatusCode::NOT_FOUND
        );
        for suffix in [
            "?after=bad".into(),
            "?limit=0".into(),
            format!("{history}?limit=101"),
            format!("{history}?after=-1"),
            format!("{history}/0"),
        ] {
            let error = get(&suffix).await?;
            assert_eq!(error.status, StatusCode::BAD_REQUEST);
            assert_eq!(error.json["code"], "invalid_request");
        }
        execution::finish_run(&f.pool, child, Finished::Cancelled).await?;
        ledger::drain(&f.pool, scope(&f), root).await?;
        execution::finish_run(&f.pool, owner, Finished::Cancelled).await?;
        let mut tx = f.pool.begin().await?;
        ledger::close_root(&mut tx, scope(&f), root).await?;
        tx.commit().await?;
        Ok(())
    })
    .await
}

#[path = "plans/publication.rs"]
mod publication;
