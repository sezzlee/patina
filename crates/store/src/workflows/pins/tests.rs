use super::Pins;
use crate::{
    catalog::{self, AgentRole, CatalogError, Publication, Publisher, Refusal},
    sessions::{self, ActorScope, CreateSessionOutcome},
    workflows::{SubmitWorkflowOutcome, submit_workflow},
};
use patina_contracts::{ApplicationId, v1::CatalogVersion};
use serde_json::{Value, json};
use sqlx::{PgPool, query, query_scalar};
use uuid::Uuid;

mod nested;
use nested::nested_fleet;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

struct Fixture {
    pool: PgPool,
    app: ApplicationId,
    profile: String,
}

impl Fixture {
    async fn new() -> TestResult<Self> {
        let url = std::env::var("TEST_DATABASE_URL")?;
        let pool = crate::connect(&url)
            .await
            .map_err(|_| "test database unavailable")?;
        crate::migrate(&pool).await?;
        let profile = format!("pin-{}", Uuid::now_v7());
        let mut tx = pool.begin().await?;
        let app = ApplicationId(
            query_scalar(
                "INSERT INTO application(name,max_active_runs,execution_policy_version)
             VALUES($1,4,'root-ledger-v2') RETURNING id",
            )
            .bind(&profile)
            .fetch_one(&mut *tx)
            .await?,
        );
        query("INSERT INTO profile(id,display_name) VALUES($1,$1)")
            .bind(&profile)
            .execute(&mut *tx)
            .await?;
        query("INSERT INTO profile_revision(profile_id,revision,adapter_kind,adapter,capabilities,settings,deadline_ms,max_output_tokens)
               SELECT $1,n,'agent','patina','{\"tools\":true}','{\"model\":\"fixture\",\"callModels\":[\"fixture\"]}',60000,128
               FROM generate_series(1,2) n")
            .bind(&profile).execute(&mut *tx).await?;
        query("INSERT INTO application_profile(application_id,profile_id) VALUES($1,$2)")
            .bind(app.0)
            .bind(&profile)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(Self { pool, app, profile })
    }

    fn scope(&self) -> ActorScope<'_> {
        ActorScope {
            application_id: self.app,
            tenant_id: "tenant",
            actor_id: "actor",
        }
    }

    fn agent(&self, calls: &[Value]) -> Value {
        json!({"type":"inline","definition":{"formatVersion":1,"profile":{"id":self.profile,"revision":1},
            "tools":{"workflows":calls}}})
    }

    async fn register(&self) -> TestResult<crate::execution::WorkerRegistration> {
        let worker = crate::execution::WorkerRegistration {
            instance_id: Uuid::now_v7(),
            slots: 1,
            provider_key_id: None,
            subscriptions_resolved: false,
        };
        worker.heartbeat(&self.pool, 120_000).await?;
        Ok(worker)
    }

    async fn marked(&self, root: Uuid) -> TestResult<bool> {
        Ok(query_scalar(
            "SELECT requires_nested_workflow IS TRUE FROM execution_root
             WHERE (application_id,id)=($1,$2)",
        )
        .bind(self.app.0)
        .bind(root)
        .fetch_one(&self.pool)
        .await?)
    }

    async fn publish(
        &self,
        name: &str,
        kind: &str,
        selector: &Value,
    ) -> Result<CatalogVersion, CatalogError> {
        let create = serde_json::from_value(json!({"name":name,"displayName":name,
            "body":{"kind":kind,"definition":selector["definition"]}}))?;
        catalog::publish(
            &self.pool,
            self.app,
            name,
            Publisher::Operator,
            Publication::Create(create),
        )
        .await
    }
}

fn workflow(root: &Value) -> Value {
    json!({"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},"root":root}})
}

fn constant(id: &str) -> Value {
    workflow(&json!({"kind":"value","id":id,"value":{"kind":"literal","value":42}}))
}

fn step(id: &str, agent: &Value) -> Value {
    json!({"kind":"agent","id":id,"prompt":["go"],"agent":agent})
}

#[tokio::test]
async fn workflow_step_pins_its_own_workflow_targets() -> TestResult {
    let f = Fixture::new().await?;
    let v = f.publish("first", "workflow", &constant("one")).await?;
    let first = json!({"type":"catalog","id":v.entry_id,"version":1});
    let agent = f
        .publish("caller", "agent", &f.agent(&[first, constant("two")]))
        .await?;
    let caller = json!({"type":"catalog","id":agent.entry_id,"version":1});
    let selector = serde_json::from_value(workflow(&step("review", &caller)))?;
    let mut tx = f.pool.begin().await?;
    let plan = catalog::resolve_workflow(&mut tx, f.app, &selector).await?;
    let manifest: Value =
        query_scalar("SELECT manifest FROM execution_snapshot WHERE application_id=$1 AND id=$2")
            .bind(f.app.0)
            .bind(plan.id)
            .fetch_one(&mut *tx)
            .await?;
    let pins = &manifest["stepWorkflows"][manifest["root"]["digest"].as_str().unwrap()]["review"];
    assert_eq!(
        pins[0]["identity"],
        json!({"type":"catalog","id":v.entry_id,"version":1,"digest":v.digest})
    );
    assert_eq!(pins[1]["name"], "two");
    assert_eq!(
        plan.targets["review"],
        json!({"kind":"agent","agent":{"type":"catalog","id":agent.entry_id,"version":1,"digest":agent.digest},
        "profile":{"id":f.profile,"revision":1}})
    );
    assert!(query_scalar::<_,bool>("SELECT EXISTS(SELECT FROM execution_snapshot_definition WHERE application_id=$1 AND snapshot_id=$2 AND kind='workflow' AND digest=$3)")
        .bind(f.app.0).bind(plan.id).bind(v.digest).fetch_one(&mut *tx).await?);
    Ok(())
}

#[tokio::test]
async fn team_member_pins_its_own_workflow_targets() -> TestResult {
    let f = Fixture::new().await?;
    let mut tx = f.pool.begin().await?;
    for name in ["lead", "member"] {
        let selector = serde_json::from_value(f.agent(&[constant(name)]))?;
        let CreateSessionOutcome::Created(session) =
            sessions::pin_session(&mut tx, f.scope(), &selector, None, AgentRole::TeamMember)
                .await?
        else {
            return Err("member session refused".into());
        };
        let targets: Value = query_scalar("SELECT x.manifest->'targets' FROM session s JOIN execution_snapshot x
              ON (x.application_id,x.id)=(s.application_id,s.snapshot_id) WHERE s.application_id=$1 AND s.id=$2")
            .bind(f.app.0).bind(session.id.0).fetch_one(&mut *tx).await?;
        assert_eq!(targets.as_array().unwrap().len(), 1);
        assert_eq!(targets[0]["name"], name);
    }
    Ok(())
}

#[tokio::test]
async fn sibling_reference_does_not_resolve_through_another_callers_targets() -> TestResult {
    let f = Fixture::new().await?;
    let left = step("left", &f.agent(&[constant("one")]));
    let right = step("right", &f.agent(&[constant("two")]));
    let outer = workflow(&json!({"kind":"parallel","id":"pair","branches":[left,right]}));
    let mut tx = f.pool.begin().await?;
    let selector = serde_json::from_value(f.agent(&[outer]))?;
    let plan = catalog::resolve_agent(&mut tx, f.app, &selector, AgentRole::Root).await?;
    let manifest: Value =
        query_scalar("SELECT manifest FROM execution_snapshot WHERE application_id=$1 AND id=$2")
            .bind(f.app.0)
            .bind(plan.id)
            .fetch_one(&mut *tx)
            .await?;
    let enclosing = manifest["targets"][0]["digest"].as_str().unwrap();
    let callers = &manifest["stepWorkflows"][enclosing];
    let pins = |node: &str| Pins {
        snapshot: plan.id,
        nested: true,
        snapshot_digest: String::new(),
        policy: None,
        node_id: Some(node.into()),
        targets: callers.clone(),
    };
    let (_, left) = pins("left").into_targets().unwrap();
    let digest = left[0]["digest"].as_str().unwrap();
    assert_eq!(
        pins("left").resolve(plan.id, 0, digest).unwrap().target["name"],
        "one"
    );
    assert!(pins("right").resolve(plan.id, 0, digest).is_none());
    assert!(pins("left").resolve(plan.id, 0, enclosing).is_none());
    assert!(pins("missing").into_targets().is_none());
    assert!(pins("left").resolve(plan.id, -1, digest).is_none());
    assert!(pins("left").resolve(Uuid::now_v7(), 0, digest).is_none());
    Ok(())
}

#[tokio::test]
async fn split_child_with_workflow_tools_is_still_refused() -> TestResult {
    let f = Fixture::new().await?;
    let child = f
        .publish("child", "agent", &f.agent(&[constant("quote")]))
        .await?;
    let mut parent = f.agent(&[])["definition"].clone();
    parent["tools"]["children"] =
        json!([{"id":child.entry_id,"version":1,"name":"child","purpose":"quote"}]);
    let validation = catalog::validate(
        &f.pool,
        f.app,
        serde_json::from_value(json!({"kind":"agent","definition":parent}))?,
    )
    .await?;
    assert!(
        validation
            .issues
            .iter()
            .any(|i| i.path == "/definition/tools/children/0"
                && i.message == "Nested agents cannot call workflows.")
    );
    Ok(())
}

#[tokio::test]
async fn nested_step_publication_and_admission_require_a_ready_fleet() -> TestResult {
    let f = Fixture::new().await?;
    nested_fleet::run(f.pool.clone(), f.app.0, None, async move {
        let worker = f.register().await?;
        let old = f.register().await?;
        let nested = workflow(&step("caller", &f.agent(&[constant("inner")])));
        let body = json!({"kind":"workflow","definition":nested["definition"]});
        let now = chrono::Utc::now();
        let deadline = (now + chrono::Duration::minutes(5))
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let mut request = json!({
            "definition":nested, "input":{}, "deadlineAt":deadline,
            "limits":{"maxAttempts":1,"maxParallel":1,"maxInvocations":10},
        });
        query(
            "UPDATE worker_registration
               SET adapters=adapters #- '{patina,nestedWorkflowVersion}', draining=true
               WHERE instance_id=$1",
        )
        .bind(old.instance_id)
        .execute(&f.pool)
        .await?;
        let report = catalog::validate(&f.pool, f.app, serde_json::from_value(body.clone())?).await;
        let publication = f.publish("outer", "workflow", &nested).await;
        let refused = submit_workflow(
            &f.pool,
            f.scope(),
            "nested",
            &serde_json::from_value(request.clone())?,
            now,
        )
        .await;
        old.expire(&f.pool).await?;
        let report = report?;
        assert!(!report.valid);
        assert!(matches!(
            report.issues[0].code,
            patina_contracts::v1::ErrorCode::Unavailable
        ));
        assert!(matches!(
            publication,
            Err(CatalogError::Refused(Refusal::WorkersUpdating))
        ));
        assert!(matches!(
            refused?,
            SubmitWorkflowOutcome::Catalog(Refusal::WorkersUpdating)
        ));
        let snapshots: i64 =
            query_scalar("SELECT count(*) FROM execution_snapshot WHERE application_id=$1")
                .bind(f.app.0)
                .fetch_one(&f.pool)
                .await?;
        assert_eq!(snapshots, 0);

        assert!(
            catalog::validate(&f.pool, f.app, serde_json::from_value(body)?)
                .await?
                .valid
        );
        let published = f.publish("outer", "workflow", &nested).await?;
        request["definition"] = json!({"type":"catalog","id":published.entry_id,"version":1});
        let request = serde_json::from_value(request)?;
        let SubmitWorkflowOutcome::Accepted(outer) =
            submit_workflow(&f.pool, f.scope(), "nested", &request, now).await?
        else {
            return Err("nested workflow refused".into());
        };
        assert!(f.marked(outer.id.0).await?);
        crate::workflows::cancel_workflow(&f.pool, f.scope(), outer.id).await?;
        crate::workflows::advance_due_workflows(
            &f.pool,
            Some(f.app),
            chrono::Utc::now(),
            10,
            std::time::Duration::ZERO,
        )
        .await?;
        crate::ledger::drain(&f.pool, f.scope(), outer.id.0).await?;
        worker.expire(&f.pool).await?;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn aggregate_workflow_limit_reports_the_first_excess_selector() -> TestResult {
    let f = Fixture::new().await?;
    let agent = f.agent(&vec![constant("same"); 128]);
    let plan = workflow(
        &json!({"kind":"parallel","id":"pair","branches":[step("a",&agent),step("b",&agent)]}),
    );
    let body = serde_json::from_value(json!({"kind":"workflow","definition":plan["definition"]}))?;
    let report = catalog::validate(&f.pool, f.app, body).await?;
    assert!(!report.valid);
    assert!(report.issues.iter().any(|i| i.path
        == "/definition/root/branches/1/agent/definition/tools/workflows/127"
        && i.message.contains("255")));
    Ok(())
}

#[tokio::test]
async fn readiness_checks_nested_effective_authority() -> TestResult {
    let f = Fixture::new().await?;
    f.register().await?;
    let leaf = f.publish("leaf", "agent", &f.agent(&[])).await?;
    let inner = f
        .publish(
            "inner",
            "workflow",
            &workflow(&step(
                "finish",
                &json!({"type":"catalog","id":leaf.entry_id,"version":1}),
            )),
        )
        .await?;
    let mut middle = f.agent(&[json!({"type":"catalog","id":inner.entry_id,"version":1})]);
    middle["definition"]["profile"]["revision"] = json!(2);
    let caller = f.publish("middle", "agent", &middle).await?;
    let outer = f
        .publish(
            "outer",
            "workflow",
            &workflow(&step(
                "review",
                &json!({"type":"catalog","id":caller.entry_id,"version":1}),
            )),
        )
        .await?;
    f.publish(
        "root",
        "agent",
        &f.agent(&[json!({"type":"catalog","id":outer.entry_id,"version":1})]),
    )
    .await?;
    let mut tx = f.pool.begin().await?;
    for (revision, rights, blocked) in [
        (2, json!([inner.digest, leaf.digest]), true),
        (1, json!([outer.digest, caller.digest, inner.digest]), true),
        (
            1,
            json!([outer.digest, caller.digest, inner.digest, leaf.digest]),
            false,
        ),
    ] {
        query("UPDATE profile_revision p SET settings=jsonb_set(settings,'{callTargets}',$4)
           FROM application_profile ap WHERE ap.application_id=$1 AND p.profile_id=ap.profile_id AND p.profile_id=$2 AND p.revision=$3")
            .bind(f.app.0).bind(&f.profile).bind(revision).bind(rights).execute(&mut *tx).await?;
        if revision == 2 {
            continue;
        }
        let mut problems = vec![];
        crate::ledger::authority::readiness::targets(&mut tx, f.app, &mut problems).await?;
        assert_eq!(
            problems
                .iter()
                .any(|message| message.contains("Catalog agent root")
                    && message.contains("revision 2")
                    && message.contains("finish")),
            blocked,
            "{problems:?}"
        );
        if !blocked {
            assert!(problems.is_empty(), "{problems:?}");
        }
    }
    Ok(())
}

async fn lookup_workflow() -> TestResult<(Fixture, Value, Value)> {
    let f = Fixture::new().await?;
    query("UPDATE application SET tool_gateway_name='fixture',tool_gateway_url='https://gateway.example/mcp' WHERE id=$1")
        .bind(f.app.0).execute(&f.pool).await?;
    let schema = json!({"type":"object","additionalProperties":false});
    query("WITH server AS (INSERT INTO mcp_server_policy(application_id,registration_generation)
              SELECT id,gateway_registration_generation FROM application WHERE id=$1 RETURNING application_id)
           INSERT INTO mcp_tool_policy(application_id,original_name,definition,enabled)
              SELECT application_id,'Lookup',$2,true FROM server")
        .bind(f.app.0).bind(json!({"readOnly":true,"inputSchema":schema})).execute(&f.pool).await?;
    let lookup = workflow(
        &json!({"kind":"tool","id":"lookup","target":{"source":"gateway","name":"Lookup"},
        "arguments":{"kind":"input","path":[]},"outputSchema":{},"timeoutMs":5000,"maxOutputBytes":1024}),
    );
    Ok((f, lookup, schema))
}

#[tokio::test]
async fn nested_inline_gateway_is_completed_before_the_enclosing_workflow_is_pinned() -> TestResult
{
    let (f, lookup, schema) = lookup_workflow().await?;
    f.register().await?;
    let outer = workflow(&step("caller", &f.agent(&[lookup])));
    let published = f.publish("outer", "workflow", &outer).await?;
    let body = serde_json::to_value(published.body)?;
    let target = &body["definition"]["root"]["agent"]["definition"]["tools"]["workflows"][0]["definition"]
        ["root"]["target"];
    assert_eq!(target["inputSchema"], schema);
    assert_eq!(target["effect"], "read");
    assert!(target["schemaDigest"].is_string());
    let selector =
        serde_json::from_value(json!({"type":"catalog","id":published.entry_id,"version":1}))?;
    let mut tx = f.pool.begin().await?;
    let pin = catalog::resolve_workflow(&mut tx, f.app, &selector).await?;
    assert_eq!(
        serde_json::to_value(pin.identity)?["digest"],
        published.digest
    );
    Ok(())
}

#[tokio::test]
async fn gateway_publish_and_readiness_inherit_enabled_tools_and_honor_empty_lists() -> TestResult {
    let (f, lookup, _) = lookup_workflow().await?;

    let flow = f.publish("lookup", "workflow", &lookup).await?;
    query("UPDATE profile_revision SET settings=jsonb_set(settings,'{callTargets}',$2) WHERE profile_id=$1")
        .bind(&f.profile).bind(json!([flow.digest])).execute(&f.pool).await?;
    let mut agent = f.agent(&[json!({"type":"catalog","id":flow.entry_id,"version":1})]);
    f.publish("inherit", "agent", &agent).await?;
    agent["definition"]["tools"]["gateway"] = json!(["Lookup"]);
    f.publish("named", "agent", &agent).await?;
    agent["definition"]["tools"]["gateway"] = json!([]);
    f.publish("empty", "agent", &agent).await?;
    let mut tx = f.pool.begin().await?;
    let mut problems = vec![];
    crate::ledger::authority::readiness::targets(&mut tx, f.app, &mut problems).await?;
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert!(
        problems[0].contains("Catalog agent empty") && problems[0].contains("gateway step lookup"),
        "{problems:?}"
    );
    tx.rollback().await?;
    query("UPDATE profile_revision SET settings=settings||$2 WHERE profile_id=$1")
        .bind(&f.profile)
        .bind(json!({"toolPolicy":{"gateway":{"mode":"allowlist","tools":[]}}}))
        .execute(&f.pool)
        .await?;
    agent["definition"]["tools"]["gateway"] = json!(["Lookup"]);
    assert!(matches!(
        f.publish("excluded", "agent", &agent).await,
        Err(CatalogError::Refused(_))
    ));
    Ok(())
}
