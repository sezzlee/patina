use super::*;

use crate::tests::tool_calls::turn;
use patina_store::{
    catalog::{Publication, Publisher, publish},
    sessions::{CreateSessionOutcome, create_agent_session},
    workflows::advance_due_workflows,
};

mod cancellation;
mod delivery;
mod discovery;
mod members;
mod recursion;
mod refusals;
mod revocation;
mod steps;

async fn allow_targets(f: &Fixture, session: patina_contracts::SessionId) -> TestResult {
    sqlx::query("UPDATE profile_revision p SET settings=settings||jsonb_build_object('callModels',jsonb_build_array('scripted'::text),
         'callTargets',jsonb_path_query_array(x.manifest,'$.targets[*].digest') || jsonb_path_query_array(x.manifest,'$.targets[*].targets.*.agent.digest'))
         FROM session s JOIN execution_snapshot x ON (s.application_id,s.snapshot_id)=(x.application_id,x.id)
         WHERE (s.application_id,s.id)=($1,$2) AND p.profile_id=s.profile_id AND p.revision=1")
       .bind(f.app.0).bind(session.0).execute(&f.pool).await?;
    Ok(())
}

fn quote(price: i32) -> Value {
    json!({"kind":"workflow","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{"type":"integer"},"root":{"kind":"value","id":"quote","value":{"kind":"literal","value":price}}}})
}

fn quote_agent(f: &Fixture, entry: uuid::Uuid) -> Value {
    json!({"type":"inline","definition":{"formatVersion":1,"profile":{"id":f.profile,"revision":1},
        "tools":{"workflows":[{"type":"catalog","id":entry,"version":1}]}}})
}

async fn quote_session() -> TestResult<(
    Fixture,
    patina_contracts::SessionId,
    patina_contracts::v1::CatalogVersion,
)> {
    let f = Fixture::new(None).await?;
    sqlx::query("UPDATE profile_revision SET settings=settings || '{\"sandboxMode\":\"off\"}', capabilities=capabilities || '{\"tools\":true}' WHERE profile_id=$1 AND revision=1")
      .bind(&f.profile.0).execute(&f.pool).await?;
    sqlx::query("UPDATE application SET catalog_management=true, max_web_search='off' WHERE id=$1")
        .bind(f.app.0)
        .execute(&f.pool)
        .await?;
    let version = publish(
        &f.pool,
        f.app,
        "create",
        Publisher::Application,
        Publication::Create(serde_json::from_value(
            json!({"body":quote(42),"name":"quote","displayName":"Quote"}),
        )?),
    )
    .await?;
    let selector = serde_json::from_value(quote_agent(&f, version.entry_id))?;
    let CreateSessionOutcome::Created(session) =
        create_agent_session(&f.pool, f.scope(), &selector, None).await?
    else {
        return Err("session refused".into());
    };
    allow_targets(&f, session.id).await?;
    Ok((f, session.id, version))
}

async fn workflow_turn_with_small_context(
    worker: &crate::worker::Worker,
    run: &ClaimedRun,
    provider: &dyn Provider,
) {
    worker
        .supervise(run, &CancellationToken::new(), |mut agent| async move {
            agent.test_context_limit = Some(65_536);
            agent
                .execute_for_box(
                    ModelSource::ApiKey(provider),
                    None,
                    RemoteTools {
                        gateway: None,
                        external: None,
                        platform: None,
                    },
                )
                .await
        })
        .await;
}

async fn coordinated_quote(
    depth: i32,
    allowed: bool,
) -> TestResult<(Fixture, patina_contracts::SessionId)> {
    use patina_store::admin::applications::{UpdateApplication, update_application};
    let (f, session, _) = quote_session().await?;
    f.registration(true).await?;
    let defaults = json!({"rootDefaults":{

        "limits":{"executionMs":60000,"wallMs":120_000,"maxParallel":1,"maxDepth":depth,
                  "maxModelAttempts":20,"maxModelTurns":20}
    }});
    assert!(matches!(
        update_application(&f.pool, f.app, serde_json::from_value(defaults)?).await?,
        UpdateApplication::Updated(_)
    ));
    sqlx::query("UPDATE profile_revision p SET settings=settings || jsonb_build_object('callModels',jsonb_build_array('scripted'::text),
        'callTargets',CASE WHEN $3 THEN jsonb_build_array(x.manifest#>>'{targets,0,digest}') ELSE '[]'::jsonb END)
        FROM session s JOIN execution_snapshot x ON (x.application_id,x.id)=(s.application_id,s.snapshot_id)
        WHERE (s.application_id,s.id)=($1,$2) AND p.profile_id=s.profile_id AND p.revision=1")
        .bind(f.app.0).bind(session.0).bind(allowed).execute(&f.pool).await?;
    Ok((f, session))
}

async fn publish_review_cycle(f: &Fixture) -> TestResult<(uuid::Uuid, Value)> {
    let profile = json!({"id":f.profile,"revision":1});
    let mut agent = json!({"kind":"agent","definition":{"formatVersion":1,"profile":profile}});
    let first = publish(
        &f.pool,
        f.app,
        "first",
        Publisher::Operator,
        Publication::Create(serde_json::from_value(
            json!({"name":"writer","displayName":"Writer","body":agent}),
        )?),
    )
    .await?;
    let step = |id| json!({"kind":"agent","id":id,"agent":{"type":"catalog","id":first.entry_id,"version":1},"prompt":["Read"]});
    let definition = json!({"formatVersion":1,"inputSchema":{},"outputSchema":{},
        "root":{"kind":"sequence","id":"review","steps":[step("step"),step("next")] }});
    let flow = publish(&f.pool,f.app,"review",Publisher::Operator,Publication::Create(
        serde_json::from_value(json!({"name":"review","displayName":"Review","body":{"kind":"workflow","definition":definition}}))?
    )).await?;
    agent["definition"]["tools"] =
        json!({"workflows":[{"type":"catalog","id":flow.entry_id,"version":1}]});
    publish(
        &f.pool,
        f.app,
        "second",
        Publisher::Operator,
        Publication::Version(
            first.entry_id,
            serde_json::from_value(json!({"body":agent}))?,
        ),
    )
    .await?;
    Ok((first.entry_id, agent))
}

#[tokio::test]
async fn readiness_checks_the_workflow_digest_against_the_caller() -> TestResult {
    for (allowed, missing) in [(true, false), (false, false), (true, true)] {
        let (f, session) = coordinated_quote(2, allowed).await?;
        if missing {
            sqlx::query("UPDATE session SET agent_body=NULL WHERE (application_id,id)=($1,$2)")
                .bind(f.app.0)
                .bind(session.0)
                .execute(&f.pool)
                .await?;
        }
        let entry = patina_store::admin::readiness::check(&f.pool)
            .await?
            .applications
            .into_iter()
            .find(|row| row.application_id == f.app)
            .ok_or("missing readiness result")?;
        assert_eq!(
            entry
                .blockers
                .iter()
                .any(|s| s.contains(&session.0.to_string())),
            !allowed || missing,
            "{:?}",
            entry.blockers
        );
    }
    Ok(())
}

#[tokio::test]
async fn workflow_call_pin_survives_catalog_republication() -> TestResult {
    let (f, session, original) = quote_session().await?;
    let newer = publish(
        &f.pool,
        f.app,
        "new",
        Publisher::Application,
        Publication::Version(
            original.entry_id,
            serde_json::from_value(json!({"body":quote(99)}))?,
        ),
    )
    .await?;
    assert_ne!(newer.digest, original.digest);
    patina_store::catalog::archive(&f.pool, f.app, original.entry_id, Publisher::Application)
        .await?;
    f.submit(session, 60000).await?;
    let run = f.claim().await?;
    let (_, targets) = patina_store::workflows::workflow_targets(&f.pool, run.fence)
        .await?
        .ok_or("pinned workflow missing")?;
    assert_eq!(
        targets[0]["identity"],
        json!({"type":"catalog","id":original.entry_id,
        "version":1,"digest":original.digest})
    );
    assert_eq!(targets[0]["body"], quote(42)["definition"]);
    let mut stale = run.fence;
    stale.fence -= 1;
    assert!(
        patina_store::workflows::workflow_targets(&f.pool, stale)
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn root_agent_workflow_tool_bytes_are_unchanged() -> TestResult {
    use sha2::{Digest, Sha256};
    let (f, session, version) = quote_session().await?;
    let (snapshot, manifest): (uuid::Uuid,Value) = sqlx::query_as(
        "SELECT x.id,x.manifest FROM session s JOIN execution_snapshot x ON
         (x.application_id,x.id)=(s.application_id,s.snapshot_id) WHERE (s.application_id,s.id)=($1,$2)")
        .bind(f.app.0).bind(session.0).fetch_one(&f.pool).await?;
    let mut agent = quote_agent(&f, version.entry_id)["definition"].take();
    agent["model"] = json!("scripted");
    let digest = patina_runtime::workflow::canonical_digest("patina/agent/v1", &agent)?;
    let expected_manifest = json!({"formatVersion":1,"root":{"type":"inline","digest":digest},
        "profiles":[[f.profile,1]],"definitions":[["workflow",version.digest],["agent",digest]],
        "targets":[{"body":quote(42)["definition"],"name":"quote","targets":{},"digest":version.digest,
            "identity":{"type":"catalog","id":version.entry_id,"version":1,"digest":version.digest}}]});
    assert_eq!(
        serde_json::to_vec(&manifest)?,
        serde_json::to_vec(&expected_manifest)?
    );
    f.submit(session, 60000).await?;
    let provider = RecordingProvider::new(
        "openai",
        [
            (vec![turn(&[("search", "search_tools", json!({}))])], None),
            (vec![Message::assistant().with_text("Found")], None),
        ],
    );
    workflow_turn_with_small_context(&f.worker(), &f.claim().await?, &provider).await;
    let requests = provider.recorded();
    assert_eq!(requests.len(), 2);
    let golden: Value = serde_json::from_str(include_str!("golden/root-ledger-v2/fresh.json"))?;
    let discovery = |tools: &Value| {
        tools
            .as_array()
            .unwrap()
            .iter()
            .filter(|t| matches!(t["name"].as_str(), Some("search_tools" | "call_tool")))
            .map(|t| serde_json::to_vec(t).unwrap())
            .collect::<Vec<_>>()
    };
    let tools = serde_json::Deserializer::from_slice(&requests[0].wire)
        .into_iter::<Value>()
        .next()
        .unwrap()?;
    assert_eq!(discovery(&tools), discovery(&golden[0]["tools"]));
    assert!(requests[1].wire.starts_with(&requests[0].wire));

    // Reconstruct the original reference with the fixture's dynamic ids.
    let schema = Sha256::digest(br#"{"description":"Run workflow quote","inputSchema":{"type":"object"},"outputSchema":{"type":"integer"},"readOnly":false}"#);
    let source = patina_tools::mcp::discovery::Source::Workflow {
        caller_session: None,
        snapshot,
        index: 0,
        digest: version.digest.clone(),
        identity: json!({"type":"catalog","id":version.entry_id,"version":1,"digest":version.digest}),
        output: json!({"type":"integer"}),
    };
    assert!(
        serde_json::to_value(&source)?["Workflow"]
            .get("caller_session")
            .is_none()
    );
    let hash = Sha256::digest(serde_json::to_vec(&(
        f.app,
        source,
        "workflows",
        "quote",
        true,
        schema.as_slice(),
    ))?);
    let mut reference = String::new();
    for byte in hash {
        use std::fmt::Write as _;
        write!(&mut reference, "{byte:02x}")?;
    }
    let expected = format!(
        r#"{{"next_cursor":null,"tools":[{{"description":"Run workflow quote","effect":"write","inputSchema":{{"type":"object"}},"kind":"workflow","name":"quote","outputSchema":{{"type":"integer"}},"ref":"{reference}","server":"workflows","version":1}}]}}"#
    );
    let page = requests[1].last_content().unwrap().content[0]
        .as_tool_response_text()
        .unwrap();
    assert_eq!(page.as_bytes(), expected.as_bytes());
    Ok(())
}
