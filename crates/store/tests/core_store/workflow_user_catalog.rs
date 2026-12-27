use super::{accept, evaluate, record_workflow_invocations, submission};
use crate::{
    common::{Fixture, TestResult},
    ledger::{fleet, nested_workflow::WORKFLOW_CATALOG},
};
use patina_contracts::{WorkflowId, v1::encode_gateway_catalog};
use patina_store::{
    gateway::user_catalog::{
        CatalogOutcome, CatalogPolicy, CatalogRules, UpdateCatalogPolicy, settings,
    },
    ledger::{self, Outcome, mark_workflow_user_catalog_root},
    workflows::{DeleteWorkflowOutcome, delete_expired_workflows, delete_workflow},
};
use serde_json::{Value, json};
use sqlx::{Acquire, Postgres, Transaction, query, query_scalar};
use uuid::Uuid;

type Tx = Transaction<'static, Postgres>;

async fn insert_owner(f: &Fixture, flow: WorkflowId, tx: &mut Tx, catalog: &str) -> TestResult {
    let worker = crate::ledger::nested_workflow::worker();
    worker.heartbeat(&f.pool, 120_000).await?;
    query("SELECT set_config('test.worker',$1::uuid::text,true)")
        .bind(worker.instance_id)
        .execute(&mut **tx)
        .await?;
    query(
        "CREATE TEMP VIEW worker_registration AS SELECT * FROM public.worker_registration
           WHERE instance_id=current_setting('test.worker')::uuid",
    )
    .execute(&mut **tx)
    .await?;
    query(WORKFLOW_CATALOG)
        .bind(worker.instance_id)
        .execute(&mut **tx)
        .await?;
    assert_eq!(
        mark_workflow_user_catalog_root(tx, f.scope("tenant"), flow.0).await?,
        Outcome::Applied(())
    );
    query("DROP VIEW pg_temp.worker_registration")
        .execute(&mut **tx)
        .await?;

    // Reuse a funded workflow, supplying the private fields at insert as the next admission path will.
    let row: Value = query_scalar(
        "DELETE FROM workflow w WHERE (application_id,id)=($1,$2) RETURNING to_jsonb(w)",
    )
    .bind(f.id.0)
    .bind(flow.0)
    .fetch_one(&mut **tx)
    .await?;
    query("INSERT INTO workflow SELECT * FROM jsonb_populate_record(NULL::workflow,$1::jsonb || jsonb_build_object(
        'user_catalog_digest',encode(sha256(convert_to($2,'UTF8')),'hex'),
        'gateway_registration_generation',(SELECT gateway_registration_generation FROM application WHERE id=$3),
        'user_catalog_agent_rights',$4::jsonb))")
        .bind(row).bind(catalog).bind(f.id.0).bind(json!({"first":{"rights":[],"unavailableTools":[]}}))
        .execute(&mut **tx).await?;
    Ok(())
}

const INSERT: &str = "INSERT INTO workflow_user_gateway_catalog
    (application_id,workflow_id,registration_generation,tenant_id,actor_id,gateway_scope_id,digest,catalog)
    SELECT $3,id,gateway_registration_generation+$4,$5,$6,$7,
           CASE WHEN $9 THEN encode(sha256(convert_to($8,'UTF8')),'hex') ELSE user_catalog_digest END,$8
    FROM workflow WHERE (application_id,id)=($1,$2)";

async fn pin(f: &Fixture, flow: WorkflowId, tx: &mut Tx, catalog: &str) -> TestResult {
    let app = f.id.0;
    let scope = Uuid::now_v7();
    let insert = |app_id, offset: i64, tenant, actor, text: &str| {
        query(INSERT)
            .bind(app)
            .bind(flow.0)
            .bind(app_id)
            .bind(offset)
            .bind(tenant)
            .bind(actor)
            .bind(scope)
            .bind(text.to_owned())
            .bind(text.len() > 524_288)
    };
    let oversized = "x".repeat(524_289);
    for (a, offset, tenant, actor, text) in [
        (app, 0, "tenant", "actor", "{}"),
        (app, 0, "tenant", "actor", oversized.as_str()),
        (Uuid::now_v7(), 0, "tenant", "actor", catalog),
        (app, 1, "tenant", "actor", catalog),
        (app, 0, "foreign", "actor", catalog),
        (app, 0, "tenant", "foreign", catalog),
    ] {
        let mut save = tx.begin().await?;
        let Err(error) = insert(a, offset, tenant, actor, text)
            .execute(&mut *save)
            .await
        else {
            return Err("invalid catalog accepted".into());
        };
        let db = error
            .as_database_error()
            .ok_or("expected database rejection")?;
        if text == "{}" {
            assert_eq!(db.constraint(), Some("workflow_catalog_digest"));
        } else if text == oversized {
            assert_eq!(db.constraint(), Some("workflow_catalog_size"));
        } else if a == app {
            assert_eq!(db.constraint(), Some("workflow_catalog_owner"));
        } else {
            assert!(matches!(db.code().as_deref(), Some("23514" | "23503")));
        }
        save.rollback().await?;
    }
    insert(app, 0, "tenant", "actor", catalog)
        .execute(&mut **tx)
        .await?;
    for change in [
        "DELETE FROM workflow_user_gateway_catalog WHERE (application_id,workflow_id)=($1,$2)",
        "UPDATE workflow_user_gateway_catalog SET gateway_scope_id=uuidv7() WHERE (application_id,workflow_id)=($1,$2)",
        "UPDATE workflow SET user_catalog_digest=repeat('0',64) WHERE (application_id,id)=($1,$2)",
        "UPDATE workflow SET user_catalog_agent_rights='{}' WHERE (application_id,id)=($1,$2)",
        "UPDATE execution_root SET requires_workflow_user_catalog=false WHERE (application_id,id)=($1,$2)",
    ] {
        let mut save = tx.begin().await?;
        let Err(error) = query(change)
            .bind(app)
            .bind(flow.0)
            .execute(&mut *save)
            .await
        else {
            return Err("catalog binding changed".into());
        };
        assert!(matches!(
            error
                .as_database_error()
                .ok_or("expected immutable binding")?
                .code()
                .as_deref(),
            Some("23514" | "P0001")
        ));
        save.rollback().await?;
    }
    let found: (Uuid, String) = sqlx::query_as(
        "SELECT gateway_scope_id,catalog FROM workflow_gateway_catalog_pin
         WHERE (application_id,workflow_id,tenant_id,actor_id)=($1,$2,'tenant','actor') AND session_id IS NULL",
    )
    .bind(app)
    .bind(flow.0)
    .fetch_one(&mut **tx)
    .await?;
    assert_eq!(found, (scope, catalog.into()));
    Ok(())
}

#[tokio::test]
async fn workflow_user_catalog_is_immutable_scoped_and_retained_until_closure() -> TestResult {
    let f = Fixture::new(4, None).await?;
    query("UPDATE application SET tool_gateway_name='fixture',tool_gateway_url='http://10.42.0.9/mcp' WHERE id=$1")
        .bind(f.id.0).execute(&f.pool).await?;
    crate::gateway::discover(&f, &[]).await?;
    let mut wire = submission(&f);
    wire["toolGateway"] = json!({"mode":"fenced-v1","token":"workflow-test-only-bearer","productFence":7,"grantGeneration":2});
    wire["definition"]["definition"]["root"]["branches"][0]["gateway"] = json!(true);
    let request = serde_json::from_value(wire)?;
    let flow = accept(&f, &request).await?;
    let CatalogOutcome::Found(current) = settings(&f.pool, f.id, None).await? else {
        return Err("gateway settings".into());
    };
    let patina_store::runs::AcceptRunOutcome::Accepted(other) =
        crate::run_messages::admit(&f, 120_000).await?
    else {
        return Err("expected ordinary run".into());
    };
    let catalog = encode_gateway_catalog(&[])?;
    let mut tx = f.pool.begin().await?;
    insert_owner(&f, flow, &mut tx, &catalog).await?;
    pin(&f, flow, &mut tx, &catalog).await?;
    fleet::run(f.pool.clone(), f.id.0, flow.0, async move {
        tx.commit().await?;
        let requests = evaluate(&request)?;
        record_workflow_invocations(&f.pool, f.id, flow, &requests[..1], chrono::Utc::now()).await?;
        let Err(error) = query(
            "UPDATE workflow_invocation SET run_id=$3,attempts=1,status='running'
             WHERE (application_id,workflow_id,ordinal)=($1,$2,1)",
        ).bind(f.id.0).bind(flow.0).bind(other.run.id.0).execute(&f.pool).await else {
            return Err("attempt without a pin was accepted".into());
        };
        assert_eq!(error.as_database_error().and_then(|e| e.constraint()),Some("workflow_attempt_catalog"));
        let scope = f.scope("tenant");
        let mut tx = f.pool.begin().await?;
        ledger::cancel(&mut tx, scope, flow.0, flow.0).await?;
        query(
            "UPDATE workflow SET status='cancelled',due_at=NULL,finished_at=now()-interval '100 years',
                 gateway_registration_generation=NULL,gateway_fenced_token=NULL,gateway_token_digest=NULL WHERE (application_id,id)=($1,$2)",
        )
        .bind(f.id.0)
        .bind(flow.0)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        let switch = || settings(&f.pool, f.id, Some(UpdateCatalogPolicy {
            expected_revision: current.revision.clone(),
            policy: CatalogPolicy::PerUser { rules: CatalogRules::default() },
        }));
        assert!(matches!(switch().await?, CatalogOutcome::DrainRequired));
        assert!(matches!(
            delete_workflow(&f.pool, scope, flow).await?,
            DeleteWorkflowOutcome::Running
        ));
        assert_eq!(delete_expired_workflows(&f.pool, Some(f.id), 1).await?, 0);
        let count = || query_scalar::<_, i64>(
            "SELECT count(*) FROM workflow_user_gateway_catalog WHERE (application_id,workflow_id)=($1,$2)",
        )
        .bind(f.id.0)
        .bind(flow.0)
        .fetch_one(&f.pool);
        assert_eq!(count().await?, 1);
        ledger::drain(&f.pool, scope, flow.0).await?;
        assert!(matches!(switch().await?, CatalogOutcome::Found(_)));
        assert_eq!(delete_expired_workflows(&f.pool, Some(f.id), 1).await?, 1);
        assert_eq!(count().await?, 0);
        Ok(())
    })
    .await
}
