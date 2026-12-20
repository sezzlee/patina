use std::collections::BTreeMap;

use chrono::{Duration, SecondsFormat, Utc};
use patina_contracts::{
    WorkflowId,
    v1::{PositiveInt, SubmitWorkflowRequest, WorkflowEventBody, WorkflowStatus},
};
use patina_runtime::workflow::{WorkflowEvaluation, WorkflowInvocationRequest, evaluate_workflow};
use patina_store::sessions::ActorScope;
use patina_store::workflows::{
    RecordWorkflowInvocationsOutcome as Record, SubmitWorkflowOutcome as Submit,
    find_workflow_by_idempotency_key, get_workflow, list_workflow_events,
    list_workflow_invocations, record_workflow_invocations, submit_workflow,
};
use serde_json::{Value, json};
use sqlx::{query, query_scalar};
use uuid::Uuid;

use crate::common::{Fixture, TestResult};

#[path = "workflow_runs.rs"]
mod runs;

fn submission(fixture: &Fixture) -> Value {
    json!({
        "definition":{"type":"inline","definition":{"formatVersion":1,"inputSchema":{},"outputSchema":{},"root":{"kind":"parallel","id":"review","branches":[
            {"kind":"agent","id":"first","agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile.0,"revision":1}}},
             "label":["First pass"],"phase":"draft","prompt":["Read"]},
            {"kind":"agent","id":"second","agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile.0,"revision":1}}},"prompt":["Read"]},
            {"kind":"agent","id":"third","agent":{"type":"inline","definition":{"formatVersion":1,"profile":{"id":fixture.profile.0,"revision":1}}},"prompt":["Check"]}
        ]}}},
        "limits":{"maxInvocations":3,"maxParallel":1},
        "deadlineAt":(Utc::now() + Duration::hours(1)).to_rfc3339_opts(SecondsFormat::Millis, true)
    })
}

fn evaluate(request: &SubmitWorkflowRequest) -> TestResult<Vec<WorkflowInvocationRequest<'_>>> {
    let WorkflowEvaluation::NeedsInvocations(requests) = evaluate_workflow(
        request.definition.inline().ok_or("expected inline")?,
        &request.input,
        &BTreeMap::new(),
        request.limits.max_invocations,
    ) else {
        return Err("expected ready invocations".into());
    };
    Ok(requests)
}

async fn accept(fixture: &Fixture, request: &SubmitWorkflowRequest) -> TestResult<WorkflowId> {
    accept_for(fixture, request, "tenant", "key").await
}

async fn accept_for(
    fixture: &Fixture,
    request: &SubmitWorkflowRequest,
    tenant: &str,
    key: &str,
) -> TestResult<WorkflowId> {
    let Submit::Accepted(workflow) = submit_workflow(
        &fixture.pool,
        fixture.scope(tenant),
        key,
        request,
        Utc::now(),
    )
    .await?
    else {
        return Err("expected workflow acceptance".into());
    };
    Ok(workflow.id)
}

#[tokio::test]
async fn concurrent_workflow_submission_starts_once_and_binds_the_scoped_key() -> TestResult {
    let fixture = Fixture::new(1, None).await?;
    let pool = &fixture.pool;
    let scope = fixture.scope("tenant");
    let mut request: SubmitWorkflowRequest = serde_json::from_value(submission(&fixture))?;
    let now = Utc::now();
    let (left, right) = tokio::try_join!(
        submit_workflow(pool, scope, "key", &request, now),
        submit_workflow(pool, scope, "key", &request, now),
    )?;
    let ((Submit::Accepted(workflow), Submit::Replayed(replay))
    | (Submit::Replayed(replay), Submit::Accepted(workflow))) = (left, right)
    else {
        return Err("expected one acceptance and one replay".into());
    };
    assert_eq!(workflow.id, replay.id);
    assert!(matches!(workflow.status, WorkflowStatus::Running {}));
    assert_eq!(workflow.last_event_seq, 1);
    assert_eq!(workflow.usage.input_tokens, None);
    assert_eq!(workflow.usage.output_tokens, None);
    let events = list_workflow_events(pool, scope, workflow.id, 0, 10)
        .await?
        .ok_or("missing events")?
        .events;
    assert_eq!(events.len(), 1);
    assert!(matches!(
        events[0].body,
        WorkflowEventBody::Started {
            definition: Some(_),
            snapshot_digest: Some(_)
        }
    ));
    assert_eq!(events[0].seq.get(), 1);
    assert_eq!(events[0].at, workflow.created_at);
    assert_eq!(
        find_workflow_by_idempotency_key(pool, scope, "key")
            .await?
            .ok_or("missing receipt")?
            .id,
        workflow.id
    );
    request.input = json!({"changed":true});
    assert!(matches!(
        submit_workflow(pool, scope, "key", &request, now).await?,
        Submit::IdempotencyConflict
    ));
    for other in [
        fixture.scope("other"),
        patina_store::sessions::ActorScope {
            actor_id: "other",
            ..scope
        },
    ] {
        assert!(matches!(
            submit_workflow(pool, other, "key", &request, now).await?,
            Submit::Accepted(_)
        ));
    }
    Ok(())
}

#[tokio::test]
async fn invalid_workflow_or_elapsed_deadline_does_not_consume_the_key() -> TestResult {
    let fixture = Fixture::new(1, None).await?;
    let scope = fixture.scope("tenant");
    let mut wire = submission(&fixture);
    let mut request: SubmitWorkflowRequest = serde_json::from_value(wire.clone())?;
    let now = request.deadline_at.parse()?;
    assert!(matches!(
        submit_workflow(&fixture.pool, scope, "key", &request, now).await?,
        Submit::InvalidDeadline
    ));
    request.limits.max_invocations = 0;
    assert!(
        matches!(submit_workflow(&fixture.pool, scope, "key", &request, Utc::now()).await?, Submit::Invalid(error) if error.path == "limits.maxInvocations")
    );
    wire["definition"]["definition"]["root"]["branches"][1]["id"] = json!("first");
    let duplicate = serde_json::from_value(wire)?;
    assert!(
        matches!(submit_workflow(&fixture.pool, scope, "key", &duplicate, Utc::now()).await?, Submit::Invalid(error) if error.reason == "Duplicate step id `first`.")
    );
    request.limits.max_invocations = 3;
    accept(&fixture, &request).await?;
    Ok(())
}

#[tokio::test]
async fn workflow_grant_is_sealed_without_a_plaintext_copy() -> TestResult {
    let fixture = Fixture::new(1, None).await?;
    let token = "workflow-test-only-bearer";
    let mut wire = submission(&fixture);
    wire["toolGateway"] =
        json!({"mode":"fenced-v1","token":token,"productFence":7,"grantGeneration":2});
    wire["definition"]["definition"]["root"]["branches"][0]["gateway"] = json!(true);
    let request = serde_json::from_value(wire)?;
    assert!(matches!(
        submit_workflow(
            &fixture.pool,
            fixture.scope("tenant"),
            "key",
            &request,
            Utc::now()
        )
        .await?,
        Submit::GatewayUnavailable
    ));
    query("UPDATE application SET tool_gateway_name = 'fixture', tool_gateway_url = 'http://10.42.0.9/mcp' WHERE id = $1")
        .bind(fixture.id.0).execute(&fixture.pool).await?;
    let id = accept(&fixture, &request).await?;
    assert!(query_scalar::<_, bool>(
        "SELECT gateway_fenced_token LIKE 'v1.%'
            AND octet_length(gateway_token_digest) = 32 AND gateway_product_fence = 7
            AND gateway_grant_generation = 2 AND NOT (request ? 'toolGateway')
            AND strpos(to_jsonb(w)::text, $3) = 0 AND NOT EXISTS (
                SELECT FROM workflow_event e WHERE e.application_id = w.application_id AND e.workflow_id = w.id
                    AND strpos(to_jsonb(e)::text, $3) > 0)
         FROM workflow w WHERE application_id = $1 AND id = $2",
    ).bind(fixture.id.0).bind(id.0).bind(token).fetch_one(&fixture.pool).await?);
    Ok(())
}

#[tokio::test]
async fn gateway_rotation_fails_only_workflows_with_a_stale_sealed_grant() -> TestResult {
    let fixture = Fixture::new(1, None).await?;
    let pool = &fixture.pool;
    let scope = fixture.scope("tenant");
    query("UPDATE application SET tool_gateway_name = 'fixture', tool_gateway_url = 'http://10.42.0.9/mcp' WHERE id = $1")
        .bind(fixture.id.0).execute(pool).await?;
    let mut wire = submission(&fixture);
    wire["toolGateway"] = json!({"mode":"fenced-v1","token":"workflow-test-only-bearer","productFence":7,"grantGeneration":2});
    wire["definition"]["definition"]["root"]["branches"][0]["gateway"] = json!(true);
    let id = accept(&fixture, &serde_json::from_value(wire)?).await?;
    let Submit::Accepted(plain) = submit_workflow(
        pool,
        scope,
        "plain",
        &serde_json::from_value(submission(&fixture))?,
        Utc::now(),
    )
    .await?
    else {
        return Err("expected workflow without a grant".into());
    };
    for name in ["rotated", "rotated-again"] {
        query("UPDATE application SET tool_gateway_name = $2 WHERE id = $1")
            .bind(fixture.id.0)
            .bind(name)
            .execute(pool)
            .await?;
    }
    query(
        "UPDATE workflow SET due_at = now() + interval '1 hour' WHERE application_id=$1 AND id=$2",
    )
    .bind(fixture.id.0)
    .bind(plain.id.0)
    .execute(pool)
    .await?;
    patina_store::workflows::advance_due_workflows(
        pool,
        Some(fixture.id),
        Utc::now(),
        1,
        std::time::Duration::from_secs(1),
    )
    .await?;
    let workflow = get_workflow(pool, scope, id)
        .await?
        .ok_or("missing workflow")?;
    let WorkflowStatus::Failed { failure } = workflow.status else {
        return Err("workflow survived gateway rotation".into());
    };
    assert_eq!(
        serde_json::to_value(failure.code)?,
        "tool_gateway_unavailable"
    );
    assert_eq!(workflow.last_event_seq, 2);
    assert!(
        query_scalar::<_, bool>(
            "SELECT gateway_fenced_token IS NULL AND gateway_token_digest IS NULL
            AND finished_at IS NOT NULL AND due_at IS NULL
         FROM workflow WHERE application_id = $1 AND id = $2",
        )
        .bind(fixture.id.0)
        .bind(id.0)
        .fetch_one(pool)
        .await?
    );
    let events = list_workflow_events(pool, scope, id, 1, 10)
        .await?
        .ok_or("missing events")?
        .events;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].seq.get(), 2);
    assert!(
        matches!(&events[0].body, WorkflowEventBody::Failed { failure: event } if event == &failure)
    );
    let unchanged = get_workflow(pool, scope, plain.id)
        .await?
        .ok_or("missing plain workflow")?;
    assert!(matches!(unchanged.status, WorkflowStatus::Running {}));
    assert_eq!(unchanged.last_event_seq, plain.last_event_seq);
    Ok(())
}

async fn assert_reads_hidden(
    pool: &sqlx::PgPool,
    scope: ActorScope<'_>,
    id: WorkflowId,
    key: &str,
) -> TestResult {
    assert!(get_workflow(pool, scope, id).await?.is_none());
    assert!(
        find_workflow_by_idempotency_key(pool, scope, key)
            .await?
            .is_none()
    );
    assert!(
        list_workflow_events(pool, scope, id, 0, 10)
            .await?
            .is_none()
    );
    assert!(
        list_workflow_invocations(pool, scope, id, 0, 10)
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn workflow_reads_require_both_tenant_and_actor() -> TestResult {
    let fixture = Fixture::new(1, None).await?;
    let request = serde_json::from_value(submission(&fixture))?;
    let id = accept(&fixture, &request).await?;
    record_workflow_invocations(
        &fixture.pool,
        fixture.id,
        id,
        &evaluate(&request)?,
        Utc::now(),
    )
    .await?;
    for scope in [
        fixture.scope("other"),
        ActorScope {
            actor_id: "other",
            ..fixture.scope("tenant")
        },
    ] {
        assert_reads_hidden(&fixture.pool, scope, id, "key").await?;
    }
    Ok(())
}

async fn assert_hidden(fixture: &Fixture, id: WorkflowId, key: &str) -> TestResult {
    let pool = &fixture.pool;
    assert_reads_hidden(pool, fixture.scope("tenant"), id, key).await?;
    let request = serde_json::from_value(submission(fixture))?;
    assert_eq!(
        record_workflow_invocations(pool, fixture.id, id, &evaluate(&request)?, Utc::now()).await?,
        Record::NotFound
    );
    Ok(())
}

#[tokio::test]
async fn foreign_and_legacy_workflows_are_invisible_and_cannot_be_extended() -> TestResult {
    let fixture = Fixture::new(1, None).await?;
    let request = serde_json::from_value(submission(&fixture))?;
    let id = accept(&fixture, &request).await?;
    assert_hidden(&Fixture::new(1, None).await?, id, "key").await?;
    fixture.pin_legacy().await?;
    let legacy: Uuid = query_scalar(
        "INSERT INTO workflow (application_id, tenant_id, actor_id, accepted_key, digest, request,
             max_invocations, max_parallel, max_attempts, deadline_at, due_at)
         VALUES ($1, 'tenant', 'actor', 'legacy', $2, '{}', 10, 1, 1, now() + interval '1 hour', now()) RETURNING id",
    ).bind(fixture.id.0).bind(patina_contracts::v1::workflow_digest(&request)?.as_slice())
        .fetch_one(&fixture.pool).await?;
    assert_hidden(&fixture, WorkflowId(legacy), "legacy").await?;
    assert!(matches!(
        submit_workflow(
            &fixture.pool,
            fixture.scope("tenant"),
            "legacy",
            &request,
            Utc::now()
        )
        .await?,
        Submit::IdempotencyConflict
    ));
    Ok(())
}

#[tokio::test]
async fn workflow_invocations_keep_ordinals_and_page_in_event_order() -> TestResult {
    let fixture = Fixture::new(1, None).await?;
    let pool = &fixture.pool;
    let app = fixture.id;
    let request = serde_json::from_value(submission(&fixture))?;
    let id = accept(&fixture, &request).await?;
    let requests = evaluate(&request)?;
    let now = chrono::DateTime::from_timestamp_millis(Utc::now().timestamp_millis())
        .ok_or("invalid time")?
        + Duration::minutes(1);
    let (left, right) = tokio::try_join!(
        record_workflow_invocations(pool, app, id, &requests[..2], now),
        record_workflow_invocations(pool, app, id, &requests[..2], now),
    )?;
    assert!(matches!(
        (left, right),
        (
            Record::Recorded { inserted: 2 },
            Record::Recorded { inserted: 0 }
        ) | (
            Record::Recorded { inserted: 0 },
            Record::Recorded { inserted: 2 }
        )
    ));
    assert_eq!(
        record_workflow_invocations(pool, app, id, &requests[1..], now).await?,
        Record::Recorded { inserted: 1 }
    );
    assert_eq!(
        record_workflow_invocations(pool, app, id, &requests, now).await?,
        Record::Recorded { inserted: 0 }
    );
    let scope = fixture.scope("tenant");
    let workflow = get_workflow(pool, scope, id)
        .await?
        .ok_or("missing workflow")?;
    assert_eq!(workflow.invocations.pending, 3);
    assert_eq!(workflow.last_event_seq, 4);
    let first = list_workflow_invocations(pool, scope, id, 0, 2)
        .await?
        .ok_or("missing first page")?;
    let cursor = first.next_after.ok_or("missing next cursor")?.get();
    assert_eq!(cursor, 2);
    let second = list_workflow_invocations(pool, scope, id, cursor, 1)
        .await?
        .ok_or("missing second page")?;
    assert!(second.next_after.is_none());
    let rows: Vec<_> = first
        .invocations
        .into_iter()
        .chain(second.invocations)
        .collect();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].profile_id.as_ref().unwrap().0, fixture.profile.0);
    assert_eq!(rows[0].profile_revision.map(PositiveInt::get), Some(1));
    assert_eq!(rows[0].label.as_deref(), Some("First pass"));
    assert_eq!(rows[0].phase.as_deref(), Some("draft"));
    assert!(rows[1].profile_revision.is_some());
    let mut events = list_workflow_events(pool, scope, id, 1, 2)
        .await?
        .ok_or("missing events")?
        .events;
    assert_eq!(events.len(), 2);
    events.extend(
        list_workflow_events(pool, scope, id, 3, 2)
            .await?
            .ok_or("missing last event")?
            .events,
    );
    assert_eq!(events.len(), 3);
    for ((row, event), (ordinal, requested)) in rows.iter().zip(events).zip((1..).zip(requests)) {
        assert_eq!(row.ordinal.get(), ordinal);
        assert_eq!(row.path, requested.path);
        assert_eq!(event.seq.get(), ordinal + 1);
        assert_eq!(event.at, now.to_rfc3339_opts(SecondsFormat::Millis, true));
        assert!(
            matches!(event.body, WorkflowEventBody::InvocationRecorded { path,.. } if path == row.path)
        );
    }
    Ok(())
}

#[tokio::test]
async fn workflow_digest_conflict_and_invocation_limit_reject_entire_batches() -> TestResult {
    let fixture = Fixture::new(1, None).await?;
    let pool = &fixture.pool;
    let app = fixture.id;
    let request = serde_json::from_value(submission(&fixture))?;
    let mut bounded = submission(&fixture);
    bounded["definition"]["definition"]["root"]["branches"]
        .as_array_mut()
        .unwrap()
        .pop();
    bounded["limits"]["maxInvocations"] = json!(2);
    let bounded = serde_json::from_value(bounded)?;
    let id = accept(&fixture, &bounded).await?;
    let mut requests = evaluate(&request)?;
    assert_eq!(
        record_workflow_invocations(pool, app, id, &requests[1..2], Utc::now()).await?,
        Record::Recorded { inserted: 1 }
    );
    assert_eq!(
        record_workflow_invocations(pool, app, id, &requests, Utc::now()).await?,
        Record::InvocationLimit
    );
    requests[1].input.push('!');
    assert_eq!(
        record_workflow_invocations(pool, app, id, &requests[..2], Utc::now()).await?,
        Record::DigestConflict {
            path: requests[1].path.clone()
        }
    );
    let workflow = get_workflow(pool, fixture.scope("tenant"), id)
        .await?
        .ok_or("missing workflow")?;
    assert_eq!(workflow.invocations.pending, 1);
    assert_eq!(workflow.last_event_seq, 2);
    Ok(())
}
