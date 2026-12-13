use std::collections::HashMap;

use chrono::{DateTime, Utc};
use patina_contracts::{ApplicationId, WorkflowId, v1::WorkflowEventBody};
use patina_runtime::workflow::WorkflowInvocationRequest;
use sqlx::{FromRow, PgConnection, PgPool, query, query_as, query_scalar, types::Json};

use super::{WorkflowStoreError, append_events};

#[derive(Debug, Eq, PartialEq)]
pub enum RecordWorkflowInvocationsOutcome {
    Recorded { inserted: usize },
    NotFound,
    NotRunning,
    DigestConflict { path: String },
    InvocationLimit,
}

#[derive(FromRow)]
struct LockedWorkflow {
    running: bool,
    max_invocations: i32,
}

pub async fn record_workflow_invocations(
    pool: &PgPool,
    app: ApplicationId,
    id: WorkflowId,
    requests: &[WorkflowInvocationRequest<'_>],
    now: DateTime<Utc>,
) -> Result<RecordWorkflowInvocationsOutcome, WorkflowStoreError> {
    let mut tx = pool.begin().await?;
    let outcome = record(&mut tx, app, id, requests, now).await?;
    tx.commit().await?;
    Ok(outcome)
}

pub(super) async fn record(
    tx: &mut PgConnection,
    app: ApplicationId,
    id: WorkflowId,
    requests: &[WorkflowInvocationRequest<'_>],
    now: DateTime<Utc>,
) -> Result<RecordWorkflowInvocationsOutcome, WorkflowStoreError> {
    use RecordWorkflowInvocationsOutcome as Outcome;

    let Some(workflow) = query_as::<_, LockedWorkflow>(
        "SELECT status = 'running' AS running, max_invocations FROM workflow
         WHERE application_id = $1 AND id = $2 AND rust_owned FOR UPDATE",
    )
    .bind(app.0)
    .bind(id.0)
    .fetch_optional(&mut *tx)
    .await?
    else {
        return Ok(Outcome::NotFound);
    };
    if !workflow.running {
        return Ok(Outcome::NotRunning);
    }

    let paths: Vec<_> = requests
        .iter()
        .map(|request| request.path.as_str())
        .collect();
    let mut known: HashMap<_, _> = query_as::<_, (String, Vec<u8>)>(
        "SELECT path, request_digest FROM workflow_invocation
         WHERE application_id = $1 AND workflow_id = $2 AND path = ANY($3)",
    )
    .bind(app.0)
    .bind(id.0)
    .bind(paths)
    .fetch_all(&mut *tx)
    .await?
    .into_iter()
    .collect();
    let mut missing = Vec::new();
    let mut digests = Vec::new();
    for request in requests {
        let digest = request.digest()?;
        if let Some(prior) = known.get(&request.path) {
            if prior.as_slice() != digest {
                return Ok(Outcome::DigestConflict {
                    path: request.path.clone(),
                });
            }
            continue;
        }
        if let Some(revision) = request.profile_revision {
            i32::try_from(revision.get())?;
        }
        known.insert(request.path.clone(), digest.to_vec());
        missing.push(request);
        digests.push(digest.to_vec());
    }
    let inserted = missing.len();
    if inserted == 0 {
        return Ok(Outcome::Recorded { inserted });
    }
    let last: i32 = query_scalar(
        "SELECT coalesce(max(ordinal), 0) FROM workflow_invocation
         WHERE application_id = $1 AND workflow_id = $2",
    )
    .bind(app.0)
    .bind(id.0)
    .fetch_one(&mut *tx)
    .await?;
    if i32::try_from(inserted)? > workflow.max_invocations - last {
        return Ok(Outcome::InvocationLimit);
    }
    query(
        "INSERT INTO workflow_invocation (application_id, workflow_id, path, ordinal, node_id,
            profile_id, profile_revision, label, phase, request, request_digest)
         SELECT $1, $2, body->>'path', $3 + position::int, body->>'nodeId',
                body->>'profileId', (body->>'profileRevision')::int, body->>'label', body->>'phase',
                body, ($5::bytea[])[position::int]
         FROM jsonb_array_elements($4) WITH ORDINALITY AS pending(body, position)",
    )
    .bind(app.0)
    .bind(id.0)
    .bind(last)
    .bind(Json(&missing))
    .bind(digests)
    .execute(&mut *tx)
    .await?;
    let events: Vec<_> = missing
        .into_iter()
        .map(|request| WorkflowEventBody::InvocationRecorded {
            path: request.path.clone(),
        })
        .collect();
    append_events(tx, app, id, &events, now).await?;
    Ok(Outcome::Recorded { inserted })
}
