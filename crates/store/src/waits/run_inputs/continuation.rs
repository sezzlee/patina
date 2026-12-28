use patina_contracts::v1::{AnswerRunInputRequest as Answer, InputRequest};
use patina_tools::{InputResult, InputWait};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{FromRow, PgConnection, query, query_as};
use uuid::Uuid;

use super::reads::answer_source;
use super::rounds::{Round, elicitation_answers, open_in};
use super::{Binding, aad, insert, key, open, pause};
use crate::StoreError;
use crate::gateway::{external_writes, writes};
use crate::run::fence::RunFence;

#[derive(serde::Serialize, serde::Deserialize)]
enum ContinuationV1 {
    Questions,
    Write,
    Elicitation {
        server: Uuid,
        grant: Option<i32>,
        definition: [u8; 32],
        round: i16,
        state: Option<String>,
        operation: Option<Uuid>,
    },
}

pub(crate) async fn store_catalog_arguments(
    tx: &mut PgConnection,
    run: RunFence,
    id: Uuid,
    value: &Value,
    arguments: &[u8; 32],
) -> Result<(), StoreError> {
    let text = serde_json::to_string(value)?;
    if !value.is_object() || Sha256::digest(text.as_bytes()).as_slice() != arguments {
        return Err(StoreError::LedgerInvariant);
    }
    let sealed = key()?.seal(
        &text,
        aad(run.application_id, run.run_id, id, "catalog").as_bytes(),
    )?;
    query("INSERT INTO gateway_approval_arguments (application_id,run_id,input_id,sealed_arguments) VALUES($1,$2,$3,$4)")
                    .bind(run.application_id.0).bind(run.run_id.0).bind(id).bind(sealed).execute(tx).await?;
    Ok(())
}

fn continuation(wait: &InputWait) -> ContinuationV1 {
    match wait {
        InputWait::Questions(_) => ContinuationV1::Questions,
        InputWait::Write { .. } => ContinuationV1::Write,
        InputWait::Elicitation {
            server,
            grant,
            definition,
            round,
            asked,
            operation,
        } => ContinuationV1::Elicitation {
            server: *server,
            grant: *grant,
            definition: *definition,
            round: *round,
            state: asked.state.clone(),
            operation: *operation,
        },
    }
}

pub(crate) async fn prepare(
    tx: &mut PgConnection,
    run: RunFence,
    call: Uuid,
    wait: &InputWait,
) -> Result<bool, StoreError> {
    let continuation = continuation(wait);
    if !pause(tx, run, Some(&serde_json::to_string(&continuation)?)).await? {
        return Ok(false);
    }
    match wait {
        InputWait::Questions(questions) => {
            if !(1..=4).contains(&questions.len()) {
                return Ok(false);
            }
            for (index, question) in questions.iter().enumerate() {
                insert(
                    tx,
                    run,
                    call,
                    1,
                    &index.to_string(),
                    &InputRequest::Agent {
                        question: question.clone(),
                    },
                    Binding::default(),
                )
                .await?;
            }
            Ok(true)
        }
        InputWait::Write {
            server,
            name,
            arguments,
            catalog_arguments,
            summary,
        } => {
            let pending = if let Some((server_id, definition)) = server {
                external_writes::prepare(
                    tx,
                    run,
                    external_writes::ExternalWrite {
                        server_id: *server_id,
                        definition_sha256: *definition,
                        tool_call_id: call,
                        tool_name: name,
                        arguments_sha256: *arguments,
                    },
                    summary,
                )
                .await?
            } else {
                writes::prepare(
                    tx,
                    run,
                    writes::WriteRequest {
                        tool_call_id: call,
                        tool_name: name,
                        arguments_sha256: *arguments,
                    },
                    summary,
                    catalog_arguments.as_ref(),
                )
                .await?
            };
            Ok(pending.is_some())
        }
        InputWait::Elicitation {
            server,
            round,
            asked,
            ..
        } => {
            open_in(
                tx,
                run,
                &Round {
                    tool_call_id: call,
                    server_id: *server,
                    round: *round,
                    requests: &asked.requests,
                },
                false,
            )
            .await
        }
    }
}

#[derive(FromRow)]
struct ResolvedInput {
    id: Uuid,
    tool_call_id: Uuid,
    kind: String,
    resolution: String,
    sealed_answer: Option<String>,
}

fn question_result(run: RunFence, input: &ResolvedInput) -> Result<Value, StoreError> {
    let Some(sealed) = &input.sealed_answer else {
        return Ok(json!({"action":"no_answer"}));
    };
    let answer: Answer = open(run, input.id, "answer", sealed)?;
    let mut result = serde_json::to_value(&answer)?;
    if let Some(source) = answer_source(&input.kind, &answer) {
        result["source"] = json!(source);
    }
    Ok(result)
}

pub(crate) async fn consume(
    tx: &mut PgConnection,
    run: RunFence,
) -> Result<Option<(Uuid, Option<Uuid>, InputResult)>, StoreError> {
    let wait: Option<(Uuid, String)> = query_as(
        "SELECT wait_generation, sealed_continuation
         FROM run
         WHERE (application_id, id, fence) = ($1, $2, $3)
           AND status = 'running'
           AND lease_expires_at > clock_timestamp()
           AND cancel_requested_at IS NULL
           AND sealed_continuation IS NOT NULL
           AND paused_budget IS NULL FOR NO KEY UPDATE",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((generation, sealed)) = wait else {
        return Ok(None);
    };
    let rows: Vec<ResolvedInput> = query_as(
        "SELECT id, tool_call_id, kind, resolution, sealed_answer
         FROM run_input
         WHERE (application_id, run_id, wait_generation) = ($1, $2, $3)
         ORDER BY request_key",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(generation)
    .fetch_all(&mut *tx)
    .await?;
    let first = rows.first().ok_or(StoreError::InvalidPolicy)?;
    let (operation, result) =
        match open::<ContinuationV1>(run, generation, "continuation", &sealed)? {
            ContinuationV1::Questions => {
                let answers = rows
                    .iter()
                    .map(|input| question_result(run, input))
                    .collect::<Result<_, _>>()?;
                (None, InputResult::Questions { answers })
            }
            ContinuationV1::Write => {
                let (operation, pending): (Uuid, bool) = query_as(
                    "SELECT id, server_id IS NOT NULL OR state='pending' FROM gateway_operation
                     WHERE (application_id, run_id, input_id) = ($1, $2, $3)",
                )
                .bind(run.application_id.0)
                .bind(run.run_id.0)
                .bind(first.id)
                .fetch_one(&mut *tx)
                .await?;
                (
                    None,
                    InputResult::Write {
                        operation,
                        input: first.id,
                        approved: pending
                            && matches!(first.resolution.as_str(), "approve" | "approve_always"),
                    },
                )
            }
            ContinuationV1::Elicitation {
                server,
                grant,
                definition,
                round,
                state,
                operation,
            } => {
                let answers = elicitation_answers(tx, run, generation).await?;
                (
                    operation,
                    InputResult::Elicitation {
                        server,
                        grant,
                        definition,
                        round,
                        state,
                        answers: answers.into_iter().collect(),
                    },
                )
            }
        };
    query(
        "UPDATE run
         SET sealed_continuation = NULL, wait_generation = NULL
         WHERE (application_id, id, fence) = ($1, $2, $3)",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(run.fence)
    .execute(tx)
    .await?;
    Ok(Some((first.tool_call_id, operation, result)))
}
