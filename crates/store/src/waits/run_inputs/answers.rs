use patina_contracts::RunId;
use patina_contracts::v1::{
    AnswerRunInputRequest as Answer, ExplicitAnswer, InputRequest, Question, QuestionAnswer,
    RunInputReceipt, ServerQuestion,
};
use patina_tools::mcp::valid_form_content;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, PgPool, query, query_scalar};
use uuid::Uuid;

use super::expiry::expire_due;
use super::reads::{locked_input, public_receipt};
use super::{aad, key, open, ready};
use crate::StoreError;
use crate::access::scope::ActorScope;
use crate::gateway::{external_writes, writes};
use crate::run::fence::RunFence;

fn valid_answer(question: &Question, value: &QuestionAnswer) -> bool {
    let valid_text =
        |text: &str| !text.trim().is_empty() && text.len() <= 16384 && !text.contains('\0');
    let Question::Choice {
        options,
        multiple,
        allow_other,
        ..
    } = question
    else {
        return matches!(value, QuestionAnswer::Single(text) if valid_text(text));
    };
    let valid_ids = |ids: &[String]| {
        !ids.is_empty()
            && (*multiple || ids.len() == 1)
            && ids.len() <= options.len()
            && ids.iter().enumerate().all(|(index, id)| {
                options.iter().any(|item| item.id == *id) && !ids[..index].contains(id)
            })
    };
    match value {
        QuestionAnswer::Single(id) => !*multiple && valid_ids(std::slice::from_ref(id)),
        QuestionAnswer::Multiple(ids) => *multiple && valid_ids(ids),
        QuestionAnswer::Explicit(ExplicitAnswer::Option { option_ids }) => valid_ids(option_ids),
        QuestionAnswer::Explicit(ExplicitAnswer::Custom { text }) => {
            *allow_other && valid_text(text)
        }
        QuestionAnswer::Explicit(ExplicitAnswer::Mixed { option_ids, text }) => {
            *multiple && *allow_other && valid_ids(option_ids) && valid_text(text)
        }
    }
}

fn valid(request: &InputRequest, answer: &Answer) -> bool {
    match (request, answer) {
        (_, Answer::Decline)
        | (InputRequest::Gateway { .. } | InputRequest::ExternalMcpWrite { .. }, Answer::Approve)
        | (InputRequest::ExternalMcpWrite { .. }, Answer::ApproveAlways)
        | (InputRequest::McpElicitation { .. }, Answer::Cancel)
        | (
            InputRequest::McpElicitation {
                request: ServerQuestion::Url { .. },
                ..
            },
            Answer::Accept { content: None },
        ) => true,
        (
            InputRequest::McpElicitation {
                request: ServerQuestion::Form { schema, .. },
                ..
            },
            Answer::Accept {
                content: Some(content),
            },
        ) => valid_form_content(schema, content),
        (InputRequest::Agent { question }, Answer::Answer { value }) => {
            valid_answer(question, value)
        }
        _ => false,
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Decided {
    Recorded(RunInputReceipt),
    Invalid,
    Closed,
    NotFound,
}

async fn input_allowed(
    tx: &mut PgConnection,
    fence: RunFence,
    input: Uuid,
    request: &InputRequest,
    answer: &Answer,
    confirmed: Option<&crate::gateway::LiveGateway>,
) -> Result<bool, StoreError> {
    if matches!(request, InputRequest::Agent { .. }) {
        return Ok(true);
    }
    if !writes::forwards_tool_approvals(tx, fence).await? {
        return Ok(false);
    }
    match request {
        InputRequest::ExternalMcpWrite { .. } => {
            external_writes::input_open(tx, fence, input).await
        }
        InputRequest::Gateway { .. } => Ok(writes::input_open(
            tx,
            fence,
            input,
            matches!(answer, Answer::Approve),
            confirmed,
        )
        .await?
        .is_some()),
        _ => Ok(true),
    }
}

pub async fn answer(
    pool: &PgPool,
    scope: ActorScope<'_>,
    owner: RunId,
    input: Uuid,
    answer: &Answer,
) -> Result<Decided, StoreError> {
    let confirmed = if matches!(answer, Answer::Approve) {
        Box::pin(crate::gateway::confirm_approval(pool, scope, owner, input)).await
    } else {
        Ok(None)
    };
    let mut tx = pool.begin().await?;
    let Some((row, ledger)) = locked_input(&mut tx, scope, owner, input).await? else {
        return Ok(Decided::NotFound);
    };
    let run = RunId(row.asking_run);
    let fence = RunFence {
        application_id: scope.application_id,
        run_id: run,
        fence: row.fence,
    };
    if let Some(sealed) = row.sealed_answer {
        return if open::<Answer>(fence, input, "answer", &sealed)? == *answer {
            Ok(Decided::Recorded(public_receipt(
                row.receipt.ok_or(StoreError::InvalidPolicy)?,
                owner,
            )?))
        } else {
            Ok(Decided::Closed)
        };
    }
    if row.state != "open" || !row.live {
        return Ok(Decided::Closed);
    }
    let request: InputRequest = open(fence, input, "request", &row.sealed_request)?;
    if !valid(&request, answer) {
        return Ok(Decided::Invalid);
    }
    let expired =
        row.application_only && expire_due(&mut tx, scope.application_id, run, Some(input)).await?;
    let revoked = !expired
        && !input_allowed(&mut tx, fence, input, &request, answer, confirmed?.as_ref()).await?;
    if revoked {
        query(
            "UPDATE run_input
             SET state = 'closed', resolution = 'revoked'
             WHERE (application_id, run_id) = ($1, $2) AND state = 'open'
               AND wait_generation = (SELECT wait_generation FROM run_input
                                      WHERE (application_id, run_id, id) = ($1, $2, $3))",
        )
        .bind(scope.application_id.0)
        .bind(run.0)
        .bind(input)
        .execute(&mut *tx)
        .await?;
    }
    if revoked || expired {
        ready(&mut tx, scope.application_id, run).await?;
        if let Some(guard) = ledger
            && !guard.sync_wait(&mut tx, run, None).await?
        {
            return Ok(Decided::Closed);
        }
        tx.commit().await?;
        return Ok(Decided::Closed);
    }
    let body = serde_json::to_string(&json!(answer))?;
    let sealed = key()?.seal(
        &body,
        aad(scope.application_id, run, input, "answer").as_bytes(),
    )?;
    let receipt: Value = query_scalar(
        "UPDATE run_input
         SET state = 'answered', resolution = $4, sealed_answer = $5, answer_digest = $6
         WHERE (application_id, run_id, id) = ($1, $2, $3)
           AND state = 'open'
         RETURNING receipt",
    )
    .bind(scope.application_id.0)
    .bind(run.0)
    .bind(input)
    .bind(json!(answer)["action"].as_str())
    .bind(sealed)
    .bind(Sha256::digest(body).to_vec())
    .fetch_one(&mut *tx)
    .await?;
    let recorded = receipt["state"] == "answered";
    if recorded && matches!(answer, Answer::ApproveAlways) {
        external_writes::always_allow(&mut tx, fence, input).await?;
    }
    ready(&mut tx, scope.application_id, run).await?;
    if let Some(guard) = ledger
        && !guard.sync_wait(&mut tx, run, None).await?
    {
        return Ok(Decided::Closed);
    }
    tx.commit().await?;
    if recorded {
        Ok(Decided::Recorded(public_receipt(receipt, owner)?))
    } else {
        Ok(Decided::Closed)
    }
}
