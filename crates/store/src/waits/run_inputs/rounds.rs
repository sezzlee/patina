use patina_contracts::v1::{AnswerRunInputRequest as Answer, InputRequest, ServerQuestion};
use patina_tools::mcp::{Elicitation, ElicitationAnswer};
use sqlx::{PgConnection, query_as, query_scalar};
use uuid::Uuid;

use super::{Binding, insert, open, pause};
use crate::StoreError;
use crate::gateway::writes;
use crate::run::fence::RunFence;

#[derive(Clone, Copy)]
pub struct Round<'a> {
    pub tool_call_id: Uuid,
    pub server_id: Uuid,
    pub round: i16,
    pub requests: &'a [(String, Elicitation)],
}

pub(crate) async fn open_in(
    tx: &mut PgConnection,
    run: RunFence,
    round: &Round<'_>,
    remote: bool,
) -> Result<bool, StoreError> {
    if !writes::forwards_tool_approvals(tx, run).await? || round.requests.is_empty() {
        return Ok(false);
    }
    let server: Option<String> = query_scalar(
        "SELECT name FROM mcp_server WHERE (application_id,id)=($1,$2) AND enabled FOR SHARE",
    )
    .bind(run.application_id.0)
    .bind(round.server_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(server) = server else {
        return Ok(false);
    };
    if remote && !pause(tx, run, None).await? {
        return Ok(false);
    }
    for (label, item) in round.requests {
        let request = match item.clone() {
            Elicitation::Form { message, schema } => ServerQuestion::Form { message, schema },
            Elicitation::Url {
                message,
                url,
                elicitation_id,
            } => ServerQuestion::Url {
                message,
                url,
                elicitation_id,
            },
        };
        insert(
            tx,
            run,
            round.tool_call_id,
            round.round,
            label,
            &InputRequest::McpElicitation {
                server: server.clone(),
                request,
            },
            Binding {
                server: Some(round.server_id),
                consent: None,
            },
        )
        .await?;
    }
    Ok(true)
}

pub(crate) async fn elicitation_answers(
    tx: &mut PgConnection,
    run: RunFence,
    generation: Uuid,
) -> Result<Vec<(String, ElicitationAnswer)>, StoreError> {
    let rows: Vec<(Uuid, String, String, Option<String>)> = query_as(
        "SELECT id, request_key, state, sealed_answer
         FROM run_input
         WHERE (application_id, run_id, wait_generation) = ($1, $2, $3)
           AND source = 'mcp_elicitation'
         ORDER BY id",
    )
    .bind(run.application_id.0)
    .bind(run.run_id.0)
    .bind(generation)
    .fetch_all(&mut *tx)
    .await?;
    if rows.is_empty() {
        return Err(StoreError::InvalidPolicy);
    }
    let forward = !rows.iter().any(|row| row.2 == "closed")
        && writes::forwards_tool_approvals(tx, run).await?;
    let mut answers = Vec::new();
    for (id, label, state, sealed) in rows {
        if !matches!(state.as_str(), "answered" | "expired" | "closed") {
            return Err(StoreError::InvalidPolicy);
        }
        let answer = sealed
            .filter(|_| forward)
            .map(|body| open::<Answer>(run, id, "answer", &body))
            .transpose()?;
        answers.push((
            label,
            match answer {
                Some(Answer::Accept { content }) => ElicitationAnswer::Accept { content },
                Some(Answer::Decline) => ElicitationAnswer::Decline,
                _ => ElicitationAnswer::Cancel,
            },
        ));
    }
    Ok(answers)
}
