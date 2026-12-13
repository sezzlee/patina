use axum::{
    Json,
    extract::{Path, Request, State},
    http::StatusCode,
};
use patina_contracts::{
    RunId,
    v1::{DecideMcpInputRequest, ErrorCode, McpInput, McpInputKind},
};
use patina_store::gateway::mcp_inputs::{self, Decided};
use patina_tools::mcp::{Elicitation, ElicitationAnswer};
use sqlx::PgPool;

use super::approvals::parse_id;
use crate::{
    NoStore,
    error::ApiError,
    extract::{Scope, decode},
    no_store, resources,
};

/// What an external MCP server asks the run's end user, while it waits for an answer.
pub(crate) async fn get(
    State(pool): State<PgPool>,
    scope: Scope,
    Path((run, input)): Path<(String, String)>,
) -> NoStore<Result<Json<McpInput>, ApiError>> {
    no_store(
        async {
            let run = parse_id(&run)?;
            let input = parse_id(&input)?;
            let detail = mcp_inputs::detail(&pool, scope.as_store_scope(), RunId(run), input)
                .await?
                .ok_or_else(not_found)?;
            let (kind, message, requested_schema, url) = match detail.request {
                Elicitation::Form { message, schema } => {
                    (McpInputKind::Form, message, Some(schema), None)
                }
                Elicitation::Url { message, url, .. } => {
                    (McpInputKind::Url, message, None, Some(url))
                }
            };
            Ok(Json(McpInput {
                id: detail.id,
                tool_call_id: detail.tool_call_id.to_string(),
                server: detail.server,
                kind,
                message,
                requested_schema,
                url,
                expires_at: resources::timestamp(detail.expires_at),
            }))
        }
        .await,
    )
}

pub(crate) async fn decide(
    State(pool): State<PgPool>,
    scope: Scope,
    Path((run, input)): Path<(String, String)>,
    mut request: Request,
) -> NoStore<Result<StatusCode, ApiError>> {
    no_store(
        async {
            let run = parse_id(&run)?;
            let input = parse_id(&input)?;
            let answer = match decode::<DecideMcpInputRequest>(&mut request)? {
                DecideMcpInputRequest::Accept { content } => ElicitationAnswer::Accept { content },
                DecideMcpInputRequest::Decline => ElicitationAnswer::Decline,
                DecideMcpInputRequest::Cancel => ElicitationAnswer::Cancel,
            };
            match mcp_inputs::decide(&pool, scope.as_store_scope(), RunId(run), input, &answer)
                .await?
            {
                Decided::Recorded => Ok(StatusCode::NO_CONTENT),
                Decided::NotFound => Err(not_found()),
                Decided::Invalid => Err(ApiError::validation("content")),
                Decided::Closed => Err(ApiError::new(
                    StatusCode::CONFLICT,
                    ErrorCode::Conflict,
                    "The MCP input was already answered, has expired, or its attempt was replaced.",
                )),
            }
        }
        .await,
    )
}

fn not_found() -> ApiError {
    ApiError::not_found("The MCP input was not found.")
}
