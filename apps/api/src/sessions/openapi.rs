use patina_contracts::v1::{CreateSessionRequest, SessionDeletionReceipt, SessionResponse};
use utoipa::openapi::path::{HttpMethod, PathItem};

use crate::openapi::operations::{Route, errors, json, json_body, response, scoped, session_id};

pub(crate) fn operations() -> Vec<Route> {
    vec![
        (
            "/v1/sessions",
            PathItem::new(
                HttpMethod::Post,
                errors(
                    scoped("createSession")
                        .request_body(Some(json_body::<CreateSessionRequest>()))
                        .response("201", json::<SessionResponse>("Session created.")),
                    &[
                        ("403", "The profile or execution policy is forbidden."),
                        ("404", "The profile revision was not found."),
                        ("413", "Request body too large."),
                        ("503", "Retry after the worker upgrade completes."),
                        (
                            "422",
                            "The execution policy or a capability is unsupported.",
                        ),
                    ],
                ),
            ),
        ),
        (
            "/v1/sessions/{session_id}",
            PathItem::new(
                HttpMethod::Delete,
                errors(
                    scoped("deleteSession").parameter(session_id()).response(
                        "204",
                        response("Session deletion accepted, or session absent."),
                    ),
                    &[("409", "The session has an active run.")],
                ),
            ),
        ),
        (
            "/v1/sessions/{session_id}/deletion-receipt",
            PathItem::new(
                HttpMethod::Get,
                errors(
                    scoped("getSessionDeletionReceipt")
                        .parameter(session_id())
                        .response(
                            "200",
                            json::<SessionDeletionReceipt>("Session deletion receipt."),
                        ),
                    &[("404", "The deletion receipt was not found.")],
                ),
            ),
        ),
    ]
}
