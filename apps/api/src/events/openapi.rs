use patina_contracts::v1::RunEvent;
use utoipa::{
    ToSchema,
    openapi::{
        HeaderBuilder,
        path::{HttpMethod, ParameterIn, PathItem},
    },
};

use crate::openapi::operations::{
    Route, errors, integer, parameter, response, run_id, scoped, sse, string,
};

const EVENT_STREAM: &str = "text/event-stream";
const ERRORS: [(&str, &str); 3] = [
    ("404", "The run was not found."),
    ("410", "The run events are no longer available."),
    ("429", "Too many event streams are open."),
];

pub(crate) fn operations() -> Vec<Route> {
    vec![events(), ui_stream()]
}

fn events() -> Route {
    (
        "/v1/runs/{run_id}/events",
        PathItem::new(
            HttpMethod::Get,
            errors(
                scoped("streamRunEvents")
                    .parameter(run_id())
                    .parameter(
                        parameter("after", ParameterIn::Query, false, cursor())
                            .description(Some("Resume after this sequence. Takes precedence over Last-Event-ID.")),
                    )
                    .parameter(
                        parameter("Last-Event-ID", ParameterIn::Header, false, cursor())
                            .description(Some("Resume after this sequence when after is absent.")),
                    )
                    .response("200", response("Run event stream.").content(
                        EVENT_STREAM,
                        sse(
                            &RunEvent::name(),
                            "Each SSE data field is a RunEvent JSON object. The id is the event sequence and the event field is the event type.",
                        ),
                    )),
                &ERRORS,
            ),
        ),
    )
}

fn ui_stream() -> Route {
    (
        "/v1/runs/{run_id}/ui-stream",
        PathItem::new(
            HttpMethod::Get,
            errors(
                scoped("streamRunUi")
                    .parameter(run_id())
                    .response("200", response("AI SDK UI message stream.").header(
                        "x-vercel-ai-ui-message-stream",
                        HeaderBuilder::new().schema(Some(string().enum_values(Some(["v1"])))).build(),
                    ).content(
                        EVENT_STREAM,
                        sse("UiStreamChunk", "Each SSE data field is a UI chunk JSON object. The final data field is the literal [DONE]."),
                    )),
                &ERRORS,
            ),
        ),
    )
}

fn cursor() -> utoipa::openapi::ObjectBuilder {
    integer().minimum(Some(0)).maximum(Some(999_999_999))
}
