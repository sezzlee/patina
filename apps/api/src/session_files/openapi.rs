use patina_contracts::v1::{SessionFile, SessionFileList};
use utoipa::openapi::{
    HeaderBuilder,
    path::{HttpMethod, PathItem},
};

use crate::openapi::operations::{
    BINARY, Route, binary, body, errors, file_path, json, response, scoped, session_id, string,
};

const FILES: &str = "/v1/sessions/{session_id}/files";
const NOT_FOUND: (&str, &str) = ("404", "The session or file was not found.");
const UNSUPPORTED: (&str, &str) = ("422", "Session files are unavailable for this session.");

pub(crate) fn operations() -> Vec<Route> {
    vec![list(), put(), delete(), content()]
}

fn list() -> Route {
    (
        FILES,
        PathItem::new(
            HttpMethod::Get,
            errors(
                scoped("listSessionFiles")
                    .parameter(session_id())
                    .response("200", json::<SessionFileList>("Current session files.")),
                &[NOT_FOUND, UNSUPPORTED],
            ),
        ),
    )
}

fn put() -> Route {
    (
        FILES,
        PathItem::new(
            HttpMethod::Put,
            errors(
                scoped("putSessionFile")
                    .description(Some("Upload a non-empty file of at most 16 MiB. The @results and @skills roots are reserved."))
                    .parameter(session_id())
                    .parameter(file_path())
                    .request_body(Some(body(BINARY, binary())))
                    .response("200", json::<SessionFile>("Stored file metadata.")),
                &[
                    NOT_FOUND,
                    (
                        "409",
                        "The session is busy, the path conflicts, or the session file limits were reached.",
                    ),
                    ("413", "File exceeds the upload limit."),
                    UNSUPPORTED,
                ],
            ),
        ),
    )
}

fn delete() -> Route {
    (
        FILES,
        PathItem::new(
            HttpMethod::Delete,
            errors(
                scoped("deleteSessionFile")
                    .parameter(session_id())
                    .parameter(file_path())
                    .response("204", response("Session file removed.")),
                &[NOT_FOUND, ("409", "The session is busy."), UNSUPPORTED],
            ),
        ),
    )
}

fn content() -> Route {
    (
        "/v1/sessions/{session_id}/files/content",
        PathItem::new(
            HttpMethod::Get,
            errors(
                scoped("downloadSessionFile")
                    .parameter(session_id())
                    .parameter(file_path())
                    .response(
                        "200",
                        response("Session file attachment.")
                            .header(
                                "Content-Disposition",
                                HeaderBuilder::new()
                                    .schema(Some(string().enum_values(Some(["attachment"]))))
                                    .build(),
                            )
                            .content(BINARY, binary()),
                    ),
                &[NOT_FOUND, UNSUPPORTED],
            ),
        ),
    )
}
