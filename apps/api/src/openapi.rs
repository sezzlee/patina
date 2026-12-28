pub(super) mod operations;
pub(super) mod schemas;

use utoipa::openapi::{InfoBuilder, OpenApi, OpenApiBuilder, path::PathsBuilder};

use crate::{
    events, skills,
    v1::{
        accounting, mcp_connections, profiles, runs, session_files, sessions, teams, usage,
        workflows,
    },
};

pub use schemas::ExportError;

/// Exports the currently mounted consumer API.
///
/// # Errors
///
/// Returns an error if a derived tagged schema has an unexpected shape.
pub fn document() -> Result<OpenApi, ExportError> {
    let paths = profiles::openapi::operations()
        .into_iter()
        .chain(crate::catalog::operations(false))
        .chain(teams::operations())
        .chain(sessions::openapi::operations())
        .chain(runs::openapi::operations())
        .chain(crate::plans::openapi::operations())
        .chain(workflows::openapi::operations())
        .chain(accounting::openapi::operations())
        .chain(session_files::openapi::operations())
        .chain(skills::openapi::operations())
        .chain(events::openapi::operations())
        .chain(mcp_connections::openapi::operations())
        .chain([usage::openapi()])
        .chain([crate::jwks::openapi()])
        .fold(PathsBuilder::new(), |paths, (path, item)| {
            paths.path(path, item)
        });
    Ok(OpenApiBuilder::new()
        .info(InfoBuilder::new().title("Patina API").version("1.0.0"))
        .paths(paths)
        .components(Some(schemas::components()?))
        .build())
}

#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) use tests::assert_references;
