mod applications;
mod costs;
mod live;
mod models;
mod profiles;
mod provider_capacity;
mod provider_keys;
mod runs;
mod skills;
mod subscriptions;

use patina_contracts::{ApplicationId, ProfileId, v1::ErrorResponse};
use utoipa::{
    ToSchema,
    openapi::{
        ComponentsBuilder, Header, HeaderBuilder, InfoBuilder, OpenApi, OpenApiBuilder, RefOr,
        ResponseBuilder,
        path::{
            HttpMethod, OperationBuilder, ParameterBuilder, ParameterIn, PathItem, PathsBuilder,
        },
        schema::{KnownFormat, ObjectBuilder, SchemaFormat},
        security::{Http, HttpAuthScheme, SecurityScheme},
    },
};

use crate::openapi::{
    operations::{Route, base, errors, json_body, parameter, reference, string},
    schemas::collect,
};

pub(crate) const ADMIN_KEY: &str = "adminKey";

/// Exports the operator API, including the shared catalog definitions.
///
/// # Errors
/// Returns an error if a derived workflow union has an unexpected shape.
pub fn document() -> Result<OpenApi, crate::openapi::ExportError> {
    let mut schemas = Vec::new();
    collect::<ErrorResponse>(&mut schemas);
    applications::schemas(&mut schemas);
    crate::catalog::schemas(&mut schemas);
    costs::schemas(&mut schemas);
    live::schemas(&mut schemas);
    models::schemas(&mut schemas);
    profiles::schemas(&mut schemas);
    provider_capacity::schemas(&mut schemas);
    provider_keys::schemas(&mut schemas);
    runs::schemas(&mut schemas);
    skills::schemas(&mut schemas);
    subscriptions::schemas(&mut schemas);
    let mut bearer = Http::new(HttpAuthScheme::Bearer);
    bearer.description =
        Some("Operator admin key. Grants administrative access across applications.".into());
    let mut components = ComponentsBuilder::new()
        .schemas_from_iter(schemas)
        .security_scheme(ADMIN_KEY, SecurityScheme::Http(bearer))
        .build();
    crate::openapi::schemas::flatten_workflow_nodes(&mut components)?;
    let paths = applications::operations()
        .into_iter()
        .chain(crate::catalog::operations(true))
        .chain(costs::operations())
        .chain(live::operations())
        .chain(models::operations())
        .chain(profiles::operations())
        .chain(provider_capacity::operations())
        .chain(provider_keys::operations())
        .chain(runs::operations())
        .chain(skills::operations())
        .chain(subscriptions::operations())
        .fold(PathsBuilder::new(), |paths, (path, item)| {
            paths.path(format!("{}{path}", super::PREFIX), item)
        });
    Ok(OpenApiBuilder::new()
        .info(
            InfoBuilder::new()
                .title("Patina Admin API")
                .version("1.0.0")
                .description(Some("Operator endpoints for the admin panel.")),
        )
        .paths(paths)
        .components(Some(components))
        .build())
}

type Schemas = Vec<(String, utoipa::openapi::RefOr<utoipa::openapi::Schema>)>;

macro_rules! schema_roots {
    ($($wire:ty),+ $(,)?) => {
        pub(super) fn schemas(schemas: &mut super::Schemas) {
            $(crate::openapi::schemas::collect::<$wire>(schemas);)+
        }
    };
}

use schema_roots;

fn operation(id: &str, tag: &str) -> OperationBuilder {
    base(id, ADMIN_KEY).tag(tag)
}

fn route(path: &'static str, method: HttpMethod, operation: OperationBuilder) -> Route {
    (path, PathItem::new(method, operation))
}

fn uncached_route(path: &'static str, method: HttpMethod, operation: OperationBuilder) -> Route {
    let mut operation = operation.build();
    for response in operation.responses.responses.values_mut() {
        if let RefOr::T(response) = response {
            response
                .headers
                .insert("Cache-Control".into(), no_store_header().into());
        }
    }
    (path, PathItem::new(method, operation))
}

fn validate(operation: OperationBuilder) -> OperationBuilder {
    errors(operation, &[("400", "Invalid parameters or request.")])
}

fn write<B: ToSchema>(id: &str, tag: &str) -> OperationBuilder {
    errors(
        validate(operation(id, tag)).request_body(Some(json_body::<B>())),
        &[("413", "Request body too large.")],
    )
}

fn json_extractor<B: ToSchema>(id: &str, tag: &str) -> OperationBuilder {
    errors(
        write::<B>(id, tag),
        &[("415", "Content type must be application/json.")],
    )
}

fn application_id() -> ParameterBuilder {
    parameter(
        "application_id",
        ParameterIn::Path,
        true,
        reference::<ApplicationId>(),
    )
}

fn profile_id() -> ParameterBuilder {
    parameter(
        "profile_id",
        ParameterIn::Path,
        true,
        reference::<ProfileId>(),
    )
}

fn name() -> ParameterBuilder {
    parameter(
        "name",
        ParameterIn::Path,
        true,
        string().pattern(Some("^[a-z0-9][a-z0-9-]{0,62}$")),
    )
}

fn formatted_string(format: KnownFormat) -> ObjectBuilder {
    string().format(Some(SchemaFormat::KnownFormat(format)))
}

fn no_store(response: ResponseBuilder) -> ResponseBuilder {
    response.header("Cache-Control", no_store_header())
}

fn no_store_header() -> Header {
    HeaderBuilder::new()
        .schema(Some(string().enum_values(Some(["no-store"]))))
        .build()
}

#[cfg(test)]
mod tests;
