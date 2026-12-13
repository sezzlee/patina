use patina_contracts::{
    RunId, SessionId,
    v1::{ErrorResponse, SessionFilePath},
};
use utoipa::{
    ToSchema,
    openapi::{
        Content, ContentBuilder, HeaderBuilder, Ref, RefOr, Required, ResponseBuilder,
        extensions::ExtensionsBuilder,
        path::{OperationBuilder, ParameterBuilder, ParameterIn, PathItem},
        request_body::RequestBodyBuilder,
        schema::{KnownFormat, ObjectBuilder, Schema, SchemaFormat, Type},
        security::SecurityRequirement,
    },
};

pub(crate) const APPLICATION_KEY: &str = "applicationKey";
pub(crate) const ACCOUNTING_KEY: &str = "accountingKey";
pub(crate) const ALLOCATION_KEY: &str = "allocationKey";
pub(crate) const JSON: &str = "application/json";
pub(crate) const BINARY: &str = "application/octet-stream";

pub(crate) type Route = (&'static str, PathItem);

pub(crate) fn base(id: &str, key: &str) -> OperationBuilder {
    errors(
        OperationBuilder::new()
            .operation_id(Some(id))
            .security(bearer(key)),
        &[
            ("401", "The bearer credential is missing or invalid."),
            ("500", "Internal error."),
        ],
    )
}

pub(crate) fn bearer(key: &str) -> SecurityRequirement {
    SecurityRequirement::new(key, std::iter::empty::<&str>())
}

pub(crate) fn scoped(id: &str) -> OperationBuilder {
    errors(
        base(id, APPLICATION_KEY)
            .parameter(parameter(
                "Patina-Tenant",
                ParameterIn::Header,
                true,
                scope_name(),
            ))
            .parameter(parameter(
                "Patina-Actor",
                ParameterIn::Header,
                true,
                scope_name(),
            )),
        &[("400", "Invalid route parameters, scope headers or request.")],
    )
}

pub(crate) fn parameter(
    name: &str,
    location: ParameterIn,
    required: bool,
    schema: impl Into<RefOr<Schema>>,
) -> ParameterBuilder {
    ParameterBuilder::new()
        .name(name)
        .parameter_in(location)
        .required(if required {
            Required::True
        } else {
            Required::False
        })
        .schema(Some(schema))
}

pub(crate) fn scope_name() -> ObjectBuilder {
    string().pattern(Some("^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$"))
}

pub(crate) fn session_id() -> ParameterBuilder {
    parameter(
        "session_id",
        ParameterIn::Path,
        true,
        reference::<SessionId>(),
    )
}

pub(crate) fn run_id() -> ParameterBuilder {
    parameter("run_id", ParameterIn::Path, true, reference::<RunId>())
}

pub(crate) fn file_path() -> ParameterBuilder {
    parameter(
        "path",
        ParameterIn::Query,
        true,
        reference::<SessionFilePath>(),
    )
}

pub(crate) fn idempotency_key() -> ParameterBuilder {
    parameter(
        "Idempotency-Key",
        ParameterIn::Header,
        true,
        string().pattern(Some("^[!-~]{1,255}$")),
    )
}

pub(crate) fn reference<T: ToSchema>() -> Ref {
    Ref::from_schema_name(T::name())
}

pub(crate) fn string() -> ObjectBuilder {
    ObjectBuilder::new().schema_type(Type::String)
}

pub(crate) fn integer() -> ObjectBuilder {
    ObjectBuilder::new().schema_type(Type::Integer)
}

pub(crate) fn binary() -> Content {
    Content::new(Some(
        string().format(Some(SchemaFormat::KnownFormat(KnownFormat::Binary))),
    ))
}

pub(crate) fn body(media: &str, content: Content) -> utoipa::openapi::request_body::RequestBody {
    RequestBodyBuilder::new()
        .required(Some(Required::True))
        .content(media, content)
        .build()
}

pub(crate) fn json_body<T: ToSchema>() -> utoipa::openapi::request_body::RequestBody {
    body(JSON, Content::new(Some(reference::<T>())))
}

pub(crate) fn response(description: &str) -> ResponseBuilder {
    ResponseBuilder::new().description(description).header(
        "X-Request-Id",
        HeaderBuilder::new()
            .schema(Some(
                string().format(Some(SchemaFormat::KnownFormat(KnownFormat::Uuid))),
            ))
            .build(),
    )
}

pub(crate) fn json<T: ToSchema>(description: &str) -> ResponseBuilder {
    response(description).content(JSON, Content::new(Some(reference::<T>())))
}

pub(crate) fn errors(operation: OperationBuilder, statuses: &[(&str, &str)]) -> OperationBuilder {
    statuses
        .iter()
        .fold(operation, |operation, (code, message)| {
            let mut response = json::<ErrorResponse>(message);
            if *code == "429" {
                response = response.header(
                    "Retry-After",
                    HeaderBuilder::new()
                        .schema(Some(integer().minimum(Some(0))))
                        .build(),
                );
            }
            operation.response(*code, response)
        })
}

pub(crate) fn sse(component: &str, description: &str) -> Content {
    ContentBuilder::new()
        .schema(Some(string()))
        .description(Some(description))
        .extensions(Some(
            ExtensionsBuilder::new()
                .add(
                    "sse-data-schema",
                    serde_json::json!({
                        "$ref": Ref::from_schema_name(component).ref_location
                    }),
                )
                .build(),
        ))
        .build()
}
