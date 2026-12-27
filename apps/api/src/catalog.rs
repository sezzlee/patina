use crate::{
    NoStore,
    error::ApiError,
    extract::{decode, idempotency_key},
    no_store,
};
use axum::{
    Extension, Json,
    extract::{
        Path, Query, Request, State,
        rejection::{PathRejection, QueryRejection},
    },
    http::StatusCode,
};
use patina_contracts::{
    ApplicationId,
    v1::{
        CatalogEntries, CatalogEntry, CatalogKind, CatalogRollbackResult, CatalogValidation,
        CatalogVersion, CatalogVersions, ErrorCode, RollbackCatalogWorkflow,
        ValidateCatalogDefinition,
    },
};
use patina_store::catalog::{self, CatalogError, Publication, Publisher, Refusal};
use serde::Deserialize;
use sqlx::PgPool;
use uuid::Uuid;

impl From<CatalogError> for ApiError {
    fn from(e: CatalogError) -> Self {
        let r = match e {
            CatalogError::Store(e) => return e.into(),
            CatalogError::Refused(r) => r,
        };
        match r {
            Refusal::WorkersUpdating => Self::new(
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorCode::Unavailable,
                "Workers are updating. Retry admission shortly.",
            ),
            Refusal::Invalid => Self::validation("definition"),
            Refusal::NotFound => Self::not_found("Catalog entry or dependency unavailable."),
            Refusal::AuthorityExceeded => Self::new(
                StatusCode::FORBIDDEN,
                ErrorCode::AuthorityExceeded,
                "Gateway access unavailable.",
            ),
            Refusal::Forbidden => Self::forbidden("Catalog management disabled."),
            Refusal::Unsupported => Self::unsupported("Incompatible definition."),
            Refusal::IdempotencyConflict => Self::new(
                StatusCode::CONFLICT,
                ErrorCode::IdempotencyConflict,
                "Publication key reused.",
            ),
            Refusal::ApprovalConflict => Self::new(
                StatusCode::CONFLICT,
                ErrorCode::Conflict,
                "Preview the candidate again and explicitly approve any schema change.",
            ),
            Refusal::SourceConflict => Self::new(
                StatusCode::CONFLICT,
                ErrorCode::Conflict,
                "The plan revision is not eligible for publication.",
            ),
            Refusal::Conflict => Self::new(
                StatusCode::CONFLICT,
                ErrorCode::CatalogVersionConflict,
                "Name or version conflict.",
            ),
            Refusal::Archived => Self::new(
                StatusCode::CONFLICT,
                ErrorCode::CatalogArchived,
                "Entry archived.",
            ),
        }
    }
}
#[derive(Deserialize, Default)]
pub(crate) struct Params {
    application_id: Option<Uuid>,
    id: Option<Uuid>,
    version: Option<i32>,
}
impl Params {
    fn scope(
        &self,
        app: Option<Extension<ApplicationId>>,
    ) -> Result<(ApplicationId, Publisher), ApiError> {
        match (app, self.application_id) {
            (Some(Extension(a)), None) => Ok((a, Publisher::Application)),
            (None, Some(a)) => Ok((ApplicationId(a), Publisher::Operator)),
            _ => Err(ApiError::internal()),
        }
    }
    fn entry(&self) -> Result<Uuid, ApiError> {
        self.id.ok_or_else(ApiError::internal)
    }
}
#[derive(Deserialize)]
pub(crate) struct Filter {
    kind: Option<CatalogKind>,
}
pub(crate) async fn list(
    State(pool): State<PgPool>,
    app: Option<Extension<ApplicationId>>,
    path: Result<Path<Params>, PathRejection>,
    query: Result<Query<Filter>, QueryRejection>,
) -> Result<NoStore<Json<CatalogEntries>>, ApiError> {
    let Path(p) = path?;
    let (app, _) = p.scope(app)?;
    let Query(filter) = query?;
    let result = CatalogEntries {
        entries: catalog::entries(&pool, app, None, filter.kind).await?,
    };
    Ok(no_store(Json(result)))
}
pub(crate) async fn validate(
    State(pool): State<PgPool>,
    app: Option<Extension<ApplicationId>>,
    path: Result<Path<Params>, PathRejection>,
    mut request: Request,
) -> Result<NoStore<Json<CatalogValidation>>, ApiError> {
    let Path(p) = path?;
    let (app, _) = p.scope(app)?;
    let input: ValidateCatalogDefinition = decode(&mut request)?;
    Ok(no_store(Json(
        catalog::validate(&pool, app, input.body).await?,
    )))
}
pub(crate) async fn create(
    State(pool): State<PgPool>,
    app: Option<Extension<ApplicationId>>,
    path: Result<Path<Params>, PathRejection>,
    mut request: Request,
) -> Result<NoStore<Json<CatalogVersion>>, ApiError> {
    let Path(p) = path?;
    let (app, author) = p.scope(app)?;
    let key = idempotency_key(request.headers())?.to_owned();
    let body = decode(&mut request)?;
    let result = catalog::publish(&pool, app, &key, author, Publication::Create(body)).await?;
    Ok(no_store(Json(result)))
}
pub(crate) async fn get(
    State(pool): State<PgPool>,
    app: Option<Extension<ApplicationId>>,
    path: Result<Path<Params>, PathRejection>,
) -> Result<NoStore<Json<CatalogEntry>>, ApiError> {
    let Path(p) = path?;
    let (app, _) = p.scope(app)?;
    let result = catalog::entries(&pool, app, Some(p.entry()?), None)
        .await?
        .pop()
        .ok_or_else(ApiError::internal)?;
    Ok(no_store(Json(result)))
}
pub(crate) async fn archive(
    State(pool): State<PgPool>,
    app: Option<Extension<ApplicationId>>,
    path: Result<Path<Params>, PathRejection>,
) -> Result<StatusCode, ApiError> {
    let Path(p) = path?;
    let (app, author) = p.scope(app)?;
    catalog::archive(&pool, app, p.entry()?, author).await?;
    Ok(StatusCode::NO_CONTENT)
}
pub(crate) async fn history(
    State(pool): State<PgPool>,
    app: Option<Extension<ApplicationId>>,
    path: Result<Path<Params>, PathRejection>,
) -> Result<NoStore<Json<CatalogVersions>>, ApiError> {
    let Path(p) = path?;
    let (app, _) = p.scope(app)?;
    let result = CatalogVersions {
        versions: catalog::versions(&pool, app, p.entry()?, None).await?,
    };
    Ok(no_store(Json(result)))
}
pub(crate) async fn publish(
    State(pool): State<PgPool>,
    app: Option<Extension<ApplicationId>>,
    path: Result<Path<Params>, PathRejection>,
    mut request: Request,
) -> Result<NoStore<Json<CatalogVersion>>, ApiError> {
    let Path(p) = path?;
    let (app, author) = p.scope(app)?;
    let key = idempotency_key(request.headers())?.to_owned();
    let body = decode(&mut request)?;
    let result = catalog::publish(
        &pool,
        app,
        &key,
        author,
        Publication::Version(p.entry()?, body),
    )
    .await?;
    Ok(no_store(Json(result)))
}
pub(crate) async fn rollback(
    State(pool): State<PgPool>,
    app: Option<Extension<ApplicationId>>,
    path: Result<Path<Params>, PathRejection>,
    mut request: Request,
) -> Result<NoStore<Json<CatalogRollbackResult>>, ApiError> {
    let Path(p) = path?;
    let (app, author) = p.scope(app)?;
    let key = idempotency_key(request.headers())?.to_owned();
    let body: RollbackCatalogWorkflow = decode(&mut request)?;
    let result = catalog::rollback(&pool, app, p.entry()?, &key, author, &body).await?;
    Ok(no_store(Json(result)))
}

pub(crate) async fn version(
    State(pool): State<PgPool>,
    app: Option<Extension<ApplicationId>>,
    path: Result<Path<Params>, PathRejection>,
) -> Result<NoStore<Json<CatalogVersion>>, ApiError> {
    let Path(p) = path?;
    let (app, _) = p.scope(app)?;
    let result = catalog::versions(&pool, app, p.entry()?, p.version)
        .await?
        .pop()
        .ok_or_else(ApiError::internal)?;
    Ok(no_store(Json(result)))
}

#[cfg(feature = "openapi")]
pub(crate) fn schemas(s: &mut Vec<(String, utoipa::openapi::RefOr<utoipa::openapi::Schema>)>) {
    use crate::openapi::schemas::collect;
    collect::<ValidateCatalogDefinition>(s);
    collect::<CatalogValidation>(s);
    collect::<patina_contracts::v1::PreviewPlanPublication>(s);
    collect::<patina_contracts::v1::PlanPublicationPreview>(s);
    collect::<patina_contracts::v1::PlanPublicationReceipt>(s);
    collect::<patina_contracts::v1::CatalogEntry>(s);
    collect::<patina_contracts::v1::CatalogEntries>(s);
    collect::<patina_contracts::v1::CatalogVersion>(s);
    collect::<patina_contracts::v1::CatalogVersions>(s);
    collect::<patina_contracts::v1::CreateCatalogEntry>(s);
    collect::<patina_contracts::v1::PublishCatalogVersion>(s);
    collect::<RollbackCatalogWorkflow>(s);
    collect::<CatalogRollbackResult>(s);
    collect::<patina_contracts::v1::CatalogRollbackReceipt>(s);
    collect::<patina_contracts::v1::WorkflowSelector>(s);
    collect::<patina_contracts::v1::WorkflowNode>(s);
    collect::<patina_contracts::v1::WorkflowExpression>(s);
    collect::<patina_contracts::v1::WorkflowTemplatePart>(s);
    collect::<patina_contracts::v1::WorkflowPathSegment>(s);
    collect::<patina_contracts::v1::WorkflowComparison>(s);
    collect::<patina_contracts::v1::CatalogKind>(s);
}
#[cfg(feature = "openapi")]
pub(crate) fn operations(admin: bool) -> Vec<crate::openapi::operations::Route> {
    use crate::openapi::operations::{
        APPLICATION_KEY, Route, base, errors, integer, json, json_body, parameter, reference,
        response, string,
    };
    use utoipa::openapi::path::{HttpMethod, ParameterIn, PathItem};
    let scoped = |id: &str| {
        if admin {
            crate::admin::openapi::operator_operation(id).parameter(parameter(
                "application_id",
                ParameterIn::Path,
                true,
                reference::<ApplicationId>(),
            ))
        } else {
            base(id, APPLICATION_KEY)
        }
    };
    use utoipa::openapi::schema::{KnownFormat, SchemaFormat};
    let entry_id = || {
        parameter(
            "id",
            ParameterIn::Path,
            true,
            string().format(Some(SchemaFormat::KnownFormat(KnownFormat::Uuid))),
        )
    };
    let operation = |id: &str| errors(scoped(id), &[("400", "Invalid request.")]);
    let entry = |id: &str| {
        errors(
            operation(id),
            &[("404", "Unavailable entry or dependency.")],
        )
    };
    let management = |id: &str| {
        if admin {
            entry(id)
        } else {
            errors(entry(id), &[("403", "Management forbidden.")])
        }
    };
    let publication = |id: &str| {
        errors(
            management(id),
            &[
                ("409", "Publication conflict."),
                ("413", "Request body too large."),
                ("422", "Unsupported configuration."),
            ],
        )
    };
    let routes: Vec<Route> = vec![
        (
            if admin {
                "/applications/{application_id}/catalog/validate"
            } else {
                "/v1/catalog/validate"
            },
            PathItem::new(
                HttpMethod::Post,
                errors(
                    scoped("validateCatalogDefinition"),
                    &[
                        ("400", "Invalid request."),
                        ("404", "Application unavailable."),
                        ("413", "Request body too large."),
                    ],
                )
                .request_body(Some(json_body::<ValidateCatalogDefinition>()))
                .response(
                    "200",
                    json::<CatalogValidation>("All issues, or the completed definition."),
                ),
            ),
        ),
        (
            if admin {
                "/applications/{application_id}/catalog"
            } else {
                "/v1/catalog"
            },
            PathItem::new(
                HttpMethod::Get,
                operation("listCatalogEntries")
                    .parameter(parameter(
                        "kind",
                        ParameterIn::Query,
                        false,
                        reference::<CatalogKind>(),
                    ))
                    .response("200", json::<CatalogEntries>("Catalog result.")),
            ),
        ),
        (
            if admin {
                "/applications/{application_id}/catalog"
            } else {
                "/v1/catalog"
            },
            PathItem::new(
                HttpMethod::Post,
                publication("createCatalogEntry")
                    .parameter(crate::openapi::operations::idempotency_key())
                    .request_body(Some(json_body::<patina_contracts::v1::CreateCatalogEntry>()))
                    .response("200", json::<CatalogVersion>("Catalog result.")),
            ),
        ),
        (
            if admin {
                "/applications/{application_id}/catalog/{id}"
            } else {
                "/v1/catalog/{id}"
            },
            PathItem::new(
                HttpMethod::Get,
                entry("getCatalogEntry")
                    .parameter(entry_id())
                    .response("200", json::<CatalogEntry>("Catalog result.")),
            ),
        ),
        (
            if admin {
                "/applications/{application_id}/catalog/{id}"
            } else {
                "/v1/catalog/{id}"
            },
            PathItem::new(
                HttpMethod::Delete,
                management("archiveCatalogEntry")
                    .parameter(entry_id())
                    .response("204", response("Archived.")),
            ),
        ),
        (
            if admin {
                "/applications/{application_id}/catalog/{id}/versions"
            } else {
                "/v1/catalog/{id}/versions"
            },
            PathItem::new(
                HttpMethod::Get,
                entry("listCatalogVersions")
                    .parameter(entry_id())
                    .response("200", json::<CatalogVersions>("Catalog result.")),
            ),
        ),
        (
            if admin {
                "/applications/{application_id}/catalog/{id}/versions"
            } else {
                "/v1/catalog/{id}/versions"
            },
            PathItem::new(
                HttpMethod::Post,
                publication("publishCatalogVersion")
                    .parameter(entry_id())
                    .parameter(crate::openapi::operations::idempotency_key())
                    .request_body(Some(
                        json_body::<patina_contracts::v1::PublishCatalogVersion>(),
                    ))
                    .response("200", json::<CatalogVersion>("Catalog result.")),
            ),
        ),
        (
            if admin {
                "/applications/{application_id}/catalog/{id}/rollback"
            } else {
                "/v1/catalog/{id}/rollback"
            },
            PathItem::new(
                HttpMethod::Post,
                errors(
                    publication("rollbackCatalogWorkflow"),
                    &[("503", "Worker fleet updating.")],
                )
                .parameter(entry_id())
                .parameter(crate::openapi::operations::idempotency_key())
                .request_body(Some(json_body::<RollbackCatalogWorkflow>()))
                .response(
                    "200",
                    json::<CatalogRollbackResult>("New workflow version and rollback receipt."),
                ),
            ),
        ),
        (
            if admin {
                "/applications/{application_id}/catalog/{id}/versions/{version}"
            } else {
                "/v1/catalog/{id}/versions/{version}"
            },
            PathItem::new(
                HttpMethod::Get,
                entry("getCatalogVersion")
                    .parameter(entry_id())
                    .parameter(parameter("version", ParameterIn::Path, true, integer()))
                    .response("200", json::<CatalogVersion>("Catalog result.")),
            ),
        ),
    ];
    routes
}
