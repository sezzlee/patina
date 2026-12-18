use patina_contracts::{
    ApplicationId,
    v1::{
        ImportSkillLockRequest, ImportSkillRequest, SetSkillDefaultRequest, SkillList,
        SkillLockImportResponse, SkillUploadResponse, SkillVersionList, SyncSkillRequest,
    },
};
use utoipa::openapi::{
    HeaderBuilder, ResponseBuilder,
    path::{HttpMethod, OperationBuilder, ParameterIn, PathItem},
    schema::{KnownFormat, ObjectBuilder, SchemaFormat, Type},
};

use crate::openapi::operations::{
    APPLICATION_KEY, BINARY, Route, base, binary, body, errors, json, json_body, parameter,
    reference, response, string,
};

#[derive(Clone, Copy)]
pub(crate) enum Scope {
    Application,
    AdminApplication,
    AdminShared,
}

pub(crate) fn operations() -> Vec<Route> {
    owned_operations(
        Scope::Application,
        [
            "/v1/skills",
            "/v1/skills/{skill_id}/versions",
            "/v1/skills/{skill_id}/default",
            "/v1/skills/{skill_id}",
            "/v1/skills/import",
            "/v1/skills/import-lock",
            "/v1/skills/{skill_id}/sync",
        ],
    )
}

impl Scope {
    fn operation(self, action: &str, resource: &str) -> OperationBuilder {
        let scope = match self {
            Self::Application => "",
            Self::AdminApplication => "AdminApplication",
            Self::AdminShared => "AdminShared",
        };
        let id = format!("{action}{scope}{resource}");
        let operation = match self {
            Self::Application => base(&id, APPLICATION_KEY),
            Self::AdminApplication | Self::AdminShared => admin_operation(&id),
        };
        if matches!(self, Self::AdminApplication) {
            operation.parameter(parameter(
                "application_id",
                ParameterIn::Path,
                true,
                reference::<ApplicationId>(),
            ))
        } else {
            operation
        }
    }
}

pub(crate) fn admin_operation(id: &str) -> OperationBuilder {
    crate::admin::openapi::operator_operation(id).tag("Skills")
}

pub(crate) fn skill_id() -> utoipa::openapi::path::ParameterBuilder {
    parameter(
        "skill_id",
        ParameterIn::Path,
        true,
        string().format(Some(SchemaFormat::KnownFormat(KnownFormat::Uuid))),
    )
}

pub(crate) fn uncached(response: ResponseBuilder) -> ResponseBuilder {
    response.header(
        "Cache-Control",
        HeaderBuilder::new()
            .schema(Some(string().enum_values(Some(["no-store"]))))
            .build(),
    )
}

fn upload_operation(scope: Scope) -> OperationBuilder {
    let mut upload_body = body(super::ZIP, binary());
    upload_body.content.insert(BINARY.into(), binary().into());
    let mut upload = scope
        .operation("upload", "Skill")
        .request_body(Some(upload_body))
        .response(
            "201",
            uncached(json::<SkillUploadResponse>("New immutable version.")),
        )
        .response(
            "200",
            uncached(json::<SkillUploadResponse>(
                "Existing version with the same package digest.",
            )),
        );
    if matches!(scope, Scope::AdminShared) {
        upload = upload.description(Some(
            "Upload a ZIP up to 8 MiB. Set the default separately to publish a version.",
        ));
    } else {
        upload = upload
            .description(Some(
                "Upload a ZIP up to 8 MiB. The default changes only when makeDefault is true.",
            ))
            .parameter(parameter(
                "makeDefault",
                ParameterIn::Query,
                false,
                ObjectBuilder::new()
                    .schema_type(Type::Boolean)
                    .default(Some(false.into())),
            ));
    }
    errors(
        upload,
        &[
            ("400", "Invalid upload parameters or ZIP package."),
            ("404", "The skill or owning application was not found."),
            ("413", "ZIP exceeds the upload limit."),
            ("422", "Skill file storage is unavailable."),
        ],
    )
}

fn github_operation(scope: Scope, sync: bool) -> OperationBuilder {
    let operation = if sync {
        errors(
            scope
                .operation("sync", "Skill")
                .parameter(skill_id())
                .request_body(Some(json_body::<SyncSkillRequest>())),
            &[(
                "409",
                "The skill belongs to a plugin, has no GitHub source or changed during sync.",
            )],
        )
    } else {
        scope
            .operation("import", "Skill")
            .request_body(Some(json_body::<ImportSkillRequest>()))
    };
    let operation = if matches!(scope, Scope::Application) {
        operation
    } else {
        errors(
            operation,
            &[("415", "Content type must be application/json.")],
        )
    };
    errors(
        operation
            .response(
                "201",
                uncached(json::<SkillUploadResponse>("New immutable version.")),
            )
            .response(
                "200",
                uncached(json::<SkillUploadResponse>(
                    "The package already has an immutable version.",
                )),
            ),
        &[
            (
                "400",
                "Invalid request, invalid package, or ambiguous skill selection.",
            ),
            (
                "404",
                "The application, skill, repository, or ref was not found.",
            ),
            (
                "413",
                "The request or GitHub archive exceeds the size limit.",
            ),
            ("422", "Skill file storage is unavailable."),
            ("429", "GitHub is rate limited."),
            (
                "502",
                "GitHub could not be reached or returned an invalid response.",
            ),
        ],
    )
}

pub(crate) fn owned_operations(
    scope: Scope,
    [skills, versions, default, skill, import, import_lock, sync]: [&'static str; 7],
) -> Vec<Route> {
    let mut list = scope.operation("list", "Skills").response(
        "200",
        uncached(json::<SkillList>("Skills in this collection.")),
    );
    if matches!(scope, Scope::AdminApplication) {
        list = errors(
            list,
            &[
                ("400", "Invalid application ID."),
                ("404", "The application was not found."),
            ],
        );
    }
    let missing_skill = ("404", "The skill was not found.");
    let invalid_id = ("400", "Invalid route parameters.");
    let mut set_default = scope
        .operation("set", "SkillDefault")
        .parameter(skill_id())
        .request_body(Some(json_body::<SetSkillDefaultRequest>()))
        .response(
            "204",
            uncached(response("Default updated. Null clears the default.")),
        );
    if !matches!(scope, Scope::Application) {
        set_default = errors(
            set_default,
            &[("415", "Content type must be application/json.")],
        );
    }
    vec![
        (
            import,
            PathItem::new(HttpMethod::Post, github_operation(scope, false)),
        ),
        (
            import_lock,
            PathItem::new(HttpMethod::Post, lock_operation(scope)),
        ),
        (
            sync,
            PathItem::new(HttpMethod::Post, github_operation(scope, true)),
        ),
        (skills, PathItem::new(HttpMethod::Get, list)),
        (
            skills,
            PathItem::new(HttpMethod::Post, upload_operation(scope)),
        ),
        (
            versions,
            PathItem::new(
                HttpMethod::Get,
                errors(
                    scope
                        .operation("list", "SkillVersions")
                        .parameter(skill_id())
                        .response(
                            "200",
                            uncached(json::<SkillVersionList>("Versions in descending order.")),
                        ),
                    &[invalid_id, missing_skill],
                ),
            ),
        ),
        (
            default,
            PathItem::new(
                HttpMethod::Put,
                errors(
                    set_default,
                    &[
                        ("400", "Invalid route parameters or request."),
                        ("404", "The skill or requested version was not found."),
                        ("413", "Request body too large."),
                    ],
                ),
            ),
        ),
        (
            skill,
            PathItem::new(
                HttpMethod::Delete,
                errors(
                    scope
                        .operation("delete", "Skill")
                        .parameter(skill_id())
                        .response("204", uncached(response("Skill removed."))),
                    &[
                        invalid_id,
                        missing_skill,
                        (
                            "409",
                            "The skill belongs to a plugin or an unfinished run uses it.",
                        ),
                    ],
                ),
            ),
        ),
    ]
}

fn lock_operation(scope: Scope) -> OperationBuilder {
    let operation = errors(
        scope
            .operation("import", "SkillLock")
            .request_body(Some(json_body::<ImportSkillLockRequest>()))
            .response(
                "200",
                uncached(json::<SkillLockImportResponse>(
                    "One result per entry in file order. A GitHub rate limit fails the remaining entries with a retry reason.",
                )),
            ),
        &[
            ("400", "Invalid lock file, route parameters, or shared default."),
            ("413", "The lock file exceeds 256 KiB or 64 skills."),
            ("415", "Content type must be application/json."),
        ],
    );
    if matches!(scope, Scope::AdminApplication | Scope::Application) {
        errors(operation, &[("404", "The application was not found.")])
    } else {
        operation
    }
}
