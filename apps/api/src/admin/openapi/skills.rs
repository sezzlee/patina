use patina_contracts::admin::{
    ImportSkillLockRequest, ImportSkillRequest, SetSkillDefaultRequest, SkillList,
    SkillLockImportResponse, SkillUploadResponse, SkillUsage, SkillVersionList, SyncSkillRequest,
};
use utoipa::openapi::path::HttpMethod;

use crate::{
    admin::skills::{
        ENABLED, ENABLED_SKILL, OWNED, OWNED_DEFAULT, OWNED_IMPORT, OWNED_IMPORT_LOCK, OWNED_SKILL,
        OWNED_SYNC, OWNED_USAGE, OWNED_VERSIONS, SHARED, SHARED_DEFAULT, SHARED_IMPORT,
        SHARED_IMPORT_LOCK, SHARED_SKILL, SHARED_SYNC, SHARED_USAGE, SHARED_VERSIONS,
    },
    openapi::operations::{Route, errors, json, response},
    skills::openapi::{Scope, admin_operation, owned_operations, skill_id, uncached},
};

use super::{application_id, route, schema_roots, validate};

schema_roots!(
    SkillList,
    SkillVersionList,
    SkillUsage,
    SkillUploadResponse,
    SetSkillDefaultRequest,
    ImportSkillRequest,
    ImportSkillLockRequest,
    SkillLockImportResponse,
    SyncSkillRequest
);

pub(super) fn operations() -> Vec<Route> {
    let mut routes = owned_operations(
        Scope::AdminShared,
        [
            SHARED,
            SHARED_VERSIONS,
            SHARED_DEFAULT,
            SHARED_SKILL,
            SHARED_IMPORT,
            SHARED_IMPORT_LOCK,
            SHARED_SYNC,
        ],
    );
    routes.extend(owned_operations(
        Scope::AdminApplication,
        [
            OWNED,
            OWNED_VERSIONS,
            OWNED_DEFAULT,
            OWNED_SKILL,
            OWNED_IMPORT,
            OWNED_IMPORT_LOCK,
            OWNED_SYNC,
        ],
    ));
    for (path, id) in [
        (SHARED_USAGE, "getAdminSharedSkillUsage"),
        (OWNED_USAGE, "getAdminApplicationSkillUsage"),
    ] {
        let mut operation = validate(admin_operation(id)).parameter(skill_id());
        if path == OWNED_USAGE {
            operation = operation.parameter(application_id());
        }
        routes.push(route(
            path,
            HttpMethod::Get,
            errors(
                operation.response(
                    "200",
                    uncached(json::<SkillUsage>(
                        "Per-version and total usage over the last 30 days. Pins use run acceptance time and loads use the first successful load time.",
                    )),
                ),
                &[("404", "The skill was not found for this owner.")],
            ),
        ));
    }
    routes.push(route(
        ENABLED,
        HttpMethod::Get,
        errors(
            validate(admin_operation("listAdminEnabledSharedSkills"))
                .parameter(application_id())
                .response(
                    "200",
                    uncached(json::<SkillList>(
                        "Shared skills enabled for the application.",
                    )),
                ),
            &[("404", "The application was not found.")],
        ),
    ));
    for (method, id, description) in [
        (
            HttpMethod::Put,
            "enableAdminSharedSkill",
            "Shared skill enabled.",
        ),
        (
            HttpMethod::Delete,
            "disableAdminSharedSkill",
            "Shared skill disabled.",
        ),
    ] {
        routes.push(route(
            ENABLED_SKILL,
            method,
            errors(
                validate(admin_operation(id))
                    .parameter(application_id())
                    .parameter(skill_id())
                    .response("204", uncached(response(description))),
                &[("404", "The application or shared skill was not found.")],
            ),
        ));
    }
    routes
}
