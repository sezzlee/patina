use super::{
    application_id, formatted_string, json_extractor, operation, route, schema_roots, validate,
};
use crate::{
    admin::plugins::{BY_ID, CATALOG, PREVIEW, ROOT, UPDATE},
    openapi::operations::{Route, errors, json, parameter, response},
};
use patina_contracts::admin::{
    InstallPluginRequest, InstalledPlugin, PluginCatalog, PluginList, PluginPreview, PluginUpdate,
    PreviewPluginRequest, UpdatePluginRequest,
};
use utoipa::openapi::{
    path::{HttpMethod, OperationBuilder, ParameterIn},
    schema::{KnownFormat, ObjectBuilder, Type},
};

schema_roots!(
    PluginCatalog,
    PluginList,
    PluginPreview,
    PluginUpdate,
    InstalledPlugin,
    PreviewPluginRequest,
    InstallPluginRequest,
    UpdatePluginRequest
);
const TAG: &str = "Plugins";

fn remote(op: OperationBuilder) -> OperationBuilder {
    errors(
        op,
        &[
            ("404", "Repository, plugin or application not found."),
            ("409", "Plugin changed, is in use or already installed."),
            ("413", "Archive too large."),
            ("422", "Catalog disabled or unsupported plugin."),
            ("429", "GitHub rate limit."),
            ("502", "GitHub unavailable."),
        ],
    )
}

pub(super) fn operations() -> Vec<Route> {
    let id = || {
        parameter(
            "plugin_id",
            ParameterIn::Path,
            true,
            formatted_string(KnownFormat::Uuid),
        )
    };
    let local = |op| {
        errors(validate(op), &[("404", "Application or plugin not found.")])
            .parameter(application_id())
    };
    vec![
        route(
            CATALOG,
            HttpMethod::Get,
            remote(
                validate(operation("getPluginCatalog", TAG))
                    .parameter(parameter(
                        "refresh",
                        ParameterIn::Query,
                        false,
                        ObjectBuilder::new().schema_type(Type::Boolean),
                    ))
                    .response("200", json::<PluginCatalog>("Marketplace entries.")),
            ),
        ),
        route(
            ROOT,
            HttpMethod::Get,
            local(operation("listApplicationPlugins", TAG))
                .response("200", json::<PluginList>("Installed plugins.")),
        ),
        route(
            BY_ID,
            HttpMethod::Get,
            local(operation("getApplicationPlugin", TAG))
                .parameter(id())
                .response("200", json::<InstalledPlugin>("Installed plugin.")),
        ),
        route(
            BY_ID,
            HttpMethod::Delete,
            errors(
                local(operation("uninstallApplicationPlugin", TAG))
                    .parameter(id())
                    .response("204", response("Plugin removed.")),
                &[("409", "Plugin in use or changed.")],
            ),
        ),
        route(
            PREVIEW,
            HttpMethod::Post,
            remote(
                json_extractor::<PreviewPluginRequest>("previewApplicationPlugin", TAG)
                    .parameter(application_id())
                    .response(
                        "200",
                        json::<PluginPreview>("Supported and rejected components."),
                    ),
            ),
        ),
        route(
            ROOT,
            HttpMethod::Post,
            remote(
                json_extractor::<InstallPluginRequest>("installApplicationPlugin", TAG)
                    .parameter(application_id())
                    .response(
                        "201",
                        json::<InstalledPlugin>("Installed plugin and server setup."),
                    ),
            ),
        ),
        route(
            UPDATE,
            HttpMethod::Get,
            remote(
                validate(operation("checkApplicationPluginUpdate", TAG))
                    .parameter(application_id())
                    .parameter(id())
                    .response(
                        "200",
                        json::<PluginUpdate>("Changes at the current commit."),
                    ),
            ),
        ),
        route(
            UPDATE,
            HttpMethod::Post,
            remote(
                json_extractor::<UpdatePluginRequest>("updateApplicationPlugin", TAG)
                    .parameter(application_id())
                    .parameter(id())
                    .response(
                        "200",
                        json::<InstalledPlugin>("Updated plugin and server setup."),
                    ),
            ),
        ),
    ]
}
