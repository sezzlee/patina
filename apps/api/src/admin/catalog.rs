use crate::catalog::{archive, create, get, history, list, publish, validate, version};

admin_routes! {
    () {
        get "/applications/{application_id}/catalog" => list;
        post "/applications/{application_id}/catalog" => create;
        post "/applications/{application_id}/catalog/validate" => validate;
        get "/applications/{application_id}/catalog/{id}" => get;
        delete "/applications/{application_id}/catalog/{id}" => archive;
        get "/applications/{application_id}/catalog/{id}/versions" => history;
        post "/applications/{application_id}/catalog/{id}/versions" => publish;
        get "/applications/{application_id}/catalog/{id}/versions/{version}" => version;
    }
    layer axum::middleware::from_fn(crate::parse_body)
}
