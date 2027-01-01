use axum::http::Method;

const ALLOWED: &[(&str, &str)] = &[
    ("GET", "/execution-readiness"),
    ("GET", "/applications"),
    ("GET", "/applications/{application_id}"),
    ("PATCH", "/applications/{application_id}"),
    ("GET", "/applications/{application_id}/catalog"),
    ("GET", "/applications/{application_id}/catalog/{id}"),
    ("GET", "/applications/{application_id}/executions/{root_id}"),
    (
        "POST",
        "/applications/{application_id}/executions/{root_id}/resume",
    ),
    ("GET", "/applications/{application_id}/gateway"),
    ("GET", "/applications/{application_id}/mcp-servers"),
    (
        "GET",
        "/applications/{application_id}/mcp-servers/{server_id}",
    ),
    (
        "PUT",
        "/applications/{application_id}/profiles/{profile_id}",
    ),
    (
        "POST",
        "/applications/{application_id}/profiles/{profile_id}/revoke",
    ),
    ("GET", "/applications/{application_id}/shared-skills"),
    (
        "PUT",
        "/applications/{application_id}/shared-skills/{skill_id}",
    ),
    ("GET", "/applications/{application_id}/skills"),
    (
        "PUT",
        "/applications/{application_id}/skills/{skill_id}/default",
    ),
    (
        "GET",
        "/applications/{application_id}/skills/{skill_id}/usage",
    ),
    (
        "GET",
        "/applications/{application_id}/skills/{skill_id}/versions",
    ),
    ("GET", "/costs/budgets"),
    ("GET", "/costs/prices"),
    ("GET", "/costs/report"),
    ("GET", "/costs/runs/{run_id}"),
    ("GET", "/costs/subscription-fees"),
    ("GET", "/costs/top-runs"),
    ("GET", "/live"),
    ("GET", "/live/board"),
    ("GET", "/models"),
    ("GET", "/profiles"),
    ("GET", "/profiles/{profile_id}/revisions"),
    ("POST", "/profiles/{profile_id}/revisions"),
    ("GET", "/provider-capacity"),
    ("POST", "/provider-keys/{name}/check"),
    ("GET", "/runs"),
    ("POST", "/runs/{run_id}/cancel"),
    ("POST", "/runs/{run_id}/resume"),
    ("GET", "/skills"),
    ("PUT", "/skills/{skill_id}/default"),
    ("GET", "/skills/{skill_id}/usage"),
    ("GET", "/skills/{skill_id}/versions"),
    ("GET", "/subscription-statuses"),
    ("POST", "/subscriptions/{name}/refresh"),
];

pub(super) fn refusal(method: &Method, path: &str) -> Option<&'static str> {
    if method == Method::POST && path == "/runs/{run_id}/inputs/{input_id}" {
        return Some("The operator MCP key cannot answer questions.");
    }
    (method == Method::DELETE || !ALLOWED.contains(&(method.as_str(), path)))
        .then_some("The operator MCP key cannot perform this operation.")
}

#[cfg(test)]
mod tests {
    use super::ALLOWED;
    use crate::admin;
    use std::collections::BTreeSet;

    const PANEL_ONLY: &[(&str, &str)] = &[
        ("GET", "/problems"),
        ("GET", "/plugin-catalog"),
        ("GET", "/applications/{application_id}/plugins"),
        ("POST", "/applications/{application_id}/plugins"),
        ("POST", "/applications/{application_id}/plugins/preview"),
        ("GET", "/applications/{application_id}/plugins/{plugin_id}"),
        (
            "DELETE",
            "/applications/{application_id}/plugins/{plugin_id}",
        ),
        (
            "GET",
            "/applications/{application_id}/plugins/{plugin_id}/update",
        ),
        (
            "POST",
            "/applications/{application_id}/plugins/{plugin_id}/update",
        ),
        ("POST", "/applications"),
        ("POST", "/applications/{application_id}/catalog"),
        ("POST", "/applications/{application_id}/catalog/validate"),
        ("DELETE", "/applications/{application_id}/catalog/{id}"),
        (
            "POST",
            "/applications/{application_id}/catalog/{id}/rollback",
        ),
        (
            "GET",
            "/applications/{application_id}/catalog/{id}/versions",
        ),
        (
            "POST",
            "/applications/{application_id}/catalog/{id}/versions",
        ),
        (
            "GET",
            "/applications/{application_id}/catalog/{id}/versions/{version}",
        ),
        (
            "GET",
            "/applications/{application_id}/executions/{root_id}/plans",
        ),
        (
            "GET",
            "/applications/{application_id}/executions/{root_id}/plans/{plan_id}",
        ),
        (
            "POST",
            "/applications/{application_id}/executions/{root_id}/plans/{plan_id}/publication/preview",
        ),
        (
            "GET",
            "/applications/{application_id}/executions/{root_id}/plans/{plan_id}/publications/{receipt_id}",
        ),
        // Exact matchers can contain tool names. Keep both policy routes panel-only.
        ("GET", "/applications/{application_id}/gateway/catalog"),
        ("PUT", "/applications/{application_id}/gateway/catalog"),
        ("PATCH", "/applications/{application_id}/gateway"),
        ("POST", "/applications/{application_id}/gateway/discover"),
        ("GET", "/applications/{application_id}/gateway/tools"),
        (
            "PATCH",
            "/applications/{application_id}/gateway/tools/{tool_id}",
        ),
        ("POST", "/applications/{application_id}/keys"),
        (
            "POST",
            "/applications/{application_id}/keys/{key_id}/revoke",
        ),
        (
            "GET",
            "/applications/{application_id}/mcp-oauth/return-uris",
        ),
        (
            "POST",
            "/applications/{application_id}/mcp-oauth/return-uris",
        ),
        (
            "DELETE",
            "/applications/{application_id}/mcp-oauth/return-uris/{return_uri_id}",
        ),
        ("POST", "/applications/{application_id}/mcp-servers"),
        ("POST", "/applications/{application_id}/mcp-servers/probe"),
        (
            "DELETE",
            "/applications/{application_id}/mcp-servers/{server_id}",
        ),
        (
            "PATCH",
            "/applications/{application_id}/mcp-servers/{server_id}",
        ),
        (
            "PUT",
            "/applications/{application_id}/mcp-servers/{server_id}/secret-headers",
        ),
        (
            "DELETE",
            "/applications/{application_id}/mcp-servers/{server_id}/secret-headers",
        ),
        (
            "GET",
            "/applications/{application_id}/mcp-servers/{server_id}/oauth",
        ),
        (
            "PUT",
            "/applications/{application_id}/mcp-servers/{server_id}/oauth",
        ),
        (
            "DELETE",
            "/applications/{application_id}/mcp-servers/{server_id}/oauth",
        ),
        (
            "DELETE",
            "/applications/{application_id}/profiles/{profile_id}",
        ),
        (
            "DELETE",
            "/applications/{application_id}/shared-skills/{skill_id}",
        ),
        ("POST", "/applications/{application_id}/skills"),
        ("POST", "/applications/{application_id}/skills/import"),
        ("POST", "/applications/{application_id}/skills/import-lock"),
        ("DELETE", "/applications/{application_id}/skills/{skill_id}"),
        (
            "POST",
            "/applications/{application_id}/skills/{skill_id}/sync",
        ),
        ("POST", "/costs/prices"),
        ("POST", "/costs/subscription-fees"),
        ("GET", "/live/stream"),
        ("PUT", "/provider-capacity/credentials/{kind}/{name}"),
        ("POST", "/provider-capacity/scopes"),
        ("PATCH", "/provider-capacity/scopes/{scopeId}"),
        ("GET", "/provider-keys"),
        ("POST", "/provider-keys"),
        ("DELETE", "/provider-keys/{name}"),
        ("PUT", "/provider-keys/{name}/secret"),
        ("PUT", "/provider-keys/{name}/context-windows"),
        ("GET", "/runs/{run_id}"),
        ("GET", "/runs/{run_id}/inputs/{input_id}"),
        ("POST", "/runs/{run_id}/inputs/{input_id}"),
        ("GET", "/runs/{run_id}/events"),
        ("GET", "/runs/{run_id}/events/page"),
        ("POST", "/skills"),
        ("POST", "/skills/import"),
        ("POST", "/skills/import-lock"),
        ("DELETE", "/skills/{skill_id}"),
        ("POST", "/skills/{skill_id}/sync"),
        ("GET", "/subscriptions"),
        ("POST", "/subscriptions"),
        ("DELETE", "/subscriptions/{name}"),
        ("POST", "/subscriptions/{name}/login"),
        ("POST", "/subscriptions/{name}/login/callback"),
    ];

    #[test]
    fn admin_mcp_every_registered_route_has_one_decision() {
        let routes: BTreeSet<_> = admin::route_keys()
            .map(|(method, path)| (method.to_ascii_uppercase(), *path))
            .collect();
        let decisions: BTreeSet<_> = ALLOWED
            .iter()
            .chain(PANEL_ONLY)
            .map(|(method, path)| ((*method).to_owned(), *path))
            .collect();
        assert_eq!(decisions.len(), ALLOWED.len() + PANEL_ONLY.len());
        assert_eq!(routes, decisions);
        let config: serde_json::Value =
            serde_json::from_str(include_str!("../../../../deploy/mcp/operator.json")).unwrap();
        let catalog: BTreeSet<_> = config["operations"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        assert_eq!(
            catalog,
            ALLOWED
                .iter()
                .map(|(method, path)| {
                    assert_ne!(*method, "DELETE");
                    format!("{method} {}{path}", admin::PREFIX)
                })
                .collect()
        );
    }
}
