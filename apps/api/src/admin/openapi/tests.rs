use std::{collections::BTreeSet, fs, path::Path};

use patina_contracts::admin::{
    CapacityScopeSettings, CreateModelPriceRevision, ModelPriceRevision, SetCapacityScopeRequest,
    SetCredentialCapacityRequest, UpdateApplicationRequest,
};
use serde_json::{Value, json};

use super::document;
use crate::{admin, openapi::assert_references};

const ID: &str = "019b0000-0000-7000-8000-000000000001";
const ERROR_REF: &str = "#/components/schemas/ErrorResponse";

#[test]
fn openapi_admin_route_parity_and_authority() -> Result<(), Box<dyn std::error::Error>> {
    let spec = serde_json::to_value(document()?)?;
    let mut actual = BTreeSet::new();
    let mut ids = BTreeSet::new();
    let schemes = object(&spec["components"]["securitySchemes"]);
    assert_eq!(schemes.len(), 1);
    assert_eq!(schemes["adminKey"]["type"], "http");
    assert_eq!(schemes["adminKey"]["scheme"], "bearer");

    for (path, item) in object(&spec["paths"]) {
        assert!(path.starts_with("/admin/v1/"));
        for (method, op) in object(item) {
            actual.insert((method.as_str(), path.clone()));
            let id = op["operationId"].as_str().expect("operation ID");
            assert!(ids.insert(id), "duplicate operation ID {id}");
            assert_eq!(op["security"], json!([{"adminKey": []}]));
            assert_eq!(
                op["responses"]["401"]["content"]["application/json"]["schema"]["$ref"],
                ERROR_REF
            );
            assert_eq!(
                op["responses"]["403"]["content"]["application/json"]["schema"]["$ref"],
                ERROR_REF
            );
            if let Some(parameters) = op["parameters"].as_array() {
                let headers: Vec<_> = parameters
                    .iter()
                    .filter(|p| p["in"] == "header")
                    .map(|p| &p["name"])
                    .collect();
                if matches!(
                    id,
                    "createCatalogEntry"
                        | "publishCatalogVersion"
                        | "rollbackCatalogWorkflow"
                        | "resumeAdminRun"
                        | "resumeAdminExecution"
                ) {
                    assert_eq!(headers, ["Idempotency-Key"]);
                } else if id == "streamAdminRunEvents" {
                    assert_eq!(headers, ["Last-Event-ID"]);
                } else {
                    assert!(headers.is_empty());
                }
            }
        }
    }

    let preview = &spec["paths"]["/admin/v1/applications/{application_id}/executions/{root_id}/plans/{plan_id}/publication/preview"]
        ["post"];
    assert_eq!(preview["operationId"], "previewAdminPlanPublication");
    assert_eq!(
        preview["requestBody"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/PreviewPlanPublication"
    );
    assert_eq!(
        preview["responses"]["200"]["headers"]["Cache-Control"]["schema"]["enum"],
        json!(["no-store"])
    );
    assert_eq!(
        preview["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/PlanPublicationPreview"
    );

    assert!(!ids.contains("publishPlan"));
    assert!(ids.contains("getAdminPlanPublication"));
    assert!(spec["paths"].get("/admin/v1/applications/{application_id}/executions/{root_id}/plans/{plan_id}/publication").is_none());
    let inventory: Vec<_> = admin::route_keys()
        .map(|&(method, path)| (method, format!("{}{path}", admin::PREFIX)))
        .collect();
    let expected: BTreeSet<_> = inventory.iter().cloned().collect();
    assert_eq!(
        inventory.len(),
        expected.len(),
        "duplicate route registration"
    );
    assert_eq!(actual, expected);
    assert_references(&spec, &spec);
    Ok(())
}

#[test]
fn openapi_admin_update_and_profile_directions() -> Result<(), Box<dyn std::error::Error>> {
    let spec = serde_json::to_value(document()?)?;
    let schemas = &spec["components"]["schemas"];
    let update = &schemas["UpdateApplicationRequest"];
    assert_eq!(update["additionalProperties"], false);
    assert!(!requires(update, "toolGateway"));
    assert!(admits_null(&update["properties"]["toolGateway"]));
    assert!(!admits_null(&update["properties"]["limits"]));
    let clear: UpdateApplicationRequest = serde_json::from_value(json!({"toolGateway": null}))?;
    assert!(matches!(clear.tool_gateway, Some(None)));
    let keep: UpdateApplicationRequest = serde_json::from_value(json!({}))?;
    assert!(keep.tool_gateway.is_none());

    let limits = &schemas["UpdateApplicationLimits"];
    for field in ["maxActiveRunsPerTenant", "runQuota"] {
        assert!(requires(limits, field));
        assert!(admits_null(&limits["properties"][field]));
    }
    let application = &schemas["Application"];
    assert!(requires(application, "toolGateway"));
    assert!(admits_null(&application["properties"]["toolGateway"]));
    assert_ne!(
        application["properties"]["envelope"]["additionalProperties"],
        false
    );
    assert_eq!(
        schemas["ApplicationEnvelope"]["additionalProperties"],
        false
    );
    assert_eq!(
        schemas["PublishCapabilities"]["additionalProperties"],
        false
    );
    assert!(!requires(&schemas["PublishCapabilities"], "imageInput"));
    assert!(requires(&schemas["Capabilities"], "imageInput"));
    let defaults = &schemas["PublishSettings"]["properties"];
    assert_eq!(defaults["model"]["type"], "string");
    assert_eq!(
        defaults["effort"]["$ref"],
        "#/components/schemas/ReasoningEffort"
    );
    let gateway = &schemas["ProfileToolPolicy"]["properties"]["gateway"]["oneOf"];
    assert_eq!(gateway[0]["properties"]["mode"]["enum"], json!(["all"]));
    assert_eq!(gateway[0]["additionalProperties"], false);
    assert_eq!(
        gateway[1]["properties"]["mode"]["enum"],
        json!(["allowlist"])
    );
    assert!(requires(&gateway[1], "tools"));
    Ok(())
}

#[test]
fn openapi_admin_keys_have_directional_secrets() -> Result<(), Box<dyn std::error::Error>> {
    let spec = serde_json::to_value(document()?)?;
    let schemas = &spec["components"]["schemas"];
    assert_eq!(schemas["ProviderKeySecret"]["type"], "string");
    assert_eq!(schemas["ProviderKeySecret"]["writeOnly"], true);
    for request in [
        "CreateProviderKeyRequest",
        "ReplaceProviderKeySecretRequest",
    ] {
        let schema = &schemas[request];
        assert_eq!(schema["additionalProperties"], false);
        assert!(requires(schema, "secret"));
        assert_eq!(
            schema["properties"]["secret"]["$ref"],
            "#/components/schemas/ProviderKeySecret"
        );
    }
    for response in ["ApiKey", "ProviderKey"] {
        assert!(schemas[response]["properties"].get("secret").is_none());
    }
    assert_eq!(
        schemas["IssuedApiKey"]["properties"]["secret"]["readOnly"],
        true
    );
    let create = &spec["paths"]["/admin/v1/provider-keys"]["post"]["responses"];
    assert_eq!(
        create["201"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/ProviderKey"
    );
    assert_eq!(
        create["201"]["headers"]["Cache-Control"]["schema"]["enum"],
        json!(["no-store"])
    );
    assert_eq!(
        create["503"]["content"]["application/json"]["schema"]["$ref"],
        ERROR_REF
    );
    Ok(())
}

#[test]
fn openapi_admin_capacity_matches_nullable_wire_fields() -> Result<(), Box<dyn std::error::Error>> {
    let spec = serde_json::to_value(document()?)?;
    let schemas = &spec["components"]["schemas"];
    for name in [
        "SetCapacityScopeRequest",
        "SetCredentialCapacityRequest",
        "CapacityScopeSettings",
    ] {
        let schema = &schemas[name];
        assert!(requires(schema, "maxConcurrent"));
        let ceiling = &schema["properties"]["maxConcurrent"];
        assert!(admits_null(ceiling));
        assert_eq!(ceiling["minimum"], 0);
    }
    assert!(requires(
        &schemas["SetCredentialCapacityRequest"],
        "sharedScopeId"
    ));
    assert!(admits_null(
        &schemas["SetCredentialCapacityRequest"]["properties"]["sharedScopeId"]
    ));
    assert_eq!(
        schemas["CapacityCredentialKind"]["enum"],
        json!(["apikey", "chatgpt", "antigravity", "claude"])
    );
    assert_eq!(
        schemas["SubscriptionProvider"]["enum"],
        json!(["chatgpt", "antigravity", "claude"])
    );
    assert!(requires(&schemas["SubscriptionLogin"], "userCode"));
    assert!(requires(&schemas["SubscriptionLogin"], "kind"));
    assert_eq!(
        schemas["SubscriptionLoginKind"]["enum"],
        json!(["deviceCode", "paste"])
    );
    assert!(admits_null(
        &schemas["SubscriptionLogin"]["properties"]["userCode"]
    ));

    let json = json!({"maxConcurrent": 0, "sharedScopeId": null});
    let parsed: SetCredentialCapacityRequest = serde_json::from_value(json.clone())?;
    assert!(!parsed.clear_credit_exhaustion);
    assert_eq!(serde_json::to_value(parsed)?, json);
    assert!(!requires(
        &schemas["SetCredentialCapacityRequest"],
        "clearCreditExhaustion"
    ));
    let recovery =
        json!({"maxConcurrent": 0, "sharedScopeId": null, "clearCreditExhaustion": true});
    let parsed: SetCredentialCapacityRequest = serde_json::from_value(recovery.clone())?;
    assert!(parsed.clear_credit_exhaustion);
    assert_eq!(serde_json::to_value(parsed)?, recovery);
    assert!(serde_json::from_value::<SetCapacityScopeRequest>(json!({})).is_err());
    assert!(
        serde_json::from_value::<SetCapacityScopeRequest>(json!({"maxConcurrent": -1})).is_err()
    );
    let scope: CapacityScopeSettings =
        serde_json::from_value(json!({"id": ID, "maxConcurrent": null}))?;
    assert_eq!(
        serde_json::to_value(scope)?,
        json!({"id": ID, "maxConcurrent": null})
    );

    let path = "/admin/v1/provider-capacity/credentials/{kind}/{name}";
    let responses = &spec["paths"][path]["put"]["responses"];
    assert!(responses["204"].get("content").is_none());
    assert_eq!(
        responses["409"]["content"]["application/json"]["schema"]["$ref"],
        ERROR_REF
    );
    assert_eq!(
        responses["409"]["headers"]["Cache-Control"]["schema"]["enum"],
        json!(["no-store"])
    );
    Ok(())
}

#[test]
fn openapi_admin_includes_the_subscription_login_callback() -> Result<(), Box<dyn std::error::Error>>
{
    let spec = serde_json::to_value(document()?)?;
    let path = "/admin/v1/subscriptions/{name}/login/callback";
    let operation = &spec["paths"][path]["post"];
    assert_eq!(operation["operationId"], "submitSubscriptionLoginCallback");
    assert_eq!(
        operation["requestBody"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/SubmitSubscriptionLoginCallbackRequest",
    );
    assert!(operation["responses"]["204"].get("content").is_none());
    for status in ["400", "404", "409"] {
        assert_eq!(
            operation["responses"][status]["content"]["application/json"]["schema"]["$ref"],
            ERROR_REF
        );
    }
    Ok(())
}

#[test]
fn openapi_admin_costs_match_pricing_and_reporting_wire_fields()
-> Result<(), Box<dyn std::error::Error>> {
    let spec = serde_json::to_value(document()?)?;
    let schemas = &spec["components"]["schemas"];
    let request_prices = &schemas["ModelTokenPrices"];
    let response_prices = &schemas["ModelPriceRevision"]["properties"]["usdPerMillion"];
    assert_eq!(request_prices["additionalProperties"], false);
    assert_ne!(response_prices["additionalProperties"], false);
    assert!(!requires(request_prices, "reasoning"));
    assert!(requires(response_prices, "reasoning"));
    assert!(admits_null(&response_prices["properties"]["reasoning"]));
    assert_eq!(schemas["UsdAmount"]["type"], "string");

    let mut request = json!({
        "provider": "openai", "model": "gpt-5", "effectiveFrom": "2024-01-01T00:00:00Z",
        "usdPerMillion": {"uncachedInput": "2", "cacheRead": "0.5", "cacheWrite": "4", "output": "6"}
    });
    let parsed: CreateModelPriceRevision = serde_json::from_value(request.clone())?;
    assert!(parsed.usd_per_million.reasoning.is_none());
    let mut response = request.clone();
    response["id"] = json!(ID);
    response["createdAt"] = json!("2024-01-01T00:00:00Z");
    let parsed: ModelPriceRevision = serde_json::from_value(response)?;
    assert_eq!(
        serde_json::to_value(parsed)?["usdPerMillion"]["reasoning"],
        Value::Null
    );
    request["usdPerMillion"]["output"] = json!(0.5);
    assert!(serde_json::from_value::<CreateModelPriceRevision>(request).is_err());

    let call = &schemas["ModelCallCost"];
    for field in ["priceSource", "priceRevisionId", "costUsd"] {
        assert!(requires(call, field));
        assert!(admits_null(&call["properties"][field]));
    }
    assert_eq!(
        schemas["ModelPriceSource"]["enum"],
        json!(["operator", "catalog"])
    );
    assert!(
        schemas["ModelCostStatus"]["enum"]
            .as_array()
            .expect("cost statuses")
            .contains(&json!("unknown_price"))
    );
    let query = spec["paths"]["/admin/v1/costs/report"]["get"]["parameters"]
        .as_array()
        .expect("report parameters");
    for name in ["from", "to"] {
        assert!(query.iter().any(|p| p["name"] == name
            && p["required"] == true
            && p["schema"]["format"] == "date"));
    }
    let top_runs = &spec["paths"]["/admin/v1/costs/top-runs"]["get"];
    assert_eq!(top_runs["parameters"].as_array(), Some(query));
    assert_eq!(
        top_runs["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/TopCostRuns"
    );
    assert_eq!(
        schemas["CreateSubscriptionFeeRevision"]["properties"]["effectiveMonth"]["format"],
        "date"
    );
    Ok(())
}

fn object(value: &Value) -> &serde_json::Map<String, Value> {
    value.as_object().expect("schema object")
}

fn requires(schema: &Value, field: &str) -> bool {
    schema["required"]
        .as_array()
        .is_some_and(|names| names.contains(&json!(field)))
}

fn admits_null(schema: &Value) -> bool {
    let ty = &schema["type"];
    ty == "null"
        || ty
            .as_array()
            .is_some_and(|types| types.contains(&json!("null")))
        || schema["oneOf"]
            .as_array()
            .is_some_and(|items| items.iter().any(admits_null))
}

#[test]
fn openapi_admin_document_is_current() -> Result<(), Box<dyn std::error::Error>> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../openapi.admin.json");
    let checked_in: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(path).expect("generate openapi.admin.json with export-openapi --admin"),
    )?;
    let exported = serde_json::to_value(document()?)?;
    assert!(
        checked_in == exported,
        "openapi.admin.json has drifted. Regenerate it with export-openapi --admin."
    );
    Ok(())
}
