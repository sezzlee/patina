use serde_json::json;

use super::*;

#[test]
fn workflow_grant_rotation_requires_a_registration_and_no_attempt() {
    let mut request = json!({"expected":{"registration":1,"productFence":2,"grantGeneration":3},
        "productFence":2,"token":"0123456789abcdef"});
    let rotation =
        |value: &Value| serde_json::from_value::<RotateWorkflowGatewayGrant>(value.clone());
    assert!(rotation(&request).unwrap().validate().is_ok());
    for field in ["registration", "productFence", "grantGeneration"] {
        let mut invalid = request.clone();
        invalid["expected"][field] = json!(0);
        assert!(!rotation(&invalid).is_ok_and(|v| v.validate().is_ok()));
    }
    request["expected"]["attemptId"] = json!(uuid::Uuid::now_v7());
    assert!(rotation(&request).is_err());
}

#[test]
fn fenced_grants_and_rotation_require_authority() {
    let run = uuid::Uuid::new_v4();
    let attempt = uuid::Uuid::new_v4();
    let expected =
        json!({"attemptId":attempt,"routerFence":1,"productFence":2,"grantGeneration":3});
    let rotation: RotateGatewayGrant = serde_json::from_value(json!({
        "expected":expected,"productFence":4,"token":"0123456789abcdef",
    }))
    .unwrap();
    assert!(rotation.validate().is_ok());
    let authority = GatewayGrantAuthority {
        run_id: run,
        attempt_id: rotation.expected.attempt_id,
        router_fence: rotation.expected.router_fence,
        product_fence: rotation.expected.product_fence,
        grant_generation: rotation.expected.grant_generation,
        workflow_id: None,
    };
    assert_eq!(
        serde_json::to_value(authority).unwrap(),
        json!({
            "runId":run,"attemptId":attempt,"routerFence":1,"productFence":2,"grantGeneration":3,
        })
    );
    assert!(
        serde_json::from_value::<RotateGatewayGrant>(json!({
            "expected": {
                "attemptId":attempt,"routerFence":1,"productFence":2,
                "grantGeneration":3,"workflowId":run,
            },
            "productFence":4,"token":"0123456789abcdef",
        }))
        .is_err()
    );
}
