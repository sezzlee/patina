use super::*;

#[tokio::test]
async fn uncertain_join_exposes_the_public_failure_code() -> Result<(), StoreError> {
    let answer = Answer {
        ordinal: 0,
        agent_name: "writer".into(),
        status: "needs_attention".into(),
        failure_code: None,
        prefix: None,
        bytes: None,
    };
    let result: Value = serde_json::from_str(&join("save", &[answer], 1)?)?;
    assert_eq!(
        result["results"][0],
        json!({
            "index":0,"agent":"writer","status":"needs_attention","error":{"code":"tool_outcome_uncertain"}
        })
    );
    Ok(())
}
