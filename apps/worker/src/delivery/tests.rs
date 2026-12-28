use super::*;

#[tokio::test]
async fn gateway_delivery_respects_the_model_budget_and_preview_bounds() {
    let cancel = tokio_util::sync::CancellationToken::new();
    let context = DispatchContext::new(&cancel).with_output_limit(512);
    let record = json!({"orders":[
        {"text":"a".repeat(10_000)},
        {"id":"two"},
        {"id":"three"},
        {"id":"do-not-preview"},
    ]});
    let compact = result_reference("@results/test.json", 10_000, Some(preview(&record, 0)));
    let output: Value = serde_json::from_str(&compact).unwrap();
    assert_eq!(output["preview"]["first_fields"]["orders"]["items"], 4);
    assert_eq!(output["size_bytes"], 10_000);
    assert!(compact.len() < 1_024);
    assert!(!compact.contains("do-not-preview"));
    assert!(matches!(
        fit_result(record.to_string(), &context, None).await,
        DispatchOutcome::Failed(output) if output.model == "The response exceeds the 512-byte limit. A smaller page or narrower request is needed."
    ));
    assert!(matches!(
        fit_result("[]".to_owned(), &context, None).await,
        DispatchOutcome::Succeeded(output) if output.model == "[]"
    ));
}
