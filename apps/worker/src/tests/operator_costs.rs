use patina_store::costs::run_cost_report;
use serde_json::json;

use super::{CancellationToken, FakeProvider, Fixture, Script, TestResult, execute};

#[tokio::test]
async fn operator_costs_worker_records_each_call_and_reported_usage() -> TestResult {
    let fixture = Fixture::new(None).await?;
    let run_id = fixture.enqueue(10_000).await?;
    let claim = fixture.claim().await?;
    let provider = FakeProvider::new([Script::Tool, Script::Text]);
    execute(
        &fixture.worker(2),
        &claim,
        &CancellationToken::new(),
        &provider,
    )
    .await;

    assert_eq!(fixture.snapshot(run_id).await?.status, "succeeded");
    let report = run_cost_report(&fixture.pool, run_id)
        .await?
        .ok_or("missing run cost")?;
    assert_eq!(report.calls.len(), 2);
    assert_eq!(report.calls[0].attempt_id, report.calls[1].attempt_id);
    for call in &report.calls {
        assert!(call.finished_at.is_some());
        assert!(call.credential_id.is_some());
        assert_eq!(call.model, "scripted");
        assert_eq!(call.usage.input_tokens, Some(11));
        assert_eq!(call.usage.output_tokens, Some(3));
        assert_eq!(serde_json::to_value(&call.status)?, json!("unknown_price"));
        assert_eq!(call.cost_usd, None);
    }
    Ok(())
}
