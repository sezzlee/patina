//! Pin model-visible requests across the single-harness refactor.

use super::*;
use crate::tests::tool_calls::turn;
use patina_contracts::RunId;
use patina_store::execution::{SUPPORTED_POLICIES, is_ledger};
use patina_store::limit_waits::{Resume, resume};
use std::{env, fs, path::Path};

async fn enqueue_ledger(fixture: &Fixture, credit: i64) -> TestResult<RunId> {
    sqlx::query(
        "UPDATE application SET max_web_search='off', root_service_limit=$2,
            service_input_token_rate=1, service_output_token_rate=1,
            root_execution_limit_us=60000000, root_wall_limit_us=120000000,
            root_max_depth=2, root_max_parallel=1, root_max_model_attempts=4, root_max_model_turns=3
         WHERE id=$1",
    )
    .bind(fixture.app.0)
    .bind(credit)
    .execute(&fixture.pool)
    .await?;

    let admission = Fixture {
        app: fixture.app,
        profile: fixture.profile.clone(),
        pool: sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect_with((*fixture.pool.connect_options()).clone())
            .await?,
    };
    // Ledger admission needs a ledger-capable registration. A session-local table shadows the
    // shared one, so the real enqueue path runs without touching or reading fleet-wide rows.
    sqlx::raw_sql(
        "CREATE TEMP TABLE worker_registration (LIKE public.worker_registration INCLUDING ALL);
         CREATE TRIGGER require_ledger_worker BEFORE INSERT OR UPDATE OF adapters,expires_at
             ON pg_temp.worker_registration FOR EACH ROW EXECUTE FUNCTION require_ledger_worker();
         CREATE TRIGGER require_authority_worker BEFORE INSERT OR UPDATE OF adapters,expires_at
             ON pg_temp.worker_registration FOR EACH ROW EXECUTE FUNCTION require_authority_worker();",
    )
    .execute(&admission.pool)
    .await?;
    admission.registration(true).await?;
    admission.enqueue(60_000).await
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scenario {
    Fresh,
    Tool,
    CallLimit,
}

async fn check_requests(policy: &str, scenario: Scenario) -> TestResult {
    let fixture = Fixture::new(None).await?;
    sqlx::query("UPDATE application SET execution_policy_version=$2 WHERE id=$1")
        .bind(fixture.app.0)
        .bind(policy)
        .execute(&fixture.pool)
        .await?;
    if scenario == Scenario::CallLimit {
        sqlx::query("UPDATE profile_revision SET max_model_calls=1 WHERE profile_id=$1")
            .bind(&fixture.profile.0)
            .execute(&fixture.pool)
            .await?;
    }
    let run = if is_ledger(policy) {
        enqueue_ledger(&fixture, 1_000_000).await?
    } else {
        fixture.enqueue(60_000).await?
    };
    let claim = fixture.claim().await?;
    assert_eq!(claim.execution_policy_version, policy);
    let answer = (
        vec![Message::assistant().with_text("done")],
        Some(usage_with_finish(Some("stop"))),
    );
    let search = (
        vec![turn(&[("search", "search_tools", json!({}))])],
        Some(usage_with_finish(Some("tool_calls"))),
    );
    let (name, script) = match scenario {
        Scenario::Fresh => ("fresh", vec![answer]),
        Scenario::Tool => ("tool", vec![search, answer]),
        Scenario::CallLimit => ("call_limit", vec![search, answer]),
    };
    let provider = RecordingProvider::new("openai", script);
    run_with_platform(&fixture.worker(), &claim, None, &provider, false).await;
    let requests = provider.recorded();
    if scenario == Scenario::CallLimit {
        let events = fixture.events(run).await?;
        assert_eq!(
            events.last().unwrap().2,
            json!({"status":"waiting","waitReason":"limit","limit":{"reason":"model_calls"}}),
            "{policy}"
        );
        assert_eq!(requests.len(), 1, "{policy}/{name}");
        let delta = patina_contracts::v1::ResumeRunRequest {
            extra_model_calls: Some(1),
            ..Default::default()
        };
        for expected in [Resume::Accepted, Resume::Replayed] {
            assert_eq!(
                resume(&fixture.pool, fixture.scope(), run, "more", delta).await?,
                expected
            );
        }
        let resumed = fixture.claim().await?;
        assert!(resumed.resumed);
        run_with_platform(&fixture.worker(), &resumed, None, &provider, false).await;
        let final_run = fixture.snapshot(run).await?;
        assert_eq!(
            final_run.status, "succeeded",
            "{policy} {:?}",
            final_run.failure_code
        );
        let continued = provider.recorded();
        assert_eq!(continued.len(), 1);
        assert!(continued[0].wire.starts_with(&requests[0].wire));
    } else {
        let snapshot = fixture.snapshot(run).await?;
        assert_eq!(
            snapshot.status, "succeeded",
            "{policy} {:?}",
            snapshot.failure_code
        );
        let count = if scenario == Scenario::Fresh { 1 } else { 2 };
        assert_eq!(requests.len(), count, "{policy}/{name}");
    }
    let bodies = requests
        .iter()
        .map(|r| wire_body(&r.wire))
        .collect::<TestResult<Vec<_>>>()?;
    compare_golden(policy, name, &bodies)?;
    for pair in requests.windows(2) {
        assert!(
            pair[1].wire.starts_with(&pair[0].wire),
            "{policy}/{name} changed the unnormalized wire prefix"
        );
    }
    Ok(())
}

fn normalize_resource_times(item: &mut Value) {
    let Some(Value::String(text)) = item.pointer_mut("/content/0/text") else {
        return;
    };
    if !text.starts_with("Resources at decision. ") {
        return;
    }
    for marker in ["Execution time remaining: ", "Wall time remaining: "] {
        if let Some((before, after)) = text.split_once(marker)
            && let Some((ms, rest)) = after.split_once(" ms.")
            && ms.parse::<u64>().is_ok()
        {
            *text = format!("{before}{marker}<duration> ms.{rest}");
        }
    }
}

fn wire_body(wire: &[u8]) -> TestResult<Value> {
    let mut decoder = serde_json::Deserializer::from_slice(wire);
    let mut body = json!({});
    let mut encoded = Vec::new();
    for field in [
        "tools",
        "system",
        "instructions",
        "model",
        "thinking",
        "reasoning",
        "output_config",
        "text",
        "max_tokens",
        "max_output_tokens",
        "prompt_cache_key",
    ] {
        let value = Value::deserialize(&mut decoder)?;
        serde_json::to_writer(&mut encoded, &value)?;
        body[field] = value;
    }
    let mut input = decoder
        .into_iter::<Value>()
        .collect::<Result<Vec<_>, _>>()?;
    for item in &mut input {
        serde_json::to_writer(&mut encoded, &item)?;
        normalize_resource_times(item);
    }
    assert_eq!(encoded, wire, "wire_prompt did not round-trip");
    let key = body["prompt_cache_key"].as_str().unwrap();
    assert!(key.len() == 64 && key.bytes().all(|b| b.is_ascii_hexdigit()));
    body["prompt_cache_key"] = json!("<id>");
    body["input"] = Value::Array(input);
    Ok(body)
}

fn compare_golden(policy: &str, scenario: &str, bodies: &[Value]) -> TestResult {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src/agent/tests/golden")
        .join(policy);
    let path = dir.join(format!("{scenario}.json"));
    let actual = serde_json::to_string_pretty(bodies)? + "\n";
    if env::var("PATINA_UPDATE_GOLDEN").as_deref() == Ok("1") {
        fs::create_dir_all(dir)?;
        fs::write(path, actual)?;
        return Ok(());
    }
    let expected = fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
    if expected != actual {
        let line = expected
            .split('\n')
            .zip(actual.split('\n'))
            .take_while(|(a, b)| a == b)
            .count();
        panic!(
            "{}:{}\n- {}\n+ {}",
            path.display(),
            line + 1,
            expected.split('\n').nth(line).unwrap_or("<EOF>"),
            actual.split('\n').nth(line).unwrap_or("<EOF>")
        );
    }
    Ok(())
}

#[tokio::test]
async fn fresh_request_matches_golden() -> TestResult {
    for &policy in SUPPORTED_POLICIES {
        check_requests(policy, Scenario::Fresh).await?;
    }
    Ok(())
}

#[tokio::test]
async fn tool_requests_match_golden() -> TestResult {
    for &policy in SUPPORTED_POLICIES {
        check_requests(policy, Scenario::Tool).await?;
    }
    Ok(())
}

#[tokio::test]
async fn call_limit_requests_match_golden() -> TestResult {
    for &policy in SUPPORTED_POLICIES {
        check_requests(policy, Scenario::CallLimit).await?;
    }
    Ok(())
}

#[tokio::test]
async fn service_credit_wait_keeps_the_unsent_request_and_resumes_once() -> TestResult {
    let f = Fixture::new(None).await?;
    sqlx::query("UPDATE application SET execution_policy_version='root-ledger-v1' WHERE id=$1")
        .bind(f.app.0)
        .execute(&f.pool)
        .await?;
    let run = enqueue_ledger(&f, 1).await?;
    let provider = RecordingProvider::new(
        "openai",
        [(
            vec![Message::assistant().with_text("done")],
            Some(usage_with_finish(Some("stop"))),
        )],
    );
    run_with_platform(&f.worker(), &f.claim().await?, None, &provider, false).await;
    assert!(provider.recorded().is_empty());
    assert_eq!(
        f.events(run).await?.last().unwrap().2["limit"]["reason"],
        "credit"
    );
    let delta = patina_contracts::v1::ResumeRunRequest {
        extra_credit: Some(1_000_000),
        ..Default::default()
    };
    assert_eq!(
        resume(&f.pool, f.scope(), run, "funded", delta).await?,
        Resume::Accepted
    );
    run_with_platform(&f.worker(), &f.claim().await?, None, &provider, false).await;
    assert_eq!(provider.recorded().len(), 1);
    assert_eq!(f.snapshot(run).await?.status, "succeeded");
    Ok(())
}
