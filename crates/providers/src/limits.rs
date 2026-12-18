//! Inspect bounded error bodies before oi-kit erases distinctions between
//! throttling, exhausted plan windows and billing refusals.
use chrono::{DateTime, Utc};
use oi_kit_provider_types::errors::ProviderError;
use patina_contracts::v1::LimitReason;
use reqwest::{StatusCode, header::HeaderMap};
use serde_json::Value;
use std::time::Duration;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Source {
    Key,
    AnthropicKey,
    ChatGpt,
    Claude,
    Antigravity,
}

// The shared oi-kit trait carries only a delay and a string on rate errors.
// Use fixed, sanitized labels across that boundary, never provider text.
const WINDOW: &str = "subscription_window";
const CREDIT: &str = "provider_credit";

/// Only our structured classifier can mark a shared credential exhausted.
/// Generic oi-kit errors and prose-only refusals are local to the run.
#[must_use]
pub fn shared_credit_exhausted(error: &ProviderError) -> bool {
    match error {
        ProviderError::Http { source, .. } => shared_credit_exhausted(source),
        ProviderError::RateLimitExceeded { details, .. }
        | ProviderError::CreditsExhausted { details, .. } => details == CREDIT,
        _ => false,
    }
}

#[must_use]
pub fn refusal(error: &ProviderError) -> Option<(LimitReason, Option<Duration>)> {
    match error {
        ProviderError::CreditsExhausted { .. } => Some((LimitReason::ProviderCredit, None)),
        ProviderError::RateLimitExceeded {
            details,
            retry_delay,
        } if details == WINDOW => Some((LimitReason::SubscriptionWindow, *retry_delay)),
        ProviderError::RateLimitExceeded {
            details,
            retry_delay,
        } if details == CREDIT => Some((LimitReason::ProviderCredit, *retry_delay)),
        ProviderError::RateLimitExceeded {
            retry_delay: Some(delay),
            ..
        } if !delay.is_zero() => Some((LimitReason::RateLimit, Some(*delay))),
        _ => None,
    }
}

fn until(time: DateTime<Utc>) -> Option<Duration> {
    (time - Utc::now()).to_std().ok().filter(|d| !d.is_zero())
}

fn timestamp(value: &str) -> Option<Duration> {
    DateTime::from_timestamp(value.parse().ok()?, 0).and_then(until)
}

fn duration(mut value: &str) -> Option<Duration> {
    let mut total = Duration::ZERO;
    while !value.is_empty() {
        let i = value.find(['h', 'm', 's'])?;
        let (factor, width) = match value.as_bytes()[i] {
            b'h' => (3600., 1),
            b'm' if value[i..].starts_with("ms") => (0.001, 2),
            b'm' => (60., 1),
            _ => (1., 1),
        };
        total = total.checked_add(
            Duration::try_from_secs_f64(value[..i].parse::<f64>().ok()? * factor).ok()?,
        )?;
        value = value[i + width..].trim_start();
    }
    (!total.is_zero()).then_some(total)
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name)?.to_str().ok()
}

pub(crate) fn retry_after(headers: &HeaderMap) -> Option<Duration> {
    let value = header(headers, "retry-after")?.trim();
    value.parse().ok().map(Duration::from_secs).or_else(|| {
        DateTime::parse_from_rfc2822(value)
            .ok()
            .and_then(|v| until(v.to_utc()))
    })
}

// A response can describe several active buckets. Only an empty bucket
// supplies a retry time when there is no explicit Retry-After.
fn bucket_reset(headers: &HeaderMap) -> Option<Duration> {
    let openai = ["requests", "tokens", "project-tokens"]
        .into_iter()
        .filter_map(|unit| {
            if header(headers, &format!("x-ratelimit-remaining-{unit}"))? != "0" {
                return None;
            }
            duration(header(headers, &format!("x-ratelimit-reset-{unit}"))?)
        });
    let anthropic = ["requests", "tokens", "input-tokens", "output-tokens"]
        .into_iter()
        .filter_map(|unit| {
            if header(headers, &format!("anthropic-ratelimit-{unit}-remaining"))? != "0" {
                return None;
            }
            until(
                header(headers, &format!("anthropic-ratelimit-{unit}-reset"))?
                    .parse()
                    .ok()?,
            )
        });
    openai.chain(anthropic).max()
}

fn window_headers(source: Source, headers: &HeaderMap) -> (bool, Option<Duration>) {
    let mut blocked = false;
    let mut delay = None;
    for name in match source {
        Source::Claude => &[
            "anthropic-ratelimit-unified",
            "anthropic-ratelimit-unified-5h",
            "anthropic-ratelimit-unified-7d",
        ][..],
        Source::ChatGpt => &["x-codex-primary", "x-codex-secondary"][..],
        _ => &[],
    } {
        let field = |key: &str| header(headers, &format!("{name}-{key}"));
        if field("status") == Some("rejected")
            || field("utilization")
                .and_then(|n| n.parse::<f64>().ok())
                .is_some_and(|n| n >= 1.)
            || field("used-percent")
                .and_then(|n| n.parse::<f64>().ok())
                .is_some_and(|n| n >= 100.)
        {
            blocked = true;
            delay = delay.max(
                field("reset")
                    .or_else(|| field("reset-at"))
                    .and_then(timestamp),
            );
        }
    }
    (blocked, delay)
}

fn billing(error: &Value) -> bool {
    [
        &error["type"],
        &error["code"],
        &error["details"]["error_code"],
    ]
    .iter()
    .any(|v| {
        matches!(
            v.as_str(),
            Some(
                "insufficient_quota"
                    | "credit_balance_exhausted"
                    | "organization_spend_limit_exceeded"
                    | "project_spend_limit_exceeded"
                    | "api_key_spend_limit_exceeded"
                    | "organization_usage_limit_exceeded"
                    | "spend_limit_reached"
                    | "usage_not_included"
                    | "billing_error"
                    | "credits_required"
                    | "enforced_spend_limit_reached"
                    | "INSUFFICIENT_G1_CREDITS"
            )
        )
    })
}

// Anthropic also reports insufficient credit as an invalid request. Even
// exact prose may echo input, so it must never affect shared admission.
fn anthropic_balance(source: Source, status: StatusCode, error: &Value) -> bool {
    matches!(source, Source::AnthropicKey | Source::Claude)
        && status == StatusCode::BAD_REQUEST
        && error["type"] == "invalid_request_error"
        && error["message"].as_str().is_some_and(|message| {
            message.starts_with("Your credit balance is too low to access the Anthropic API.")
                || (source == Source::AnthropicKey
                    && (message.starts_with("You have reached your specified API usage limits")
                        || message.starts_with(
                            "You have reached your specified workspace API usage limits",
                        )))
        })
}

fn google_delay(details: &[Value]) -> Option<Duration> {
    details
        .iter()
        .filter_map(|d| {
            let metadata = &d["metadata"];
            metadata["quotaResetTimeStamp"]
                .as_str()
                .and_then(|time| time.parse().ok())
                .and_then(until)
                .or_else(|| metadata["quotaResetDelay"].as_str().and_then(duration))
                .or_else(|| d["retryDelay"].as_str().and_then(duration))
        })
        .max()
}

pub(crate) fn classify(
    source: Source,
    status: StatusCode,
    headers: &HeaderMap,
    body: Option<&Value>,
) -> Option<ProviderError> {
    let body = body.unwrap_or(&Value::Null);
    let body = body.get(0).unwrap_or(body);
    let error = body.get("error").unwrap_or(body);
    let has =
        |name: &str| error["code"] == name || error["type"] == name || error["status"] == name;
    let details = error["details"].as_array().map_or(&[][..], Vec::as_slice);
    let reason = |name: &str| details.iter().any(|d| d["reason"] == name);
    if status == StatusCode::UNAUTHORIZED
        || has("authentication_error")
        || has("UNAUTHENTICATED")
        || has("invalid_api_key")
        || has("token_expired")
        || has("token_revoked")
        || reason("API_KEY_INVALID")
        || reason("API_KEY_EXPIRED")
    {
        return Some(ProviderError::Authentication(String::new()));
    }
    let hard = status == StatusCode::PAYMENT_REQUIRED
        || billing(error)
        || reason("INSUFFICIENT_G1_CREDITS");
    let (blocked, window) = window_headers(source, headers);
    let quota = reason("QUOTA_EXHAUSTED") || has("QUOTA_EXHAUSTED");
    let plan = has("usage_limit_reached");
    let throttle = status == StatusCode::TOO_MANY_REQUESTS
        || has("RESOURCE_EXHAUSTED")
        || has("rate_limit_error")
        || has("rate_limit_exceeded")
        || has("route_rate_limit_exceeded")
        || has("slow_down");
    if !hard && !plan && !quota && !throttle {
        return anthropic_balance(source, status, error).then(|| ProviderError::CreditsExhausted {
            details: String::new(),
            top_up_url: None,
        });
    }
    let reset = error["resets_at"]
        .as_i64()
        .and_then(|n| DateTime::from_timestamp(n, 0))
        .and_then(until)
        .or_else(|| error["resets_in_seconds"].as_u64().map(Duration::from_secs));
    let google = google_delay(details);
    let delay = reset
        .max(google)
        .max(window)
        .max(retry_after(headers))
        .or_else(|| oi_kit_providers::http_status::extract_retry_after(headers, Some(body)))
        .or_else(|| {
            if throttle && !hard && !blocked && !plan && !quota {
                bucket_reset(headers)
            } else {
                None
            }
        })
        .filter(|d| {
            chrono::TimeDelta::from_std(*d)
                .ok()
                .and_then(|delta| Utc::now().checked_add_signed(delta))
                .is_some()
        });
    let explicit = plan || quota || blocked;
    let subscription = !matches!(source, Source::Key | Source::AnthropicKey)
        && (explicit
            || (source == Source::Antigravity
                && google.is_some()
                && !reason("RATE_LIMIT_EXCEEDED")));
    Some(classified_refusal(hard, explicit, subscription, delay))
}

fn classified_refusal(
    hard: bool,
    explicit: bool,
    subscription: bool,
    delay: Option<Duration>,
) -> ProviderError {
    if hard || (explicit && delay.is_none_or(|d| d.is_zero())) {
        return if let Some(delay) = delay {
            ProviderError::RateLimitExceeded {
                details: CREDIT.into(),
                retry_delay: Some(delay),
            }
        } else {
            ProviderError::CreditsExhausted {
                details: CREDIT.into(),
                top_up_url: None,
            }
        };
    }
    ProviderError::RateLimitExceeded {
        details: if subscription {
            WINDOW.into()
        } else {
            String::new()
        },
        retry_delay: delay,
    }
}

pub(crate) fn stream_error(
    source: Source,
    line: &str,
    headers: &HeaderMap,
) -> Option<ProviderError> {
    if !line.contains("\"error\"") && !line.contains("response.failed") {
        return None;
    }
    let event: Value = serde_json::from_str(line.strip_prefix("data:").unwrap_or(line)).ok()?;
    let body = event.get(0).unwrap_or(&event);
    let body = if body["type"] == "response.failed" {
        &body["response"]
    } else {
        body
    };
    if !body["error"].is_object() && body["type"] != "error" {
        return None;
    }
    let status = body["error"]["code"]
        .as_u64()
        .and_then(|c| u16::try_from(c).ok())
        .and_then(|c| StatusCode::from_u16(c).ok())
        .unwrap_or(StatusCode::OK);
    classify(source, status, headers, Some(body))
}

#[cfg(test)]
mod tests {
    use super::*;
    use LimitReason::{ProviderCredit, RateLimit, SubscriptionWindow};
    use serde_json::json;

    #[test]
    fn billing_refusals_override_throttles_and_retry_hints() {
        for (source, status, error) in [
            (
                Source::Key,
                429,
                json!({"type":"insufficient_quota","code":"insufficient_quota"}),
            ),
            (
                Source::Key,
                429,
                json!({"type":"rate_limit_error","details":{"error_code":"enforced_spend_limit_reached"}}),
            ),
            (
                Source::Key,
                402,
                json!({"status":"RESOURCE_EXHAUSTED","message":"Your prepayment credits are depleted."}),
            ),
            (
                Source::ChatGpt,
                429,
                json!({"type":"usage_limit_reached","code":"spend_limit_reached","resets_in_seconds":18000}),
            ),
            (Source::ChatGpt, 403, json!({"type":"usage_not_included"})),
            (Source::ChatGpt, 429, json!({"type":"usage_limit_reached"})),
            (
                Source::Claude,
                429,
                json!({"type":"rate_limit_error","details":{"error_code":"credits_required"}}),
            ),
            (
                Source::Antigravity,
                429,
                json!({"status":"RESOURCE_EXHAUSTED","details":[{"reason":"INSUFFICIENT_G1_CREDITS"}]}),
            ),
            (
                Source::Antigravity,
                429,
                json!({"status":"RESOURCE_EXHAUSTED","details":[{"reason":"QUOTA_EXHAUSTED"}]}),
            ),
        ] {
            let provider = classify(
                source,
                StatusCode::from_u16(status).unwrap(),
                &HeaderMap::new(),
                Some(&json!({"error":error})),
            )
            .unwrap();
            assert_eq!(refusal(&provider).unwrap().0, ProviderCredit, "{error}");
            assert!(shared_credit_exhausted(&provider), "{error}");
        }
    }

    #[test]
    fn prose_can_only_park_an_anthropic_balance_refusal_locally() {
        let balance = "Your credit balance is too low to access the Anthropic API.";
        let classify_error = |source, status, kind: &str, message: &str| {
            classify(
                source,
                status,
                &HeaderMap::new(),
                Some(&json!({"error":{
                    "type":kind,"message":message
                }})),
            )
        };
        for source in [
            Source::Key,
            Source::AnthropicKey,
            Source::Claude,
            Source::Antigravity,
            Source::ChatGpt,
        ] {
            for text in [
                "out of credits",
                "insufficient credits",
                "credits exhausted",
                "limit: 0,",
                "quota exhausted",
                "daily limit",
                "usage limit",
                "out of usage",
                balance,
            ] {
                assert!(
                    classify_error(
                        source,
                        StatusCode::BAD_REQUEST,
                        "invalid_request_error",
                        &format!("Invalid argument: {text}")
                    )
                    .is_none()
                );
            }
        }
        assert!(
            classify_error(
                Source::Key,
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                balance
            )
            .is_none()
        );
        assert!(
            classify_error(
                Source::AnthropicKey,
                StatusCode::BAD_REQUEST,
                "validation_error",
                balance
            )
            .is_none()
        );
        assert!(
            classify_error(
                Source::Claude,
                StatusCode::FORBIDDEN,
                "invalid_request_error",
                balance
            )
            .is_none()
        );
        for message in [
            balance,
            "You have reached your specified API usage limits.",
            "You have reached your specified workspace API usage limits.",
        ] {
            let error = classify_error(
                Source::AnthropicKey,
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                message,
            )
            .unwrap();
            assert_eq!(refusal(&error), Some((ProviderCredit, None)));
            assert!(!shared_credit_exhausted(&error));
        }
        let body = json!({"error":{"status":"RESOURCE_EXHAUSTED","message":"Quota exhausted, limit: 0, resets in 2h."}});
        let error = classify(
            Source::Antigravity,
            StatusCode::TOO_MANY_REQUESTS,
            &HeaderMap::new(),
            Some(&body),
        )
        .unwrap();
        assert_eq!(refusal(&error), None);
    }

    #[test]
    fn empty_buckets_supply_resets_without_a_retry_after_header() {
        let mut h = HeaderMap::new();
        h.insert("x-ratelimit-remaining-requests", "59".parse().unwrap());
        h.insert("x-ratelimit-reset-requests", "1h".parse().unwrap());
        h.insert("x-ratelimit-remaining-tokens", "0".parse().unwrap());
        h.insert("x-ratelimit-reset-tokens", "6m0s250ms".parse().unwrap());
        let classify_headers = |headers: &HeaderMap| {
            refusal(&classify(Source::Key, StatusCode::TOO_MANY_REQUESTS, headers, None).unwrap())
        };
        assert_eq!(
            classify_headers(&h),
            Some((RateLimit, Some(Duration::from_millis(360_250))))
        );
        h.clear();
        h.insert(
            "anthropic-ratelimit-requests-remaining",
            "0".parse().unwrap(),
        );
        h.insert(
            "anthropic-ratelimit-requests-reset",
            (Utc::now() + chrono::TimeDelta::seconds(30))
                .to_rfc3339()
                .parse()
                .unwrap(),
        );
        let Some((RateLimit, Some(delay))) = classify_headers(&h) else {
            panic!("missing Anthropic reset")
        };
        assert!((25..=30).contains(&delay.as_secs()));
    }

    #[test]
    fn plan_windows_keep_long_resets_and_ignore_allowed_windows() {
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", "7".parse().unwrap());
        let now = Utc::now().timestamp();
        for (kind, seconds) in [("5h", 18000), ("7d", 604_800)] {
            let label = format!("anthropic-ratelimit-unified-{kind}");
            headers.insert(
                format!("{label}-reset")
                    .parse::<reqwest::header::HeaderName>()
                    .unwrap(),
                (now + seconds).into(),
            );
            headers.insert(
                format!("{label}-status")
                    .parse::<reqwest::header::HeaderName>()
                    .unwrap(),
                "allowed".parse().unwrap(),
            );
        }
        let classify_headers = |h: &HeaderMap| {
            refusal(&classify(Source::Claude, StatusCode::TOO_MANY_REQUESTS, h, None).unwrap())
                .unwrap()
        };
        assert_eq!(
            classify_headers(&headers),
            (RateLimit, Some(Duration::from_secs(7)))
        );
        for (name, expected) in [
            ("anthropic-ratelimit-unified-5h-status", 18000),
            ("anthropic-ratelimit-unified-7d-status", 604_800),
        ] {
            headers.insert(name, "rejected".parse().unwrap());
            let (reason, reset) = classify_headers(&headers);
            assert_eq!(reason, SubscriptionWindow);
            assert!((expected - 5..=expected).contains(&reset.unwrap().as_secs()));
        }
        let line = r#"data: {"type":"response.failed","response":{"error":{"type":"usage_limit_reached","resets_in_seconds":219098}}}"#;
        assert_eq!(
            refusal(&stream_error(Source::ChatGpt, line, &headers).unwrap()),
            Some((SubscriptionWindow, Some(Duration::from_secs(219_098))))
        );
        let line = r#"data: {"type":"error","code":"insufficient_quota"}"#;
        assert_eq!(
            refusal(&stream_error(Source::Key, line, &HeaderMap::new()).unwrap()),
            Some((ProviderCredit, None))
        );
    }

    #[test]
    fn absolute_reset_and_model_quota_are_windows_but_auth_never_is() {
        let reset = Utc::now().timestamp() + 7200;
        for (source, error) in [
            (
                Source::ChatGpt,
                json!({"type":"usage_limit_reached","resets_at":reset}),
            ),
            (
                Source::Antigravity,
                json!({"status":"RESOURCE_EXHAUSTED","details":[{"reason":"QUOTA_EXHAUSTED","metadata":{"quotaResetTimeStamp":DateTime::from_timestamp(reset,0).unwrap().to_rfc3339()}}]}),
            ),
        ] {
            let body = json!({"error":error});
            let provider = classify(
                source,
                StatusCode::TOO_MANY_REQUESTS,
                &HeaderMap::new(),
                Some(&body),
            )
            .unwrap();
            let Some((SubscriptionWindow, Some(delay))) = refusal(&provider) else {
                panic!("missing reset")
            };
            assert!((7195..=7200).contains(&delay.as_secs()));
            assert!(matches!(
                classify(
                    source,
                    StatusCode::UNAUTHORIZED,
                    &HeaderMap::new(),
                    Some(&body)
                ),
                Some(ProviderError::Authentication(_))
            ));
        }
    }

    #[test]
    fn google_resource_exhausted_distinguishes_rate_from_model_quota_and_auth() {
        let mut body = json!({"error":{"code":429,"status":"RESOURCE_EXHAUSTED"}});
        let google = |source, body: &Value| {
            classify(
                source,
                StatusCode::TOO_MANY_REQUESTS,
                &HeaderMap::new(),
                Some(body),
            )
            .unwrap()
        };
        assert!(matches!(
            google(Source::Key, &body),
            ProviderError::RateLimitExceeded {
                retry_delay: None,
                ..
            }
        ));
        body["error"]["details"] =
            json!([{"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":"21.5s"}]);
        assert_eq!(
            refusal(&google(Source::Key, &body)),
            Some((RateLimit, Some(Duration::from_millis(21500))))
        );
        body["error"]["details"].as_array_mut().unwrap().push(json!({"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"QUOTA_EXHAUSTED","metadata":{"quotaResetDelay":"71h15m27.791609974s"}}));
        assert_eq!(
            refusal(&google(Source::Antigravity, &body)),
            Some((
                SubscriptionWindow,
                Some(Duration::new(256_527, 791_609_974))
            ))
        );
        let auth =
            json!({"error":{"status":"INVALID_ARGUMENT","details":[{"reason":"API_KEY_INVALID"}]}});
        assert!(matches!(
            classify(
                Source::Key,
                StatusCode::BAD_REQUEST,
                &HeaderMap::new(),
                Some(&auth)
            ),
            Some(ProviderError::Authentication(_))
        ));
    }
}
