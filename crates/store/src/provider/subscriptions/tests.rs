use super::*;
use serde_json::json;

#[test]
fn globally_blocked_usage_only_uses_exhausted_windows() {
    let now = Utc::now();
    let reset = now + chrono::TimeDelta::hours(1);
    let later_reset = now + chrono::TimeDelta::days(6);
    let limits = json!({
        "ordinaryUsageAllowed": false,
        "primary": {"usedPercent": 100, "resetsAt": reset.to_rfc3339()},
        "secondary": {"usedPercent": 20, "resetsAt": later_reset.to_rfc3339()},
    });
    assert_eq!(blocked_until(&limits), (Some(reset), false));
}

#[test]
fn globally_blocked_usage_without_an_exhausted_window_uses_a_short_cooldown() {
    let now = Utc::now();
    let reset = now + TimeDelta::days(6);
    let (until, unknown) = blocked_until(&json!({
        "ordinaryUsageAllowed": false,
        "secondary": {"usedPercent": 20, "resetsAt": reset.to_rfc3339()},
    }));
    assert!(unknown);
    let until = until.unwrap();
    assert!(until >= now + TimeDelta::minutes(1));
    assert!(until <= Utc::now() + TimeDelta::minutes(1));
}
