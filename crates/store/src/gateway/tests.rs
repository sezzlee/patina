use serde_json::json;

use super::*;

#[test]
fn gateway_envelope_is_bound_to_application_run_and_generations() {
    let key = GrantKey(Zeroizing::new([4; 32]));
    let app = ApplicationId(Uuid::new_v4());
    let run = RunId(Uuid::new_v4());
    let token = "test-grant-for-one-run";
    let aad = associated_data(app, run, 3, 7);
    let envelope = key.seal(token, aad.as_bytes()).unwrap();
    assert_eq!(&*key.open(&envelope, aad.as_bytes()).unwrap(), token);
    assert_ne!(key.seal(token, aad.as_bytes()).unwrap(), envelope);
    for bad_aad in [
        associated_data(ApplicationId(Uuid::new_v4()), run, 3, 7),
        associated_data(app, RunId(Uuid::new_v4()), 3, 7),
        associated_data(app, run, 4, 7),
        associated_data(app, run, 3, 8),
    ] {
        assert!(key.open(&envelope, bad_aad.as_bytes()).is_err());
    }
}

#[test]
fn gateway_allowlist_matches_original_names_and_only_omission_defaults_to_all() {
    let policy = json!({"mode":"allowlist","tools":["List-Records"]});
    assert!(policy_allows(Some(&policy), "List-Records"));
    assert!(!policy_allows(Some(&policy), "list_records"));
    assert!(policy_allows(None, "List-Records"));
    for denied in [
        json!(null),
        json!({}),
        json!({"mode":"allowlist","tools":[]}),
    ] {
        assert!(!policy_allows(Some(&denied), "List-Records"));
    }
}
