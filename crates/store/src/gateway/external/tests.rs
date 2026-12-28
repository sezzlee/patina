use super::*;

#[test]
fn server_names_and_urls_are_strict() {
    for name in [
        "github",
        "a",
        "linear_2",
        "abcdefghijabcdefghijabcdefghijab",
    ] {
        assert!(valid_name(name), "{name}");
    }
    for name in [
        "",
        "GitHub",
        "2fa",
        "a-b",
        "abcdefghijabcdefghijabcdefghijabc",
    ] {
        assert!(!valid_name(name), "{name}");
    }
    assert!(valid_url("https://mcp.example.com/mcp"));
    for url in [
        "http://mcp.example.com/mcp",
        "https://user:pass@mcp.example.com/mcp",
        "https://mcp.example.com/mcp?token=x",
        "https://mcp.example.com/mcp#x",
        "not a url",
    ] {
        assert!(!valid_url(url), "{url}");
    }
}

#[test]
fn bearer_context_binds_application_run_and_server() {
    let app = ApplicationId(Uuid::from_u128(1));
    let run = RunId(Uuid::from_u128(2));
    let server = Uuid::from_u128(3);
    let base = bearer_associated_data(app, run, server);
    assert_ne!(
        base,
        bearer_associated_data(ApplicationId(Uuid::from_u128(9)), run, server)
    );
    assert_ne!(
        base,
        bearer_associated_data(app, RunId(Uuid::from_u128(9)), server)
    );
    assert_ne!(base, bearer_associated_data(app, run, Uuid::from_u128(9)));
}
