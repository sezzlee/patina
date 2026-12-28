use super::*;

#[test]
fn internal_name_suffixes_are_refused() {
    for blocked in [
        "http://redis.internal/",
        "https://printer.local/",
        "http://nas.home.arpa/",
        "http://svc.cluster.local/",
        "http://api.corp/",
        "http://internal/",
    ] {
        assert!(!url_allowed(blocked, &[]), "expected refused: {blocked}");
    }
    assert!(url_allowed("https://internals.example.com/", &[]));
}

#[test]
fn unparseable_response_is_withheld_only_when_domains_are_set() {
    assert!(rendered_response_allowed("# plain markdown", &[]));
    assert!(!rendered_response_allowed(
        "# plain markdown",
        &["example.com".to_owned()]
    ));
}

#[tokio::test]
async fn unresolvable_hosts_are_refused_before_firecrawl_is_called() {
    let (outcome, calls) =
        dispatch_platform("https://nothing-here.invalid/page", &[], true, Vec::new()).await;
    let DispatchOutcome::Failed(output) = outcome else {
        panic!("expected a failed outcome");
    };
    assert_eq!(output.model, PRIVATE_ADDRESS_MESSAGE);
    assert!(calls.is_empty(), "Firecrawl must not be called");
}

#[test]
fn domain_filter_allows_exact_and_subdomain_and_rejects_ip_suffix_tricks() {
    let domains = vec!["Example.COM.".to_owned(), "docs.rs".to_owned()];

    for allowed in [
        "https://example.com/page",
        "http://example.com/page",
        "https://EXAMPLE.COM./page",
        "https://sub.example.com/page",
        "https://a.b.example.com/page#section",
        "https://docs.rs/serde/latest",
        "https://beta.docs.rs/",
    ] {
        assert!(
            url_allowed(allowed, &domains),
            "expected allowed: {allowed}"
        );
    }

    for rejected in [
        "https://evilexample.com/",
        "https://example.com.evil.com/",
        "https://notdocs.rs/",
        "https://other.org/",
        "ftp://example.com/file",
        "file:///etc/passwd",
        "javascript:alert(1)",
        "https://user@example.com/",
        "https://user:pass@example.com/",
        "https://:pass@example.com/",
        "http://127.0.0.1/",
        "http://10.0.0.1/",
        "http://169.254.169.254/latest/meta-data/",
        "http://[::1]/",
        "http://[::ffff:127.0.0.1]/",
        "http://2130706433/",
        "http://0x7f000001/",
        "http://localhost/",
        "https://localhost./",
        "https://app.localhost/",
        "https://intranet/",
        "https://example.com../",
        "https://.example.com/",
        "https://api.openai.com/v1/responses",
        "https://API.ANTHROPIC.COM./v1/messages",
        "https://sub.chatgpt.com/",
        "https://generativelanguage.googleapis.com/",
    ] {
        assert!(
            !url_allowed(rejected, &domains),
            "expected rejected: {rejected}"
        );
    }

    assert!(url_allowed("https://other.org/page", &[]));
    assert!(!url_allowed("http://127.0.0.1/", &[]));
    assert!(!url_allowed("https://localhost/", &[]));
    assert!(!url_allowed("https://singlelabel/", &[]));
    assert!(!url_allowed("https://api.openai.com/", &[]));
    assert!(!url_allowed(
        "https://api.openai.com/",
        &["api.openai.com".to_owned()]
    ));
}

#[test]
fn redirect_metadata_off_domain_is_withheld() {
    let domains = vec!["example.com".to_owned()];

    let on_domain = json!({
        "markdown": "# Hello",
        "metadata": {
            "sourceURL": "https://docs.example.com/guide",
            "url": "https://docs.example.com/guide"
        }
    })
    .to_string();
    assert!(rendered_response_allowed(&on_domain, &domains));

    let off_domain_source = json!({
        "markdown": "secret",
        "metadata": {
            "sourceURL": "https://evil.org/phish"
        }
    })
    .to_string();
    assert!(!rendered_response_allowed(&off_domain_source, &domains));

    let off_domain_url = json!({
        "markdown": "secret",
        "metadata": {
            "sourceURL": "https://example.com/start",
            "url": "https://evilexample.com/final"
        }
    })
    .to_string();
    assert!(!rendered_response_allowed(&off_domain_url, &domains));

    let nested_data = json!({
        "data": {
            "markdown": "secret",
            "metadata": {
                "sourceURL": "https://other.org/page"
            }
        }
    })
    .to_string();
    assert!(!rendered_response_allowed(&nested_data, &domains));

    let mcp_text_content = json!([
        {
            "type": "text",
            "text": off_domain_source
        }
    ])
    .to_string();
    assert!(!rendered_response_allowed(&mcp_text_content, &domains));

    let redirect_to_ip = json!({
        "metadata": { "url": "http://169.254.169.254/latest/meta-data/" }
    })
    .to_string();
    assert!(!rendered_response_allowed(&redirect_to_ip, &[]));

    let redirect_to_provider = json!({
        "metadata": { "sourceURL": "https://api.anthropic.com/v1/messages" }
    })
    .to_string();
    assert!(!rendered_response_allowed(&redirect_to_provider, &[]));

    let plain_markdown = json!([{"type": "text", "text": "# Plain markdown"}]).to_string();
    assert!(rendered_response_allowed(&plain_markdown, &domains));
}
