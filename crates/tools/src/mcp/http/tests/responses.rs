use super::*;

fn secrets_of(values: &[&str]) -> Vec<Zeroizing<String>> {
    values
        .iter()
        .map(|value| Zeroizing::new((*value).to_owned()))
        .collect()
}

#[test]
fn gateway_token_echo_is_not_an_identity_refusal() {
    let body = br#"{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"test\u002dtoken"}]}}"#;
    let error = parse_value(
        body,
        &Value::from(1),
        &Notices::new(secrets_of(&["test-token"])),
        ResponseMode::Standard,
    )
    .unwrap_err();
    assert!(matches!(error, GatewayError::ResponseWithheld));
    assert!(!format!("{error:?} {error}").contains("test-token"));
}

fn notify(notices: &Notices, method: &str, params: &Value) {
    let body =
        serde_json::to_vec(&json!({"jsonrpc":"2.0","method":method,"params":params})).unwrap();
    assert_eq!(
        parse_value(&body, &Value::from(1), notices, ResponseMode::Standard).unwrap(),
        None
    );
}

#[test]
fn progress_counts_only_for_this_session_and_only_forward() {
    let notices = Notices::new(secrets_of(&["test-token"]));
    let latest = notices.progress.subscribe();
    let token = notices.progress_token.clone();
    let progress = |value: Value| json!({"progressToken": token, "progress": value});

    notify(
        &notices,
        "notifications/progress",
        &json!({"progressToken": "other", "progress": 5}),
    );
    assert_eq!(*latest.borrow(), None);
    notify(&notices, "notifications/progress", &progress(json!(-1)));
    assert_eq!(*latest.borrow(), None);
    let mut first = progress(json!(2));
    first["total"] = json!(10);
    first["message"] = json!("step\n\u{202E}two");
    notify(&notices, "notifications/progress", &first);
    notify(&notices, "notifications/progress", &progress(json!(1)));
    assert_eq!(
        *latest.borrow(),
        Some(Progress {
            progress: 2.0,
            total: Some(10.0),
            message: Some("step  two".into())
        })
    );
    let mut leak = progress(json!(3));
    leak["message"] = json!(format!("{} test-token", "x".repeat(300)));
    notify(&notices, "notifications/progress", &leak);
    assert_eq!(latest.borrow().as_ref().unwrap().message, None);
    let mut long = progress(json!(4));
    long["message"] = json!("é".repeat(300));
    notify(&notices, "notifications/progress", &long);
    let message = latest.borrow().as_ref().unwrap().message.clone().unwrap();
    assert_eq!(message.chars().count(), PROGRESS_MESSAGE_CHARS);
}

#[test]
fn a_tool_result_echoing_a_secret_header_is_withheld() {
    let notices = Notices::new(secrets_of(&["header-secret-value"]));
    let echo = br#"{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"x header-secret-value"}]}}"#;
    assert!(matches!(
        parse_value(echo, &Value::from(1), &notices, ResponseMode::ToolCall),
        Err(GatewayError::ResponseWithheld)
    ));
}

#[test]
fn log_messages_are_counted_by_level_and_never_kept() {
    let notices = Notices::new(secrets_of(&["test-token"]));
    for level in ["error", "error", "info", "loud"] {
        notify(
            &notices,
            "notifications/message",
            &json!({"level": level, "logger": "db", "data": "test-token secret"}),
        );
    }
    let counts: Vec<_> = LOG_LEVELS
        .iter()
        .zip(&notices.logs)
        .map(|(level, count)| (*level, count.load(Ordering::Relaxed)))
        .filter(|(_, count)| *count > 0)
        .collect();
    assert_eq!(counts, [("info", 1), ("error", 2)]);
}

#[test]
fn platform_endpoint_allows_private_and_public_https() {
    let loopback_v4: SocketAddr = "127.0.0.1:3000".parse().unwrap();
    let loopback_v6: SocketAddr = "[::1]:3000".parse().unwrap();
    let mapped_loopback: SocketAddr = "[::ffff:127.0.0.1]:3000".parse().unwrap();
    let private_v4: SocketAddr = "10.42.0.10:3000".parse().unwrap();
    let private_172: SocketAddr = "172.16.0.5:3000".parse().unwrap();
    let private_192: SocketAddr = "192.168.1.5:3000".parse().unwrap();
    let private_ula: SocketAddr = "[fd01::5]:3000".parse().unwrap();
    let public: SocketAddr = "8.8.8.8:443".parse().unwrap();

    for address in [
        loopback_v4,
        loopback_v6,
        mapped_loopback,
        private_v4,
        private_172,
        private_192,
        private_ula,
    ] {
        assert!(validate_addresses(Endpoint::Platform, "http", &[address]).is_ok());
        assert!(validate_addresses(Endpoint::Platform, "https", &[address]).is_ok());
        assert!(validate_addresses(Endpoint::Platform, "ftp", &[address]).is_err());
    }

    assert!(validate_addresses(Endpoint::Platform, "https", &[public]).is_ok());
    assert!(validate_addresses(Endpoint::Platform, "http", &[public]).is_err());
    assert!(validate_addresses(Endpoint::Platform, "https", &[]).is_err());
    assert!(validate_addresses(Endpoint::Platform, "https", &[private_v4, public]).is_err());
    assert!(validate_addresses(Endpoint::Platform, "https", &[loopback_v4, public]).is_err());

    for disallowed in [
        "169.254.169.254:80",
        "[fd00:ec2::254]:80",
        "0.0.0.0:3000",
        "[::]:3000",
    ] {
        let address: SocketAddr = disallowed.parse().unwrap();
        assert!(validate_addresses(Endpoint::Platform, "http", &[address]).is_err());
        assert!(validate_addresses(Endpoint::Platform, "https", &[address]).is_err());
    }

    assert!(validate_addresses(Endpoint::ApplicationGateway, "http", &[loopback_v4]).is_err());
    assert!(validate_addresses(Endpoint::External, "https", &[loopback_v4]).is_err());
}

#[test]
fn optional_auth_omits_bearer_and_does_not_withhold_response() {
    let url = Url::parse("http://127.0.0.1:3000/mcp").unwrap();
    let build_post = |session: &Session| {
        session
            .transport
            .build_request(
                Method::POST,
                Some(b"{}".to_vec()),
                true,
                None,
                HashMap::new(),
            )
            .unwrap()
    };

    for auth in [SessionAuth::None, SessionAuth::Bearer("")] {
        let session =
            Session::with_auth(Endpoint::Platform, Client::new(), url.clone(), auth, 1024).unwrap();
        let request = build_post(&session);
        assert!(request.headers().get(AUTHORIZATION).is_none());
        assert!(request.headers().get(SIGNATURE).is_none());
    }

    let authed = Session::with_auth(
        Endpoint::Platform,
        Client::new(),
        url.clone(),
        SessionAuth::Bearer("platform-secret"),
        1024,
    )
    .unwrap();
    let authed_request = build_post(&authed);
    assert_eq!(
        authed_request.headers().get(AUTHORIZATION).unwrap(),
        "Bearer platform-secret"
    );
    assert!(authed_request.headers().get(SIGNATURE).is_none());

    assert!(matches!(
        Session::with_auth(
            Endpoint::ApplicationGateway,
            Client::new(),
            url,
            SessionAuth::None,
            1024
        ),
        Err(GatewayError::Identity)
    ));

    let body = br#"{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"hello"}]}}"#;
    let notices = Notices::new(Vec::new());
    for secrets in [Vec::new(), secrets_of(&[""])] {
        let parsed = parse_value(
            body,
            &Value::from(1),
            &Notices::new(secrets),
            ResponseMode::Standard,
        );
        assert!(parsed.unwrap().is_some());
    }
    let echo = br#"{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"platform-secret"}]}}"#;
    let err = parse_value(
        echo,
        &Value::from(1),
        &Notices::new(secrets_of(&["platform-secret"])),
        ResponseMode::Standard,
    );
    assert!(matches!(err, Err(GatewayError::ResponseWithheld)));
    let progress_body = serde_json::to_vec(&json!({
        "jsonrpc": "2.0", "method": "notifications/progress",
        "params": {"progressToken": notices.progress_token, "progress": 1, "message": "scraping"}
    }))
    .unwrap();
    assert_eq!(
        parse_value(
            &progress_body,
            &Value::from(1),
            &notices,
            ResponseMode::Standard
        )
        .unwrap(),
        None
    );
    assert_eq!(
        notices
            .progress
            .borrow()
            .as_ref()
            .unwrap()
            .message
            .as_deref(),
        Some("scraping")
    );
}

#[test]
fn external_none_and_secret_headers_auth_and_withholding() {
    let url = Url::parse("https://mcp.example/mcp").unwrap();
    let build_post = |session: &Session| {
        session
            .transport
            .build_request(
                Method::POST,
                Some(b"{}".to_vec()),
                true,
                None,
                HashMap::new(),
            )
            .unwrap()
    };
    let external_none = Session::with_auth(
        Endpoint::External,
        Client::new(),
        url.clone(),
        SessionAuth::None,
        1024,
    )
    .unwrap();
    assert!(
        build_post(&external_none)
            .headers()
            .get(AUTHORIZATION)
            .is_none()
    );

    let custom_headers = [
        SecretHeader {
            name: "X-API-Key".into(),
            value: Zeroizing::new("secret-api-key-99".into()),
        },
        SecretHeader {
            name: "Authorization".into(),
            value: Zeroizing::new("Bearer shared-key-42".into()),
        },
    ];
    let external_headers = Session::with_auth(
        Endpoint::External,
        Client::new(),
        url,
        SessionAuth::Headers(&custom_headers),
        1024,
    )
    .unwrap();
    let headers_request = build_post(&external_headers);
    assert_eq!(
        headers_request.headers().get("x-api-key").unwrap(),
        "secret-api-key-99"
    );
    assert_eq!(
        headers_request.headers().get(AUTHORIZATION).unwrap(),
        "Bearer shared-key-42"
    );
    let notices = &external_headers.transport.notices;
    let progress = notices.progress.subscribe();
    notify(
        notices,
        "notifications/progress",
        &json!({"progressToken": notices.progress_token, "progress": 1, "message": "secret-api-key-99"}),
    );
    assert_eq!(progress.borrow().as_ref().unwrap().message, None);
    let task = br#"{"jsonrpc":"2.0","id":1,"result":{"status":"completed","statusMessage":"shared-key-42"}}"#;
    assert!(matches!(
        parse_value(task, &Value::from(1), notices, ResponseMode::TaskRpc),
        Err(GatewayError::ResponseWithheld)
    ));
    for leaked in [
        br#"{"jsonrpc":"2.0","id":1,"result":{"tools":[{"name":"leaked secret-api-key-99"}]}}"#
            .as_slice(),
        br#"{"jsonrpc":"2.0","id":1,"result":{"tools":[{"name":"leaked shared-key-42"}]}}"#
            .as_slice(),
    ] {
        assert!(matches!(
            parse_value(
                leaked,
                &Value::from(1),
                &external_headers.transport.notices,
                ResponseMode::Standard
            ),
            Err(GatewayError::ResponseWithheld)
        ));
    }
}

#[tokio::test]
async fn platform_endpoint_refuses_signing_tasks_and_elicitation() {
    let url = Url::parse("http://127.0.0.1:3000/mcp").unwrap();
    let mut session = Session::with_auth(
        Endpoint::Platform,
        Client::new(),
        url,
        SessionAuth::None,
        1024,
    )
    .unwrap();
    session.enable_tasks();
    session.answer_elicitation();
    session.modern = true;
    session.features = Features {
        tools: true,
        resources: false,
        prompts: false,
        tasks: true,
    };
    assert!(!session.uses_tasks());
    assert!(!session.elicits());
    assert!(matches!(
        session
            .rpc_signed::<Value>(json!({}), &CallSigner::fixture(), json!({}))
            .await,
        Err(GatewayError::Policy)
    ));
}
