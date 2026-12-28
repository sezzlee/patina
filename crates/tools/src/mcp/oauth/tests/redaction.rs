use super::*;

#[tokio::test]
async fn errors_never_format_provider_text_urls_or_secrets() {
    let fixture = Fixture::start(|origin, call| {
        if call.uri.path() == SERVER_METADATA {
            return Json(server_metadata(origin, "")).into_response();
        }
        let error = if call.form["code"] == CODE { "invalid_grant" } else { SECRET };
        (StatusCode::BAD_REQUEST, Json(json!({"error": error, "error_description": format!("{TOKEN} {CODE} {VERIFIER} {SECRET} {}", call.uri)}))).into_response()
    }).await;
    let http = OAuthHttp::default();
    let server = fixture.server().await;
    let identity = choose_identity(Some(registration(Some(SECRET))), None, &server).unwrap();
    let resource = fixture.resource();
    let redirect = redirect_uri();
    let grant = exchange_code(
        &http, &server, &identity, CODE, VERIFIER, &redirect, &resource,
    )
    .await
    .err()
    .unwrap();
    assert_eq!(grant, OAuthError::Provider(ProviderErrorCode::InvalidGrant));
    let nonstandard = exchange_code(
        &http, &server, &identity, "other", VERIFIER, &redirect, &resource,
    )
    .await
    .err()
    .unwrap();
    assert_eq!(nonstandard, OAuthError::Provider(ProviderErrorCode::Other));
    assert_redacted(&[grant, nonstandard]);
}

#[test]
fn callback_and_address_errors_redact_untrusted_text() {
    let server = test_server();
    let callback = verify_callback(
        &query(
            server.issuer().as_str(),
            "state",
            &[("error", TOKEN), ("error_description", SECRET)],
        ),
        server.issuer(),
        "state",
    )
    .err()
    .unwrap();
    assert_eq!(callback, OAuthError::Provider(ProviderErrorCode::Other));
    let bad_address =
        ResourceUri::parse(&format!("http://user:secret@8.8.8.8/token?secret={TOKEN}"))
            .err()
            .unwrap();
    assert_redacted(&[callback, bad_address]);
}

fn assert_redacted(errors: &[OAuthError]) {
    for error in errors {
        for message in [format!("{error}"), format!("{error:?}")] {
            for secret in [TOKEN, CODE, VERIFIER, SECRET, "?secret="] {
                assert!(!message.contains(secret));
            }
        }
    }
}
