use super::*;

#[tokio::test]
async fn external_call_carries_only_the_caller_bearer() {
    let (url, seen, server) = recording_server().await;
    let mut session = external_session(&url);
    session.initialize().await.unwrap();
    session
        .call_result(
            "Get-Order",
            &json!({"id":7}),
            metadata("orchard", "gardener"),
            None,
            4096,
        )
        .await
        .unwrap();
    session.close().await.unwrap();
    let seen = seen.lock().unwrap();
    let (_, headers, body) = seen
        .iter()
        .find(|(_, _, body)| body.windows(10).any(|w| w == b"tools/call"))
        .unwrap();
    let body: Value = serde_json::from_slice(body).unwrap();
    let meta = body["params"]["_meta"].as_object().unwrap();
    assert_eq!(
        meta.keys().collect::<Vec<_>>(),
        ["progressToken"],
        "an external server sees no gateway metadata"
    );
    assert_eq!(
        (
            headers.get(SIGNATURE),
            headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok())
        ),
        (None, Some("Bearer fixture-bearer-token-2025"))
    );
    server.abort();
}

#[tokio::test]
async fn external_session_refuses_a_signed_write_before_sending() {
    let (url, seen, server) = recording_server().await;
    let mut session = external_session(&url);
    let meta = metadata("orchard", "gardener");
    let result = session
        .call_write(
            "Cancel-Order",
            &json!({"id":7}),
            meta.clone(),
            &CallSigner::fixture(),
            json!({"metadata":meta}),
            4096,
        )
        .await;
    assert!(matches!(result, Err(GatewayError::Policy)) && seen.lock().unwrap().is_empty());
    server.abort();
}

#[tokio::test]
async fn dropped_session_still_deletes_its_server_session() {
    let (url, seen, server) = recording_server().await;
    let mut session = external_session(&url);
    session.initialize().await.unwrap();
    drop(session);
    let deleted = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if seen.lock().unwrap().iter().any(|(method, headers, _)| {
                method == Method::DELETE
                    && headers
                        .get(SESSION)
                        .is_some_and(|id| id == "external-session")
            }) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(deleted.is_ok());
    server.abort();
}
