use super::*;

fn png_bytes(width: u32, height: u32) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(29);
    bytes.extend_from_slice(b"\x89PNG\r\n\x1a\n");
    bytes.extend_from_slice(&13u32.to_be_bytes());
    bytes.extend_from_slice(b"IHDR");
    bytes.extend_from_slice(&width.to_be_bytes());
    bytes.extend_from_slice(&height.to_be_bytes());
    bytes.extend_from_slice(&[8, 2, 0, 0, 0, 0, 0, 0, 0]);
    bytes
}

fn jpeg_bytes(width: u16, height: u16, sof_marker: u8) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(28);
    bytes.extend_from_slice(&[0xff, 0xd8]);
    bytes.extend_from_slice(&[0xff, 0xe0, 0x00, 0x08, b'J', b'F', b'I', b'F', 0x00, 0x01]);
    bytes.extend_from_slice(&[0xff, sof_marker, 0x00, 0x0b, 0x08]);
    bytes.extend_from_slice(&height.to_be_bytes());
    bytes.extend_from_slice(&width.to_be_bytes());
    bytes.extend_from_slice(&[0x01, 0x01, 0x11, 0x00, 0xff, 0xd9]);
    bytes
}

fn webp_vp8_bytes(width: u16, height: u16) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(30);
    bytes.extend_from_slice(b"RIFF");
    bytes.extend_from_slice(&22u32.to_le_bytes());
    bytes.extend_from_slice(b"WEBP");
    bytes.extend_from_slice(b"VP8 ");
    bytes.extend_from_slice(&10u32.to_le_bytes());
    bytes.extend_from_slice(&[0x00, 0x00, 0x00, 0x9d, 0x01, 0x2a]);
    bytes.extend_from_slice(&(width & 0x3fff).to_le_bytes());
    bytes.extend_from_slice(&(height & 0x3fff).to_le_bytes());
    bytes
}

fn webp_vp8l_bytes(width: u32, height: u32) -> Vec<u8> {
    let bits = ((width - 1) & 0x3fff) | (((height - 1) & 0x3fff) << 14);
    let mut bytes = Vec::with_capacity(25);
    bytes.extend_from_slice(b"RIFF");
    bytes.extend_from_slice(&17u32.to_le_bytes());
    bytes.extend_from_slice(b"WEBP");
    bytes.extend_from_slice(b"VP8L");
    bytes.extend_from_slice(&5u32.to_le_bytes());
    bytes.push(0x2f);
    bytes.extend_from_slice(&bits.to_le_bytes());
    bytes
}

fn webp_vp8x_bytes(width: u32, height: u32) -> Vec<u8> {
    let width_m1 = (width - 1).to_le_bytes();
    let height_m1 = (height - 1).to_le_bytes();
    let mut bytes = Vec::with_capacity(30);
    bytes.extend_from_slice(b"RIFF");
    bytes.extend_from_slice(&22u32.to_le_bytes());
    bytes.extend_from_slice(b"WEBP");
    bytes.extend_from_slice(b"VP8X");
    bytes.extend_from_slice(&10u32.to_le_bytes());
    bytes.extend_from_slice(&[0, 0, 0, 0]);
    bytes.extend_from_slice(&width_m1[..3]);
    bytes.extend_from_slice(&height_m1[..3]);
    bytes
}

fn data_uri(mime: &str, bytes: &[u8]) -> String {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    format!("data:{mime};base64,{}", STANDARD.encode(bytes))
}

fn mcp_structured(data: &Value) -> ScriptedReply {
    ScriptedReply::Result(json!({
        "content": [{ "type": "text", "text": data.to_string() }],
        "structuredContent": data,
    }))
}

fn mcp_error(text: &str) -> ScriptedReply {
    ScriptedReply::Result(json!({
        "isError": true,
        "content": [{ "type": "text", "text": text }],
    }))
}

fn screenshot_reply(screenshot: &str, metadata: &Value) -> ScriptedReply {
    ScriptedReply::Result(json!({
        "structuredContent": {
            "screenshot": screenshot,
            "metadata": metadata
        }
    }))
}

struct FallbackCase {
    label: &'static str,
    primary: ScriptedReply,
    mime: &'static str,
    bytes: Vec<u8>,
    metadata: Value,
    caption_snippet: Option<&'static str>,
}

fn doc_reply(
    target: &str,
    markdown: &str,
    content_type: &str,
    num_pages: Option<u64>,
) -> ScriptedReply {
    let mut metadata = json!({
        "sourceURL": target,
        "url": target,
        "statusCode": 200,
        "contentType": content_type
    });
    if let Some(pages) = num_pages {
        metadata["numPages"] = json!(pages);
    }
    mcp_structured(&json!({ "markdown": markdown, "metadata": metadata }))
}

fn fallback_case(
    label: &'static str,
    primary: ScriptedReply,
    mime: &'static str,
    bytes: Vec<u8>,
    metadata: Value,
    caption_snippet: Option<&'static str>,
) -> FallbackCase {
    FallbackCase {
        label,
        primary,
        mime,
        bytes,
        metadata,
        caption_snippet,
    }
}

fn error_fallback_cases(target: &str, meta: &Value) -> Vec<FallbackCase> {
    let pdf_meta = json!({
        "sourceURL": target,
        "url": target,
        "statusCode": 200,
        "contentType": "application/pdf",
        "numPages": 2,
        "totalPages": 5
    });
    vec![
        fallback_case(
            "direct_image_error",
            mcp_error("SCRAPE_UNSUPPORTED_FILE_ERROR: cannot process image/png"),
            "image/png",
            png_bytes(64, 32),
            meta.clone(),
            None,
        ),
        fallback_case(
            "pdf_ocr_required_error",
            mcp_error("SCRAPE_PDF_OCR_REQUIRED: scanned pdf"),
            "image/jpeg",
            jpeg_bytes(800, 1200, 0xc0),
            pdf_meta,
            Some("Rendered pages 1..=2 of 5."),
        ),
        fallback_case(
            "all_engines_failed_pdf",
            mcp_error("SCRAPE_ALL_ENGINES_FAILED -- Engines tried: [pdf]"),
            "image/webp",
            webp_vp8_bytes(100, 80),
            meta.clone(),
            None,
        ),
        fallback_case(
            "all_engines_failed_html",
            mcp_error("SCRAPE_ALL_ENGINES_FAILED -- Engines tried: [playwright, fetch]"),
            "image/webp",
            webp_vp8l_bytes(120, 90),
            meta.clone(),
            None,
        ),
    ]
}

fn document_fallback_cases(target: &str, meta: &Value) -> Vec<FallbackCase> {
    let mut large_jpeg = jpeg_bytes(1280, 1600, 0xc2);
    large_jpeg.resize(300 * 1024, 0x00);
    vec![
        fallback_case(
            "wrapped_image_content_type",
            doc_reply(
                target,
                "![](https://example.com/pic.webp)",
                "image/webp",
                None,
            ),
            "image/webp",
            webp_vp8x_bytes(200, 150),
            meta.clone(),
            None,
        ),
        fallback_case(
            "empty_markdown_exceeding_256k_limit",
            doc_reply(target, "   \n\t ", "text/html", None),
            "image/jpeg",
            large_jpeg,
            meta.clone(),
            None,
        ),
        fallback_case(
            "sparse_pdf_under_40_chars",
            doc_reply(target, "1\n2", "application/pdf", Some(2)),
            "image/jpeg",
            jpeg_bytes(400, 600, 0xc1),
            meta.clone(),
            Some("1\n2"),
        ),
        fallback_case(
            "sparse_pdf_under_20_chars_per_page",
            doc_reply(
                target,
                "Page 1 of 5\nPage 2 of 5\nPage 3 of 5\nPage 4 of 5\nPage 5 of 5",
                "application/pdf",
                Some(5),
            ),
            "image/png",
            png_bytes(300, 400),
            meta.clone(),
            None,
        ),
        fallback_case(
            "image_only_html_with_bare_url",
            doc_reply(
                target,
                "Nav\n![scan](https://example.com/a.png)\n\
                 https://example.com/very/long/bare/url/with/many/characters",
                "text/html; charset=utf-8",
                None,
            ),
            "image/png",
            png_bytes(640, 480),
            meta.clone(),
            None,
        ),
    ]
}

#[tokio::test]
async fn visual_fallback_triggers_on_no_text_pages_and_attaches_validated_image() {
    use base64::{Engine as _, engine::general_purpose::STANDARD};

    let target = "https://example.com/page";
    let domains = vec!["example.com".to_owned()];
    let default_meta = json!({
        "sourceURL": target,
        "url": target,
        "statusCode": 200,
        "contentType": "text/html"
    });
    let expected_screenshot_args = json!({
        "url": target,
        "formats": ["screenshot"],
        "screenshotOptions": {
            "fullPage": true,
            "quality": 80,
            "viewport": { "width": 1280, "height": 1600 }
        }
    });

    let cases = error_fallback_cases(target, &default_meta)
        .into_iter()
        .chain(document_fallback_cases(target, &default_meta));
    for case in cases {
        let expected_b64 = STANDARD.encode(&case.bytes);
        let second = screenshot_reply(&data_uri(case.mime, &case.bytes), &case.metadata);
        let (outcome, calls) =
            dispatch_platform(target, &domains, true, vec![case.primary, second]).await;
        assert_eq!(
            calls.len(),
            2,
            "{}: expected primary + screenshot call",
            case.label
        );
        assert_eq!(
            calls[0],
            json!({
                "url": target,
                "formats": ["markdown"],
                "onlyMainContent": true
            }),
            "{}: primary args",
            case.label
        );
        assert_eq!(
            calls[1], expected_screenshot_args,
            "{}: fallback args",
            case.label
        );
        let DispatchOutcome::Succeeded(output) = outcome else {
            panic!("{}: expected Succeeded", case.label);
        };
        assert!(
            output.public_summary.is_none(),
            "{}: must stay masked",
            case.label
        );
        assert_eq!(output.images.len(), 1, "{}: expected one image", case.label);
        assert_eq!(
            output.images[0].mime_type, case.mime,
            "{}: mime mismatch",
            case.label
        );
        assert_eq!(
            output.images[0].data, expected_b64,
            "{}: data mismatch",
            case.label
        );
        if let Some(snippet) = case.caption_snippet {
            assert!(
                output.model.contains(snippet),
                "{}: expected caption to contain {snippet:?}, got {:?}",
                case.label,
                output.model
            );
        }
    }
}

#[tokio::test]
async fn visual_fallback_skips_text_data_errors_off_domain_and_non_vision() {
    let target = "https://example.com/doc";
    let domains = vec!["example.com".to_owned()];
    let ok_cases = [
        (
            "normal_text_html",
            "# Article\nThis is a real article with plenty of readable text content.",
            "text/html",
            200,
        ),
        ("json_payload", "{}", "application/json; charset=utf-8", 200),
        ("plain_text_payload", "ok", "text/plain; charset=utf-8", 200),
        ("csv_payload", "a,b", "text/csv", 200),
        ("xml_payload", "<ok/>", "application/xml", 200),
        ("http_404_empty", "", "text/html", 404),
    ];
    for (label, markdown, content_type, status) in ok_cases {
        let reply = mcp_structured(&json!({
            "markdown": markdown,
            "metadata": { "url": target, "statusCode": status, "contentType": content_type }
        }));
        let (outcome, calls) = dispatch_platform(target, &domains, true, vec![reply]).await;
        assert_eq!(calls.len(), 1, "{label}: must not make second call");
        let DispatchOutcome::Succeeded(output) = outcome else {
            panic!("{label}: expected Succeeded");
        };
        assert!(output.images.is_empty(), "{label}: must not attach image");
    }

    let failed_cases = [
        (
            "non_image_unsupported_file",
            mcp_error("SCRAPE_UNSUPPORTED_FILE_ERROR: application/zip"),
            None,
        ),
        (
            "fetch_only_engine_failure",
            mcp_error("SCRAPE_ALL_ENGINES_FAILED -- Engines tried: [fetch]"),
            None,
        ),
        (
            "off_domain_redirect_on_first_call",
            mcp_structured(&json!({
                "markdown": "",
                "metadata": {
                    "sourceURL": target,
                    "url": "https://evil.org/empty",
                    "statusCode": 200
                }
            })),
            Some(REDIRECT_BLOCKED_MESSAGE),
        ),
    ];
    for (label, reply, expected_msg) in failed_cases {
        let (outcome, calls) = dispatch_platform(target, &domains, true, vec![reply]).await;
        assert_eq!(calls.len(), 1, "{label}: must not make second call");
        let DispatchOutcome::Failed(output) = outcome else {
            panic!("{label}: expected Failed");
        };
        assert!(output.images.is_empty(), "{label}: must not attach image");
        if let Some(msg) = expected_msg {
            assert_eq!(output.model, msg, "{label}");
        }
    }

    let (case_a, calls) = dispatch_platform(
        target,
        &domains,
        false,
        vec![mcp_error("SCRAPE_UNSUPPORTED_FILE_ERROR: image/png")],
    )
    .await;
    assert_eq!(calls.len(), 1);
    assert!(matches!(
        case_a,
        DispatchOutcome::Failed(output)
            if output.model == NO_VISION_MESSAGE && output.images.is_empty()
    ));

    let (case_b, calls) = dispatch_platform(
        target,
        &domains,
        false,
        vec![doc_reply(target, "", "text/html", None)],
    )
    .await;
    assert_eq!(calls.len(), 1);
    assert!(matches!(
        case_b,
        DispatchOutcome::Succeeded(output)
            if output.model == NO_VISION_MESSAGE && output.images.is_empty()
    ));
}

fn invalid_screenshot_cases(target: &str, canary_url: &str) -> Vec<(&'static str, ScriptedReply)> {
    let meta = json!({ "url": target, "statusCode": 200 });
    let shot = |uri: String| screenshot_reply(&uri, &meta);
    let mut oversized_png = png_bytes(16, 16);
    oversized_png.resize(1_572_865, 0);
    let extra_param_uri = format!(
        "data:image/png;charset=utf-8;base64,{}",
        data_uri("image/png", &png_bytes(8, 8))
            .split_once(',')
            .unwrap()
            .1
    );
    vec![
        ("remote_canary_http_url", shot(canary_url.to_owned())),
        (
            "remote_https_url",
            shot("https://example.com/never-fetch.png".to_owned()),
        ),
        (
            "gif_disallowed",
            shot(data_uri("image/gif", b"GIF89a\x01\x00\x01\x00")),
        ),
        ("svg_disallowed", shot(data_uri("image/svg+xml", b"<svg/>"))),
        ("extra_data_uri_param", shot(extra_param_uri)),
        (
            "png_bytes_labeled_jpeg",
            shot(data_uri("image/jpeg", &png_bytes(8, 8))),
        ),
        (
            "invalid_base64_chars",
            shot("data:image/png;base64,not!valid!base64!".to_owned()),
        ),
        (
            "non_canonical_base64_padding",
            shot("data:image/png;base64,AB==".to_owned()),
        ),
        // Sent in structuredContent alone (~2.05 MiB < 4 MiB HTTP cap) so
        // ValidatedImage's 1.5 MiB cap is what rejects it.
        (
            "exceeds_1_5_mib_decoded",
            shot(data_uri("image/png", &oversized_png)),
        ),
        (
            "png_width_over_4096",
            shot(data_uri("image/png", &png_bytes(4097, 100))),
        ),
        (
            "png_zero_width",
            shot(data_uri("image/png", &png_bytes(0, 10))),
        ),
        (
            "jpeg_height_over_4096",
            shot(data_uri("image/jpeg", &jpeg_bytes(100, 4097, 0xc0))),
        ),
        (
            "webp_width_over_4096",
            shot(data_uri("image/webp", &webp_vp8x_bytes(4097, 100))),
        ),
        (
            "second_call_http_500",
            ScriptedReply::HttpError(hyper::StatusCode::INTERNAL_SERVER_ERROR),
        ),
    ]
}

#[tokio::test]
async fn visual_fallback_rejects_unsafe_or_invalid_screenshots_and_degrades_to_text() {
    use crate::tests::subscription::{Server, response};
    use hyper::StatusCode;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let target = "https://example.com/scan";
    let domains = vec!["example.com".to_owned()];

    let canary_hits = Arc::new(AtomicUsize::new(0));
    let canary_hits_ref = Arc::clone(&canary_hits);
    let canary_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let canary = Server::serve(canary_listener, move |_req, _body| {
        canary_hits_ref.fetch_add(1, Ordering::SeqCst);
        std::future::ready(response(StatusCode::OK, "image/png", png_bytes(16, 16)))
    });
    let canary_url = format!("{}/shot.png", canary.base);

    for (label, second_reply) in invalid_screenshot_cases(target, &canary_url) {
        let primary = mcp_structured(&json!({
            "markdown": "",
            "metadata": { "url": target, "statusCode": 200, "contentType": "text/html" }
        }));
        let (outcome, calls) =
            dispatch_platform(target, &domains, true, vec![primary, second_reply]).await;
        assert_eq!(calls.len(), 2, "{label}: expected fallback attempt");
        let DispatchOutcome::Succeeded(output) = outcome else {
            panic!("{label}: expected text degradation");
        };
        assert_eq!(output.model, FALLBACK_FAILED_MESSAGE, "{label}");
        assert!(output.images.is_empty(), "{label}: must not attach image");
        assert!(output.public_summary.is_none(), "{label}: must stay masked");
    }
    assert_eq!(
        canary_hits.load(Ordering::SeqCst),
        0,
        "worker must never fetch a remote screenshot URL"
    );
}

#[tokio::test]
async fn visual_fallback_withholds_off_domain_redirect_and_respects_cancellation() {
    let target = "https://example.com/start";
    let domains = vec!["example.com".to_owned()];
    let empty_primary = || {
        mcp_structured(&json!({
            "markdown": "",
            "metadata": { "url": target, "statusCode": 200 }
        }))
    };

    let off_domain = screenshot_reply(
        &data_uri("image/png", &png_bytes(32, 32)),
        &json!({ "sourceURL": target, "url": "https://evil.org/phish", "statusCode": 200 }),
    );
    let (outcome, calls) =
        dispatch_platform(target, &domains, true, vec![empty_primary(), off_domain]).await;
    assert_eq!(calls.len(), 2);
    assert!(matches!(
        outcome,
        DispatchOutcome::Failed(output)
            if output.model == REDIRECT_BLOCKED_MESSAGE && output.images.is_empty()
    ));

    let missing_meta = ScriptedReply::Result(json!({
        "structuredContent": { "screenshot": data_uri("image/png", &png_bytes(32, 32)) }
    }));
    let (outcome, calls) =
        dispatch_platform(target, &domains, true, vec![empty_primary(), missing_meta]).await;
    assert_eq!(calls.len(), 2);
    assert!(matches!(
        outcome,
        DispatchOutcome::Failed(output)
            if output.model == REDIRECT_BLOCKED_MESSAGE && output.images.is_empty()
    ));

    let second_started = Arc::new(tokio::sync::Notify::new());
    let firecrawl = FakeFirecrawl::start(vec![
        empty_primary(),
        ScriptedReply::Pending(Arc::clone(&second_started)),
    ])
    .await;
    let server =
        PlatformServer::new(PlatformMcpConfig::new(&firecrawl.url, None, None, None).unwrap());
    let PlatformPreparation::Ready(tools) = server
        .prepare(&domains, Instant::now() + Duration::from_secs(10), true)
        .await
    else {
        panic!("expected ready");
    };
    let cancel = tokio_util::sync::CancellationToken::new();
    let context = DispatchContext::new(&cancel);
    let cancel_handle = cancel.clone();
    let waiter = async move {
        second_started.notified().await;
        cancel_handle.cancel();
    };
    let input = json!({ "url": target });
    let (outcome, ()) = tokio::join!(tools.dispatch("web_fetch", &input, &context, None), waiter);
    assert!(matches!(outcome, DispatchOutcome::Rejected));
}
