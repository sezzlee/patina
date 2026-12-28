use super::*;
use serde_json::json;

fn submission(fields: Value) -> Value {
    let Value::Object(mut fields) = fields else {
        panic!("expected object");
    };
    fields
        .entry("input")
        .or_insert_with(|| json!({"kind": "text", "text": "classify"}));
    Value::Object(fields)
}

fn valid(body: Value) -> bool {
    serde_json::from_value::<SubmitRunRequest>(body)
        .is_ok_and(|mut request| request.validate().is_ok())
}

#[test]
fn single_step_image_shapes_and_limits() {
    let inline = json!({"mediaType": "image/png", "data": "iVBORw0KGgo="});
    let mut images = vec![inline; 4];
    assert!(valid(submission(
        json!({"input": {"kind": "text", "text": "classify", "images": images}})
    )));
    images.extend(
        (0..12).map(|_| json!({"url": "https://cdn.example.com/a.png?key=a", "detail": "low"})),
    );
    assert!(valid(submission(
        json!({"input": {"kind": "text", "text": "classify", "images": images}})
    )));
    images.push(json!({"url": "https://cdn.example.com/a.png"}));
    assert!(!valid(submission(
        json!({"input": {"kind": "text", "text": "classify", "images": images}})
    )));
    for image in [
        json!({"url": "http://cdn.example.com/a"}),
        json!({"url": "https://@cdn.example.com/a"}),
        json!({"url": "https://user@cdn.example.com/a"}),
        json!({"url": "https://127.1/a"}),
        json!({"url": "https://[::1]/a"}),
        json!({"url": "https://metadata.google.internal/a"}),
        json!({"url": "https://localhost/a"}),
        json!({"url": "https://cdn.example.com/a", "detail": "full"}),
        json!({"url": "https://cdn.example.com/a", "mediaType": "image/png", "data": "iVBORw0KGgo="}),
    ] {
        assert!(!valid(submission(
            json!({"input": {"kind": "text", "text": "classify", "images": [image]}})
        )));
    }
    for detail in ["low", "high", "auto"] {
        assert!(valid(submission(
            json!({"input": {"kind": "text", "text": "classify", "images": [
                {"url": "https://cdn.example.com/a", "detail": detail},
                {"mediaType": "image/png", "data": "iVBORw0KGgo=", "detail": detail}
            ]}})
        )));
    }
}

#[test]
fn single_step_attribution_and_overrides_validate() {
    assert!(valid(submission(
        json!({"feature": "product.search", "tags": {"Engine-v1": "Ａ".repeat(128)},
        "tools": {"native": "none", "webSearch": {"mode": "off"}}})
    )));
    assert!(valid(submission(
        json!({"feature": "a".repeat(64), "tags": {"Z".repeat(64): "v"}})
    )));
    assert!(valid(submission(json!({"context": "ç".repeat(8192)}))));
    for fields in [
        json!({"context": ""}),
        json!({"context": null}),
        json!({"context": "ç".repeat(8192) + "x"}),
        json!({"context": "a\u{0}b"}),
        json!({"feature": ""}),
        json!({"feature": "Search"}),
        json!({"feature": "a".repeat(65)}),
        json!({"retention": "none"}),
        json!({"retention": null}),
        json!({"tags": {"a/b": "x"}}),
        json!({"tags": {"": "x"}}),
        json!({"tags": {"a".repeat(65): "x"}}),
        json!({"tags": {"a": ""}}),
        json!({"tags": {"a": "b".repeat(129)}}),
        json!({"tags": (0..17).map(|i| (i.to_string(), "x")).collect::<BTreeMap<_, _>>()}),
    ] {
        assert!(!valid(submission(fields)));
    }
}
