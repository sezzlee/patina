use axum::{
    extract::Request,
    http::{StatusCode, header::CONTENT_TYPE},
};
use http_body_util::BodyExt as _;
use serde::de::{DeserializeOwned, IgnoredAny};
use zeroize::Zeroizing;

use crate::error::{ApiError, field_path};

pub(super) async fn read_body<T: DeserializeOwned>(request: Request) -> Result<T, ApiError> {
    let json = request
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("application/json"));
    if !json {
        return Err(ApiError::malformed(StatusCode::BAD_REQUEST));
    }
    let mut body = request.into_body();
    let mut bytes = Zeroizing::new(Vec::new());
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|_| ApiError::malformed(StatusCode::BAD_REQUEST))?;
        if let Some(data) = frame.data_ref() {
            if bytes.len() + data.len() > 1024 * 1024 {
                return Err(ApiError::malformed(StatusCode::PAYLOAD_TOO_LARGE));
            }
            bytes.extend_from_slice(data);
        }
    }
    let bytes = if bytes.is_empty() {
        b"{}"
    } else {
        bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes)
    };
    // Validate the JSON without building a second copy of a possible secret.
    serde_json::from_slice::<IgnoredAny>(bytes)
        .map_err(|_| ApiError::malformed(StatusCode::BAD_REQUEST))?;
    match bytes.iter().copied().find(|b| !b.is_ascii_whitespace()) {
        Some(b'{') => {}
        Some(b'[') => return Err(ApiError::validation("request")),
        _ => return Err(ApiError::malformed(StatusCode::BAD_REQUEST)),
    }
    serde_path_to_error::deserialize(&mut serde_json::Deserializer::from_slice(bytes))
        .map_err(|error| ApiError::validation(&field_path(&error)))
}
