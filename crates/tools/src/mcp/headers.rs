use std::{collections::HashSet, fmt};

use reqwest::header::{HeaderName, HeaderValue};
use thiserror::Error;
use zeroize::Zeroizing;

pub const MAX_SECRET_HEADERS: usize = 16;
pub const MAX_SECRET_HEADER_NAME_BYTES: usize = 128;
pub const MAX_SECRET_HEADER_VALUE_BYTES: usize = 8 * 1024;

const REFUSED_EXACT: [&str; 11] = [
    "host",
    "content-length",
    "content-type",
    "transfer-encoding",
    "connection",
    "upgrade",
    "te",
    "trailer",
    "accept",
    "cookie",
    "keep-alive",
];

const REFUSED_PREFIXES: [&str; 4] = ["proxy-", "mcp-", "sec-", "x-patina-"];

/// An operator-configured HTTP header sent to an external MCP server.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretHeader {
    pub name: String,
    pub value: Zeroizing<String>,
}

impl fmt::Debug for SecretHeader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SecretHeader")
            .field("name", &self.name)
            .field("value", &"[redacted]")
            .finish()
    }
}

#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum HeaderValidationError {
    #[error("At least one header is required.")]
    Empty,
    #[error("At most {MAX_SECRET_HEADERS} headers may be configured.")]
    TooMany,
    #[error("A header name is invalid.")]
    InvalidName,
    #[error("A header name is reserved and cannot be configured.")]
    RefusedName,
    #[error("Header names must be unique (case-insensitive).")]
    DuplicateName,
    #[error("A header value is invalid.")]
    InvalidValue,
}

fn is_http_token_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte)
}

#[must_use]
pub fn is_refused_header_name(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    REFUSED_EXACT.contains(&lower.as_str())
        || REFUSED_PREFIXES
            .iter()
            .any(|prefix| lower.starts_with(prefix))
}

fn secret_header_name(
    name: &str,
    seen: &mut HashSet<String>,
) -> Result<HeaderName, HeaderValidationError> {
    if name.is_empty()
        || name.len() > MAX_SECRET_HEADER_NAME_BYTES
        || !name.bytes().all(is_http_token_byte)
    {
        return Err(HeaderValidationError::InvalidName);
    }
    if is_refused_header_name(name) {
        return Err(HeaderValidationError::RefusedName);
    }
    if !seen.insert(name.to_ascii_lowercase()) {
        return Err(HeaderValidationError::DuplicateName);
    }
    HeaderName::from_bytes(name.as_bytes()).map_err(|_| HeaderValidationError::InvalidName)
}

/// Checks secret header names without requiring any values.
///
/// # Errors
/// Returns a count, syntax, reserved-name or uniqueness violation.
pub fn validate_secret_header_names<'a>(
    names: impl ExactSizeIterator<Item = &'a str>,
) -> Result<(), HeaderValidationError> {
    if names.len() > MAX_SECRET_HEADERS {
        return Err(HeaderValidationError::TooMany);
    }
    let mut seen = HashSet::with_capacity(names.len());
    for name in names {
        secret_header_name(name, &mut seen)?;
    }
    Ok(())
}

/// Validates a set of operator-configured HTTP headers and converts them into sensitive
/// `reqwest` header pairs.
///
/// # Errors
/// Returns a [`HeaderValidationError`] if the header count, names, uniqueness, reserved-name
/// policy, or values violate the external MCP secret header rules.
pub fn validate_secret_headers(
    headers: &[SecretHeader],
    require_non_empty: bool,
) -> Result<Vec<(HeaderName, HeaderValue)>, HeaderValidationError> {
    if require_non_empty && headers.is_empty() {
        return Err(HeaderValidationError::Empty);
    }
    if headers.len() > MAX_SECRET_HEADERS {
        return Err(HeaderValidationError::TooMany);
    }
    let mut seen = HashSet::with_capacity(headers.len());
    let mut pairs = Vec::with_capacity(headers.len());
    for header in headers {
        let name = secret_header_name(&header.name, &mut seen)?;
        let value = header.value.as_str();
        if value.is_empty()
            || value.len() > MAX_SECRET_HEADER_VALUE_BYTES
            || value.starts_with(' ')
            || value.ends_with(' ')
            || !value.bytes().all(|byte| (0x20..=0x7e).contains(&byte))
        {
            return Err(HeaderValidationError::InvalidValue);
        }
        let mut parsed_value =
            HeaderValue::from_str(value).map_err(|_| HeaderValidationError::InvalidValue)?;
        parsed_value.set_sensitive(true);
        pairs.push((name, parsed_value));
    }
    Ok(pairs)
}

/// Secret substrings that must be withheld if echoed back by an external MCP server.
pub(crate) fn redacted_secrets(headers: &[SecretHeader]) -> Vec<Zeroizing<String>> {
    let mut secrets = Vec::with_capacity(headers.len() * 2);
    for header in headers {
        if !header.value.is_empty() {
            secrets.push(header.value.clone());
            if header.name.eq_ignore_ascii_case("authorization")
                && let Some((scheme, rest)) = header.value.split_once(' ')
                && scheme.eq_ignore_ascii_case("bearer")
            {
                let bare = rest.trim();
                if !bare.is_empty() {
                    secrets.push(Zeroizing::new(bare.to_owned()));
                }
            }
        }
    }
    secrets
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header(name: &str, value: &str) -> SecretHeader {
        SecretHeader {
            name: name.to_owned(),
            value: Zeroizing::new(value.to_owned()),
        }
    }

    #[test]
    fn valid_secret_headers_allow_authorization_and_custom_keys() {
        let headers = [
            header("Authorization", "Bearer sk-live-123456"),
            header("X-API-Key", "api-key-value"),
            header("Authentication", "Token abc_def"),
        ];
        let parsed = validate_secret_headers(&headers, true).unwrap();
        assert_eq!(parsed.len(), 3);
        assert!(parsed.iter().all(|(_, value)| value.is_sensitive()));
        assert!(!format!("{:?}", headers[0]).contains("sk-live-123456"));
    }

    #[test]
    fn refused_header_names_and_prefixes_are_rejected_case_insensitively() {
        for name in [
            "Host",
            "host",
            "Content-Length",
            "content-type",
            "Transfer-Encoding",
            "Connection",
            "Upgrade",
            "TE",
            "Trailer",
            "Accept",
            "Cookie",
            "Keep-Alive",
            "Proxy-Authorization",
            "proxy-connection",
            "Mcp-Session-Id",
            "MCP-Protocol-Version",
            "Sec-Fetch-Mode",
            "X-Patina-Signature",
            "x-patina-call",
        ] {
            let err = validate_secret_headers(&[header(name, "value")], true).unwrap_err();
            assert_eq!(
                err,
                HeaderValidationError::RefusedName,
                "expected RefusedName for {name}"
            );
        }
    }

    #[test]
    fn duplicate_invalid_oversized_and_empty_headers_are_rejected() {
        assert_eq!(
            validate_secret_headers(&[], true).unwrap_err(),
            HeaderValidationError::Empty
        );
        assert!(validate_secret_headers(&[], false).is_ok());
        assert_eq!(
            validate_secret_headers(&[header("X-Key", "a"), header("x-key", "b")], true)
                .unwrap_err(),
            HeaderValidationError::DuplicateName
        );
        assert_eq!(
            validate_secret_headers(&[header("Bad Name", "a")], true).unwrap_err(),
            HeaderValidationError::InvalidName
        );
        assert_eq!(
            validate_secret_headers(&[header("X-Key", "bad\r\nvalue")], true).unwrap_err(),
            HeaderValidationError::InvalidValue
        );
        assert_eq!(
            validate_secret_headers(&[header("X-Key", " leading")], true).unwrap_err(),
            HeaderValidationError::InvalidValue
        );
        assert_eq!(
            validate_secret_headers(&[header("X-Key", &"a".repeat(8193))], true).unwrap_err(),
            HeaderValidationError::InvalidValue
        );
        let too_many: Vec<_> = (0..=MAX_SECRET_HEADERS)
            .map(|i| header(&format!("X-Key-{i}"), "val"))
            .collect();
        assert_eq!(
            validate_secret_headers(&too_many, true).unwrap_err(),
            HeaderValidationError::TooMany
        );
    }

    #[test]
    fn redacted_secrets_includes_bare_bearer_token() {
        let secrets = redacted_secrets(&[header("Authorization", "Bearer top-secret-token")]);
        assert!(
            secrets
                .iter()
                .any(|s| s.as_str() == "Bearer top-secret-token")
        );
        assert!(secrets.iter().any(|s| s.as_str() == "top-secret-token"));
    }
}
