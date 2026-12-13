use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, TimeDelta, Utc};
use rand::{TryRng, rngs::SysRng};
use reqwest::Url;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

const LOGIN_WINDOW: TimeDelta = TimeDelta::minutes(10);

/// A PKCE authorization the operator has not finished yet.
pub struct PendingLogin {
    pub authorize_url: Url,
    pub state: String,
    pub verifier: String,
    pub expires_at: DateTime<Utc>,
}

#[derive(Deserialize, Serialize)]
pub struct Tokens {
    pub access_token: String,
    pub refresh_token: String,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, thiserror::Error)]
#[error("could not generate OAuth credentials")]
pub(crate) struct RandomnessUnavailable;

/// Adds the PKCE challenge and state to `authorize_url`.
pub(crate) fn start_pkce<'a>(
    mut authorize_url: Url,
    params: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Result<PendingLogin, RandomnessUnavailable> {
    let state = random_value()?;
    let verifier = random_value()?;
    let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
    authorize_url
        .query_pairs_mut()
        .extend_pairs(params)
        .extend_pairs([
            ("code_challenge", challenge.as_str()),
            ("code_challenge_method", "S256"),
            ("state", state.as_str()),
        ]);
    Ok(PendingLogin {
        authorize_url,
        state,
        verifier,
        expires_at: Utc::now() + LOGIN_WINDOW,
    })
}

/// The token's expiry, or `None` for a lifetime that is not a positive number of seconds.
pub(crate) fn expiry(expires_in: i64) -> Option<DateTime<Utc>> {
    let lifetime = TimeDelta::try_seconds(expires_in).filter(|delta| *delta > TimeDelta::zero())?;
    Utc::now().checked_add_signed(lifetime)
}

/// An endpoint base without a trailing slash; plain http only for a loopback test server.
pub(crate) fn base_url(value: &str, allow_test_http: bool) -> Option<String> {
    let url = Url::parse(value).ok()?;
    let loopback_test = allow_test_http
        && url.scheme() == "http"
        && matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
    let usable = (url.scheme() == "https" || loopback_test)
        && url.host().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none();
    usable.then(|| url.as_str().trim_end_matches('/').to_owned())
}

fn random_value() -> Result<String, RandomnessUnavailable> {
    let mut bytes = Zeroizing::new([0; 32]);
    SysRng
        .try_fill_bytes(bytes.as_mut())
        .map_err(|_| RandomnessUnavailable)?;
    Ok(URL_SAFE_NO_PAD.encode(bytes.as_ref()))
}
