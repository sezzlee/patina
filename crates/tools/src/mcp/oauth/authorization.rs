use base64::{Engine as _, prelude::BASE64_URL_SAFE_NO_PAD};
use hmac::digest::CtOutput;
use ring::rand::{SecureRandom, SystemRandom};
use sha2::{Digest, Sha256};
use url::{Url, form_urlencoded};
use zeroize::Zeroizing;

use super::{
    AuthorizationServer, BoundClientIdentity, Issuer, OAuthError, ResourceUri, provider_error,
};

/// Stable, non-secret path key for an issuer's dedicated callback route (RFC 9700 section 4.4.2).
#[must_use]
pub fn issuer_callback_key(issuer: &Issuer) -> String {
    let digest = Sha256::digest(issuer.as_str().as_bytes());
    hex::encode(&digest[..16])
}

pub struct Pkce {
    verifier: Zeroizing<String>,
    challenge: String,
}

impl Pkce {
    /// # Errors
    /// Returns an error if the operating system cannot supply secure randomness.
    pub fn generate() -> Result<Self, OAuthError> {
        let mut random = Zeroizing::new([0; 32]);
        SystemRandom::new()
            .fill(&mut random[..])
            .map_err(|_| OAuthError::PkceRandomness)?;
        let verifier = Zeroizing::new(BASE64_URL_SAFE_NO_PAD.encode(&random[..]));
        let challenge = pkce_challenge(&verifier);
        Ok(Self {
            verifier,
            challenge,
        })
    }

    /// Rebuilds the pair from a verifier kept sealed between the connect and callback steps.
    #[must_use]
    pub fn from_verifier(verifier: Zeroizing<String>) -> Self {
        let challenge = pkce_challenge(&verifier);
        Self {
            verifier,
            challenge,
        }
    }

    #[must_use]
    pub fn verifier(&self) -> &str {
        &self.verifier
    }

    #[must_use]
    pub fn challenge(&self) -> &str {
        &self.challenge
    }
}

pub(super) fn pkce_challenge(verifier: &str) -> String {
    BASE64_URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()))
}

/// # Errors
/// Rejects invalid redirects and identities selected for another issuer.
pub fn authorization_url(
    server: &AuthorizationServer,
    identity: &BoundClientIdentity,
    redirect_uri: &Url,
    state: &str,
    pkce: &Pkce,
    resource: &ResourceUri,
    scope: Option<&str>,
) -> Result<Url, OAuthError> {
    identity.check_issuer(server)?;
    validate_redirect(redirect_uri)?;
    if state.is_empty() {
        return Err(OAuthError::CallbackStateMismatch);
    }
    let mut url = server.authorization_endpoint.clone();
    if url.query_pairs().any(|(name, _)| {
        matches!(
            name.as_ref(),
            "response_type"
                | "client_id"
                | "redirect_uri"
                | "state"
                | "code_challenge"
                | "code_challenge_method"
                | "resource"
                | "scope"
        )
    }) {
        return Err(OAuthError::Discovery);
    }
    let mut query = url.query_pairs_mut();
    query.extend_pairs([
        ("response_type", "code"),
        ("client_id", identity.client_id()),
        ("redirect_uri", redirect_uri.as_str()),
        ("state", state),
        ("code_challenge", pkce.challenge()),
        ("code_challenge_method", "S256"),
        ("resource", resource.as_str()),
    ]);
    if let Some(scope) = scope {
        query.append_pair("scope", scope);
    }
    drop(query);
    Ok(url)
}

pub(super) fn validate_redirect(url: &Url) -> Result<(), OAuthError> {
    if url.scheme() != "https"
        || url.host().is_none()
        || url.fragment().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(OAuthError::InvalidRedirectUri);
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallbackVerification<'a> {
    /// RFC 9207: callback must carry `iss` matching the expected issuer.
    IssuerParameter,
    /// RFC 9700 section 4.4.2: callback arrived on an issuer-specific path whose key must
    /// match [`issuer_callback_key`]; if `iss` is present anyway, it must still match.
    IssuerPath(&'a str),
}

/// # Errors
/// Rejects malformed callbacks, issuer or state mismatches and provider errors.
pub fn verify_callback(
    query: &str,
    expected_issuer: &Issuer,
    expected_state: &str,
) -> Result<Zeroizing<String>, OAuthError> {
    verify_callback_with(
        query,
        expected_issuer,
        expected_state,
        CallbackVerification::IssuerParameter,
    )
}

/// # Errors
/// Rejects malformed callbacks, issuer or path-key mismatches, state mismatches and provider errors.
pub fn verify_callback_with(
    query: &str,
    expected_issuer: &Issuer,
    expected_state: &str,
    verification: CallbackVerification<'_>,
) -> Result<Zeroizing<String>, OAuthError> {
    match verification {
        CallbackVerification::IssuerParameter => {
            let issuer = callback_parameter(query, "iss")?;
            if issuer.as_deref().map(String::as_str) != Some(expected_issuer.as_str()) {
                return Err(OAuthError::CallbackIssuerMismatch);
            }
        }
        CallbackVerification::IssuerPath(path_key) => {
            if path_key != issuer_callback_key(expected_issuer) {
                return Err(OAuthError::CallbackIssuerMismatch);
            }
            if let Some(issuer) = callback_parameter(query, "iss")?
                && issuer.as_str() != expected_issuer.as_str()
            {
                return Err(OAuthError::CallbackIssuerMismatch);
            }
        }
    }
    let state = callback_parameter(query, "state")?.ok_or(OAuthError::CallbackStateMismatch)?;
    if expected_state.is_empty()
        || CtOutput::<Sha256>::new(Sha256::digest(state.as_bytes()))
            != CtOutput::new(Sha256::digest(expected_state.as_bytes()))
    {
        return Err(OAuthError::CallbackStateMismatch);
    }
    if let Some(error) = callback_parameter(query, "error")? {
        return Err(provider_error(&error));
    }
    callback_parameter(query, "code")?
        .filter(|code| !code.is_empty())
        .ok_or(OAuthError::InvalidCallback)
}

fn callback_parameter(query: &str, name: &str) -> Result<Option<Zeroizing<String>>, OAuthError> {
    let mut value = None;
    for pair in query.split('&') {
        let key = pair.split_once('=').map_or(pair, |(key, _)| key);
        if form_urlencoded::parse(key.as_bytes())
            .next()
            .is_some_and(|(key, _)| key == name)
        {
            if value.is_some() {
                return Err(OAuthError::InvalidCallback);
            }
            value = form_urlencoded::parse(pair.as_bytes())
                .next()
                .map(|(_, value)| Zeroizing::new(value.into_owned()));
        }
    }
    Ok(value)
}
