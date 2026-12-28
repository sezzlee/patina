//! End users connect their own account on an external MCP server once, and runs then
//! select that connection. `/v1` starts and manages connections; `/oauth/mcp` is the
//! browser leg between the authorization server and the application's return address.

use axum::{
    Json,
    extract::{Path, State},
    http::{
        HeaderMap, HeaderValue, StatusCode, Uri,
        header::{
            CACHE_CONTROL, CONTENT_SECURITY_POLICY, CONTENT_TYPE, COOKIE, LOCATION,
            REFERRER_POLICY, SET_COOKIE, X_CONTENT_TYPE_OPTIONS,
        },
    },
    response::{IntoResponse, Response},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use patina_store::gateway::oauth::{self, CallbackAttempt};
use patina_tools::mcp::oauth::{
    self as client, CallbackVerification, Issuer, OAuthError, OAuthHttp, Pkce, ProviderErrorCode,
    ResourceUri, TokenEndpointAuthMethod,
};
use rand::{TryRng, rngs::SysRng};
use sqlx::PgPool;
use subtle::ConstantTimeEq;
use url::{Url, form_urlencoded};
use zeroize::Zeroizing;

use crate::error::ApiError;

pub(crate) const AUTHORIZE_PATH: &str = "/oauth/mcp/authorize";
pub(crate) const CALLBACK_PATH: &str = "/oauth/mcp/callback";
pub(crate) const CALLBACK_ISSUER_PATH: &str = "/oauth/mcp/callback/{issuer_key}";
pub(crate) const CLIENT_PATH: &str = "/oauth/mcp/client.json";
const STATE_COOKIE: &str = "__Host-patina-mcp-oauth";
pub(crate) const CLIENT_NAME: &str = "Patina";

const EXPIRED: &str =
    "This sign-in link has expired or was already used. Start again from the application.";
const UNAVAILABLE: &str = "Connecting accounts is not available right now.";
const PROVIDER: &str =
    "The service you are connecting could not be reached. Start again from the application.";

/// Router's own public addresses, from `ROUTER_PUBLIC_URL` (an `https` origin).
pub(crate) struct PublicUrls {
    pub(crate) authorize: Url,
    pub(crate) callback: Url,
    pub(crate) client: Url,
}

impl PublicUrls {
    /// Returns the legacy callback URI for RFC 9207 issuers, or a distinct per-issuer
    /// callback URI (RFC 9700 section 4.4.2) for issuers that do not advertise `iss`.
    pub(crate) fn callback_for(&self, issuer: &Issuer, issuer_in_callback: bool) -> Url {
        if issuer_in_callback {
            return self.callback.clone();
        }
        let mut url = self.callback.clone();
        url.set_path(&format!(
            "{CALLBACK_PATH}/{}",
            client::issuer_callback_key(issuer)
        ));
        url
    }
}

pub(crate) fn public_urls() -> Option<PublicUrls> {
    let base = Url::parse(&std::env::var("ROUTER_PUBLIC_URL").ok()?).ok()?;
    if base.scheme() != "https"
        || base.host().is_none()
        || !base.username().is_empty()
        || base.query().is_some()
        || base.fragment().is_some()
    {
        return None;
    }
    Some(PublicUrls {
        authorize: base.join(AUTHORIZE_PATH).ok()?,
        callback: base.join(CALLBACK_PATH).ok()?,
        client: base.join(CLIENT_PATH).ok()?,
    })
}

pub(crate) fn random_secret() -> Option<Zeroizing<String>> {
    let mut bytes = Zeroizing::new([0_u8; 32]);
    SysRng.try_fill_bytes(&mut bytes[..]).ok()?;
    Some(Zeroizing::new(URL_SAFE_NO_PAD.encode(&bytes[..])))
}

/// Router's client metadata document, whose URL is its `client_id` wherever an
/// authorization server accepts client ID metadata documents.
pub(crate) async fn client_document() -> Response {
    let Some(urls) = public_urls() else {
        return ApiError::not_found("The resource was not found.").into_response();
    };
    (
        [(CACHE_CONTROL, "public, max-age=300")],
        Json(client::client_metadata_document(
            &urls.client,
            CLIENT_NAME,
            &urls.callback,
        )),
    )
        .into_response()
}

pub(crate) async fn authorize(State(pool): State<PgPool>, uri: Uri) -> Response {
    authorization_redirect(&pool, uri.query())
        .await
        .unwrap_or_else(|page| page)
}

async fn authorization_redirect(pool: &PgPool, query: Option<&str>) -> Result<Response, Response> {
    let ticket =
        query_param(query, "ticket").ok_or_else(|| page(StatusCode::BAD_REQUEST, EXPIRED))?;
    let urls = public_urls().ok_or_else(|| page(StatusCode::SERVICE_UNAVAILABLE, UNAVAILABLE))?;
    let state =
        random_secret().ok_or_else(|| page(StatusCode::INTERNAL_SERVER_ERROR, UNAVAILABLE))?;
    let redeemed = oauth::redeem_ticket(pool, &ticket, &state)
        .await
        .map_err(|error| {
            tracing::error!(%error, "redeeming an MCP connect ticket failed");
            page(StatusCode::INTERNAL_SERVER_ERROR, UNAVAILABLE)
        })?
        .ok_or_else(|| page(StatusCode::BAD_REQUEST, EXPIRED))?;
    let server_id = redeemed.server_id;
    let scope = (!redeemed.scopes.is_empty()).then(|| redeemed.scopes.join(" "));
    let pkce = Pkce::from_verifier(redeemed.pkce_verifier);
    let location = async {
        let issuer = Issuer::parse(&redeemed.issuer)?;
        let server = client::discover_authorization_server(&OAuthHttp::default(), &issuer).await?;
        if redeemed.issuer_in_callback && !server.authorization_response_iss_parameter_supported() {
            return Err(OAuthError::MissingIssuerSupport);
        }
        let identity = client::stored_identity(
            &redeemed.client_kind,
            &redeemed.client_id,
            None,
            TokenEndpointAuthMethod::None,
            &server,
        )?;
        let resource = ResourceUri::parse(&redeemed.resource)?;
        let callback = urls.callback_for(&issuer, redeemed.issuer_in_callback);
        client::authorization_url(
            &server,
            &identity,
            &callback,
            &state,
            &pkce,
            &resource,
            scope.as_deref(),
        )
    }
    .await
    .map_err(|error| {
        tracing::warn!(server_id = %server_id, %error, "an MCP authorization could not start");
        page(StatusCode::BAD_GATEWAY, PROVIDER)
    })?;
    let lifetime = oauth::ATTEMPT_LIFETIME.num_seconds();
    Ok(redirect(
        location.as_str(),
        &format!(
            "{STATE_COOKIE}={}; Path=/; Max-Age={lifetime}; Secure; HttpOnly; SameSite=Lax",
            state.as_str()
        ),
    ))
}

pub(crate) async fn callback(State(pool): State<PgPool>, uri: Uri, headers: HeaderMap) -> Response {
    handle_callback(pool, uri, headers, None).await
}

pub(crate) async fn callback_for_issuer(
    State(pool): State<PgPool>,
    Path(issuer_key): Path<String>,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    handle_callback(pool, uri, headers, Some(issuer_key)).await
}

async fn handle_callback(
    pool: PgPool,
    uri: Uri,
    headers: HeaderMap,
    path_key: Option<String>,
) -> Response {
    let query = uri.query().unwrap_or_default();
    let Some(state) = query_param(Some(query), "state") else {
        return page(StatusCode::BAD_REQUEST, EXPIRED);
    };
    // The browser that started the attempt carries its state in a cookie, so a callback
    // replayed into another browser is refused before it can use the state.
    if !state_cookie(&headers)
        .is_some_and(|cookie| bool::from(cookie.as_bytes().ct_eq(state.as_bytes())))
    {
        return page(StatusCode::BAD_REQUEST, EXPIRED);
    }
    let attempt = match oauth::take_callback(&pool, &state).await {
        Ok(Some(attempt)) => attempt,
        Ok(None) => return page(StatusCode::BAD_REQUEST, EXPIRED),
        Err(error) => {
            tracing::error!(%error, "taking an MCP OAuth callback failed");
            return page(StatusCode::INTERNAL_SERVER_ERROR, UNAVAILABLE);
        }
    };
    let verified = Issuer::parse(&attempt.issuer).and_then(|issuer| {
        match (attempt.issuer_in_callback, path_key.as_deref()) {
            (true, None) => client::verify_callback(query, &issuer, &state),
            (false, Some(key)) => client::verify_callback_with(
                query,
                &issuer,
                &state,
                CallbackVerification::IssuerPath(key),
            ),
            (true, Some(_)) | (false, None) => Err(OAuthError::CallbackIssuerMismatch),
        }
    });
    let code = match verified {
        Ok(code) => code,
        Err(OAuthError::Provider(ProviderErrorCode::AccessDenied)) => {
            return back_to_application(&attempt, "denied", None);
        }
        Err(error) => {
            tracing::warn!(connection_id = %attempt.connection_id, %error, "an MCP authorization did not complete");
            return back_to_application(&attempt, "failed", None);
        }
    };
    let Some(confirmation) = random_secret() else {
        return page(StatusCode::INTERNAL_SERVER_ERROR, UNAVAILABLE);
    };
    match oauth::hold_code(&pool, &attempt, &code, &confirmation).await {
        Ok(true) => back_to_application(&attempt, "authorized", Some(&confirmation)),
        Ok(false) => back_to_application(&attempt, "failed", None),
        Err(error) => {
            tracing::error!(connection_id = %attempt.connection_id, %error, "holding an MCP authorization failed");
            page(StatusCode::INTERNAL_SERVER_ERROR, UNAVAILABLE)
        }
    }
}

fn back_to_application(
    attempt: &CallbackAttempt,
    status: &str,
    confirmation: Option<&str>,
) -> Response {
    let Ok(mut url) = Url::parse(&attempt.return_uri) else {
        return page(StatusCode::INTERNAL_SERVER_ERROR, UNAVAILABLE);
    };
    {
        let mut query = url.query_pairs_mut();
        query
            .append_pair("connection", &attempt.connection_id.to_string())
            .append_pair("status", status);
        if let Some(confirmation) = confirmation {
            query.append_pair("confirmation", confirmation);
        }
        if let Some(client_state) = &attempt.client_state {
            query.append_pair("state", client_state);
        }
    }
    redirect(
        url.as_str(),
        &format!("{STATE_COOKIE}=; Path=/; Max-Age=0; Secure; HttpOnly; SameSite=Lax"),
    )
}

pub(crate) fn query_param(query: Option<&str>, name: &str) -> Option<Zeroizing<String>> {
    let mut values = form_urlencoded::parse(query?.as_bytes()).filter(|(key, _)| key == name);
    let value = values.next()?.1;
    (values.next().is_none() && !value.is_empty()).then(|| Zeroizing::new(value.into_owned()))
}

fn state_cookie(headers: &HeaderMap) -> Option<&str> {
    headers
        .get_all(COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(';'))
        .find_map(|pair| pair.trim().strip_prefix(STATE_COOKIE)?.strip_prefix('='))
}

fn redirect(location: &str, cookie: &str) -> Response {
    let (Ok(location), Ok(cookie)) = (
        HeaderValue::from_str(location),
        HeaderValue::from_str(cookie),
    ) else {
        return page(StatusCode::INTERNAL_SERVER_ERROR, UNAVAILABLE);
    };
    let mut response = StatusCode::SEE_OTHER.into_response();
    let headers = response.headers_mut();
    headers.insert(LOCATION, location);
    headers.insert(SET_COOKIE, cookie);
    browser_headers(headers);
    response
}

fn page(status: StatusCode, message: &'static str) -> Response {
    let body = format!(
        "<!doctype html><html lang=en><meta charset=utf-8><title>Patina</title><p>{message}</p></html>"
    );
    let mut response = (status, [(CONTENT_TYPE, "text/html; charset=utf-8")], body).into_response();
    browser_headers(response.headers_mut());
    response
}

fn browser_headers(headers: &mut HeaderMap) {
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
    headers.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    headers.insert(
        CONTENT_SECURITY_POLICY,
        HeaderValue::from_static("default-src 'none'; frame-ancestors 'none'"),
    );
    headers.insert("x-robots-tag", HeaderValue::from_static("noindex"));
}
