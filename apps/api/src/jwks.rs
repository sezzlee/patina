use axum::{Json, http::header};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};

use crate::error::ApiError;

#[derive(Default, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub(crate) struct Jwks {
    keys: Vec<PublicKey>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
struct PublicKey {
    kty: KeyType,
    crv: Curve,
    kid: String,
    x: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    alg: Option<Algorithm>,
    #[serde(default, rename = "use", skip_serializing_if = "Option::is_none")]
    usage: Option<KeyUse>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
enum KeyType {
    #[serde(rename = "OKP")]
    Okp,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
enum Curve {
    Ed25519,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
enum Algorithm {
    EdDSA,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "lowercase")]
enum KeyUse {
    Sig,
}

#[cfg(feature = "openapi")]
pub(crate) fn openapi() -> crate::openapi::operations::Route {
    use crate::openapi::operations::{errors, json};
    use utoipa::openapi::path::{HttpMethod, OperationBuilder, PathItem};
    (
        "/.well-known/patina-jwks.json",
        PathItem::new(
            HttpMethod::Get,
            errors(
                OperationBuilder::new()
                    .operation_id(Some("getRouterJwks"))
                    .response("200", json::<Jwks>("Router signing public keys.")),
                &[("500", "Internal error.")],
            ),
        ),
    )
}

pub(crate) async fn get() -> Result<([(header::HeaderName, &'static str); 1], Json<Jwks>), ApiError>
{
    let keys = match std::env::var("ROUTER_PUBLIC_JWKS") {
        Ok(value) => parse(&value)?,
        Err(std::env::VarError::NotPresent) => Jwks::default(),
        Err(_) => return Err(ApiError::internal()),
    };
    Ok(([(header::CACHE_CONTROL, "public, max-age=60")], Json(keys)))
}

fn parse(value: &str) -> Result<Jwks, ApiError> {
    let jwks: Jwks = serde_json::from_str(value).map_err(|_| ApiError::internal())?;
    if jwks.keys.len() > 2
        || jwks.keys.iter().enumerate().any(|(index, key)| {
            key.kid.is_empty()
                || key.kid.len() > 64
                || !key
                    .kid
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
                || !URL_SAFE_NO_PAD
                    .decode(&key.x)
                    .is_ok_and(|bytes| bytes.len() == 32)
                || jwks.keys[..index].iter().any(|prior| prior.kid == key.kid)
        })
    {
        return Err(ApiError::internal());
    }
    Ok(jwks)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn gateway_jwks_supports_rotation_and_rejects_private_fields() {
        let public =
            json!({"kty":"OKP","crv":"Ed25519","kid":"first","x":URL_SAFE_NO_PAD.encode([0; 32])});
        let mut next = public.clone();
        next["kid"] = json!("next");
        assert!(parse(&json!({"keys":[&public, &next]}).to_string()).is_ok());
        assert!(parse(&json!({"keys":[&public, &public]}).to_string()).is_err());
        next["d"] = json!("private");
        assert!(parse(&json!({"keys":[next]}).to_string()).is_err());
    }
}
