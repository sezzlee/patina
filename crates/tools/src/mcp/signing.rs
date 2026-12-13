use std::time::{SystemTime, UNIX_EPOCH};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use ring::signature::Ed25519KeyPair;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use super::GatewayError;

pub struct CallSigner {
    issuer: String,
    kid: String,
    key: Ed25519KeyPair,
}

impl CallSigner {
    #[cfg(test)]
    pub(in crate::mcp) fn fixture() -> Self {
        Self {
            issuer: "https://router.example".into(),
            kid: "next".into(),
            key: Ed25519KeyPair::from_seed_unchecked(&[42; 32]).unwrap(),
        }
    }

    pub fn configured() -> Result<Self, GatewayError> {
        let seed =
            Zeroizing::new(std::env::var("ROUTER_SIGNING_KEY").map_err(|_| GatewayError::Signing)?);
        let issuer = std::env::var("ROUTER_SIGNING_ISSUER").map_err(|_| GatewayError::Signing)?;
        let kid = std::env::var("ROUTER_SIGNING_KID").map_err(|_| GatewayError::Signing)?;
        let url = url::Url::parse(&issuer).map_err(|_| GatewayError::Signing)?;
        if !matches!(url.scheme(), "http" | "https")
            || url.host().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.path() != "/"
            || url.query().is_some()
            || url.fragment().is_some()
            || !valid_kid(&kid)
        {
            return Err(GatewayError::Signing);
        }
        let mut bytes = Zeroizing::new([0_u8; 32]);
        hex::decode_to_slice(seed.as_bytes(), &mut *bytes).map_err(|_| GatewayError::Signing)?;
        let key = Ed25519KeyPair::from_seed_unchecked(bytes.as_ref())
            .map_err(|_| GatewayError::Signing)?;
        Ok(Self { issuer, kid, key })
    }

    pub(super) fn sign(&self, mut claims: Value, body: &[u8]) -> Result<String, GatewayError> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| GatewayError::Signing)?
            .as_secs();
        claims["iss"] = json!(self.issuer);
        claims["iat"] = json!(now);
        claims["exp"] = json!(now + 60);
        claims["bodySha256"] = json!(hex::encode(Sha256::digest(body)));
        let header = json!({"alg": "EdDSA", "kid": self.kid, "typ": "JWT"});
        let header = serde_json::to_vec(&header).map_err(|_| GatewayError::Signing)?;
        let payload = serde_json::to_vec(&claims).map_err(|_| GatewayError::Signing)?;
        let mut jws = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(header),
            URL_SAFE_NO_PAD.encode(payload)
        );
        let signature = self.key.sign(jws.as_bytes());
        jws.push('.');
        URL_SAFE_NO_PAD.encode_string(signature.as_ref(), &mut jws);
        Ok(jws)
    }
}

fn valid_kid(kid: &str) -> bool {
    !kid.is_empty()
        && kid.len() <= 64
        && kid
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ring::signature::{ED25519, KeyPair, UnparsedPublicKey};

    #[test]
    fn gateway_jws_binds_the_exact_body_and_key() {
        let signer = CallSigner::fixture();
        let body = br#"{"arguments":{"id":1}}"#;
        let jws = signer
            .sign(json!({"aud":"https://mcp.example","jti":"operation"}), body)
            .unwrap();
        let (input, sig) = jws.rsplit_once('.').unwrap();
        UnparsedPublicKey::new(&ED25519, signer.key.public_key())
            .verify(input.as_bytes(), &URL_SAFE_NO_PAD.decode(sig).unwrap())
            .unwrap();
        let (header, claims) = input.split_once('.').unwrap();
        let header: Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(header).unwrap()).unwrap();
        let claims: Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(claims).unwrap()).unwrap();
        assert_eq!(header["kid"], "next");
        assert_eq!(claims["bodySha256"], hex::encode(Sha256::digest(body)));
        assert_ne!(
            claims["bodySha256"],
            hex::encode(Sha256::digest(b"changed"))
        );
        assert_eq!(
            claims["exp"].as_u64().unwrap() - claims["iat"].as_u64().unwrap(),
            60
        );
    }
}
