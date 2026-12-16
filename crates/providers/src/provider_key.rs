use aes_gcm::{Aes256Gcm, KeyInit, Nonce, Tag, aead::AeadInOut};
use base64::{Engine, engine::general_purpose::STANDARD};
use hkdf::Hkdf;
use pkcs8::{
    PrivateKeyInfoRef, SubjectPublicKeyInfoRef,
    der::{
        Decode, SliceReader,
        asn1::{ObjectIdentifier, OctetStringRef},
    },
};
use rand::{TryRng, rngs::SysRng};
use sha2::Sha256;
use x25519_dalek::{PublicKey, StaticSecret};
use zeroize::Zeroizing;

const VERSION: u8 = 1;
const CONTEXT: &str = "patina/provider-key/v1";
const PUBLIC_KEY_LENGTH: usize = 32;
const NONCE_LENGTH: usize = 12;
const TAG_LENGTH: usize = 16;
const X25519: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.3.101.110");

/// The worker's private X25519 key for opening stored provider credentials.
#[derive(Clone)]
pub struct ProviderKey {
    id: String,
    secret: StaticSecret,
}

pub struct OpenedProviderSecret(Zeroizing<String>);

impl OpenedProviderSecret {
    #[must_use]
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

#[derive(Debug, thiserror::Error)]
#[error("expected a provider key ID and a base64-encoded X25519 PKCS#8 private key")]
pub struct InvalidPrivateKey;

/// The API's public X25519 key for sealing provider credentials.
#[derive(Clone)]
pub struct ProviderKeySealer {
    id: String,
    public: PublicKey,
}

#[derive(Debug, thiserror::Error)]
pub enum InvalidPublicKey {
    #[error("expected a provider key ID matching [A-Za-z0-9_.-]{{1,64}}")]
    Id,
    #[error("expected a base64-encoded X25519 SPKI DER key")]
    Spki,
}

#[derive(Debug, thiserror::Error)]
#[error("failed to seal provider key")]
pub struct SealError;

impl ProviderKeySealer {
    /// # Errors
    /// Returns an error unless the key has a valid ID and a canonical base64 X25519 SPKI.
    pub fn parse(text: &str) -> Result<Self, InvalidPublicKey> {
        let (id, encoded) = split_key(text).ok_or(InvalidPublicKey::Id)?;
        let der = STANDARD
            .decode(encoded)
            .map_err(|_| InvalidPublicKey::Spki)?;
        // Node reads the first SPKI even if the buffer has trailing bytes.
        let mut reader = SliceReader::new(&der).map_err(|_| InvalidPublicKey::Spki)?;
        let key =
            SubjectPublicKeyInfoRef::decode(&mut reader).map_err(|_| InvalidPublicKey::Spki)?;
        if key.algorithm.oid != X25519 || key.algorithm.parameters.is_some() {
            return Err(InvalidPublicKey::Spki);
        }
        let mut raw: [u8; PUBLIC_KEY_LENGTH] = key
            .subject_public_key
            .raw_bytes()
            .try_into()
            .map_err(|_| InvalidPublicKey::Spki)?;
        raw[PUBLIC_KEY_LENGTH - 1] &= u8::MAX << key.subject_public_key.unused_bits();
        Ok(Self {
            id: id.to_owned(),
            public: PublicKey::from(raw),
        })
    }

    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    /// # Errors
    /// Returns an error if randomness, key agreement or encryption fails.
    pub fn seal(&self, name: &str, secret: &str) -> Result<Vec<u8>, SealError> {
        let mut random = SysRng;
        let mut private_bytes = Zeroizing::new([0; PUBLIC_KEY_LENGTH]);
        random
            .try_fill_bytes(&mut *private_bytes)
            .map_err(|_| SealError)?;
        let ephemeral = StaticSecret::from(*private_bytes);
        let ephemeral_public = PublicKey::from(&ephemeral);
        let cipher =
            cipher(&ephemeral, &self.public, &ephemeral_public, &self.public).ok_or(SealError)?;
        let mut nonce = Nonce::default();
        random.try_fill_bytes(&mut nonce).map_err(|_| SealError)?;

        let id_len = u8::try_from(self.id.len()).map_err(|_| SealError)?;
        let mut sealed = Vec::with_capacity(
            2 + usize::from(id_len) + PUBLIC_KEY_LENGTH + NONCE_LENGTH + TAG_LENGTH + secret.len(),
        );
        sealed.extend([VERSION, id_len]);
        sealed.extend(self.id.as_bytes());
        sealed.extend(ephemeral_public.as_bytes());
        sealed.extend(nonce);

        let mut ciphertext = Zeroizing::new(secret.as_bytes().to_vec());
        let tag = cipher
            .encrypt_inout_detached(
                &nonce,
                &associated_data(name, &self.id),
                ciphertext.as_mut_slice().into(),
            )
            .map_err(|_| SealError)?;
        sealed.extend(tag);
        sealed.extend_from_slice(&ciphertext);
        Ok(sealed)
    }
}

impl ProviderKey {
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    /// # Errors
    /// Returns an error unless the key has a valid ID and a base64 X25519 PKCS#8 key.
    pub fn parse(text: &str) -> Result<Self, InvalidPrivateKey> {
        let (id, encoded) = split_key(text).ok_or(InvalidPrivateKey)?;
        let der = Zeroizing::new(STANDARD.decode(encoded).map_err(|_| InvalidPrivateKey)?);
        let key = PrivateKeyInfoRef::from_der(&der).map_err(|_| InvalidPrivateKey)?;
        if key.algorithm.oid != X25519 || key.algorithm.parameters.is_some() {
            return Err(InvalidPrivateKey);
        }
        let octets = <&OctetStringRef>::from_der(key.private_key.as_bytes())
            .map_err(|_| InvalidPrivateKey)?;
        let secret: &[u8; PUBLIC_KEY_LENGTH] = octets
            .as_bytes()
            .try_into()
            .map_err(|_| InvalidPrivateKey)?;
        Ok(Self {
            id: id.to_owned(),
            secret: StaticSecret::from(*secret),
        })
    }

    #[must_use]
    pub fn open_provider_key(
        &self,
        name: &str,
        key_id: &str,
        sealed: &[u8],
    ) -> Option<OpenedProviderSecret> {
        let (&version, rest) = sealed.split_first()?;
        let (&id_len, rest) = rest.split_first()?;
        if version != VERSION || usize::from(id_len) != self.id.len() || key_id != self.id {
            return None;
        }
        let (id, rest) = rest.split_at_checked(usize::from(id_len))?;
        if id != self.id.as_bytes() {
            return None;
        }
        let (&ephemeral, rest) = rest.split_first_chunk::<PUBLIC_KEY_LENGTH>()?;
        let (nonce, rest) = rest.split_first_chunk::<NONCE_LENGTH>()?;
        let (tag, ciphertext) = rest.split_first_chunk::<TAG_LENGTH>()?;
        let ephemeral = PublicKey::from(ephemeral);
        let recipient = PublicKey::from(&self.secret);
        let cipher = cipher(&self.secret, &ephemeral, &ephemeral, &recipient)?;
        let mut plaintext = Zeroizing::new(ciphertext.to_vec());
        cipher
            .decrypt_inout_detached(
                &Nonce::from(*nonce),
                &associated_data(name, &self.id),
                plaintext.as_mut_slice().into(),
                &Tag::from(*tag),
            )
            .ok()?;
        Some(OpenedProviderSecret(Zeroizing::new(
            str::from_utf8(&plaintext).ok()?.to_owned(),
        )))
    }
}

fn split_key(text: &str) -> Option<(&str, &str)> {
    let (id, encoded) = text.split_once(':')?;
    (1..=64).contains(&id.len()).then_some(())?;
    id.bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
        .then_some((id, encoded))
}

fn cipher(
    private: &StaticSecret,
    peer: &PublicKey,
    ephemeral: &PublicKey,
    recipient: &PublicKey,
) -> Option<Aes256Gcm> {
    let shared = private.diffie_hellman(peer);
    if !shared.was_contributory() {
        return None;
    }
    let mut salt = [0; 2 * PUBLIC_KEY_LENGTH];
    let (first, second) = salt.split_at_mut(PUBLIC_KEY_LENGTH);
    first.copy_from_slice(ephemeral.as_bytes());
    second.copy_from_slice(recipient.as_bytes());
    let mut key = Zeroizing::new([0; 32]);
    Hkdf::<Sha256>::new(Some(&salt), shared.as_bytes())
        .expand(CONTEXT.as_bytes(), &mut *key)
        .ok()?;
    Aes256Gcm::new_from_slice(&*key).ok()
}

fn associated_data(name: &str, id: &str) -> Vec<u8> {
    format!("{CONTEXT}\0{name}\0{id}").into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    const PRIVATE_KEY: &str =
        "fixture-v1:MC4CAQAwBQYDK2VuBCIEIKioFblBclTKlT6pE9TDh3W491/LSm5CHWkW6uonueFT";
    const PUBLIC_KEY: &str =
        "fixture-v1:MCowBQYDK2VuAyEAempW4xutwKVlm6C18Sq1X2CKEXHOzVaf8U2wUZEenXA=";
    const SECRET: &str = "sk-fixture-not-a-real-key";

    #[test]
    fn authenticates_the_envelope_name_key_and_ciphertext() {
        let key = ProviderKey::parse(PRIVATE_KEY).unwrap();
        let mut sealed = ProviderKeySealer::parse(PUBLIC_KEY)
            .unwrap()
            .seal("fixture", SECRET)
            .unwrap();
        assert_eq!(
            key.open_provider_key("fixture", "fixture-v1", &sealed)
                .unwrap()
                .as_str(),
            SECRET
        );
        assert!(
            key.open_provider_key("wrong", "fixture-v1", &sealed)
                .is_none()
        );
        assert!(key.open_provider_key("fixture", "wrong", &sealed).is_none());
        *sealed.last_mut().unwrap() ^= 1;
        assert!(
            key.open_provider_key("fixture", "fixture-v1", &sealed)
                .is_none()
        );
        *sealed.last_mut().unwrap() ^= 1;
        let wrong_id =
            ProviderKey::parse(&PRIVATE_KEY.replace("fixture-v1", "fixture-v2")).unwrap();
        assert!(
            wrong_id
                .open_provider_key("fixture", "fixture-v2", &sealed)
                .is_none()
        );
    }

    #[test]
    fn rust_seals_only_for_the_bound_name() {
        let recipient = ProviderKeySealer::parse(PUBLIC_KEY).unwrap();
        let opener = ProviderKey::parse(PRIVATE_KEY).unwrap();
        let sealed = recipient.seal("fixture", SECRET).unwrap();
        assert_eq!(
            opener
                .open_provider_key("fixture", recipient.id(), &sealed)
                .unwrap()
                .as_str(),
            SECRET
        );
        assert!(
            opener
                .open_provider_key("other", recipient.id(), &sealed)
                .is_none()
        );
        assert_ne!(sealed, recipient.seal("fixture", SECRET).unwrap());
    }

    #[test]
    fn public_key_parsing_validates_the_id_and_encoding() {
        for value in [
            "",
            "fixture-v1",
            "bad id:MCowBQYDK2VuAyEAempW4xutwKVlm6C18Sq1X2CKEXHOzVaf8U2wUZEenXA=",
            PUBLIC_KEY.trim_end_matches('='),
            PRIVATE_KEY,
        ] {
            assert!(ProviderKeySealer::parse(value).is_err());
        }
        let (id, encoded) = PUBLIC_KEY.split_once(':').unwrap();
        let mut der = STANDARD.decode(encoded).unwrap();
        der[11] = 7;
        let recipient =
            ProviderKeySealer::parse(&format!("{id}:{}", STANDARD.encode(&der))).unwrap();
        assert_eq!(recipient.public.as_bytes()[PUBLIC_KEY_LENGTH - 1], 0);
        der.push(0);
        assert!(ProviderKeySealer::parse(&format!("{id}:{}", STANDARD.encode(der))).is_ok());
    }
}
