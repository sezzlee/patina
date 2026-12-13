use aes_gcm::{Aes256Gcm, KeyInit, Nonce, Tag, aead::AeadInOut};
use std::{sync::Arc, time::SystemTime};

use chrono::{DateTime, Utc};
use patina_providers::{
    antigravity::AntigravityAccess,
    chatgpt::{ChatGptAccess, ChatGptTokens},
    claude::ClaudeAccess,
};
use patina_store::subscriptions::SealedSignIn;
use rand::{TryRng, rngs::SysRng};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use thiserror::Error;
use zeroize::Zeroizing;

const VERSION: u8 = 1;
const NONCE_LEN: usize = 12;
const TAG_LEN: usize = 16;

#[derive(Debug, Error)]
#[error("subscription sign-in could not be read or sealed")]
pub struct SignInError;

pub struct SubscriptionKey {
    id: String,
    cipher: Aes256Gcm,
}

impl SubscriptionKey {
    pub fn parse(setting: &str) -> Result<Self, SignInError> {
        let (id, encoded) = setting.split_once(':').ok_or(SignInError)?;
        if id.is_empty()
            || id.len() > 64
            || !id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'.' | b'-'))
            || encoded.len() != 64
        {
            return Err(SignInError);
        }
        let mut key = Zeroizing::new([0; 32]);
        for (slot, hex) in key.iter_mut().zip(encoded.as_bytes().as_chunks::<2>().0) {
            let hex = std::str::from_utf8(hex).map_err(|_| SignInError)?;
            if !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                return Err(SignInError);
            }
            *slot = u8::from_str_radix(hex, 16).map_err(|_| SignInError)?;
        }
        Ok(Self {
            id: id.to_owned(),
            cipher: Aes256Gcm::new_from_slice(key.as_ref()).map_err(|_| SignInError)?,
        })
    }

    fn aad(&self, account: &str) -> String {
        format!("patina/subscription/v{VERSION}\0{account}\0{}", self.id)
    }

    pub fn read_access(
        &self,
        account: &str,
        sign_in: &SealedSignIn,
    ) -> Result<ChatGptAccess, SignInError> {
        let file = self.open_file(account, sign_in)?;
        Ok(file.tokens(sign_in.access_expires_at)?.into())
    }

    pub fn read_antigravity_access(
        &self,
        account: &str,
        sign_in: &SealedSignIn,
    ) -> Result<(AntigravityAccess, SystemTime), SignInError> {
        #[derive(Deserialize)]
        struct Stored {
            access_token: String,
            expires_at: DateTime<Utc>,
            project_id: String,
        }
        let plaintext = self.open(account, &sign_in.sealed_auth)?;
        let stored: Stored = serde_json::from_slice(&plaintext).map_err(|_| SignInError)?;
        if stored.access_token.is_empty() || stored.project_id.is_empty() {
            return Err(SignInError);
        }
        Ok((
            AntigravityAccess {
                access_token: Arc::new(Zeroizing::new(stored.access_token)),
                project_id: stored.project_id,
            },
            stored.expires_at.into(),
        ))
    }

    pub fn read_claude_access(
        &self,
        account: &str,
        sign_in: &SealedSignIn,
    ) -> Result<(ClaudeAccess, SystemTime), SignInError> {
        #[derive(Deserialize)]
        struct Stored {
            access_token: String,
            expires_at: DateTime<Utc>,
        }
        let plaintext = self.open(account, &sign_in.sealed_auth)?;
        let stored: Stored = serde_json::from_slice(&plaintext).map_err(|_| SignInError)?;
        if stored.access_token.is_empty() {
            return Err(SignInError);
        }
        Ok((
            ClaudeAccess {
                access_token: Arc::new(Zeroizing::new(stored.access_token)),
            },
            stored.expires_at.into(),
        ))
    }

    pub(crate) fn open_file(
        &self,
        account: &str,
        sign_in: &SealedSignIn,
    ) -> Result<SignInFile, SignInError> {
        SignInFile::parse(&self.open(account, &sign_in.sealed_auth)?)
    }

    pub fn seal(&self, account: &str, plaintext: &[u8]) -> Result<Vec<u8>, SignInError> {
        let mut nonce = [0; NONCE_LEN];
        SysRng.try_fill_bytes(&mut nonce).map_err(|_| SignInError)?;
        self.seal_with_nonce(account, &nonce, plaintext)
    }

    pub(crate) fn seal_paste_login(
        &self,
        account: &str,
        plaintext: &[u8],
    ) -> Result<Vec<u8>, SignInError> {
        self.seal(&format!("paste-login\0{account}"), plaintext)
    }

    pub(crate) fn open_paste_login(
        &self,
        account: &str,
        sealed: &[u8],
    ) -> Result<Zeroizing<Vec<u8>>, SignInError> {
        self.open(&format!("paste-login\0{account}"), sealed)
    }

    fn seal_with_nonce(
        &self,
        account: &str,
        nonce: &[u8; NONCE_LEN],
        plaintext: &[u8],
    ) -> Result<Vec<u8>, SignInError> {
        let id_len = u8::try_from(self.id.len()).map_err(|_| SignInError)?;
        let mut sealed =
            Vec::with_capacity(2 + self.id.len() + NONCE_LEN + TAG_LEN + plaintext.len());
        sealed.extend_from_slice(&[VERSION, id_len]);
        sealed.extend_from_slice(self.id.as_bytes());
        sealed.extend_from_slice(nonce);
        let tag_at = sealed.len();
        sealed.extend_from_slice(&[0; TAG_LEN]);
        sealed.extend_from_slice(plaintext);
        let tag = self
            .cipher
            .encrypt_inout_detached(
                &Nonce::from(*nonce),
                self.aad(account).as_bytes(),
                (&mut sealed[tag_at + TAG_LEN..]).into(),
            )
            .map_err(|_| SignInError)?;
        sealed[tag_at..tag_at + TAG_LEN].copy_from_slice(&tag);
        Ok(sealed)
    }

    pub fn open(&self, account: &str, sealed: &[u8]) -> Result<Zeroizing<Vec<u8>>, SignInError> {
        let (header, sealed) = sealed.split_first_chunk::<2>().ok_or(SignInError)?;
        if header[0] != VERSION {
            return Err(SignInError);
        }
        let (id, sealed) = sealed
            .split_at_checked(usize::from(header[1]))
            .ok_or(SignInError)?;
        if id != self.id.as_bytes() {
            return Err(SignInError);
        }
        let (nonce, sealed) = sealed.split_first_chunk::<NONCE_LEN>().ok_or(SignInError)?;
        let (tag, ciphertext) = sealed.split_first_chunk::<TAG_LEN>().ok_or(SignInError)?;
        let mut plaintext = Zeroizing::new(ciphertext.to_vec());
        self.cipher
            .decrypt_inout_detached(
                &Nonce::from(*nonce),
                self.aad(account).as_bytes(),
                plaintext.as_mut_slice().into(),
                &Tag::from(*tag),
            )
            .map_err(|_| SignInError)?;
        Ok(plaintext)
    }
}

pub(crate) struct SignInFile(Map<String, Value>);

#[cfg(test)]
mod tests {
    use base64::{Engine as _, engine::general_purpose::STANDARD};

    use super::*;

    // The TypeScript sealer's byte layout, resealed with the same throwaway key and nonce
    // after the AAD domain became `patina/subscription`.
    pub(in crate::subscription_auth) const KEY: &str =
        "fixture-v1:2db5d979db01cbd461d4ea841cc2dc720c8b7c5caa346913dd86398d1cd5501e";
    const SEALED: &str = "AQpmaXh0dXJlLXYxjaeb7jf/Myn2KmogI9QvIIkjXC2K4nT12b0jfXW/urZNl2mOfuw1DS2dy8YRyTqtCcvaiMiEVPIj9CGX5SJ+lyzHqDq+zrStGz7pbXDt7jO+LiGw8HdCEGPLHxb2tIU0xNV/2JE9u4MJmDOLbRwP9dou2U9wFLFQN21EP6AiqswIpfcUASgLhblJtdMYYcvlXF7WssD5foPeHaNpyaD6yF1iZse1V2wav5Y+6fzUc9F9Yj4=";
    const PLAINTEXT: &[u8] = br#"{"tokens":{"access_token":"synthetic-access","refresh_token":"synthetic-refresh","account_id":"fixture-account"},"last_refresh":"2026-01-01T00:00:00Z"}"#;

    #[test]
    fn matches_typescript_sign_in_in_both_directions() {
        let key = SubscriptionKey::parse(KEY).unwrap();
        let bytes = STANDARD.decode(SEALED).unwrap();
        let account = "fixture-account";
        let matches_plaintext = key.open(account, &bytes).unwrap().as_slice() == PLAINTEXT;
        assert!(matches_plaintext);
        assert!(key.open("other-account", &bytes).is_err());
        let nonce = bytes[2 + key.id.len()..][..NONCE_LEN].try_into().unwrap();
        // Matching the TypeScript bytes verifies version, id, nonce, tag and ciphertext order.
        assert_eq!(
            key.seal_with_nonce(account, nonce, PLAINTEXT).unwrap(),
            bytes
        );
    }
}

#[derive(Deserialize)]
struct FileTokens {
    access_token: String,
    account_id: Option<String>,
    refresh_token: String,
    id_token: Option<String>,
}

impl SignInFile {
    pub(crate) fn parse(plaintext: &[u8]) -> Result<Self, SignInError> {
        serde_json::from_slice(plaintext)
            .map(Self)
            .map_err(|_| SignInError)
    }

    pub(crate) fn new(tokens: &ChatGptTokens, now: DateTime<Utc>) -> Result<Self, SignInError> {
        let mut file = Self(Map::from_iter([
            ("auth_mode".to_owned(), json!("chatgpt")),
            ("OPENAI_API_KEY".to_owned(), Value::Null),
            ("tokens".to_owned(), Value::Object(Map::new())),
        ]));
        file.update(tokens, now)?;
        Ok(file)
    }

    pub(crate) fn tokens(
        &self,
        expiry: Option<DateTime<Utc>>,
    ) -> Result<ChatGptTokens, SignInError> {
        let stored = self.0.get("tokens").ok_or(SignInError)?;
        let stored = FileTokens::deserialize(stored).map_err(|_| SignInError)?;
        let access = ChatGptAccess::from_stored(
            stored.access_token,
            stored.account_id,
            expiry.map(Into::into),
        )
        .map_err(|_| SignInError)?;
        if stored.refresh_token.is_empty() {
            return Err(SignInError);
        }
        Ok(ChatGptTokens {
            access_token: access.access_token,
            account_id: access.account_id,
            expires_at: access.expires_at,
            refresh_token: stored.refresh_token,
            id_token: stored.id_token,
        })
    }

    pub(crate) fn update(
        &mut self,
        tokens: &ChatGptTokens,
        now: DateTime<Utc>,
    ) -> Result<(), SignInError> {
        let object = self
            .0
            .get_mut("tokens")
            .and_then(Value::as_object_mut)
            .ok_or(SignInError)?;
        object.insert("access_token".to_owned(), json!(tokens.access_token));
        object.insert("refresh_token".to_owned(), json!(tokens.refresh_token));
        object.insert("id_token".to_owned(), json!(tokens.id_token));
        object.insert("account_id".to_owned(), json!(tokens.account_id));
        self.0.insert("last_refresh".to_owned(), json!(now));
        Ok(())
    }

    pub(crate) fn seal(
        &self,
        key: &SubscriptionKey,
        account: &str,
    ) -> Result<Vec<u8>, SignInError> {
        let plaintext = Zeroizing::new(serde_json::to_vec(&self.0).map_err(|_| SignInError)?);
        key.seal(account, &plaintext)
    }
}
