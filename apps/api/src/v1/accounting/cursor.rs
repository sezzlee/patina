use aes_gcm::{Aes128Gcm, KeyInit, Nonce, Tag, aead::AeadInOut};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use rand::{TryRng, rngs::SysRng};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::ApiError;

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(super) enum Cursor {
    Feed {
        expires: i64,
        after: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        upper: Option<String>,
    },
    Snapshot {
        expires: i64,
        upper: String,
        after: SnapshotKey,
    },
}

#[derive(Deserialize, Serialize)]
pub(super) struct SnapshotKey {
    pub kind: String,
    pub id: Uuid,
}

pub(super) fn position(value: &str) -> Result<i64, ApiError> {
    if value.len() > 19 || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(super::expired());
    }
    value.parse().map_err(|_| super::expired())
}

pub(super) fn encode(key: Uuid, cursor: &Cursor) -> Result<String, ApiError> {
    let mut nonce = [0; 12];
    SysRng
        .try_fill_bytes(&mut nonce)
        .map_err(|_| ApiError::internal())?;
    let mut ciphertext = serde_json::to_vec(cursor).map_err(|_| ApiError::internal())?;
    let cipher = Aes128Gcm::new(&(*key.as_bytes()).into());
    let tag = cipher
        .encrypt_inout_detached(&Nonce::from(nonce), b"", ciphertext.as_mut_slice().into())
        .map_err(|_| ApiError::internal())?;
    let mut encoded = Vec::with_capacity(nonce.len() + tag.len() + ciphertext.len());
    encoded.extend_from_slice(&nonce);
    encoded.extend_from_slice(&tag);
    encoded.extend_from_slice(&ciphertext);
    Ok(URL_SAFE_NO_PAD.encode(encoded))
}

pub(super) fn decode_optional(
    key: Uuid,
    encoded: Option<&str>,
) -> Result<Option<Cursor>, ApiError> {
    encoded
        .map(|encoded| decode(key, encoded).ok_or_else(super::expired))
        .transpose()
}

fn decode(key: Uuid, encoded: &str) -> Option<Cursor> {
    let mut bytes = URL_SAFE_NO_PAD.decode(encoded).ok()?;
    let (nonce, bytes) = bytes.split_first_chunk_mut::<12>()?;
    let (tag, ciphertext) = bytes.split_first_chunk_mut::<16>()?;
    let cipher = Aes128Gcm::new(&(*key.as_bytes()).into());
    cipher
        .decrypt_inout_detached(
            &Nonce::from(*nonce),
            b"",
            (&mut *ciphertext).into(),
            &Tag::from(*tag),
        )
        .ok()?;
    let cursor = serde_json::from_slice(ciphertext).ok()?;
    if let Cursor::Snapshot { after, .. } = &cursor
        && after.kind != "run_settlement"
    {
        return None;
    }
    Some(cursor)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn feed_cursor_authenticates_and_rejects_corruption() -> Result<(), ApiError> {
        let key = Uuid::now_v7();
        let encoded = encode(
            key,
            &Cursor::Feed {
                expires: 4_102_444_800_000,
                after: "7".into(),
                upper: Some("12".into()),
            },
        )?;
        assert!(decode(Uuid::nil(), &encoded).is_none());
        assert!(decode(key, &encoded[1..]).is_none());
        assert!(decode(key, "!").is_none());
        let cursor = decode(key, &encoded).expect("valid feed cursor");
        let Cursor::Feed {
            expires,
            ref after,
            ref upper,
        } = cursor
        else {
            panic!("expected feed cursor");
        };
        assert_eq!(expires, 4_102_444_800_000);
        assert_eq!(after, "7");
        assert_eq!(upper.as_deref(), Some("12"));
        Ok(())
    }
}
