use serde::{Deserialize, Deserializer, Serialize, de::Error as _};
use thiserror::Error;
use unicode_normalization::is_nfc;

use super::js_whitespace;
use crate::RunId;

pub const SESSION_FILE_MAX_BYTES: usize = 16 * 1024 * 1024;
pub const SESSION_FILES_MAX_BYTES: usize = 32 * 1024 * 1024;
pub const SESSION_FILES_MAX_COUNT: usize = 200;
pub const SESSION_RESULTS_MAX_BYTES: i64 = 64 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "openapi", schema(pattern = "^(?!@results(?:/|$))"))]
#[serde(try_from = "String")]
pub struct SessionFilePath(String);

#[derive(Clone, Copy, Debug, Error)]
#[error("invalid session file path")]
pub struct InvalidSessionFilePath;

impl SessionFilePath {
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    #[must_use]
    pub fn has_reserved_root(path: &str) -> bool {
        matches!(path.split('/').next(), Some("@results" | "@skills"))
    }

    #[must_use]
    pub fn has_results_root(path: &str) -> bool {
        path.split('/').next() == Some("@results")
    }
}

impl TryFrom<String> for SessionFilePath {
    type Error = InvalidSessionFilePath;

    fn try_from(path: String) -> Result<Self, Self::Error> {
        if path.len() > 140
            || Self::has_results_root(&path)
            || path.chars().any(|c| c == '\\' || c.is_control())
            || !is_nfc(&path)
            || path.split('/').count() > 8
            || path.split('/').any(|name| {
                matches!(name, "" | "." | "..")
                    || name.len() > 100
                    || name != name.trim_matches(js_whitespace)
            })
        {
            return Err(InvalidSessionFilePath);
        }
        Ok(Self(path))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct DroppedSessionFile {
    pub path: SessionFilePath,
    pub reason: DroppedFileReason,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum DroppedFileReason {
    /// Larger than one session file may be.
    FileTooLarge,
    /// The session's files would exceed their total size.
    SessionFull,
    /// The session already holds as many files as it may.
    TooManyFiles,
    /// A file and a folder of the session would share this path.
    PathConflict,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum SessionFileOrigin {
    Application,
    Agent,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase")]
pub struct SessionFile {
    pub path: SessionFilePath,
    #[serde(deserialize_with = "file_size")]
    #[cfg_attr(feature = "openapi", schema(minimum = 0, maximum = 16_777_216))]
    pub size: u32,
    #[serde(deserialize_with = "super::works::digest_string")]
    #[cfg_attr(feature = "openapi", schema(pattern = "^[a-f0-9]{64}$"))]
    pub sha256: String,
    pub origin: SessionFileOrigin,
    #[serde(deserialize_with = "super::nullable")]
    #[cfg_attr(feature = "openapi", schema(required = true))]
    pub run_id: Option<RunId>,
    #[serde(deserialize_with = "super::timestamp")]
    #[cfg_attr(feature = "openapi", schema(format = DateTime))]
    pub updated_at: String,
}

fn file_size<'de, D: Deserializer<'de>>(d: D) -> Result<u32, D::Error> {
    let size = u32::deserialize(d)?;
    if u64::from(size) > SESSION_FILE_MAX_BYTES as u64 {
        return Err(D::Error::custom("session file exceeds its size limit"));
    }
    Ok(size)
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SessionFileList {
    #[serde(deserialize_with = "file_list")]
    #[cfg_attr(feature = "openapi", schema(max_items = 200))]
    pub files: Vec<SessionFile>,
}

fn file_list<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<SessionFile>, D::Error> {
    let files = Vec::deserialize(d)?;
    if files.len() > SESSION_FILES_MAX_COUNT {
        return Err(D::Error::custom(
            "session file list exceeds its count limit",
        ));
    }
    Ok(files)
}

#[derive(Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct SessionFileQuery {
    pub path: SessionFilePath,
}

#[cfg(test)]
mod tests {
    use super::SessionFilePath;

    #[cfg(feature = "openapi")]
    #[test]
    fn openapi_fixture_session_file_limits_match_validation() -> Result<(), serde_json::Error> {
        use super::{
            SESSION_FILE_MAX_BYTES, SESSION_FILES_MAX_COUNT, SessionFile, SessionFileList,
        };
        use utoipa::PartialSchema as _;

        let file = serde_json::to_value(SessionFile::schema())?;
        let list = serde_json::to_value(SessionFileList::schema())?;
        let max_bytes = u32::try_from(SESSION_FILE_MAX_BYTES).expect("file limit fits in u32");
        assert_eq!(
            file["properties"]["size"]["maximum"]
                .as_f64()
                .map(f64::to_bits),
            Some(f64::from(max_bytes).to_bits())
        );
        assert_eq!(
            list["properties"]["files"]["maxItems"].as_u64(),
            Some(SESSION_FILES_MAX_COUNT as u64)
        );
        Ok(())
    }

    #[test]
    fn session_files_reserve_the_gateway_results_root() {
        for path in ["@results", "@results/input.json"] {
            assert!(
                SessionFilePath::try_from(path.to_owned()).is_err(),
                "{path}"
            );
        }
        for path in ["data/@results/input.json", "@results-old/input.json"] {
            assert!(SessionFilePath::try_from(path.to_owned()).is_ok(), "{path}");
        }
    }

    #[test]
    fn session_files_path_matches_typescript_contract() {
        for valid in [
            "notes/hello world.txt",
            "café/note.txt",
            ".gitignore",
            "a/%/b",
        ] {
            let path = SessionFilePath::try_from(valid.to_owned()).unwrap();
            assert_eq!(serde_json::to_value(path).unwrap(), valid);
        }
        for invalid in [
            "",
            "/absolute",
            "a//b",
            "./a",
            "a/../b",
            "left/ right",
            "left/right\u{feff}",
            "back\\slash",
            "control\u{85}",
            "cafe\u{301}",
            "a/b/c/d/e/f/g/h/i",
            &"é".repeat(51),
            &format!("{}/{}", "a".repeat(100), "b".repeat(40)),
        ] {
            assert!(
                SessionFilePath::try_from(invalid.to_owned()).is_err(),
                "{invalid:?}"
            );
        }
    }
}
