use serde::{Deserialize, Serialize};

pub const DIRECTORY: &str = "skills";
pub const ALIAS: &str = "@skills";
pub const MANIFEST: &str = "SKILL.md";
pub const MAX_PACKAGE_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_FILE_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_SKILL_MD_BYTES: usize = 128 * 1024;
pub const MAX_FILES: usize = 256;
pub const MAX_PATH_BYTES: usize = 255;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkillFile {
    pub name: String,
    pub path: String,
    pub size_bytes: usize,
    pub sha256: [u8; 32],
}

impl SkillFile {
    #[must_use]
    pub fn is_valid(&self) -> bool {
        valid_name(&self.name)
            && valid_path(&self.path)
            && self.size_bytes
                <= if self.path == MANIFEST {
                    MAX_SKILL_MD_BYTES
                } else {
                    MAX_FILE_BYTES
                }
    }
}

#[must_use]
pub fn valid_name(name: &str) -> bool {
    name.split_once(':').map_or_else(
        || valid_skill_segment(name),
        |(plugin, skill)| valid_skill_segment(plugin) && valid_skill_segment(skill),
    )
}

#[must_use]
pub fn valid_skill_segment(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && !name.starts_with('-')
        && !name.ends_with('-')
        && !name.contains("--")
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

#[must_use]
pub fn valid_path(path: &str) -> bool {
    let drive_prefix =
        matches!(path.as_bytes(), [letter, b':', ..] if letter.is_ascii_alphabetic());
    path.len() <= MAX_PATH_BYTES
        && !drive_prefix
        && !path.contains('\\')
        && !path.chars().any(char::is_control)
        && !path.split('/').any(|part| matches!(part, "" | "." | ".."))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ClientMessage, Frame, FrameCodec, LeaseIdentity, Operation, WireError};
    use tokio_util::bytes::BytesMut;
    use tokio_util::codec::{Decoder as _, Encoder as _};
    use uuid::Uuid;

    #[test]
    fn skill_operation_round_trips_and_rejects_the_previous_frame_version() {
        let lease = LeaseIdentity {
            launcher_incarnation: Uuid::nil(),
            lease_id: Uuid::nil(),
            application_id: Uuid::nil(),
            run_id: Uuid::nil(),
            fence: 1,
        };
        let message = ClientMessage::Execute {
            operation_id: 1,
            operation: Operation::InstallSkillFile(SkillFile {
                name: "invoice".into(),
                path: "scripts/check.sh".into(),
                size_bytes: MAX_FILE_BYTES,
                sha256: [23; 32],
            }),
            timeout_ms: 1000,
            max_output_bytes: 0,
        };
        let frame = Frame::new(lease, message);
        let mut previous = serde_json::to_value(&frame).unwrap();
        previous["version"] = serde_json::json!(3);
        let previous = serde_json::from_value(previous).unwrap();
        let mut codec = FrameCodec::<ClientMessage>::default();
        let mut wire = BytesMut::new();
        codec.encode(frame, &mut wire).unwrap();
        let decoded = codec.decode(&mut wire).unwrap().unwrap();
        let ClientMessage::Execute {
            operation: Operation::InstallSkillFile(file),
            ..
        } = decoded.into_message(lease).unwrap()
        else {
            panic!("expected an install operation");
        };
        assert!(file.is_valid());
        assert_eq!(file.name, "invoice");
        assert_eq!(file.path, "scripts/check.sh");
        assert_eq!(file.size_bytes, MAX_FILE_BYTES);
        assert_eq!(file.sha256, [23; 32]);
        codec.encode(previous, &mut wire).unwrap();
        assert!(matches!(codec.decode(&mut wire), Err(WireError::Version)));
    }

    #[test]
    fn skill_file_validation_matches_package_limits() {
        let mut file = SkillFile {
            name: "a1-b".into(),
            path: "assets/nested/data.bin".into(),
            size_bytes: MAX_FILE_BYTES,
            sha256: [0; 32],
        };
        assert!(file.is_valid());
        file.size_bytes += 1;
        assert!(!file.is_valid());
        file.size_bytes = MAX_SKILL_MD_BYTES;
        file.path = MANIFEST.into();
        assert!(file.is_valid());
        file.size_bytes += 1;
        assert!(!file.is_valid());
        file.size_bytes = 0;
        for path in [
            "", "../x", "sub/../x", "./x", "sub//x", "/x", "C:/x", "x\\z", "x\0z", "x/",
        ] {
            file.path = path.into();
            assert!(!file.is_valid(), "{path:?}");
        }
        file.path = "x".repeat(MAX_PATH_BYTES + 1);
        assert!(!file.is_valid());
        file.path.pop();
        assert!(file.is_valid());
        file.name = format!("{}:{}", "a".repeat(64), "b".repeat(64));
        assert!(file.is_valid());
        for name in [
            "a:b:c", ":x", "x:", "x:a--b", "", "Upper", "a/b", "-a", "a-", "a--b", "a_b", "..",
        ] {
            file.name = name.into();
            assert!(!file.is_valid(), "{name:?}");
        }
        file.name = "a".repeat(65);
        assert!(!file.is_valid());
    }
}
