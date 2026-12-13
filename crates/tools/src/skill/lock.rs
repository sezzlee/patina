use std::fmt;

use serde::{Deserialize, Deserializer, de};
use serde_json::value::RawValue;
use thiserror::Error;

use super::{SKILL_MD, source::GitHubSource, validate_path};

pub const MAX_LOCK_BYTES: usize = 256 * 1024;
const MAX_SKILLS: usize = 64;

#[derive(Debug, Error)]
pub enum LockError {
    #[error("The lock file exceeds 256 KiB.")]
    TooLarge,
    #[error("Expected a skills lock object with an integer version and a skills object.")]
    Invalid,
    #[error("The lock file contains more than 64 skills.")]
    TooManySkills,
}

#[derive(Debug)]
pub struct LockEntry {
    pub name: String,
    pub source: Result<PinnedSkill, EntryRefusal>,
}

#[derive(Debug)]
pub struct PinnedSkill {
    pub repository: GitHubSource,
    pub commit: String,
}

#[derive(Debug, Error)]
pub enum EntryRefusal {
    #[error("Invalid skill entry.")]
    Invalid,
    #[error("Only GitHub sources are supported.")]
    SourceType,
    #[error("The GitHub source must be an owner/repo address.")]
    Repository,
    #[error("Expected a 40-character lowercase commit SHA.")]
    Commit,
    #[error("Invalid skill name.")]
    Name,
    #[error("skillPath must point to SKILL.md in a directory matching the skill name.")]
    Path,
}

#[derive(Deserialize)]
struct LockFile {
    #[serde(rename = "version")]
    _version: i64,
    #[serde(deserialize_with = "ordered_entries")]
    skills: Vec<LockEntry>,
}

pub fn parse(json: &str) -> Result<Vec<LockEntry>, LockError> {
    if json.len() > MAX_LOCK_BYTES {
        return Err(LockError::TooLarge);
    }
    if !json.trim_start().starts_with('{') {
        return Err(LockError::Invalid);
    }
    let lock: LockFile = serde_json::from_str(json).map_err(|_| LockError::Invalid)?;
    if lock.skills.len() > MAX_SKILLS {
        return Err(LockError::TooManySkills);
    }
    Ok(lock.skills)
}

fn ordered_entries<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<LockEntry>, D::Error> {
    struct Entries;

    impl<'de> de::Visitor<'de> for Entries {
        type Value = Vec<LockEntry>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a skills object")
        }

        fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut entries = Vec::new();
            while let Some(name) = map.next_key::<String>()? {
                if entries.len() > MAX_SKILLS {
                    map.next_value::<de::IgnoredAny>()?;
                    continue;
                }
                let entry = map.next_value::<&RawValue>()?;
                let source = pin(&name, entry.get());
                entries.push(LockEntry { name, source });
            }
            Ok(entries)
        }
    }

    deserializer.deserialize_map(Entries)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Entry {
    source_type: Option<String>,
    source: Option<String>,
    commit: Option<String>,
    skill_path: Option<String>,
}

fn pin(name: &str, json: &str) -> Result<PinnedSkill, EntryRefusal> {
    if !json.starts_with('{') {
        return Err(EntryRefusal::Invalid);
    }
    let entry: Entry = serde_json::from_str(json).map_err(|_| EntryRefusal::Invalid)?;
    if entry.source_type.as_deref() != Some("github") {
        return Err(EntryRefusal::SourceType);
    }
    let address = entry
        .source
        .filter(|address| !address.contains(char::is_whitespace))
        .ok_or(EntryRefusal::Repository)?;
    let mut repository = GitHubSource::parse(&address).map_err(|_| EntryRefusal::Repository)?;
    if repository.git_ref.is_some() || repository.path.is_some() || address.starts_with("https://")
    {
        return Err(EntryRefusal::Repository);
    }
    let commit = entry
        .commit
        .filter(|sha| super::source::valid_commit(sha))
        .ok_or(EntryRefusal::Commit)?;
    repository
        .select_skill(name.to_owned())
        .map_err(|_| EntryRefusal::Name)?;
    let path = entry
        .skill_path
        .as_deref()
        .filter(|path| validate_path(path).is_ok())
        .and_then(|path| path.rsplit_once('/'))
        .filter(|(directory, file)| *file == SKILL_MD && directory.rsplit('/').next() == Some(name))
        .ok_or(EntryRefusal::Path)?;
    repository.path = Some(path.0.to_owned());
    Ok(PinnedSkill { repository, commit })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skill_lock_preserves_order_and_refuses_each_invalid_pin() {
        let json = r#"{
            "version": 2,
            "skills": {
                "z-skill": {
                    "sourceType": "github", "source": "octo/repo",
                    "commit": "abcdef0123456789abcdef0123456789abcdef01",
                    "skillPath": ".agents/skills/z-skill/SKILL.md",
                    "computedHash": 1e1000
                },
                "a-skill": {"sourceType": "well-known"},
                "wrong-type": false,
                "moving-ref": {"sourceType": "github", "source": "octo/repo@main"},
                "no-sha": {"sourceType": "github", "source": "octo/repo"},
                "uppercase-sha": {
                    "sourceType": "github", "source": "octo/repo",
                    "commit": "ABCDEF0123456789abcdef0123456789abcdef01"
                },
                "Bad-Name": {
                    "sourceType": "github", "source": "octo/repo",
                    "commit": "abcdef0123456789abcdef0123456789abcdef01",
                    "skillPath": "Bad-Name/SKILL.md"
                },
                "wrong-dir": {
                    "sourceType": "github", "source": "octo/repo",
                    "commit": "abcdef0123456789abcdef0123456789abcdef01",
                    "skillPath": "skills/other/SKILL.md"
                },
                "unsafe-path": {
                    "sourceType": "github", "source": "octo/repo",
                    "commit": "abcdef0123456789abcdef0123456789abcdef01",
                    "skillPath": "../unsafe-path/SKILL.md"
                }
            }
        }"#;
        let entries = parse(json).unwrap();
        assert_eq!(entries[0].name, "z-skill");
        let pin = entries[0].source.as_ref().unwrap();
        assert_eq!(pin.commit, "abcdef0123456789abcdef0123456789abcdef01");
        assert_eq!(
            pin.repository.path.as_deref(),
            Some(".agents/skills/z-skill")
        );
        assert_eq!(
            entries[1..]
                .iter()
                .map(|entry| entry.name.as_str())
                .collect::<Vec<_>>(),
            [
                "a-skill",
                "wrong-type",
                "moving-ref",
                "no-sha",
                "uppercase-sha",
                "Bad-Name",
                "wrong-dir",
                "unsafe-path"
            ]
        );
        assert!(matches!(entries[1].source, Err(EntryRefusal::SourceType)));
        assert!(matches!(entries[2].source, Err(EntryRefusal::Invalid)));
        assert!(matches!(entries[3].source, Err(EntryRefusal::Repository)));
        assert!(matches!(entries[4].source, Err(EntryRefusal::Commit)));
        assert!(matches!(entries[5].source, Err(EntryRefusal::Commit)));
        assert!(matches!(entries[6].source, Err(EntryRefusal::Name)));
        assert!(matches!(entries[7].source, Err(EntryRefusal::Path)));
        assert!(matches!(entries[8].source, Err(EntryRefusal::Path)));
    }

    #[test]
    fn skill_lock_rejects_invalid_shape_and_enforces_limits() {
        for json in [
            "{",
            "[]",
            "[2,{}]",
            "{}",
            r#"{"version":2,"skills":[]}"#,
            r#"{"version":"2","skills":{}}"#,
        ] {
            assert!(matches!(parse(json), Err(LockError::Invalid)), "{json}");
        }
        let empty = r#"{"version":2,"skills":{}}"#;
        let exact = format!("{empty}{}", " ".repeat(MAX_LOCK_BYTES - empty.len()));
        assert!(parse(&exact).unwrap().is_empty());
        assert!(matches!(
            parse(&format!("{exact} ")),
            Err(LockError::TooLarge)
        ));
        let entries = (0..=MAX_SKILLS)
            .map(|index| format!(r#""skill-{index}":null"#))
            .collect::<Vec<_>>();
        let lock = |count| {
            format!(
                r#"{{"version":2,"skills":{{{}}}}}"#,
                entries[..count].join(",")
            )
        };
        assert_eq!(parse(&lock(MAX_SKILLS)).unwrap().len(), MAX_SKILLS);
        assert!(matches!(
            parse(&lock(MAX_SKILLS + 1)),
            Err(LockError::TooManySkills)
        ));
    }
}
