use patina_contracts::v1::valid_skill_segment;
use percent_encoding::percent_decode_str;
use thiserror::Error;

#[must_use]
pub fn valid_commit(sha: &str) -> bool {
    sha.len() == 40
        && sha
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GitHubSource {
    pub owner: String,
    pub repo: String,
    pub git_ref: Option<String>,
    pub path: Option<String>,
    pub skill: Option<String>,
}

#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum SourceError {
    #[error("expected a public GitHub repository address or a skills add command")]
    UnsupportedSource,
    #[error("invalid GitHub repository owner")]
    Owner,
    #[error("invalid GitHub repository name")]
    Repository,
    #[error("invalid Git ref")]
    Ref,
    #[error("invalid skill directory path")]
    Path,
    #[error("invalid skill name")]
    Skill,
    #[error("the skill selections disagree")]
    ConflictingSkills,
}

impl GitHubSource {
    /// Parses a GitHub repository address or a pasted skills CLI command.
    pub fn parse(input: &str) -> Result<Self, SourceError> {
        let input = input.trim();
        let (address, skill) = if input.chars().any(char::is_whitespace) {
            parse_command(input)?
        } else {
            (input, None)
        };
        let mut source = parse_address(address)?;
        if let Some(skill) = skill {
            source.select_skill(skill.into())?;
        }
        Ok(source)
    }

    /// Adds a skill selector, requiring it to agree with a selector already in the address.
    pub fn select_skill(&mut self, skill: String) -> Result<(), SourceError> {
        if !valid_skill_segment(&skill) {
            return Err(SourceError::Skill);
        }
        if self
            .skill
            .as_ref()
            .is_some_and(|selected| *selected != skill)
        {
            return Err(SourceError::ConflictingSkills);
        }
        self.skill = Some(skill);
        Ok(())
    }
}

fn parse_command(input: &str) -> Result<(&str, Option<&str>), SourceError> {
    let mut words = input.split_whitespace().peekable();
    match words.next() {
        Some("npx") => {
            if words.peek() == Some(&"-y") {
                words.next();
            }
        }
        Some("pnpm") if words.next() == Some("dlx") => {}
        Some("bunx") => {}
        _ => return Err(SourceError::UnsupportedSource),
    }
    if words.next() != Some("skills") || words.next() != Some("add") {
        return Err(SourceError::UnsupportedSource);
    }
    let mut address = None;
    let mut selector = None;
    while let Some(word) = words.next() {
        let word = unquote(word);
        match word {
            "--skill" | "-s" => {
                let name = words.next().map(unquote).ok_or(SourceError::Skill)?;
                if !valid_skill_segment(name) {
                    return Err(SourceError::Skill);
                }
                if selector
                    .replace(name)
                    .is_some_and(|previous| previous != name)
                {
                    return Err(SourceError::ConflictingSkills);
                }
            }
            "--agent" | "-a" => {
                words
                    .next()
                    .filter(|arg| !arg.starts_with('-'))
                    .ok_or(SourceError::UnsupportedSource)?;
            }
            flag if flag.starts_with('-') => {}
            value if address.is_none() => address = Some(value),
            _ => return Err(SourceError::UnsupportedSource),
        }
    }
    Ok((address.ok_or(SourceError::UnsupportedSource)?, selector))
}

fn unquote(word: &str) -> &str {
    word.strip_prefix('"')
        .and_then(|word| word.strip_suffix('"'))
        .or_else(|| {
            word.strip_prefix('\'')
                .and_then(|word| word.strip_suffix('\''))
        })
        .unwrap_or(word)
}

fn parse_address(address: &str) -> Result<GitHubSource, SourceError> {
    let (owner, repo, git_ref, path) =
        if let Some(url) = address.strip_prefix("https://github.com/") {
            if url.contains(['?', '#']) {
                return Err(SourceError::UnsupportedSource);
            }
            let mut parts = url.splitn(4, '/');
            let owner = parts.next().ok_or(SourceError::Owner)?;
            let repo = parts.next().ok_or(SourceError::Repository)?;
            let (git_ref, path) = match (parts.next(), parts.next()) {
                (None, None) => (None, None),
                (Some("tree"), Some(rest)) => {
                    let (git_ref, path) = rest
                        .split_once('/')
                        .map_or((rest, None), |(r, p)| (r, Some(p)));
                    let git_ref = decode(git_ref, SourceError::Ref)?;
                    let path = path.map(decode_path).transpose()?;
                    (Some(git_ref), path)
                }
                _ => return Err(SourceError::UnsupportedSource),
            };
            (
                owner,
                repo.strip_suffix(".git").unwrap_or(repo),
                git_ref,
                path,
            )
        } else {
            let (repository, git_ref) = address
                .split_once('@')
                .map_or((address, None), |(repo, git_ref)| {
                    (repo, Some(git_ref.into()))
                });
            let (owner, repo) = repository
                .split_once('/')
                .ok_or(SourceError::UnsupportedSource)?;
            if address.contains("://") || owner.contains(':') {
                return Err(SourceError::UnsupportedSource);
            }
            (owner, repo, git_ref, None)
        };

    if !(1..=39).contains(&owner.len())
        || owner.starts_with('-')
        || owner.ends_with('-')
        || !owner
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    {
        return Err(SourceError::Owner);
    }
    if !(1..=100).contains(&repo.len())
        || matches!(repo, "." | "..")
        || !repo
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
    {
        return Err(SourceError::Repository);
    }
    if git_ref.as_deref().is_some_and(|git_ref| {
        !(1..=255).contains(&git_ref.len())
            || git_ref.starts_with('-')
            || git_ref.contains("..")
            || git_ref
                .chars()
                .any(|ch| ch.is_whitespace() || ch.is_control() || "\\~^:?*[".contains(ch))
    }) {
        return Err(SourceError::Ref);
    }
    Ok(GitHubSource {
        owner: owner.into(),
        repo: repo.into(),
        git_ref,
        path,
        skill: None,
    })
}

fn decode(segment: &str, error: SourceError) -> Result<String, SourceError> {
    percent_decode_str(segment)
        .decode_utf8()
        .map(std::borrow::Cow::into_owned)
        .map_err(|_| error)
}

fn decode_path(path: &str) -> Result<String, SourceError> {
    path.split('/')
        .map(|part| {
            let part = decode(part, SourceError::Path)?;
            if matches!(part.as_str(), "" | "." | "..")
                || part.contains(['/', '\\'])
                || part.chars().any(char::is_control)
            {
                return Err(SourceError::Path);
            }
            Ok(part)
        })
        .collect::<Result<Vec<_>, _>>()
        .map(|parts| parts.join("/"))
}

#[cfg(test)]
mod tests {
    use super::{GitHubSource, SourceError};

    #[test]
    fn skill_source_accepts_shorthand_urls_and_cli_commands() {
        for (input, owner, repo, git_ref, path, skill) in [
            ("  o/r  ", "o", "r", None, None, None),
            (
                "o/r@feature/docs",
                "o",
                "r",
                Some("feature/docs"),
                None,
                None,
            ),
            (
                "https://github.com/Org-1/skill.repo.git",
                "Org-1",
                "skill.repo",
                None,
                None,
                None,
            ),
            (
                "https://github.com/o/r/tree/main/skills/my-skill",
                "o",
                "r",
                Some("main"),
                Some("skills/my-skill"),
                None,
            ),
            (
                "https://github.com/o/r/tree/feature%2Fdocs/skills/my%20skill",
                "o",
                "r",
                Some("feature/docs"),
                Some("skills/my skill"),
                None,
            ),
            (
                "npx skills add owner/repo --skill my-skill -g -a codex -y",
                "owner",
                "repo",
                None,
                None,
                Some("my-skill"),
            ),
            (
                "npx -y skills add 'owner/repo@main' -s my-skill",
                "owner",
                "repo",
                Some("main"),
                None,
                Some("my-skill"),
            ),
            (
                "pnpm dlx skills add owner/repo",
                "owner",
                "repo",
                None,
                None,
                None,
            ),
            (
                "bunx skills add owner/repo",
                "owner",
                "repo",
                None,
                None,
                None,
            ),
        ] {
            assert_eq!(
                GitHubSource::parse(input),
                Ok(GitHubSource {
                    owner: owner.into(),
                    repo: repo.into(),
                    git_ref: git_ref.map(str::to_owned),
                    path: path.map(str::to_owned),
                    skill: skill.map(str::to_owned),
                }),
                "{input}"
            );
        }
    }

    #[test]
    fn skill_source_refuses_unsupported_addresses_and_invalid_selectors() {
        for (input, error) in [
            ("https://gitlab.com/o/r", SourceError::UnsupportedSource),
            ("git@github.com:o/r", SourceError::UnsupportedSource),
            ("ssh://git@github.com/o/r", SourceError::UnsupportedSource),
            (
                "https://github.com/o/r/archive/main.zip",
                SourceError::UnsupportedSource,
            ),
            (
                "https://github.com/o/r/tree/main/skills/%2e%2e",
                SourceError::Path,
            ),
            (
                "https://github.com/o/r/tree/main/skills//name",
                SourceError::Path,
            ),
            (
                "https://github.com/o/r/tree/main/skills%2Fname",
                SourceError::Path,
            ),
            ("-owner/repo", SourceError::Owner),
            ("owner/..", SourceError::Repository),
            ("owner/repo@bad..ref", SourceError::Ref),
            ("owner/repo@-main", SourceError::Ref),
            ("owner/repo@", SourceError::Ref),
            ("npx skills add owner/repo -s Bad_Name", SourceError::Skill),
            (
                "npx skills add owner/repo -s one --skill two",
                SourceError::ConflictingSkills,
            ),
        ] {
            assert_eq!(GitHubSource::parse(input), Err(error), "{input}");
        }
    }
}
