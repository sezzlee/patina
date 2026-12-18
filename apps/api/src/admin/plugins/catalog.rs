use patina_contracts::{
    admin::{PluginCatalog, PluginCatalogEntry, PluginSource, PluginSourceKind},
    v1::valid_skill_segment,
};
use patina_tools::skill::source::{GitHubSource, valid_commit};
use serde::Deserialize;
use serde_json::Value;
use std::{
    collections::HashSet,
    str::FromStr,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Mutex;

use crate::{
    error::ApiError,
    resources::timestamp,
    skills::github::{self, GitHubBases, GitHubError},
};

#[derive(Clone)]
pub struct PluginMarketplace(String);

impl PluginMarketplace {
    pub const DEFAULT: &'static str = "anthropics/claude-plugins-official";
}

impl FromStr for PluginMarketplace {
    type Err = ();
    fn from_str(s: &str) -> Result<Self, ()> {
        if !s.is_empty() {
            repository(s).ok_or(())?;
        }
        Ok(Self(s.into()))
    }
}

fn repository(s: &str) -> Option<GitHubSource> {
    if s.contains("://") || s.chars().any(char::is_whitespace) {
        return None;
    }
    GitHubSource::parse(s).ok()
}

pub(super) fn path(s: &str) -> Option<&str> {
    if s.starts_with('/') || s.contains(':') || s.contains('\\') || s.chars().any(char::is_control)
    {
        return None;
    }
    let s = s.strip_prefix("./").unwrap_or(s);
    let s = s.strip_suffix('/').unwrap_or(s);
    (!s.split('/').any(|p| matches!(p, "." | ".." | ""))).then_some(s)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Raw {
    name: String,
    display_name: Option<String>,
    description: Option<String>,
    category: Option<String>,
    author: Option<Author>,
    homepage: Option<String>,
    version: Option<String>,
    source: Value,
    #[serde(default)]
    skills: Value,
    #[serde(default)]
    mcp_servers: Value,
    #[serde(default)]
    lsp_servers: Value,
}
#[derive(Deserialize)]
struct Author {
    name: String,
}

#[derive(Clone)]
pub(super) struct Entry {
    pub info: PluginCatalogEntry,
    pub skills: Value,
    pub servers: Value,
    pub lsp: Value,
    source: Option<GitHubSource>,
    sha: Option<String>,
}

fn source(
    raw: &Value,
    market: &GitHubSource,
    commit: &str,
) -> Option<(GitHubSource, Option<String>, PluginSourceKind)> {
    if let Some(s) = raw.as_str() {
        let mut repo = market.clone();
        repo.path = Some(path(s)?.into());
        return Some((repo, Some(commit.into()), PluginSourceKind::Marketplace));
    }
    let kind = raw["source"].as_str()?;
    let name = match kind {
        "url" | "git-subdir" => {
            let url = raw["url"].as_str()?.strip_prefix("https://github.com/")?;
            let url = url.strip_suffix('/').unwrap_or(url);
            url.strip_suffix(".git").unwrap_or(url)
        }
        "github" => raw["repo"].as_str()?,
        _ => return None,
    };
    if name.contains('@') {
        return None;
    }
    let mut repo = repository(name)?;
    if kind == "git-subdir" {
        repo.path = Some(path(raw["path"].as_str()?)?.into());
    }
    if let Some(r) = raw.get("ref") {
        repo.git_ref = repository(&format!("{name}@{}", r.as_str()?))?.git_ref;
    }
    let sha = if let Some(sha) = raw.get("sha") {
        let sha = sha.as_str()?.to_ascii_lowercase();
        if !valid_commit(&sha) {
            return None;
        }
        Some(sha)
    } else {
        None
    };
    Some((repo, sha, PluginSourceKind::Github))
}

fn repo_name(s: &GitHubSource) -> String {
    format!("{}/{}", s.owner, s.repo)
}

pub(super) struct Catalog {
    pub response: PluginCatalog,
    pub entries: Vec<Entry>,
    fetched: Instant,
}

pub(super) fn parse(
    bytes: &[u8],
    market: &GitHubSource,
    commit: String,
) -> Result<Catalog, GitHubError> {
    let doc: Value = serde_json::from_slice(bytes).map_err(|_| GitHubError::Unavailable)?;
    let plugins = doc["plugins"].as_array().ok_or(GitHubError::Unavailable)?;
    let mut seen = HashSet::new();
    let mut entries = Vec::new();
    for value in plugins {
        let Ok(raw) = serde_json::from_value::<Raw>(value.clone()) else {
            continue;
        };
        if !valid_skill_segment(&raw.name) || !seen.insert(raw.name.clone()) {
            continue;
        }
        let (source, sha, kind) = match source(&raw.source, market, &commit) {
            Some((s, sha, kind)) => (Some(s), sha, kind),
            None => (None, None, PluginSourceKind::Unsupported),
        };
        let info = PluginCatalogEntry {
            name: raw.name,
            display_name: raw.display_name,
            description: raw.description,
            category: raw.category,
            author: raw.author.map(|a| a.name),
            homepage: raw.homepage,
            version: raw.version,
            source: PluginSource {
                kind,
                repository: source.as_ref().map(repo_name),
                path: source.as_ref().map(|s| s.path.clone().unwrap_or_default()),
            },
        };
        entries.push(Entry {
            info,
            source,
            sha,
            skills: raw.skills,
            servers: raw.mcp_servers,
            lsp: raw.lsp_servers,
        });
    }
    let response = PluginCatalog {
        marketplace: repo_name(market),
        commit,
        fetched_at: timestamp(chrono::Utc::now()),
        skipped_entries: plugins.len() - entries.len(),
        plugins: entries.iter().map(|e| e.info.clone()).collect(),
    };
    Ok(Catalog {
        response,
        entries,
        fetched: Instant::now(),
    })
}

type CachedCatalog = Option<(String, Arc<Catalog>)>;
#[derive(Clone, Default)]
pub(super) struct Cache(Arc<Mutex<CachedCatalog>>);

impl Cache {
    pub async fn load(
        &self,
        bases: &GitHubBases,
        config: Option<&PluginMarketplace>,
        refresh: bool,
    ) -> Result<Arc<Catalog>, ApiError> {
        let name = config.map_or(PluginMarketplace::DEFAULT, |m| m.0.as_str());
        if name.is_empty() {
            return Err(ApiError::unsupported("The plugin catalog is disabled."));
        }
        // Coalesce simultaneous cold loads against the same unauthenticated GitHub quota.
        let mut cache = self.0.lock().await;
        if !refresh
            && let Some((key, catalog)) = &*cache
            && key == name
            && catalog.fetched.elapsed() < Duration::from_secs(3600)
        {
            return Ok(Arc::clone(catalog));
        }
        let market = repository(name).ok_or_else(ApiError::internal)?;
        let client = github::client()?;
        let commit = github::resolve_commit(
            bases,
            &client,
            &market,
            market.git_ref.as_deref().unwrap_or("HEAD"),
        )
        .await?;
        let bytes = github::marketplace(bases, &client, &market, &commit).await?;
        let catalog = Arc::new(parse(&bytes, &market, commit)?);
        *cache = Some((name.into(), Arc::clone(&catalog)));
        Ok(catalog)
    }
}

impl Catalog {
    pub async fn locate(
        &self,
        bases: &GitHubBases,
        name: &str,
    ) -> Result<(&Entry, &GitHubSource, String), ApiError> {
        let entry = self
            .entries
            .iter()
            .find(|e| e.info.name == name)
            .ok_or_else(|| ApiError::not_found("The plugin was not found in this marketplace."))?;
        let repo = entry
            .source
            .as_ref()
            .ok_or_else(|| ApiError::unsupported("This plugin source is unsupported."))?;
        let commit = if let Some(sha) = &entry.sha {
            sha.clone()
        } else {
            github::resolve_commit(
                bases,
                &github::client()?,
                repo,
                repo.git_ref.as_deref().unwrap_or("HEAD"),
            )
            .await?
        };
        Ok((entry, repo, commit))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn plugin_sources_are_strict_and_bad_entries_do_not_hide_the_catalog() {
        let sha = "a".repeat(40);
        let doc = json!({
            "renames": {"local": "new"},
            "plugins": [
                {"name": "local", "source": "./plugins/foo"},
                {"name": "sub", "source": {
                    "source": "git-subdir", "url": "https://github.com/o/r.git/",
                    "path": "plugins/x", "sha": sha
                }},
                {"name": "remote", "source": {
                    "source": "url", "url": "https://github.com/o/r", "ref": "next"
                }},
                {"name": "hub", "source": {"source": "github", "repo": "o/r"}},
                {"name": "bad", "source": {"source": "command"}},
                {"name": "outside", "source": {"source": "url", "url": "https://example.com/o/r"}},
                {"name": "escape", "source": "./../escape"},
                {"name": "absolute", "source": "C:/plugins/foo"},
                {"name": "Invalid"}, {"name": 3, "source": "x"}
            ]
        });
        let c = parse(
            &serde_json::to_vec(&doc).unwrap(),
            &repository("a/b").unwrap(),
            "b".repeat(40),
        )
        .unwrap();
        assert_eq!(c.response.skipped_entries, 2);
        let p = &c.entries;
        assert_eq!(p[0].info.name, "local");
        assert_eq!(p[0].sha.as_deref(), Some(c.response.commit.as_str()));
        assert_eq!(p[1].sha.as_ref(), Some(&sha));
        assert_eq!(p[1].info.source.repository.as_deref(), Some("o/r"));
        assert_eq!(
            p[2].source.as_ref().unwrap().git_ref.as_deref(),
            Some("next")
        );
        assert_eq!(p[3].info.source.kind, PluginSourceKind::Github);
        assert!(p[4..].iter().all(|p| p.source.is_none()));
    }
}
