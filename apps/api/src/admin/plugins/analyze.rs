use futures_util::{StreamExt as _, stream};
use patina_contracts::{
    admin::{
        InstalledPlugin, PluginAuth, PluginCompatibility, PluginIssue, PluginPreview,
        PluginPreviewServer, PluginPreviewSkill, PluginProbe, PluginReason,
    },
    v1::valid_skill_segment,
};
use patina_store::gateway::external;
use patina_tools::{
    mcp::{ProbeAuth, ProbeError, ProbeReport, probe_server, validate_secret_header_names},
    skill::SkillPackage,
};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashSet};

use super::catalog::{Entry, path};
use crate::{
    error::ApiError,
    skills::{
        github::archive::{PluginFiles, PluginPaths},
        manifest_json,
    },
};

#[derive(Clone, Copy)]
pub struct PluginProbeFn(pub fn(&str) -> Result<ProbeReport, ProbeError>);

pub(super) struct Analysis {
    pub preview: PluginPreview,
    pub packages: BTreeMap<String, SkillPackage>,
    pub callbacks: BTreeMap<String, String>,
}

fn issue(name: &str, reason: PluginReason) -> PluginIssue {
    PluginIssue {
        name: name.into(),
        reason,
        count: 1,
        detail: None,
    }
}

fn read(files: &PluginFiles, name: &str) -> Option<Value> {
    serde_json::from_slice(files.get(name)?)
        .ok()
        .filter(Value::is_object)
}

fn components(files: &PluginFiles, manifest: &Value, entry: &Entry) -> Vec<PluginIssue> {
    let mut out = Vec::new();
    for (name, kind) in [
        ("commands", PluginReason::Commands),
        ("agents", PluginReason::Agents),
        ("hooks", PluginReason::Hooks),
        ("lspServers", PluginReason::Lsp),
        ("bin", PluginReason::Bin),
    ] {
        let prefix = format!("{name}/");
        let count = files
            .keys()
            .filter(|p| {
                p.starts_with(&prefix)
                    && (!matches!(kind, PluginReason::Agents | PluginReason::Commands)
                        || std::path::Path::new(p)
                            .extension()
                            .is_some_and(|ext| ext.eq_ignore_ascii_case("md")))
            })
            .count();
        let declared = !manifest[name].is_null()
            || (kind == PluginReason::Lsp
                && (files.contains_key(".lsp.json") || !entry.lsp.is_null()));
        if count > 0 || declared {
            out.push(PluginIssue {
                count: count.max(1),
                ..issue(name, kind)
            });
        }
    }
    out
}

pub(super) fn plugin_paths(files: &PluginFiles, entry: &Entry) -> PluginPaths {
    let manifest = read(files, ".claude-plugin/plugin.json").unwrap_or_default();
    let configs = [&manifest["mcpServers"], &entry.servers]
        .into_iter()
        .filter_map(|v| v.as_str().and_then(path).map(str::to_owned))
        .collect();
    let paths = manifest.get("skills").unwrap_or(&entry.skills);
    let skills = skill_paths(paths)
        .iter()
        .filter_map(|v| v.as_str().and_then(path).map(str::to_owned))
        .collect();
    PluginPaths { configs, skills }
}

fn skill_paths(paths: &Value) -> std::borrow::Cow<'_, [Value]> {
    match paths {
        Value::Null => std::borrow::Cow::Owned(vec![Value::String("skills".into())]),
        Value::Array(items) => std::borrow::Cow::Borrowed(items),
        p => std::borrow::Cow::Borrowed(std::slice::from_ref(p)),
    }
}

fn skill_dirs(
    files: &PluginFiles,
    paths: &Value,
    issues: &mut Vec<PluginIssue>,
) -> BTreeSet<String> {
    let mut dirs = BTreeSet::new();
    for raw in skill_paths(paths).iter() {
        let Some(base) = raw.as_str().and_then(path) else {
            issues.push(issue("skills", PluginReason::InvalidPath));
            continue;
        };
        if files.contains_key(&format!("{base}/SKILL.md")) {
            dirs.insert(base.into());
            continue;
        }
        let prefix = format!("{base}/");
        let mut found = false;
        for (file, _) in files
            .range(prefix.clone()..)
            .take_while(|(k, _)| k.starts_with(&prefix))
        {
            if let Some((name, _)) = file[prefix.len()..].split_once('/') {
                dirs.insert(format!("{prefix}{name}"));
                found = true;
            }
        }
        if !found && !paths.is_null() {
            dirs.insert(base.into());
        }
    }
    dirs
}

fn package(files: &PluginFiles, dir: &str, name: &str) -> Result<SkillPackage, String> {
    let prefix = format!("{dir}/");
    let package = SkillPackage::from_files(
        files
            .range(prefix.clone()..)
            .take_while(|(k, _)| k.starts_with(&prefix))
            .map(|(k, v)| (k[prefix.len()..].into(), v.clone())),
    )
    .map_err(|e| e.to_string())?;
    if !valid_skill_segment(name) || package.manifest().name().as_str() != name {
        return Err("SKILL.md name does not match the directory".into());
    }
    manifest_json(package.manifest()).map_err(|_| "Invalid frontmatter".to_owned())?;
    Ok(package)
}

const MAX_SERVERS: usize = 16;
const MAX_KEY_BYTES: usize = 64;

fn record_limit(issues: &mut Vec<PluginIssue>, reason: PluginReason) {
    if let Some(previous) = issues.iter_mut().find(|i| i.reason == reason) {
        previous.count += 1;
    } else {
        issues.push(issue("mcpServers", reason));
    }
}

fn merge(
    files: &PluginFiles,
    raw: &Value,
    configs: &mut BTreeMap<String, Value>,
    issues: &mut Vec<PluginIssue>,
) {
    if raw.is_null() {
        return;
    }
    let doc;
    let value = if let Some(location) = raw.as_str() {
        let Some(file) = path(location) else {
            issues.push(issue("mcpServers", PluginReason::InvalidPath));
            return;
        };
        let Some(json) = read(files, file) else {
            issues.push(issue(file, PluginReason::InvalidConfig));
            return;
        };
        doc = json;
        &doc
    } else {
        raw
    };
    let Some(map) = value.get("mcpServers").unwrap_or(value).as_object() else {
        issues.push(issue("mcpServers", PluginReason::InvalidConfig));
        return;
    };
    for (key, v) in map {
        if key.len() > MAX_KEY_BYTES || key.chars().any(char::is_control) {
            record_limit(issues, PluginReason::InvalidServerKey);
        } else if configs.len() == MAX_SERVERS {
            if !configs.contains_key(key) {
                record_limit(issues, PluginReason::ServerLimit);
            }
        } else {
            configs.entry(key.clone()).or_insert_with(|| v.clone());
        }
    }
}

fn remote(cfg: &Value) -> Result<String, PluginReason> {
    if cfg.get("command").is_some() || cfg["type"] == "stdio" {
        return Err(PluginReason::Stdio);
    }
    if cfg.get("type").is_some()
        && !matches!(
            cfg["type"].as_str(),
            Some("http" | "streamable-http" | "sse")
        )
    {
        return Err(PluginReason::Transport);
    }
    let url = cfg["url"].as_str().ok_or(PluginReason::InvalidUrl)?;
    if url.contains("${") {
        return Err(PluginReason::Template);
    }
    external::canonical_url(url).ok_or(PluginReason::InvalidUrl)
}

fn server_name(key: &str, taken: &mut HashSet<String>) -> String {
    let mut base: String = key
        .chars()
        .take(32)
        .map(|ch| {
            if ch.is_ascii_alphanumeric() {
                ch.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();
    if !base.starts_with(|c: char| c.is_ascii_lowercase()) {
        base.insert_str(0, "mcp_");
    }
    base.truncate(32);
    let mut name = base.clone();
    let mut n = 2;
    while !taken.insert(name.clone()) {
        let suffix = format!("_{n}");
        base.truncate(32 - suffix.len());
        name = format!("{base}{suffix}");
        n += 1;
    }
    name
}

impl Analysis {
    pub fn new(
        files: &PluginFiles,
        entry: &Entry,
        commit: String,
    ) -> Result<(Self, BTreeMap<String, Value>), ApiError> {
        let source = &entry.info.source;
        let manifest = if files.contains_key(".claude-plugin/plugin.json") {
            read(files, ".claude-plugin/plugin.json")
                .ok_or_else(|| ApiError::validation("plugin.json"))?
        } else {
            Value::Null
        };
        let mut unsupported = components(files, &manifest, entry);
        let mut packages = BTreeMap::new();
        let mut skills = Vec::new();
        let paths = manifest.get("skills").unwrap_or(&entry.skills);
        for dir in skill_dirs(files, paths, &mut unsupported) {
            let name = dir.rsplit('/').next().unwrap_or_default().to_owned();
            let rejection = match package(files, &dir, &name) {
                Ok(_) if packages.contains_key(&name) => Some("Duplicate skill name".to_owned()),
                Ok(pkg) => {
                    packages.insert(name.clone(), pkg);
                    None
                }
                Err(reason) => Some(reason),
            };
            if let Some(detail) = &rejection {
                unsupported.push(PluginIssue {
                    detail: Some(detail.clone()),
                    ..issue(&dir, PluginReason::RejectedSkill)
                });
            }
            skills.push(PluginPreviewSkill {
                name,
                path: dir,
                rejection,
            });
        }
        let mut configs = BTreeMap::new();
        if files.contains_key(".mcp.json") {
            merge(
                files,
                &Value::String(".mcp.json".into()),
                &mut configs,
                &mut unsupported,
            );
        }
        for raw in [&manifest["mcpServers"], &entry.servers] {
            merge(files, raw, &mut configs, &mut unsupported);
        }
        let preview = PluginPreview {
            name: entry.info.name.clone(),
            repository: source.repository.clone().ok_or_else(ApiError::internal)?,
            path: source.path.clone().unwrap_or_default(),
            commit,
            version: manifest["version"]
                .as_str()
                .map(str::to_owned)
                .or_else(|| entry.info.version.clone()),
            description: manifest["description"]
                .as_str()
                .map(str::to_owned)
                .or_else(|| entry.info.description.clone()),
            skills,
            servers: vec![],
            unsupported,
            compatibility: PluginCompatibility::None,
        };
        Ok((
            Self {
                preview,
                packages,
                callbacks: BTreeMap::new(),
            },
            configs,
        ))
    }

    pub async fn probe(
        &mut self,
        configs: BTreeMap<String, Value>,
        mut taken: HashSet<String>,
        old: Option<&InstalledPlugin>,
        probe: Option<PluginProbeFn>,
    ) {
        let mut results = stream::iter(configs)
            .map(|(key, cfg)| async move {
                let url = match remote(&cfg) {
                    Ok(url) => url,
                    Err(reason) => return Err(issue(&key, reason)),
                };
                let headers = match cfg.get("headers") {
                    None => Vec::new(),
                    Some(Value::Object(h))
                        if validate_secret_header_names(h.keys().map(String::as_str)).is_ok() =>
                    {
                        h.keys().cloned().collect()
                    }
                    _ => return Err(issue(&key, PluginReason::InvalidHeaders)),
                };
                let report = match probe {
                    Some(f) => (f.0)(&url),
                    None => probe_server(&url, &[]).await,
                }
                .map_err(|_| issue(&key, PluginReason::InvalidUrl))?;
                Ok((key, url, headers, report))
            })
            .buffered(8);
        while let Some(result) = results.next().await {
            let (key, url, header_names, r) = match result {
                Ok(s) => s,
                Err(e) => {
                    self.preview.unsupported.push(e);
                    continue;
                }
            };
            let name = old
                .and_then(|p| p.servers.iter().find(|s| s.key == key))
                .map_or_else(|| server_name(&key, &mut taken), |s| s.name.clone());
            if let Some(info) = &r.oauth
                && let Some(urls) = crate::mcp_connections::public_urls()
                && let Ok(issuer) = patina_tools::mcp::oauth::Issuer::parse(&info.issuer)
            {
                self.callbacks
                    .insert(key.clone(), urls.callback_for(&issuer, info.rfc9207).into());
            }
            let probe = PluginProbe {
                reachable: r.reachable,
                http_status: r.http_status,
                protocol_version: r.protocol_version,
                auth: match r.auth {
                    ProbeAuth::None => PluginAuth::None,
                    ProbeAuth::Oauth => PluginAuth::Oauth,
                    ProbeAuth::HeadersRequired => PluginAuth::HeadersRequired,
                    ProbeAuth::Unknown => PluginAuth::Unknown,
                },
                tool_count: r.tools.len(),
                cimd: r.oauth.as_ref().is_some_and(|o| o.cimd),
                dcr: r.oauth.as_ref().is_some_and(|o| o.dcr),
                issuer: r.oauth.map(|o| o.issuer),
            };
            self.preview.servers.push(PluginPreviewServer {
                key,
                name,
                url,
                header_names,
                probe,
            });
        }
        self.preview.compatibility = PluginCompatibility::for_components(
            self.packages.len() + self.preview.servers.len(),
            self.preview.unsupported.len(),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::plugins::catalog;
    use patina_tools::skill::source::GitHubSource;

    #[test]
    fn plugin_server_limits_bound_the_merged_catalog() {
        let mut configs = BTreeMap::new();
        let mut issues = Vec::new();
        let files = PluginFiles::new();
        let key = "é".repeat(33);
        merge(
            &files,
            &serde_json::json!({key: {}, "first": {"command":"skip"}}),
            &mut configs,
            &mut issues,
        );
        let more: serde_json::Map<_, _> = (0..18).map(|i| (format!("s{i}"), Value::Null)).collect();
        merge(&files, &Value::Object(more), &mut configs, &mut issues);
        assert_eq!(configs.len(), 16);
        assert_eq!(issues[0].reason, PluginReason::InvalidServerKey);
        assert_eq!(issues[1].reason, PluginReason::ServerLimit);
        assert_eq!(issues[1].count, 3);
    }

    #[tokio::test]
    async fn plugin_directory_merges_sources_and_isolates_rejected_skills() {
        let source = GitHubSource::parse("org/repo").unwrap();
        let catalog = catalog::parse(
            br#"{"plugins":[{
                "name":"example", "source":"./plugins/example",
                "mcpServers":{"remote":{"command":"skip"},"3rd":{"url":"https://example.com/3"}}
            }]}"#,
            &source,
            "a".repeat(40),
        )
        .unwrap();
        for config in [
            r#"{"A-B":{"url":"https://example.com/first"}}"#,
            r#"{"mcpServers":{"A-B":{"url":"https://example.com/first"}}}"#,
        ] {
            let files: PluginFiles = [
                (
                    ".claude-plugin/plugin.json",
                    r#"{"skills":"./custom","mcpServers":"./other.json","hooks":{}}"#,
                ),
                (
                    "custom/foo/SKILL.md",
                    "---\nname: foo\ndescription: Test\n---\nInstructions",
                ),
                ("custom/foo/assets/x", "included"),
                (
                    "custom/bad/SKILL.md",
                    "---\nname: wrong\ndescription: Bad\n---\nNo",
                ),
                (".mcp.json", config),
                (
                    "other.json",
                    r#"{
                    "A-B":{"command":"skip"},
                    "a_b":{"type":"sse","url":"https://example.com/second"},
                    "remote":{"url":"https://example.com/remote"},
                    "stdio":{"command":"skip"},
                    "bad-header":{"url":"https://example.com/bad","headers":{"Host":"ignored"}},
                    "duplicate":{"url":"https://example.com/dup","headers":{"X-A":"1","x-a":"2"}},
                    "template":{"url":"https://example.com/${token}"},
                    "http":{"url":"http://example.com"}
                }"#,
                ),
            ]
            .into_iter()
            .map(|(key, data)| (key.into(), data.to_owned().into()))
            .collect();
            let (mut a, configs) =
                Analysis::new(&files, &catalog.entries[0], "a".repeat(40)).unwrap();
            a.probe(
                configs,
                HashSet::from(["a_b".into()]),
                None,
                Some(PluginProbeFn(|_| {
                    Ok(ProbeReport {
                        reachable: false,
                        http_status: None,
                        protocol_version: None,
                        auth: ProbeAuth::Unknown,
                        oauth: None,
                        tools: vec![],
                    })
                })),
            )
            .await;
            assert_eq!(a.packages["foo"].files().len(), 2);
            assert_eq!(a.preview.compatibility, PluginCompatibility::Partial);
            assert_eq!(
                a.preview
                    .servers
                    .iter()
                    .map(|s| s.name.as_str())
                    .collect::<Vec<_>>(),
                ["mcp_3rd", "a_b_2", "a_b_3", "remote"]
            );
            for kind in [
                PluginReason::RejectedSkill,
                PluginReason::InvalidHeaders,
                PluginReason::Stdio,
                PluginReason::Template,
                PluginReason::InvalidUrl,
                PluginReason::Hooks,
            ] {
                assert!(
                    a.preview.unsupported.iter().any(|i| i.reason == kind),
                    "{kind:?}"
                );
            }
        }
    }
}
