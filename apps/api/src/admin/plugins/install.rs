use super::{Analysis, Context, installed, refusal};
use crate::{admin::applications::mcp_oauth, error::ApiError, skills};
use patina_contracts::{
    ApplicationId,
    admin::{
        InstalledPlugin, PluginAuth, PluginPreviewServer, PluginSetup, PluginUpdate,
        PluginUrlChange,
    },
    v1::SkillVersionSource,
};
use patina_store::{
    plugins::{self, Install, PluginVersion, PluginWrite, Server},
    skills::{NewSkillVersion, SkillOwner, skill_object_key},
};
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

pub(super) fn diff(old: &InstalledPlugin, a: &Analysis) -> PluginUpdate {
    let p = &a.preview;
    let mut d = PluginUpdate {
        commit: p.commit.clone(),
        version: p.version.clone(),
        ..PluginUpdate::default()
    };
    for (name, package) in &a.packages {
        let name = format!("{}:{name}", p.name);
        match old.skills.iter().find(|s| s.name == name) {
            None => d.skills_added.push(name),
            Some(s) if s.sha256.as_ref() == Some(&skills::digest_hex(&package.digest())) => {
                d.skills_unchanged.push(name);
            }
            Some(_) => d.skills_changed.push(name),
        }
    }
    for s in &old.skills {
        if !s
            .name
            .split_once(':')
            .is_some_and(|(_, name)| a.packages.contains_key(name))
        {
            d.skills_removed.push(s.name.clone());
        }
    }
    for s in &p.servers {
        match old.servers.iter().find(|o| o.key == s.key) {
            None => d.servers_added.push(s.name.clone()),
            Some(o) if o.url != s.url => d.urls_changed.push(PluginUrlChange {
                name: s.name.clone(),
                old_url: o.url.clone(),
                new_url: s.url.clone(),
            }),
            Some(_) => {}
        }
    }
    for s in &old.servers {
        if !p.servers.iter().any(|new| s.key == new.key) {
            d.servers_removed.push(s.name.clone());
        }
    }
    d.unsupported_added = p
        .unsupported
        .iter()
        .filter(|e| !old.unsupported.contains(e))
        .cloned()
        .collect();
    d.unsupported_removed = old
        .unsupported
        .iter()
        .filter(|e| !p.unsupported.contains(e))
        .cloned()
        .collect();
    d
}

struct Setup<'a> {
    id: Uuid,
    server: &'a PluginPreviewServer,
    existing: bool,
    status: PluginSetup,
    oauth: Option<mcp_oauth::Prepared>,
}

async fn prepare<'a>(
    ctx: &Context,
    app: ApplicationId,
    a: &'a Analysis,
    old: Option<&InstalledPlugin>,
) -> Vec<Setup<'a>> {
    let mut setups = Vec::new();
    for server in &a.preview.servers {
        let previous = old.and_then(|p| p.servers.iter().find(|s| s.key == server.key));
        if previous.is_some_and(|s| s.url != server.url)
            || (previous.is_none() && old.is_some_and(|p| p.commit == a.preview.commit))
        {
            continue;
        }
        let id = previous.map_or_else(Uuid::now_v7, |s| s.id);
        let mut oauth = None;
        let status = if !server.header_names.is_empty()
            || server.probe.auth == PluginAuth::HeadersRequired
        {
            PluginSetup::NeedsSecretHeaders
        } else if !server.probe.reachable {
            PluginSetup::Unreachable
        } else {
            match server.probe.auth {
                PluginAuth::None => PluginSetup::Enabled,
                PluginAuth::Oauth => {
                    if previous.is_none_or(|s| s.status != PluginSetup::Enabled)
                        && (server.probe.issuer.is_none() || server.probe.cimd || server.probe.dcr)
                    {
                        oauth = mcp_oauth::automatic(&ctx.pool, app, id, &server.url)
                            .await
                            .ok();
                    }
                    PluginSetup::NeedsOauthClient
                }
                PluginAuth::Unknown | PluginAuth::HeadersRequired => PluginSetup::Unreachable,
            }
        };
        setups.push(Setup {
            id,
            existing: previous.is_some(),
            server,
            status,
            oauth,
        });
    }
    setups
}

async fn servers(
    tx: &mut Install,
    a: &Analysis,
    old: Option<&InstalledPlugin>,
    setups: &[Setup<'_>],
) -> Result<(), ApiError> {
    if let Some(old) = old.filter(|old| old.commit != a.preview.commit) {
        for s in &a.preview.servers {
            if let Some(previous) = old.servers.iter().find(|o| o.key == s.key)
                && previous.url != s.url
            {
                let outcome = tx.change_url(previous.id, &s.url, &s.header_names).await?;
                if outcome != PluginWrite::Saved {
                    return Err(refusal(outcome));
                }
            }
        }
    }
    for setup in setups {
        let s = setup.server;
        let server = Server {
            id: setup.id,
            key: &s.key,
            name: &s.name,
            url: &s.url,
            headers: &s.header_names,
            status: setup.status,
            redirect_uri: a.callbacks.get(&s.key).map(String::as_str),
            oauth: setup.oauth.as_ref().and_then(|o| o.credentials().ok()),
        };
        let result = if setup.existing {
            tx.refresh_server(&server).await?
        } else {
            tx.server(&server).await?
        };
        if result != PluginWrite::Saved {
            return Err(refusal(result));
        }
    }
    Ok(())
}

async fn upload(
    ctx: &Context,
    tx: &mut Install,
    a: &Analysis,
    old: Option<&InstalledPlugin>,
    attempts: &mut HashMap<Uuid, HashSet<[u8; 32]>>,
) -> Result<(), ApiError> {
    let p = &a.preview;
    for skill in p.skills.iter().filter(|s| s.rejection.is_none()) {
        let package = a.packages.get(&skill.name).ok_or_else(ApiError::internal)?;
        let name = format!("{}:{}", p.name, skill.name);
        if old.is_some_and(|old| {
            old.skills.iter().any(|s| {
                s.name == name && s.sha256.as_ref() == Some(&skills::digest_hex(&package.digest()))
            })
        }) {
            continue;
        }
        let objects = ctx.objects.require("This instance keeps no skill files.")?;
        let path = if p.path.is_empty() {
            skill.path.clone()
        } else {
            format!("{}/{}", p.path, skill.path)
        };
        let source = serde_json::to_value(SkillVersionSource::Github {
            repository: p.repository.clone(),
            git_ref: p.commit.clone(),
            commit: p.commit.clone(),
            path,
        })?;
        let mut manifest = skills::manifest_json(package.manifest())?;
        manifest["name"] = name.clone().into();
        let files = skills::package_files(package)?;
        let id = tx
            .skill(&NewSkillVersion {
                name: &name,
                description: package.manifest().description(),
                manifest: &manifest,
                source: &source,
                sha256: package.digest(),
                files: &files,
                make_default: true,
            })
            .await?
            .map_err(refusal)?;
        let attempted = attempts.entry(id).or_default();
        for file in package.files() {
            if attempted.insert(file.sha256()) {
                objects
                    .put(&skill_object_key(id, &file.sha256()), file.bytes().clone())
                    .await
                    .map_err(|_| ApiError::internal())?;
            }
        }
    }
    Ok(())
}

pub(super) async fn save(
    ctx: &Context,
    app: ApplicationId,
    marketplace: &str,
    a: &Analysis,
    old: Option<&InstalledPlugin>,
) -> Result<InstalledPlugin, ApiError> {
    let p = &a.preview;
    if old.is_none() && p.servers.is_empty() && a.packages.is_empty() {
        return Err(ApiError::unsupported(
            "This plugin has no supported components.",
        ));
    }
    let retry = old.filter(|o| o.commit == p.commit);
    if retry.is_none() && !a.packages.is_empty() {
        ctx.objects.require("This instance keeps no skill files.")?;
    }
    let setups = prepare(ctx, app, a, old).await;
    if let Some(plugin) = retry {
        let mut tx = plugins::retry_setup(&ctx.pool, app, plugin)
            .await?
            .map_err(refusal)?;
        servers(&mut tx, a, old, &setups).await?;
        tx.commit().await?;
        return installed(&ctx.pool, app, plugin.id).await;
    }
    let version = PluginVersion {
        name: &p.name,
        marketplace,
        repository: &p.repository,
        path: &p.path,
        commit: &p.commit,
        description: p.description.as_deref(),
        version: p.version.as_deref(),
        unsupported: &p.unsupported,
    };
    let names: Vec<_> = a
        .packages
        .keys()
        .map(|name| format!("{}:{name}", p.name))
        .collect();
    let keys: Vec<_> = p.servers.iter().map(|s| s.key.clone()).collect();
    let mut tx = plugins::begin(&ctx.pool, app, old, &version, &names, &keys)
        .await?
        .map_err(refusal)?;
    let id = tx.id();
    servers(&mut tx, a, old, &setups).await?;
    let mut attempts = HashMap::new();
    let result = async {
        upload(ctx, &mut tx, a, old, &mut attempts).await?;
        Ok::<_, ApiError>(tx.commit().await?)
    }
    .await;
    match result {
        Ok(removed) => {
            for skill in removed {
                skills::remove_objects(&ctx.objects, skill).await;
            }
        }
        Err(e) => {
            if let Some(objects) = &ctx.objects.0 {
                for (skill, files) in attempts {
                    skills::discard_unreferenced(
                        &ctx.pool,
                        SkillOwner::Application(app),
                        skill,
                        objects.as_ref(),
                        files,
                    )
                    .await;
                }
            }
            return Err(e);
        }
    }
    installed(&ctx.pool, app, id).await
}
