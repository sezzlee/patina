use std::{
    collections::HashSet,
    env,
    fs::File,
    io::{self, Read},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

use rustix::fs::{Mode, OFlags};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use thiserror::Error;

const MAX_TOKEN_BYTES: usize = 256;
const MAX_SLOTS: usize = 4096;
const MAX_LIFETIME_MS: u64 =
    24 * 60 * 60 * 1000 + patina_execution::launcher::LEASE_CLEANUP_MARGIN_MS;
const MAX_DEPLOYMENT_BYTES: usize = 63 - "patina--".len() - 36;

#[derive(Debug, Error)]
pub(crate) enum ConfigError {
    #[error("missing or invalid launcher setting {0}")]
    Setting(&'static str),
    #[error("cannot read launcher token file")]
    TokenIo(#[source] io::Error),
    #[error("launcher token file must be a protected regular file with a valid token")]
    Token,
}

pub(crate) struct Config {
    pub socket: PathBuf,
    pub token_file: PathBuf,
    pub sbx_binary: PathBuf,
    pub sbx_socket: PathBuf,
    pub sbx_kit: KitReference,
    pub deployment: Deployment,
    pub limits: Limits,
}

impl Config {
    pub fn from_env() -> Result<Self, ConfigError> {
        let templates = value("LAUNCHER_ALLOWED_TEMPLATES")?
            .split(',')
            .map(|digest| TemplateDigest::parse(digest.trim()))
            .collect::<Option<HashSet<_>>>()
            .ok_or(ConfigError::Setting("LAUNCHER_ALLOWED_TEMPLATES"))?;
        let slots = bounded("LAUNCHER_MAX_SLOTS", MAX_SLOTS)?;
        let warm_slots = warm_slots(env::var("LAUNCHER_SBX_WARM_SLOTS"), slots)?;
        Ok(Self {
            socket: absolute_path("LAUNCHER_SOCKET")?,
            token_file: absolute_path("LAUNCHER_TOKEN_FILE")?,
            sbx_binary: absolute_path("LAUNCHER_SBX_BINARY")?,
            sbx_socket: absolute_path("LAUNCHER_SBX_SOCKET")?,
            sbx_kit: KitReference::parse(&value("LAUNCHER_SBX_KIT")?)
                .ok_or(ConfigError::Setting("LAUNCHER_SBX_KIT"))?,
            deployment: Deployment::parse(&value("LAUNCHER_DEPLOYMENT_ID")?)
                .ok_or(ConfigError::Setting("LAUNCHER_DEPLOYMENT_ID"))?,
            limits: Limits {
                templates,
                named_network: bool_setting("LAUNCHER_ALLOW_NAMED_NETWORK")?,
                slots,
                warm_slots,
                stopped_session_boxes: match env::var("LAUNCHER_MAX_STOPPED_SESSION_BOXES") {
                    Err(env::VarError::NotPresent) => 32,
                    Ok(value) => value
                        .parse::<usize>()
                        .ok()
                        .filter(|count| *count <= MAX_SLOTS)
                        .ok_or(ConfigError::Setting("LAUNCHER_MAX_STOPPED_SESSION_BOXES"))?,
                    Err(_) => {
                        return Err(ConfigError::Setting("LAUNCHER_MAX_STOPPED_SESSION_BOXES"));
                    }
                },
                cpu_millis: bounded("LAUNCHER_MAX_CPU_MILLIS", u32::MAX)?,
                memory_mib: bounded("LAUNCHER_MAX_MEMORY_MIB", u32::MAX)?,
                lifetime_ms: lease_lifetime()?,
            },
        })
    }
}

fn lease_lifetime() -> Result<u64, ConfigError> {
    const KEY: &str = "LAUNCHER_MAX_LIFETIME_MS";
    let lifetime = bounded(KEY, MAX_LIFETIME_MS)?;
    if lifetime <= patina_execution::launcher::LEASE_CLEANUP_MARGIN_MS {
        return Err(ConfigError::Setting(KEY));
    }
    Ok(lifetime)
}

fn warm_slots(value: Result<String, env::VarError>, cap: usize) -> Result<usize, ConfigError> {
    match value {
        Err(env::VarError::NotPresent) => Ok(0),
        Ok(value) => value
            .parse()
            .ok()
            .filter(|&slots| slots <= cap)
            .ok_or(ConfigError::Setting("LAUNCHER_SBX_WARM_SLOTS")),
        Err(_) => Err(ConfigError::Setting("LAUNCHER_SBX_WARM_SLOTS")),
    }
}

fn bool_setting(key: &'static str) -> Result<bool, ConfigError> {
    match env::var(key) {
        Ok(value) if value == "true" => Ok(true),
        Ok(value) if value == "false" => Ok(false),
        Err(env::VarError::NotPresent) => Ok(false),
        _ => Err(ConfigError::Setting(key)),
    }
}

pub(crate) struct KitReference(String);

impl KitReference {
    pub fn parse(value: &str) -> Option<Self> {
        let (repository, digest) = value.split_once('@')?;
        TemplateDigest::parse(digest)?;
        let (namespace, path) = repository.split_once('/')?;
        let alphanumeric = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
        let component = |part: &str| {
            part.bytes().next().is_some_and(alphanumeric)
                && part.bytes().last().is_some_and(alphanumeric)
                && part.bytes().all(|b| alphanumeric(b) || b"._-".contains(&b))
        };
        let valid_namespace = if let Some((host, port)) = namespace.split_once(':') {
            component(host) && port.parse::<u16>().is_ok_and(|port| port > 0)
        } else {
            component(namespace)
        };
        (valid_namespace && path.split('/').all(component)).then(|| Self(value.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn value(key: &'static str) -> Result<String, ConfigError> {
    env::var(key).map_err(|_| ConfigError::Setting(key))
}

fn absolute_path(key: &'static str) -> Result<PathBuf, ConfigError> {
    env::var_os(key)
        .map(PathBuf::from)
        .filter(|path| path.is_absolute() && path.file_name().is_some())
        .ok_or(ConfigError::Setting(key))
}

fn bounded<T>(key: &'static str, max: T) -> Result<T, ConfigError>
where
    T: Copy + PartialOrd + From<u8> + std::str::FromStr,
{
    value(key)?
        .parse::<T>()
        .ok()
        .filter(|number| *number >= T::from(1) && *number <= max)
        .ok_or(ConfigError::Setting(key))
}

pub(crate) struct Deployment(String);

impl Deployment {
    pub fn parse(value: &str) -> Option<Self> {
        let mut bytes = value.bytes();
        let alphanumeric = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit();
        (value.len() <= MAX_DEPLOYMENT_BYTES
            && bytes.next().is_some_and(alphanumeric)
            && bytes.all(|byte| alphanumeric(byte) || byte == b'-'))
        .then(|| Self(value.to_owned()))
    }

    pub fn box_prefix(&self) -> String {
        format!("patina-{}-", self.0)
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct TemplateDigest(String);

impl TemplateDigest {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn parse(value: &str) -> Option<Self> {
        let hash = value.strip_prefix("sha256:")?;
        (hash.len() == 64
            && hash
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')))
        .then(|| Self(value.to_owned()))
    }
}

pub(crate) struct Limits {
    pub templates: HashSet<TemplateDigest>,
    pub named_network: bool,
    pub slots: usize,
    pub warm_slots: usize,
    pub stopped_session_boxes: usize,
    pub cpu_millis: u32,
    pub memory_mib: u32,
    pub lifetime_ms: u64,
}

pub(crate) struct ControlToken([u8; 32]);

impl ControlToken {
    pub fn read(path: &Path) -> Result<Self, ConfigError> {
        let fd = rustix::fs::open(
            path,
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|error| ConfigError::TokenIo(error.into()))?;
        let file = File::from(fd);
        let metadata = file.metadata().map_err(ConfigError::TokenIo)?;
        if !metadata.is_file() || metadata.permissions().mode() & 0o037 != 0 {
            return Err(ConfigError::Token);
        }

        let mut bytes = Vec::new();
        file.take((MAX_TOKEN_BYTES + 2) as u64)
            .read_to_end(&mut bytes)
            .map_err(ConfigError::TokenIo)?;
        let token = bytes.strip_suffix(b"\n").unwrap_or(&bytes);
        let token = token.strip_suffix(b"\r").unwrap_or(token);
        if !(32..=MAX_TOKEN_BYTES).contains(&token.len()) || !token.iter().all(u8::is_ascii_graphic)
        {
            return Err(ConfigError::Token);
        }
        Ok(Self(Sha256::digest(token).into()))
    }

    pub fn matches(&self, candidate: &[u8]) -> bool {
        let candidate: [u8; 32] = Sha256::digest(candidate).into();
        bool::from(self.0.ct_eq(&candidate))
    }
}
