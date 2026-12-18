use std::{env, time::Duration};

use patina_api::ProviderKeysAdmin;
use patina_contracts::v1::{js_whitespace, visible_ascii};
use patina_providers::provider_key::ProviderKeySealer;
use thiserror::Error;
use url::Url;

pub(crate) struct Environment {
    pub(crate) host: String,
    pub(crate) marketplace: patina_api::PluginMarketplace,
    pub(crate) port: u16,
    pub(crate) database_url: String,
    pub(crate) event_poll: Duration,
    pub(crate) admin_api_key: Option<String>,
    pub(crate) admin_mcp_api_key: Option<String>,
    pub(crate) provider_keys: Option<ProviderKeysAdmin>,
}

#[derive(Debug, Error)]
#[error("missing or invalid {0}")]
pub(crate) struct ConfigError(&'static str);

impl Environment {
    pub(crate) fn load() -> Result<Self, ConfigError> {
        if !matches!(
            optional("NODE_ENV", "development")?.as_str(),
            "development" | "production" | "test"
        ) {
            return Err(ConfigError("NODE_ENV"));
        }
        let host = optional("HOST", "127.0.0.1")?;
        let host = host.trim_matches(js_whitespace);
        if host.is_empty() || host.encode_utf16().count() > 255 {
            return Err(ConfigError("HOST"));
        }
        let port = optional("PORT", "3000")?;
        if !port.bytes().all(|b| b.is_ascii_digit()) {
            return Err(ConfigError("PORT"));
        }
        let port = port
            .parse::<u16>()
            .ok()
            .filter(|&port| port > 0)
            .ok_or(ConfigError("PORT"))?;
        let database_url = env::var("DATABASE_URL").map_err(|_| ConfigError("DATABASE_URL"))?;
        let parsed = Url::parse(&database_url).map_err(|_| ConfigError("DATABASE_URL"))?;
        if !matches!(parsed.scheme(), "postgres" | "postgresql") {
            return Err(ConfigError("DATABASE_URL"));
        }
        let event_poll = optional("EVENT_POLL_MS", "500")?;
        if !event_poll.bytes().all(|b| b.is_ascii_digit()) {
            return Err(ConfigError("EVENT_POLL_MS"));
        }
        let event_poll_ms = event_poll
            .parse::<u64>()
            .ok()
            .filter(|ms| (100..=10_000).contains(ms))
            .ok_or(ConfigError("EVENT_POLL_MS"))?;
        let admin_api_key = admin_key("ADMIN_API_KEY")?;
        let admin_mcp_api_key = admin_key("ADMIN_MCP_API_KEY")?;
        if admin_mcp_api_key.is_some()
            && (admin_api_key.is_none() || admin_mcp_api_key == admin_api_key)
        {
            return Err(ConfigError("ADMIN_MCP_API_KEY"));
        }
        let sealer = match env::var("PROVIDER_KEYS_PUBLIC_KEY") {
            Ok(value) => Some(
                ProviderKeySealer::parse(&value)
                    .map_err(|_| ConfigError("PROVIDER_KEYS_PUBLIC_KEY"))?,
            ),
            Err(env::VarError::NotPresent) => None,
            Err(env::VarError::NotUnicode(_)) => {
                return Err(ConfigError("PROVIDER_KEYS_PUBLIC_KEY"));
            }
        };
        let base = optional("PROVIDER_OPENAI_BASE_URL", "https://api.openai.com/v1")?;
        let base = Url::parse(&base)
            .ok()
            .filter(|base| matches!(base.scheme(), "http" | "https"))
            .ok_or(ConfigError("PROVIDER_OPENAI_BASE_URL"))?;
        let provider_keys = sealer
            .map(|sealer| ProviderKeysAdmin::new(sealer, base))
            .transpose()
            .map_err(|_| ConfigError("PROVIDER_OPENAI_BASE_URL"))?;
        Ok(Self {
            host: host.to_owned(),
            marketplace: optional(
                "PATINA_PLUGIN_MARKETPLACE",
                patina_api::PluginMarketplace::DEFAULT,
            )?
            .parse()
            .map_err(|()| ConfigError("PATINA_PLUGIN_MARKETPLACE"))?,
            port,
            database_url,
            event_poll: Duration::from_millis(event_poll_ms),
            admin_api_key,
            admin_mcp_api_key,
            provider_keys,
        })
    }
}

fn optional(key: &'static str, default: &str) -> Result<String, ConfigError> {
    match env::var(key) {
        Ok(value) => Ok(value),
        Err(env::VarError::NotPresent) => Ok(default.to_owned()),
        Err(env::VarError::NotUnicode(_)) => Err(ConfigError(key)),
    }
}

fn admin_key(name: &'static str) -> Result<Option<String>, ConfigError> {
    match env::var(name) {
        Ok(value) if visible_ascii(&value, 32, 512) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        _ => Err(ConfigError(name)),
    }
}
