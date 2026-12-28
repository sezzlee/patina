mod admission;
mod agent;
mod delivery;
mod gateway;
mod model_request;
mod parked_results;
mod run_error;
mod session_files;
mod skills;
mod subscriptions;
mod worker;

use std::{env, sync::Arc, time::Duration};

use patina_object_store::ObjectStoreError;
use patina_providers::{
    antigravity::{AntigravityAuth, AntigravityBackend},
    chatgpt::{ChatGptAuth, ChatGptBackend, DEFAULT_BACKEND_URL},
    claude::{ClaudeAuth, ClaudeBackend},
    key_check::ProviderKeyVerifier,
    provider_key::ProviderKey,
};
use patina_worker::{
    ProviderKeyKeeper, SubscriptionKeeper, SubscriptionKey, launcher::capacity::LauncherCapacity,
};
use thiserror::Error;
use tokio::{
    select,
    signal::unix::{SignalKind, signal},
};
use tokio_util::sync::CancellationToken;
use tracing_subscriber::{
    filter::filter_fn, fmt::MakeWriter, layer::SubscriberExt, util::SubscriberInitExt,
};
use url::Url;
use zeroize::Zeroizing;

use crate::{
    gateway::platform::{PlatformConfigError, PlatformMcpConfig, PlatformServer},
    subscriptions::SubscriptionBackends,
    worker::{Timing, Worker},
};

#[cfg(test)]
mod tests;

#[derive(Debug, Error)]
enum StartupError {
    #[error(transparent)]
    ObjectStore(#[from] ObjectStoreError),
    #[error(transparent)]
    Admission(#[from] admission::AdmissionError),
    #[error(transparent)]
    Listen(#[from] patina_store::notifications::ListenConfigError),
    #[error("invalid or missing worker setting {0}")]
    Setting(&'static str),
    #[error("worker database operation failed")]
    Database,
    #[error("failed to initialize subscription authentication")]
    SubscriptionAuth,
    #[error("failed to initialize provider key checks")]
    KeyCheck,
    #[error("failed to register worker shutdown signals")]
    Signal,
}

fn setting(name: &'static str, default: i32, min: i32, max: i32) -> Result<i32, StartupError> {
    match env::var(name) {
        Ok(value) => value
            .parse()
            .ok()
            .filter(|value| (min..=max).contains(value))
            .ok_or(StartupError::Setting(name)),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(env::VarError::NotUnicode(_)) => Err(StartupError::Setting(name)),
    }
}

fn duration(
    name: &'static str,
    default: i32,
    min: i32,
    max: i32,
) -> Result<Duration, StartupError> {
    setting(name, default, min, max).map(|ms| Duration::from_millis(u64::from(ms.unsigned_abs())))
}

const DISPATCH_POLL: Duration = Duration::from_secs(1);
const WORKFLOW_POLL: Duration = Duration::from_secs(1);
const WORKFLOW_FALLBACK: Duration = Duration::from_secs(5);

fn timing() -> Result<Timing, StartupError> {
    Ok(Timing {
        concurrency: setting("WORKER_CONCURRENCY", 4, 1, i32::MAX)?,
        lease_ms: setting("WORKER_LEASE_MS", 30_000, 500, 600_000)?,
        queue_ms: setting("WORKER_QUEUE_TIMEOUT_MS", 600_000, 1_000, 86_400_000)?,
        poll: DISPATCH_POLL,
        workflow_poll: WORKFLOW_POLL,
        workflow_batch: setting("WORKER_WORKFLOW_BATCH_SIZE", 32, 1, 1_000)?.unsigned_abs(),
        heartbeat_ms: setting("WORKER_HEARTBEAT_MS", 15_000, 1_000, 300_000)?,
        drain: duration("WORKER_DRAIN_MS", 30_000, 0, 3_600_000)?,
        // On shutdown a run hands over only after its in-flight step ends; a shorter grace than
        // the 120-second Bash cap leaves box writes with an unknown outcome. The container's stop
        // timeout must exceed drain + this grace + one lease.
        abort_grace: duration("WORKER_ABORT_GRACE_MS", 150_000, 100, 600_000)?,
    })
}

fn firecrawl_from_env() -> Result<Option<PlatformMcpConfig>, StartupError> {
    firecrawl_config(env::var)
}

fn firecrawl_config(
    mut get: impl FnMut(&'static str) -> Result<String, env::VarError>,
) -> Result<Option<PlatformMcpConfig>, StartupError> {
    const URL: &str = "WORKER_FIRECRAWL_MCP_URL";
    const TOKEN: &str = "WORKER_FIRECRAWL_MCP_TOKEN";
    const MAX_CONCURRENCY: &str = "WORKER_FIRECRAWL_MCP_MAX_CONCURRENCY";
    const TIMEOUT_SECONDS: &str = "WORKER_FIRECRAWL_MCP_TIMEOUT_SECONDS";

    let url = match get(URL) {
        Ok(value) => value,
        Err(env::VarError::NotPresent) => return Ok(None),
        Err(env::VarError::NotUnicode(_)) => return Err(StartupError::Setting(URL)),
    };
    let token = match get(TOKEN) {
        Ok(value) => Some(Zeroizing::new(value)),
        Err(env::VarError::NotPresent) => None,
        Err(env::VarError::NotUnicode(_)) => return Err(StartupError::Setting(TOKEN)),
    };
    let max_concurrency = match get(MAX_CONCURRENCY) {
        Ok(value) => Some(
            value
                .parse::<usize>()
                .map_err(|_| StartupError::Setting(MAX_CONCURRENCY))?,
        ),
        Err(env::VarError::NotPresent) => None,
        Err(env::VarError::NotUnicode(_)) => return Err(StartupError::Setting(MAX_CONCURRENCY)),
    };
    let timeout = match get(TIMEOUT_SECONDS) {
        Ok(value) => Some(Duration::from_secs(
            value
                .parse::<u64>()
                .map_err(|_| StartupError::Setting(TIMEOUT_SECONDS))?,
        )),
        Err(env::VarError::NotPresent) => None,
        Err(env::VarError::NotUnicode(_)) => return Err(StartupError::Setting(TIMEOUT_SECONDS)),
    };
    PlatformMcpConfig::new(&url, token, max_concurrency, timeout)
        .map(Some)
        .map_err(|error| {
            StartupError::Setting(match error {
                PlatformConfigError::Url => URL,
                PlatformConfigError::Token => TOKEN,
                PlatformConfigError::MaxConcurrency => MAX_CONCURRENCY,
                PlatformConfigError::Timeout => TIMEOUT_SECONDS,
            })
        })
}

fn worker_subscriber(
    writer: impl for<'a> MakeWriter<'a> + Send + Sync + 'static,
) -> impl tracing::Subscriber + Send + Sync {
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer().with_writer(writer))
        .with(filter_fn(|metadata| {
            metadata.target().starts_with("patina_worker")
                || metadata.target().starts_with("patina_store::execution")
        }))
}

#[tokio::main]
async fn main() -> Result<(), StartupError> {
    worker_subscriber(std::io::stdout).init();
    // A fixture binary must never fall back to a live provider on a missing setting.
    #[cfg(feature = "eval-fixture")]
    let fixture_host = {
        let host = env::var("WORKER_EVAL_FIXTURE_HOST")
            .ok()
            .filter(|host| !host.trim().is_empty())
            .ok_or(StartupError::Setting("WORKER_EVAL_FIXTURE_HOST"))?;
        tracing::warn!("API-key provider calls go to a fixture host");
        host
    };
    let mut timing = timing()?;
    let admission = admission::ResourceAdmission::from_env(timing.concurrency)?;
    let objects = patina_object_store::from_env()?;
    let key = match env::var("WORKER_PROVIDER_KEYS_PRIVATE_KEY").map(Zeroizing::new) {
        Ok(text) => Some(
            ProviderKey::parse(&text)
                .map_err(|_| StartupError::Setting("WORKER_PROVIDER_KEYS_PRIVATE_KEY"))?,
        ),
        Err(env::VarError::NotPresent) => None,
        Err(env::VarError::NotUnicode(_)) => {
            return Err(StartupError::Setting("WORKER_PROVIDER_KEYS_PRIVATE_KEY"));
        }
    };
    let key_for_keeper = key.clone();
    let url = Zeroizing::new(
        env::var("DATABASE_URL").map_err(|_| StartupError::Setting("DATABASE_URL"))?,
    );
    let listen_url = patina_store::notifications::listen_url(&url)?.map(Zeroizing::new);
    if listen_url.is_some() {
        timing.workflow_poll = WORKFLOW_FALLBACK;
    }
    let pool = patina_store::connect(&url)
        .await
        .map_err(|_| StartupError::Database)?;
    drop(url);
    patina_store::migrate(&pool)
        .await
        .map_err(|_| StartupError::Database)?;

    let mut terminate = signal(SignalKind::terminate()).map_err(|_| StartupError::Signal)?;
    let mut interrupt = signal(SignalKind::interrupt()).map_err(|_| StartupError::Signal)?;
    let shutdown = CancellationToken::new();
    let launcher = LauncherCapacity::from_env().map_err(StartupError::Setting)?;
    let platform = firecrawl_from_env()?.map(PlatformServer::new);
    let worker = Worker::new(pool.clone(), timing, key)
        .with_admission(admission)
        .with_launcher(launcher)
        .with_listen_url(listen_url)
        .with_object_store(objects)
        .with_platform(platform);
    #[cfg(feature = "eval-fixture")]
    let key_check_base = format!("{fixture_host}/v1");
    #[cfg(feature = "eval-fixture")]
    let worker = worker.with_api_key_test_host(fixture_host);
    #[cfg(not(feature = "eval-fixture"))]
    let key_check_base = "https://api.openai.com/v1".to_owned();
    let key_keeper = key_keeper(pool.clone(), key_for_keeper, &key_check_base)?;
    let (worker, keeper) = with_subscriptions(worker, pool)?;
    let work = async {
        let (result, (), ()) = tokio::join!(
            async {
                let result = worker.run(shutdown.clone()).await;
                shutdown.cancel();
                result
            },
            async {
                if let Some(keeper) = keeper {
                    keeper.run(shutdown.clone()).await;
                }
            },
            async {
                if let Some(keeper) = key_keeper {
                    keeper.run(shutdown.clone()).await;
                }
            },
        );
        result
    };
    tokio::pin!(work);
    select! {
        result = &mut work => return result.map_err(|_| StartupError::Database),
        _ = terminate.recv() => {}
        _ = interrupt.recv() => {}
    }
    shutdown.cancel();
    work.await.map_err(|_| StartupError::Database)
}

fn key_keeper(
    pool: sqlx::PgPool,
    key: Option<ProviderKey>,
    openai_base: &str,
) -> Result<Option<ProviderKeyKeeper>, StartupError> {
    let Some(key) = key else { return Ok(None) };
    let base = Url::parse(openai_base).map_err(|_| StartupError::KeyCheck)?;
    let verifier = ProviderKeyVerifier::new(base).map_err(|_| StartupError::KeyCheck)?;
    Ok(Some(ProviderKeyKeeper::new(pool, key, verifier)))
}

fn codex_domain_filters(
    get: impl FnOnce(&'static str) -> Result<String, env::VarError>,
) -> Result<bool, StartupError> {
    const NAME: &str = "CODEX_SUPPORTS_WEB_SEARCH_DOMAIN_FILTERS";
    match get(NAME) {
        Err(env::VarError::NotPresent) => Ok(true),
        Ok(value) => match value.trim().to_ascii_lowercase().as_str() {
            "true" | "1" => Ok(true),
            "false" | "0" => Ok(false),
            _ => Err(StartupError::Setting(NAME)),
        },
        Err(env::VarError::NotUnicode(_)) => Err(StartupError::Setting(NAME)),
    }
}

fn with_subscriptions(
    worker: Worker,
    pool: sqlx::PgPool,
) -> Result<(Worker, Option<SubscriptionKeeper>), StartupError> {
    let value = match env::var("WORKER_SUBSCRIPTION_KEY") {
        Ok(value) => Zeroizing::new(value),
        Err(env::VarError::NotPresent) => return Ok((worker, None)),
        Err(env::VarError::NotUnicode(_)) => {
            return Err(StartupError::Setting("WORKER_SUBSCRIPTION_KEY"));
        }
    };
    let key = Arc::new(
        SubscriptionKey::parse(&value)
            .map_err(|_| StartupError::Setting("WORKER_SUBSCRIPTION_KEY"))?,
    );
    let auth = ChatGptAuth::new().map_err(|_| StartupError::SubscriptionAuth)?;
    let backend = ChatGptBackend::with_backend(DEFAULT_BACKEND_URL)
        .map_err(|_| StartupError::SubscriptionAuth)?;
    let antigravity_backend =
        AntigravityBackend::new().map_err(|_| StartupError::SubscriptionAuth)?;
    let claude_backend = ClaudeBackend::new().map_err(|_| StartupError::SubscriptionAuth)?;
    let claude_auth = ClaudeAuth::new().map_err(|_| StartupError::SubscriptionAuth)?;
    let worker = worker.with_subscription(
        Arc::clone(&key),
        SubscriptionBackends {
            chatgpt: backend.clone(),
            codex_domain_filters: codex_domain_filters(env::var)?,
            antigravity: antigravity_backend.clone(),
            claude: claude_backend.clone(),
        },
    );
    let antigravity = AntigravityAuth::new(
        env::var("ANTIGRAVITY_CLIENT_ID").unwrap_or_default(),
        env::var("ANTIGRAVITY_CLIENT_SECRET").unwrap_or_default(),
    )
    .ok()
    .map(|auth| auth.with_fallback_project(env::var("ANTIGRAVITY_PROJECT_ID").ok()));
    let keeper = SubscriptionKeeper::new(pool, key, auth, backend)
        .with_antigravity(antigravity)
        .with_antigravity_models(antigravity_backend)
        .with_claude_models(claude_backend)
        .with_claude(claude_auth);
    Ok((worker, Some(keeper)))
}

#[cfg(test)]
mod config_tests {
    use std::collections::HashMap;

    use super::*;

    #[test]
    fn worker_logs_survive_filtered_queries() -> std::io::Result<()> {
        use sqlx::SqlSafeStr;
        use sqlx_core::{connection::LogSettings, logger::QueryLogger};
        use std::sync::Mutex;

        let (reader, writer) = std::io::pipe()?;
        {
            let _guard = worker_subscriber(Mutex::new(writer)).set_default();
            let query = || QueryLogger::new("SELECT 1".into_sql_str(), LogSettings::default());
            drop(query());
            tracing::warn!("maintenance warning");
            drop(query());
            tracing::debug!("worker run claimed");
            tracing::warn!(target: "patina_store::execution", "execution warning");
            tracing::warn!(target: "patina_providers", "provider payload");
        }
        let log = std::io::read_to_string(reader)?;
        assert!(log.contains("maintenance warning"));
        assert!(log.contains("worker run claimed"));
        assert!(log.contains("execution warning"));
        assert!(!log.contains("SELECT 1"));
        assert!(!log.contains("provider payload"));
        Ok(())
    }

    fn lookup(
        values: &[(&str, &str)],
    ) -> impl FnMut(&'static str) -> Result<String, env::VarError> {
        let map: HashMap<String, String> = values
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect();
        move |name| map.get(name).cloned().ok_or(env::VarError::NotPresent)
    }

    #[test]
    fn firecrawl_env_config_absent_valid_and_invalid() {
        assert!(firecrawl_config(lookup(&[])).unwrap().is_none());

        let defaults = firecrawl_config(lookup(&[(
            "WORKER_FIRECRAWL_MCP_URL",
            "http://10.0.0.5:3000/mcp",
        )]))
        .unwrap()
        .unwrap();
        assert_eq!(defaults.url(), "http://10.0.0.5:3000/mcp");
        assert_eq!(defaults.token(), None);
        assert_eq!(defaults.max_concurrency(), 4);
        assert_eq!(defaults.timeout(), Duration::from_secs(60));

        let custom = firecrawl_config(lookup(&[
            ("WORKER_FIRECRAWL_MCP_URL", "https://firecrawl.internal/mcp"),
            ("WORKER_FIRECRAWL_MCP_TOKEN", "fc-secret"),
            ("WORKER_FIRECRAWL_MCP_MAX_CONCURRENCY", "8"),
            ("WORKER_FIRECRAWL_MCP_TIMEOUT_SECONDS", "30"),
        ]))
        .unwrap()
        .unwrap();
        assert_eq!(custom.url(), "https://firecrawl.internal/mcp");
        assert_eq!(custom.token(), Some("fc-secret"));
        assert_eq!(custom.max_concurrency(), 8);
        assert_eq!(custom.timeout(), Duration::from_secs(30));

        for (env_vars, expected_setting) in [
            (
                vec![("WORKER_FIRECRAWL_MCP_URL", "ftp://10.0.0.5:3000/mcp")],
                "WORKER_FIRECRAWL_MCP_URL",
            ),
            (
                vec![
                    ("WORKER_FIRECRAWL_MCP_URL", "http://10.0.0.5:3000/mcp"),
                    ("WORKER_FIRECRAWL_MCP_TOKEN", "bad\ntoken"),
                ],
                "WORKER_FIRECRAWL_MCP_TOKEN",
            ),
            (
                vec![
                    ("WORKER_FIRECRAWL_MCP_URL", "http://10.0.0.5:3000/mcp"),
                    ("WORKER_FIRECRAWL_MCP_MAX_CONCURRENCY", "0"),
                ],
                "WORKER_FIRECRAWL_MCP_MAX_CONCURRENCY",
            ),
            (
                vec![
                    ("WORKER_FIRECRAWL_MCP_URL", "http://10.0.0.5:3000/mcp"),
                    ("WORKER_FIRECRAWL_MCP_MAX_CONCURRENCY", "nope"),
                ],
                "WORKER_FIRECRAWL_MCP_MAX_CONCURRENCY",
            ),
            (
                vec![
                    ("WORKER_FIRECRAWL_MCP_URL", "http://10.0.0.5:3000/mcp"),
                    ("WORKER_FIRECRAWL_MCP_TIMEOUT_SECONDS", "0"),
                ],
                "WORKER_FIRECRAWL_MCP_TIMEOUT_SECONDS",
            ),
            (
                vec![
                    ("WORKER_FIRECRAWL_MCP_URL", "http://10.0.0.5:3000/mcp"),
                    ("WORKER_FIRECRAWL_MCP_TIMEOUT_SECONDS", "bad"),
                ],
                "WORKER_FIRECRAWL_MCP_TIMEOUT_SECONDS",
            ),
        ] {
            let err = firecrawl_config(lookup(&env_vars)).unwrap_err();
            assert!(
                matches!(err, StartupError::Setting(name) if name == expected_setting),
                "unexpected error {err:?} for {expected_setting}"
            );
        }
    }
}
