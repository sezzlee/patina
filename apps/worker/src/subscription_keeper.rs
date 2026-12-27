use std::{sync::Arc, time::Duration};

use chrono::Utc;
use patina_contracts::admin::{ModelQuota, SubscriptionModel, SubscriptionProvider};
use patina_providers::antigravity::{
    AntigravityAccess, AntigravityAuth, AntigravityBackend, AntigravityError, PendingLogin, Tokens,
};
use patina_providers::chatgpt::{ChatGptAuth, ChatGptBackend, ChatGptError};
use patina_providers::claude::{ClaudeAccess, ClaudeAuth, ClaudeBackend, ClaudeError, ClaudeModel};
use patina_store::{
    StoreError,
    subscriptions::{
        KeeperLease, PasteLogin, SealedSignIn, SignInUpdate, SubscriptionChore,
        SubscriptionChoreKind, SubscriptionMetadata, claim_subscription_chore_of_kind,
        clear_paste_callback, clear_subscription_login_code, complete_subscription_login,
        expire_subscription_account, postpone_subscription_chore, read_paste_login,
        record_paste_login, record_subscription_login_code, record_subscription_refresh,
        release_subscription_chore,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::Number;
use sqlx::PgPool;
use thiserror::Error;
use tokio::{
    select,
    task::JoinSet,
    time::{sleep, timeout},
};
use tokio_util::sync::CancellationToken;
use tracing::warn;
use zeroize::Zeroizing;

use crate::subscription_auth::{SignInError, SignInFile, SubscriptionKey};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);
const METADATA_TIMEOUT: Duration = Duration::from_secs(20);
const KEEPER_POLL: Duration = Duration::from_secs(5);

#[derive(Debug, Error)]
enum ChoreError {
    #[error(transparent)]
    SignIn(#[from] SignInError),
    #[error(transparent)]
    Auth(#[from] ChatGptError),
    #[error(transparent)]
    Antigravity(#[from] AntigravityError),
    #[error(transparent)]
    Claude(#[from] ClaudeError),
    #[error("unsupported subscription provider: {0}")]
    UnsupportedProvider(SubscriptionProvider),
    #[error(transparent)]
    Store(#[from] StoreError),
}

#[derive(Clone)]
pub struct SubscriptionKeeper {
    pool: PgPool,
    key: Arc<SubscriptionKey>,
    auth: ChatGptAuth,
    backend: ChatGptBackend,
    antigravity: Option<AntigravityAuth>,
    antigravity_models: Option<AntigravityBackend>,
    claude: Option<ClaudeAuth>,
    claude_models: Option<ClaudeBackend>,
}

#[derive(Deserialize, Serialize)]
struct PasteLoginSecret {
    state: String,
    verifier: String,
}

#[derive(Deserialize, Serialize)]
struct AntigravitySignIn {
    #[serde(flatten)]
    tokens: Tokens,
    project_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    email: Option<String>,
    /// Set when sign-in could not discover the project and fell back; refreshes discover it
    /// again until they can.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    project_unconfirmed: bool,
}

#[derive(Deserialize, Serialize)]
struct ClaudeSignIn {
    #[serde(flatten)]
    tokens: Tokens,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    account_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    email: Option<String>,
}

impl SubscriptionKeeper {
    #[must_use]
    pub fn new(
        pool: PgPool,
        key: Arc<SubscriptionKey>,
        auth: ChatGptAuth,
        backend: ChatGptBackend,
    ) -> Self {
        Self {
            pool,
            key,
            auth,
            backend,
            antigravity: None,
            antigravity_models: None,
            claude: None,
            claude_models: None,
        }
    }

    #[must_use]
    pub fn with_antigravity(mut self, auth: Option<AntigravityAuth>) -> Self {
        self.antigravity = auth;
        self
    }

    #[must_use]
    pub fn with_antigravity_models(mut self, backend: AntigravityBackend) -> Self {
        self.antigravity_models = Some(backend);
        self
    }

    #[must_use]
    pub fn with_claude_models(mut self, backend: ClaudeBackend) -> Self {
        self.claude_models = Some(backend);
        self
    }

    #[must_use]
    pub fn with_claude(mut self, auth: ClaudeAuth) -> Self {
        self.claude = Some(auth);
        self
    }

    fn providers(&self) -> Vec<SubscriptionProvider> {
        let mut providers = vec![SubscriptionProvider::Chatgpt];
        if self.antigravity.is_some() {
            providers.push(SubscriptionProvider::Antigravity);
        }
        if self.claude.is_some() {
            providers.push(SubscriptionProvider::Claude);
        }
        providers
    }

    pub async fn run(&self, shutdown: CancellationToken) {
        tokio::join!(
            self.run_chores(SubscriptionChoreKind::Login, 2, &shutdown),
            self.run_chores(SubscriptionChoreKind::Refresh, 4, &shutdown),
        );
    }

    async fn run_chores(
        &self,
        kind: SubscriptionChoreKind,
        capacity: usize,
        shutdown: &CancellationToken,
    ) {
        let mut tasks = JoinSet::new();
        while !shutdown.is_cancelled() {
            while let Some(result) = tasks.try_join_next() {
                if !matches!(result, Ok(Ok(()))) {
                    warn!("subscription keeper chore failed");
                }
            }
            while tasks.len() < capacity && !shutdown.is_cancelled() {
                let chore = match claim_subscription_chore_of_kind(
                    &self.pool,
                    None,
                    Some(kind),
                    &self.providers(),
                )
                .await
                {
                    Ok(Some(chore)) => chore,
                    Ok(None) => break,
                    Err(_) => {
                        warn!("subscription keeper store operation failed");
                        break;
                    }
                };
                let keeper = self.clone();
                let shutdown = shutdown.clone();
                tasks.spawn(async move { keeper.process(chore, &shutdown).await });
            }
            select! {
                () = shutdown.cancelled() => break,
                () = sleep(KEEPER_POLL) => {}
            }
        }
        // A token exchange may already have rotated the refresh token. Let it persist the result.
        while let Some(result) = tasks.join_next().await {
            if !matches!(result, Ok(Ok(()))) {
                warn!("subscription keeper chore failed");
            }
        }
    }

    pub async fn tick(
        &self,
        account: Option<uuid::Uuid>,
        shutdown: &CancellationToken,
    ) -> Result<bool, StoreError> {
        if shutdown.is_cancelled() {
            return Ok(false);
        }
        let Some(chore) =
            claim_subscription_chore_of_kind(&self.pool, account, None, &self.providers()).await?
        else {
            return Ok(false);
        };
        self.process(chore, shutdown).await?;
        Ok(true)
    }

    async fn process(
        &self,
        chore: SubscriptionChore,
        shutdown: &CancellationToken,
    ) -> Result<(), StoreError> {
        let (lease, outcome) = match chore {
            SubscriptionChore::Login(lease) => {
                let outcome = self.login(&lease, shutdown).await;
                (lease, outcome)
            }
            SubscriptionChore::Refresh(lease, stored) => {
                // Once a refresh is sent, let it persist any rotated token before shutdown.
                let outcome = self.refresh(&lease, &stored).await;
                (lease, outcome)
            }
        };
        match outcome {
            Ok(()) => release_subscription_chore(&self.pool, &lease).await,
            Err(
                ChoreError::Auth(ChatGptError::RefreshRefused)
                | ChoreError::Antigravity(AntigravityError::RefreshRefused)
                | ChoreError::Claude(ClaudeError::RefreshRefused),
            ) => expire_subscription_account(&self.pool, &lease).await,
            Err(ChoreError::Antigravity(error @ AntigravityError::MissingClientConfiguration)) => {
                warn!(%error, "subscription keeper did not complete a chore");
                postpone_subscription_chore(&self.pool, &lease, 60).await
            }
            Err(error) => {
                let retry_seconds = if matches!(
                    error,
                    ChoreError::SignIn(_) | ChoreError::UnsupportedProvider(_)
                ) {
                    600
                } else {
                    60
                };
                warn!("subscription keeper did not complete a chore");
                postpone_subscription_chore(&self.pool, &lease, retry_seconds).await
            }
        }
    }

    async fn login(
        &self,
        lease: &KeeperLease,
        shutdown: &CancellationToken,
    ) -> Result<(), ChoreError> {
        match lease.provider {
            SubscriptionProvider::Chatgpt => self.login_chatgpt(lease, shutdown).await,
            SubscriptionProvider::Antigravity | SubscriptionProvider::Claude
                if shutdown.is_cancelled() =>
            {
                Ok(())
            }
            SubscriptionProvider::Antigravity => self.login_antigravity(lease).await,
            SubscriptionProvider::Claude => self.login_claude(lease).await,
        }
    }

    async fn login_chatgpt(
        &self,
        lease: &KeeperLease,
        shutdown: &CancellationToken,
    ) -> Result<(), ChoreError> {
        let login = select! {
            biased;
            () = shutdown.cancelled() => return Ok(()),
            result = timeout(REQUEST_TIMEOUT, self.auth.start_device_login()) => {
                result.map_err(|_| ChatGptError::AuthRequest)??
            }
        };
        let recorded = record_subscription_login_code(
            &self.pool,
            lease,
            login.user_code(),
            login.verification_url(),
            login.expires_at().into(),
        )
        .await?;
        if !recorded {
            return Ok(());
        }
        let approval = select! {
            biased;
            () = shutdown.cancelled() => None,
            result = self.auth.wait_for_device_approval(login) => Some(result),
        };
        if !clear_subscription_login_code(&self.pool, lease).await? {
            return Ok(());
        }
        let Some(approval) = approval else {
            return Ok(());
        };
        let tokens = timeout(
            REQUEST_TIMEOUT,
            self.auth.exchange_device_approval(approval?),
        )
        .await
        .map_err(|_| ChatGptError::AuthRequest)??;
        let file = SignInFile::new(&tokens, Utc::now())?;
        let sealed = file.seal(&self.key, &lease.name)?;
        let plan_type = self
            .backend
            .read_usage(&tokens.access())
            .await
            .ok()
            .and_then(|usage| usage.plan_type)
            .or_else(|| tokens.plan_type());
        complete_subscription_login(
            &self.pool,
            lease,
            SignInUpdate {
                sealed_auth: &sealed,
                expires_at: tokens.expires_at.into(),
                account_id: &tokens.account_id,
                plan_type: plan_type.as_deref(),
            },
        )
        .await?;
        Ok(())
    }

    async fn refresh(&self, lease: &KeeperLease, stored: &SealedSignIn) -> Result<(), ChoreError> {
        match lease.provider {
            SubscriptionProvider::Chatgpt => self.refresh_chatgpt(lease, stored).await,
            SubscriptionProvider::Antigravity => self.refresh_antigravity(lease, stored).await,
            SubscriptionProvider::Claude => self.refresh_claude(lease, stored).await,
        }
    }

    async fn refresh_chatgpt(
        &self,
        lease: &KeeperLease,
        stored: &SealedSignIn,
    ) -> Result<(), ChoreError> {
        let mut file = self.key.open_file(&lease.name, stored)?;
        let current = file.tokens(stored.access_expires_at)?;
        let refreshed = timeout(REQUEST_TIMEOUT, self.auth.refresh(&current))
            .await
            .map_err(|_| ChatGptError::AuthRequest)??;
        file.update(&refreshed, Utc::now())?;
        let sealed = file.seal(&self.key, &lease.name)?;
        let access = refreshed.access();
        let (usage, models) = tokio::join!(
            timeout(METADATA_TIMEOUT, self.backend.read_usage(&access)),
            timeout(METADATA_TIMEOUT, self.backend.list_models(&access)),
        );
        let usage = usage.ok().and_then(Result::ok);
        let plan_type = usage
            .as_ref()
            .and_then(|usage| usage.plan_type.as_deref())
            .map(str::to_owned)
            .or_else(|| refreshed.plan_type());
        let rate_limits = usage
            .and_then(|usage| usage.rate_limits)
            .and_then(|limits| serde_json::to_value(limits).ok());
        let models = models
            .ok()
            .and_then(Result::ok)
            .filter(|models| !models.is_empty())
            .and_then(|models| serde_json::to_value(models).ok());
        record_subscription_refresh(
            &self.pool,
            lease,
            SignInUpdate {
                sealed_auth: &sealed,
                expires_at: refreshed.expires_at.into(),
                account_id: &refreshed.account_id,
                plan_type: plan_type.as_deref(),
            },
            SubscriptionMetadata {
                rate_limits: rate_limits.as_ref(),
                models: models.as_ref(),
            },
        )
        .await?;
        Ok(())
    }

    fn antigravity_auth(&self) -> Result<&AntigravityAuth, AntigravityError> {
        self.antigravity
            .as_ref()
            .ok_or(AntigravityError::MissingClientConfiguration)
    }

    async fn record_pending_login(
        &self,
        lease: &KeeperLease,
        pending: PendingLogin,
    ) -> Result<(), ChoreError> {
        let secret = PasteLoginSecret {
            state: pending.state,
            verifier: pending.verifier,
        };
        let plaintext = Zeroizing::new(serde_json::to_vec(&secret).map_err(|_| SignInError)?);
        let sealed = self.key.seal_paste_login(&lease.name, &plaintext)?;
        record_paste_login(
            &self.pool,
            lease,
            pending.authorize_url.as_str(),
            pending.expires_at,
            &sealed,
        )
        .await?;
        Ok(())
    }

    fn open_pending_login(
        &self,
        lease: &KeeperLease,
        url: &str,
        expires_at: chrono::DateTime<Utc>,
        sealed_pending: &[u8],
    ) -> Result<PendingLogin, SignInError> {
        let plaintext = self.key.open_paste_login(&lease.name, sealed_pending)?;
        let secret: PasteLoginSecret =
            serde_json::from_slice(&plaintext).map_err(|_| SignInError)?;
        Ok(PendingLogin {
            authorize_url: url.parse().map_err(|_| SignInError)?,
            state: secret.state,
            verifier: secret.verifier,
            expires_at,
        })
    }

    async fn login_antigravity(&self, lease: &KeeperLease) -> Result<(), ChoreError> {
        let auth = self.antigravity_auth()?;
        match read_paste_login(&self.pool, lease).await? {
            PasteLogin::LostLease | PasteLogin::Waiting => {}
            PasteLogin::Start => {
                self.record_pending_login(lease, auth.start_login()?)
                    .await?;
            }
            PasteLogin::Complete {
                url,
                expires_at,
                sealed_pending,
                callback,
            } => {
                let pending = self.open_pending_login(lease, &url, expires_at, &sealed_pending)?;
                let tokens = match auth.complete_login(&pending, &callback).await {
                    Ok(tokens) => tokens,
                    Err(error) if error.can_replace_callback() => {
                        clear_paste_callback(&self.pool, lease).await?;
                        return Ok(());
                    }
                    Err(AntigravityError::LoginExpired) => return Ok(()),
                    Err(error) => return Err(error.into()),
                };
                let project = auth.project(&tokens.access_token).await;
                let sign_in = AntigravitySignIn {
                    tokens,
                    project_id: project.id,
                    email: project.email,
                    project_unconfirmed: !project.discovered,
                };
                let sealed = self.seal(lease, &sign_in)?;
                complete_subscription_login(&self.pool, lease, sign_in.update(&sealed)).await?;
            }
        }
        Ok(())
    }

    fn claude_auth(&self, lease: &KeeperLease) -> Result<&ClaudeAuth, ChoreError> {
        self.claude
            .as_ref()
            .ok_or(ChoreError::UnsupportedProvider(lease.provider))
    }

    async fn login_claude(&self, lease: &KeeperLease) -> Result<(), ChoreError> {
        let auth = self.claude_auth(lease)?;
        match read_paste_login(&self.pool, lease).await? {
            PasteLogin::LostLease | PasteLogin::Waiting => {}
            PasteLogin::Start => {
                self.record_pending_login(lease, auth.start_login()?)
                    .await?;
            }
            PasteLogin::Complete {
                url,
                expires_at,
                sealed_pending,
                callback,
            } => {
                let pending = self.open_pending_login(lease, &url, expires_at, &sealed_pending)?;
                let signed_in = match auth.complete_login(&pending, &callback).await {
                    Ok(signed_in) => signed_in,
                    Err(error) if error.can_replace_callback() => {
                        clear_paste_callback(&self.pool, lease).await?;
                        return Ok(());
                    }
                    Err(ClaudeError::LoginExpired) => return Ok(()),
                    Err(error) => return Err(error.into()),
                };
                let sign_in = ClaudeSignIn {
                    tokens: signed_in.tokens,
                    account_id: signed_in.account_id,
                    email: signed_in.email,
                };
                let sealed = self.seal(lease, &sign_in)?;
                complete_subscription_login(&self.pool, lease, sign_in.update(&sealed)).await?;
            }
        }
        Ok(())
    }

    async fn refresh_claude(
        &self,
        lease: &KeeperLease,
        stored: &SealedSignIn,
    ) -> Result<(), ChoreError> {
        let auth = self.claude_auth(lease)?;
        let plaintext = self.key.open(&lease.name, &stored.sealed_auth)?;
        let mut sign_in: ClaudeSignIn =
            serde_json::from_slice(&plaintext).map_err(|_| SignInError)?;
        sign_in.tokens = auth.refresh(&sign_in.tokens.refresh_token).await?;
        let sealed = self.seal(lease, &sign_in)?;
        let (rate_limits, models) = self.claude_metadata(&sign_in).await;
        record_subscription_refresh(
            &self.pool,
            lease,
            sign_in.update(&sealed),
            SubscriptionMetadata {
                rate_limits: rate_limits.as_ref(),
                models: models.as_ref(),
            },
        )
        .await?;
        Ok(())
    }

    async fn refresh_antigravity(
        &self,
        lease: &KeeperLease,
        stored: &SealedSignIn,
    ) -> Result<(), ChoreError> {
        let auth = self.antigravity_auth()?;
        let plaintext = self.key.open(&lease.name, &stored.sealed_auth)?;
        let mut sign_in: AntigravitySignIn =
            serde_json::from_slice(&plaintext).map_err(|_| SignInError)?;
        sign_in.tokens = auth.refresh(&sign_in.tokens.refresh_token).await?;
        if sign_in.project_unconfirmed {
            let project = auth.project(&sign_in.tokens.access_token).await;
            if project.discovered {
                sign_in.project_id = project.id;
                sign_in.email = project.email.or(sign_in.email);
                sign_in.project_unconfirmed = false;
            }
        }
        let sealed = self.seal(lease, &sign_in)?;
        let models = self.antigravity_models(&sign_in).await;
        record_subscription_refresh(
            &self.pool,
            lease,
            sign_in.update(&sealed),
            SubscriptionMetadata {
                rate_limits: None,
                models: models.as_ref(),
            },
        )
        .await?;
        Ok(())
    }

    /// The account's model catalog, or nothing when it cannot be read: the refreshed token
    /// is still worth keeping.
    async fn antigravity_models(&self, sign_in: &AntigravitySignIn) -> Option<serde_json::Value> {
        let backend = self.antigravity_models.as_ref()?;
        let access = AntigravityAccess {
            access_token: Arc::new(Zeroizing::new(sign_in.tokens.access_token.clone())),
            project_id: sign_in.project_id.clone(),
        };
        let models = timeout(METADATA_TIMEOUT, backend.list_models(&access))
            .await
            .ok()?
            .ok()?;
        antigravity_catalog(models)
    }

    /// The account's usage windows and model catalog, each nothing when it cannot be read.
    async fn claude_metadata(
        &self,
        sign_in: &ClaudeSignIn,
    ) -> (Option<serde_json::Value>, Option<serde_json::Value>) {
        let Some(backend) = self.claude_models.as_ref() else {
            return (None, None);
        };
        let access = ClaudeAccess {
            access_token: Arc::new(Zeroizing::new(sign_in.tokens.access_token.clone())),
        };
        let (usage, models) = tokio::join!(
            timeout(METADATA_TIMEOUT, backend.read_usage(&access)),
            timeout(METADATA_TIMEOUT, backend.list_models(&access)),
        );
        let rate_limits = usage
            .ok()
            .and_then(Result::ok)
            .flatten()
            .and_then(|limits| serde_json::to_value(limits).ok());
        let models = models.ok().and_then(Result::ok).and_then(claude_catalog);
        (rate_limits, models)
    }

    fn seal(&self, lease: &KeeperLease, sign_in: &impl Serialize) -> Result<Vec<u8>, SignInError> {
        let plaintext = Zeroizing::new(serde_json::to_vec(sign_in).map_err(|_| SignInError)?);
        self.key.seal(&lease.name, &plaintext)
    }
}

impl AntigravitySignIn {
    fn update<'a>(&'a self, sealed_auth: &'a [u8]) -> SignInUpdate<'a> {
        SignInUpdate {
            sealed_auth,
            expires_at: self.tokens.expires_at,
            account_id: &self.project_id,
            plan_type: None,
        }
    }
}

impl ClaudeSignIn {
    fn update<'a>(&'a self, sealed_auth: &'a [u8]) -> SignInUpdate<'a> {
        SignInUpdate {
            sealed_auth,
            expires_at: self.tokens.expires_at,
            account_id: self.account_id.as_deref().unwrap_or_default(),
            plan_type: None,
        }
    }
}

/// Antigravity's models in the shape the admin API reads every subscription's catalog in.
fn antigravity_catalog(
    models: Vec<patina_providers::antigravity::AntigravityModel>,
) -> Option<serde_json::Value> {
    let models: Vec<SubscriptionModel> = models
        .into_iter()
        .map(|model| SubscriptionModel {
            id: model.id,
            display_name: model.display_name,
            capabilities: model.capabilities,
            efforts: model.efforts,
            quota: model.quota.and_then(|quota| {
                Some(ModelQuota {
                    remaining_percent: Number::from_f64(quota.remaining_percent)?,
                    resets_at: quota.resets_at,
                })
            }),
        })
        .collect();
    serde_json::to_value(models).ok()
}

fn claude_catalog(models: Vec<ClaudeModel>) -> Option<serde_json::Value> {
    if models.is_empty() {
        return None;
    }
    let models: Vec<SubscriptionModel> = models
        .into_iter()
        .map(|model| SubscriptionModel {
            id: model.id,
            display_name: model.display_name,
            efforts: model.efforts,
            capabilities: model.capabilities,
            quota: None,
        })
        .collect();
    serde_json::to_value(models).ok()
}

#[cfg(test)]
mod catalog_tests {
    use patina_contracts::admin::SubscriptionModel;
    use patina_providers::antigravity::{AntigravityModel, AntigravityQuota};
    use serde_json::json;

    #[test]
    fn an_antigravity_catalog_reads_back_as_subscription_models_with_quota() {
        let stored = super::antigravity_catalog(vec![
            AntigravityModel {
                id: "gemini-3-pro".to_owned(),
                display_name: Some("Gemini 3 Pro".to_owned()),
                efforts: Vec::new(),
                capabilities: None,
                quota: Some(AntigravityQuota {
                    remaining_percent: 62.5,
                    resets_at: Some("2026-12-16T20:00:00.000Z".to_owned()),
                }),
            },
            AntigravityModel {
                id: "gemini-4-neon".to_owned(),
                display_name: None,
                efforts: vec!["low".to_owned(), "high".to_owned()],
                capabilities: Some(patina_contracts::admin::ModelCapabilities {
                    thinking_supported: Some(true),
                    thinking_mode: Some(patina_contracts::admin::ModelThinkingMode::Variant),
                    ..Default::default()
                }),
                quota: None,
            },
        ])
        .unwrap();

        let read: Vec<SubscriptionModel> = serde_json::from_value(stored.clone()).unwrap();

        assert_eq!(read[0].id, "gemini-3-pro");
        assert!(read[0].efforts.is_empty());
        assert_eq!(
            stored[0]["quota"],
            json!({"remainingPercent": 62.5, "resetsAt": "2026-12-16T20:00:00.000Z"})
        );
        assert_eq!(stored[1]["quota"], json!(null));
        assert_eq!(read[1].efforts, ["low", "high"]);
        assert_eq!(
            stored[1]["capabilities"],
            json!({"thinkingSupported":true,"thinkingMode":"variant"})
        );
        assert!(read[0].capabilities.is_none());
    }
}
