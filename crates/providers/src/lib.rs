mod anthropic_capabilities;
pub mod antigravity;
mod api_key;
pub mod chatgpt;
pub mod claude;
pub mod fallback;
pub mod key_check;
mod oauth;
mod openai_compatible;
pub mod prefix;
#[cfg(test)]
mod test_server;

#[cfg(any(test, feature = "test-support"))]
pub use api_key::build_worker_api_key_provider_at;
pub use api_key::{
    ApiKey, ApiKeyProvider, BuildError, OpenAiRunProvider, build_api_key_provider,
    build_worker_api_key_provider, build_worker_openai_compatible_provider,
    build_worker_openai_provider,
};
pub use openai_compatible::{
    OPENAI_COMPATIBLE_PROVIDER_NAME, normalize_openai_compatible_base_url,
};
mod limits;
pub mod provider_key;
mod rate_limits;
pub use limits::{refusal, shared_credit_exhausted};
mod rejection;

pub use rate_limits::{SubscriptionRateLimitWindow, SubscriptionRateLimits};
