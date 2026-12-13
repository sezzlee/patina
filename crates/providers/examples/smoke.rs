//! Sends one prompt to a real provider, for checking credentials by hand.
//!
//! ```sh
//! SMOKE_API_KEY=... cargo run -p patina-providers --example smoke -- openai gpt-5.2 "Merhaba"
//! SMOKE_API_KEY=... cargo run -p patina-providers --example smoke -- google gemini-3-flash "Merhaba"
//! SMOKE_API_KEY=... cargo run -p patina-providers --example smoke -- anthropic claude-sonnet-4-5 "Merhaba"
//! cargo run -p patina-providers --example smoke -- chatgpt-login chatgpt-tokens.json
//! cargo run -p patina-providers --example smoke -- chatgpt gpt-5.5 "Merhaba" chatgpt-tokens.json
//! ```

use std::error::Error;
use std::fs::{self, OpenOptions};
use std::io::Write as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::Path;
use std::sync::Arc;
use std::time::SystemTime;

use oi_kit_provider_types::base::Provider;
use oi_kit_provider_types::conversation::message::Message;
use oi_kit_provider_types::model::ModelConfig;
use patina_providers::chatgpt::{ChatGptAuth, ChatGptProvider, ChatGptTokens};
use patina_providers::{ApiKey, ApiKeyProvider, build_api_key_provider};

type AnyError = Box<dyn Error + Send + Sync>;

const USAGE: &str = "usage: smoke <openai|anthropic|google> <model> <prompt>\n       smoke chatgpt <model> <prompt> <tokens.json>\n       smoke chatgpt-login <tokens.json>";

#[tokio::main]
async fn main() -> Result<(), AnyError> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["chatgpt-login", tokens] => chatgpt_login(Path::new(tokens)).await,
        ["chatgpt", model, prompt, tokens] => {
            let provider = chatgpt_provider(Path::new(tokens)).await?;
            ask(provider.as_ref(), model, prompt).await
        }
        [kind, model, prompt] => {
            let kind = match *kind {
                "openai" => ApiKeyProvider::OpenAi,
                "anthropic" => ApiKeyProvider::Anthropic,
                "google" => ApiKeyProvider::Google,
                _ => return Err(USAGE.into()),
            };
            let key = std::env::var("SMOKE_API_KEY").map_err(|_| "SMOKE_API_KEY is not set")?;
            let provider = build_api_key_provider(kind, ApiKey::new(key))?;
            ask(provider.as_ref(), model, prompt).await
        }
        _ => Err(USAGE.into()),
    }
}

async fn ask(provider: &dyn Provider, model: &str, prompt: &str) -> Result<(), AnyError> {
    let messages = [Message::user().with_text(prompt)];
    let (reply, usage) = provider
        .complete(
            &ModelConfig::new(model),
            "You are a helpful assistant.",
            &messages,
            &[],
        )
        .await?;
    println!("{}", reply.as_concat_text());
    eprintln!(
        "[{} · in {:?} · out {:?}]",
        usage.model, usage.usage.input_tokens, usage.usage.output_tokens
    );
    Ok(())
}

async fn chatgpt_login(path: &Path) -> Result<(), AnyError> {
    let auth = ChatGptAuth::new()?;
    let login = auth.start_device_login().await?;
    eprintln!(
        "Open {} and enter the code {}",
        login.verification_url(),
        login.user_code()
    );
    let tokens = auth.complete_device_login(login).await?;
    save_tokens(path, &tokens)?;
    eprintln!("Signed in; tokens saved to {}", path.display());
    Ok(())
}

async fn chatgpt_provider(path: &Path) -> Result<Arc<dyn Provider>, AnyError> {
    let mut tokens: ChatGptTokens = serde_json::from_slice(&fs::read(path)?)?;
    if tokens.expires_at <= SystemTime::now() {
        tokens = ChatGptAuth::new()?.refresh(&tokens).await?;
        save_tokens(path, &tokens)?;
    }
    Ok(Arc::new(ChatGptProvider::new(tokens)?))
}

fn save_tokens(path: &Path, tokens: &ChatGptTokens) -> Result<(), AnyError> {
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(&serde_json::to_vec(tokens)?)?;
    Ok(())
}
