use std::time::Duration;

use patina_contracts::admin::{ProviderKeyProvider, ProviderKeySecret, SubscriptionModel};
use reqwest::{
    Client, StatusCode,
    header::{AUTHORIZATION, HeaderValue},
    redirect::Policy,
    retry,
};
use serde::Deserialize;
use url::Url;
use zeroize::Zeroizing;

use crate::anthropic_capabilities::ModelCapabilities;

#[derive(Clone)]
pub struct ProviderKeyVerifier {
    client: Client,
    models_url: Url,
    anthropic_models_url: String,
    gemini_models_url: String,
}

pub enum Verification {
    Valid(Vec<SubscriptionModel>),
    Rejected,
    Unavailable,
}

impl ProviderKeyVerifier {
    /// # Errors
    /// Returns an error if the HTTP client cannot be built.
    pub fn new(mut base: Url) -> Result<Self, reqwest::Error> {
        base.set_path(&format!("{}/models", base.path().trim_end_matches('/')));
        Ok(Self {
            client: Client::builder()
                .timeout(Duration::from_secs(10))
                .redirect(Policy::none())
                .retry(retry::never())
                .no_proxy()
                .build()?,
            models_url: base,
            anthropic_models_url: "https://api.anthropic.com/v1/models?limit=1000".into(),
            gemini_models_url:
                "https://generativelanguage.googleapis.com/v1beta/models?pageSize=1000".into(),
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn with_test_endpoints(mut self, anthropic_models: &str, gemini_models: &str) -> Self {
        anthropic_models.clone_into(&mut self.anthropic_models_url);
        gemini_models.clone_into(&mut self.gemini_models_url);
        self
    }

    pub async fn verify(
        &self,
        provider: ProviderKeyProvider,
        secret: &ProviderKeySecret,
    ) -> Verification {
        if provider == ProviderKeyProvider::OpenAi
            && (!self.models_url.username().is_empty() || self.models_url.password().is_some())
        {
            return Verification::Unavailable;
        }
        let (url, header_name, prefix) = match provider {
            ProviderKeyProvider::OpenAi => {
                (self.models_url.as_str(), AUTHORIZATION.as_str(), "Bearer ")
            }
            ProviderKeyProvider::Anthropic => (self.anthropic_models_url.as_str(), "x-api-key", ""),
            ProviderKeyProvider::Gemini => (self.gemini_models_url.as_str(), "x-goog-api-key", ""),
        };
        let mut value = Zeroizing::new(Vec::with_capacity(prefix.len() + secret.expose().len()));
        value.extend_from_slice(prefix.as_bytes());
        value.extend_from_slice(secret.expose().as_bytes());
        let Ok(mut header) = HeaderValue::from_maybe_shared(bytes::Bytes::from_owner(value)) else {
            return Verification::Unavailable;
        };
        header.set_sensitive(true);
        let mut request = self.client.get(url).header(header_name, header);
        if provider == ProviderKeyProvider::Anthropic {
            request = request.header("anthropic-version", "2023-06-01");
        }
        let Ok(response) = request.send().await else {
            return Verification::Unavailable;
        };
        match response.status() {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Verification::Rejected,
            StatusCode::BAD_REQUEST if provider == ProviderKeyProvider::Gemini => {
                let body = response.json::<GeminiError>().await.ok();
                if body.is_some_and(|body| {
                    body.error
                        .details
                        .iter()
                        .any(|detail| detail.reason.as_deref() == Some("API_KEY_INVALID"))
                }) {
                    Verification::Rejected
                } else {
                    Verification::Unavailable
                }
            }
            status if status.is_success() => {
                let models = response
                    .bytes()
                    .await
                    .ok()
                    .and_then(|body| {
                        let body = body.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&body);
                        match provider {
                            ProviderKeyProvider::OpenAi | ProviderKeyProvider::Anthropic => {
                                serde_json::from_slice::<Models>(body).ok()
                            }
                            ProviderKeyProvider::Gemini => {
                                serde_json::from_slice::<GeminiModels>(body)
                                    .ok()
                                    .map(Into::into)
                            }
                        }
                    })
                    .map(|models| text_models(models, secret, provider));
                match models {
                    Some(models) => Verification::Valid(models),
                    None if provider == ProviderKeyProvider::OpenAi => {
                        Verification::Valid(Vec::new())
                    }
                    None => Verification::Unavailable,
                }
            }
            _ => Verification::Unavailable,
        }
    }
}

#[derive(Deserialize)]
struct Models {
    data: Vec<Model>,
}

#[derive(Deserialize)]
struct Model {
    id: String,
    #[serde(default)]
    capabilities: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct GeminiModels {
    models: Vec<GeminiModel>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GeminiModel {
    name: String,
    #[serde(default)]
    supported_generation_methods: Vec<String>,
}

impl From<GeminiModels> for Models {
    fn from(list: GeminiModels) -> Self {
        let data = list
            .models
            .into_iter()
            .filter_map(|model| {
                if !model
                    .supported_generation_methods
                    .iter()
                    .any(|method| method == "generateContent")
                {
                    return None;
                }
                let id = model.name.strip_prefix("models/")?.to_owned();
                Some(Model {
                    id,
                    capabilities: None,
                })
            })
            .collect();
        Self { data }
    }
}

#[derive(Deserialize)]
struct GeminiError {
    error: GeminiErrorBody,
}

#[derive(Deserialize)]
struct GeminiErrorBody {
    #[serde(default)]
    details: Vec<GeminiErrorDetail>,
}

#[derive(Deserialize)]
struct GeminiErrorDetail {
    reason: Option<String>,
}

fn text_models(
    models: Models,
    secret: &ProviderKeySecret,
    provider: ProviderKeyProvider,
) -> Vec<SubscriptionModel> {
    if models
        .data
        .iter()
        .any(|model| !(1..=200).contains(&model.id.encode_utf16().count()))
    {
        return Vec::new();
    }
    let mut models: Vec<_> = models
        .data
        .into_iter()
        .filter(|model| is_text_model(&model.id) && !model.id.contains(secret.expose()))
        .collect();
    models.sort_unstable_by(|a, b| a.id.encode_utf16().cmp(b.id.encode_utf16()));
    models.dedup_by(|a, b| a.id == b.id);
    models.truncate(300);
    models
        .into_iter()
        .map(|model| SubscriptionModel {
            id: model.id,
            display_name: None,
            efforts: if provider == ProviderKeyProvider::Anthropic {
                ModelCapabilities::efforts_of(model.capabilities)
            } else {
                Vec::new()
            },
            quota: None,
        })
        .collect()
}

pub(crate) fn is_text_model(id: &str) -> bool {
    let mut segments = id.split('-').peekable();
    while let Some(segment) = segments.next() {
        if matches!(
            segment,
            "embedding"
                | "whisper"
                | "tts"
                | "transcribe"
                | "image"
                | "moderation"
                | "realtime"
                | "audio"
                | "sora"
                | "babbage"
                | "davinci"
        ) || (segment == "dall" && segments.peek() == Some(&"e"))
        {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use axum::{
        Json, Router,
        http::{HeaderMap, Uri, header::LOCATION},
        response::IntoResponse as _,
        routing::get,
    };
    use serde_json::json;
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn verifies_with_bearer_at_the_configured_url_without_following_redirects() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!(
            "http://{}/configured/v1///?keep=true",
            listener.local_addr().unwrap()
        ))
        .unwrap();
        let app = Router::new()
            .route(
                "/configured/v1/models",
                get(|headers: HeaderMap, uri: Uri| async move {
                    assert_eq!(uri.query(), Some("keep=true"));
                    match headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok()) {
                        Some("Bearer sk-fixture-valid-test-key") => {
                            Json(json!({"data": [{"id": "text"}]})).into_response()
                        }
                        Some("Bearer sk-fixture-unreadable-key") => "invalid JSON".into_response(),
                        Some("Bearer sk-fixture-forbidden-test") => {
                            StatusCode::FORBIDDEN.into_response()
                        }
                        Some("Bearer sk-fixture-unavailable-test") => {
                            StatusCode::BAD_GATEWAY.into_response()
                        }
                        Some("Bearer sk-fixture-redirect-test") => {
                            (StatusCode::FOUND, [(LOCATION, "/redirected")]).into_response()
                        }
                        _ => StatusCode::UNAUTHORIZED.into_response(),
                    }
                }),
            )
            .route("/redirected", get(|| async { Json(json!({"data": []})) }));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let verifier = ProviderKeyVerifier::new(url).unwrap();
        let verify = |value: &str| {
            let secret = serde_json::from_value::<ProviderKeySecret>(json!(value)).unwrap();
            let verifier = &verifier;
            async move { verifier.verify(ProviderKeyProvider::OpenAi, &secret).await }
        };
        assert!(matches!(
            verify("sk-fixture-valid-test-key").await,
            Verification::Valid(models) if models.len() == 1 && models[0].id == "text"
        ));
        assert!(matches!(
            verify("sk-fixture-unreadable-key").await,
            Verification::Valid(models) if models.is_empty()
        ));
        for key in ["sk-fixture-unauthorized-test", "sk-fixture-forbidden-test"] {
            assert!(matches!(verify(key).await, Verification::Rejected));
        }
        for key in ["sk-fixture-redirect-test", "sk-fixture-unavailable-test"] {
            assert!(matches!(verify(key).await, Verification::Unavailable));
        }
        server.abort();
    }

    #[test]
    fn normalizes_text_models_before_applying_the_limit() {
        let secret =
            serde_json::from_str::<ProviderKeySecret>(r#""sk-fixture-not-a-real-key""#).unwrap();
        let data = (0..=300)
            .rev()
            .map(|index| format!("text-{index:03}"))
            .chain([
                "text-000".into(),
                "a-dall-e-3".into(),
                "a-embedding-1".into(),
                "a-whisper".into(),
                "a-audio".into(),
                secret.expose().into(),
            ])
            .map(|id| Model {
                id,
                capabilities: None,
            })
            .collect();
        let models = text_models(Models { data }, &secret, ProviderKeyProvider::OpenAi);
        assert_eq!(models.len(), 300);
        assert_eq!(models.first().unwrap().id, "text-000");
        assert_eq!(models.last().unwrap().id, "text-299");
        assert!(
            models
                .iter()
                .all(|model| model.display_name.is_none() && model.efforts.is_empty())
        );
    }

    #[test]
    fn anthropic_key_models_carry_the_efforts_the_models_endpoint_reports() {
        let secret =
            serde_json::from_str::<ProviderKeySecret>(r#""sk-fixture-not-a-real-key""#).unwrap();
        let body = br#"{"data": [
            {"id": "claude-opus-5-5", "capabilities": {
                "effort": {"supported": true, "low": {"supported": true}, "high": {"supported": true}},
                "thinking": {"supported": true, "types": {"adaptive": {"supported": true}}}}},
            {"id": "claude-plain"}
        ]}"#;
        let efforts = |provider| {
            text_models(serde_json::from_slice(body).unwrap(), &secret, provider)
                .into_iter()
                .map(|model| model.efforts)
                .collect::<Vec<_>>()
        };

        assert_eq!(
            efforts(ProviderKeyProvider::Anthropic),
            [vec!["low".to_owned(), "high".to_owned()], Vec::new()]
        );
        assert!(
            efforts(ProviderKeyProvider::OpenAi)
                .iter()
                .all(Vec::is_empty)
        );
    }

    #[test]
    fn invalid_id_invalidates_the_whole_model_list() {
        let secret =
            serde_json::from_str::<ProviderKeySecret>(r#""sk-fixture-not-a-real-key""#).unwrap();
        let data = vec![
            Model {
                id: "valid".into(),
                capabilities: None,
            },
            Model {
                id: "😀".repeat(101),
                capabilities: None,
            },
        ];
        assert!(text_models(Models { data }, &secret, ProviderKeyProvider::OpenAi).is_empty());
    }
}
