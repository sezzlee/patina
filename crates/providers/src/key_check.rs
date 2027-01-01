use std::time::Duration;

use patina_contracts::admin::{
    ModelCapabilities, ModelThinkingMode, ProviderKeyProvider, ProviderKeySecret, SubscriptionModel,
};
use reqwest::{
    Client, StatusCode,
    header::{AUTHORIZATION, HeaderValue},
    redirect::Policy,
    retry,
};
use serde::Deserialize;
use serde_json::Value;
use url::Url;
use zeroize::Zeroizing;

use crate::{
    anthropic_capabilities::anthropic,
    openai_compatible::{CompatibleBaseUrl, address},
};

pub(crate) const MAX_PAGES: usize = 8;

pub(crate) fn token_limit(value: &Value, ceiling: usize) -> Option<usize> {
    usize::try_from(value.as_u64()?)
        .ok()
        .filter(|n| (1..=ceiling).contains(n))
}

pub(crate) async fn read_metadata<T: serde::de::DeserializeOwned>(
    mut response: reqwest::Response,
) -> Option<T> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.ok()? {
        if body.len() + chunk.len() > 4 * 1024 * 1024 {
            return None;
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(body.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&body)).ok()
}

fn auth_header(prefix: &str, secret: &str) -> Option<HeaderValue> {
    let mut value = Zeroizing::new(Vec::with_capacity(prefix.len() + secret.len()));
    value.extend_from_slice(prefix.as_bytes());
    value.extend_from_slice(secret.as_bytes());
    let mut header = HeaderValue::from_maybe_shared(bytes::Bytes::from_owner(value)).ok()?;
    header.set_sensitive(true);
    Some(header)
}

pub(crate) fn valid_id(id: &str) -> bool {
    !id.trim().is_empty() && !id.contains('\0') && id.encode_utf16().count() <= 200
}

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
    AddressNotAllowed,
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
        base_url: Option<&str>,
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
            ProviderKeyProvider::OpenAiCompatible => {
                let Some(base_url) = base_url else {
                    return Verification::Unavailable;
                };
                return Self::verify_openai_compatible(base_url, secret).await;
            }
        };
        let Some(header) = auth_header(prefix, secret.expose()) else {
            return Verification::Unavailable;
        };
        let mut data = Vec::new();
        let mut cursor: Option<String> = None;
        let Ok(base) = Url::parse(url) else {
            return Verification::Unavailable;
        };
        for _ in 0..MAX_PAGES {
            let mut url = base.clone();
            if let Some(ref cursor) = cursor {
                let key = if provider == ProviderKeyProvider::Gemini {
                    "pageToken"
                } else {
                    "after_id"
                };
                url.query_pairs_mut().append_pair(key, cursor);
            }
            let mut request = self.client.get(url).header(header_name, header.clone());
            if provider == ProviderKeyProvider::Anthropic {
                request = request.header("anthropic-version", "2023-06-01");
            }
            let Ok(response) = request.send().await else {
                return Verification::Unavailable;
            };
            return match response.status() {
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Verification::Rejected,
                StatusCode::BAD_REQUEST if provider == ProviderKeyProvider::Gemini => {
                    let body = read_metadata::<GeminiError>(response).await;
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
                StatusCode::OK => {
                    let page = if provider == ProviderKeyProvider::Gemini {
                        read_metadata::<GeminiModels>(response)
                            .await
                            .and_then(GeminiModels::page)
                    } else {
                        read_metadata::<Models>(response)
                            .await
                            .and_then(Models::page)
                    };
                    let Some((models, next)) = page else {
                        return if provider == ProviderKeyProvider::OpenAi {
                            Verification::Valid(Vec::new())
                        } else {
                            Verification::Unavailable
                        };
                    };
                    data.extend(models);
                    if next.is_some() {
                        cursor = next;
                        continue;
                    }
                    Verification::Valid(text_models(data, secret, provider))
                }
                _ => Verification::Unavailable,
            };
        }
        Verification::Unavailable
    }

    async fn verify_openai_compatible(base_url: &str, secret: &ProviderKeySecret) -> Verification {
        let Ok(base) = CompatibleBaseUrl::parse(base_url) else {
            return Verification::Unavailable;
        };
        let Some(header) = auth_header("Bearer ", secret.expose()) else {
            return Verification::Unavailable;
        };
        let Ok(client) = address::client_builder(&base)
            .timeout(Duration::from_secs(10))
            .retry(retry::never())
            .build()
        else {
            return Verification::Unavailable;
        };
        let response = match client
            .get(base.endpoint("models"))
            .header(AUTHORIZATION, header)
            .send()
            .await
        {
            Ok(response) => response,
            Err(error) if address::is_address_not_allowed(&error) => {
                return Verification::AddressNotAllowed;
            }
            Err(_) => return Verification::Unavailable,
        };
        match response.status() {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Verification::Rejected,
            StatusCode::OK => read_metadata::<Models>(response)
                .await
                .and_then(|page| compatible_models(page, secret))
                .map_or(Verification::Unavailable, Verification::Valid),
            _ => Verification::Unavailable,
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct Models {
    data: Vec<Model>,
    #[serde(default)]
    has_more: bool,
    last_id: Option<String>,
}

impl Models {
    pub(crate) fn page(self) -> Option<(Vec<Model>, Option<String>)> {
        if self.data.is_empty() || self.data.iter().any(|model| !valid_id(&model.id)) {
            return None;
        }
        let next = if self.has_more {
            let last = &self.data.last()?.id;
            Some(self.last_id.filter(|id| id == last)?)
        } else {
            None
        };
        Some((self.data, next))
    }
}

#[derive(Deserialize)]
pub(crate) struct Model {
    pub(crate) id: String,
    #[serde(flatten)]
    pub(crate) fields: Value,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GeminiModels {
    models: Vec<GeminiModel>,
    next_page_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GeminiModel {
    name: String,
    #[serde(default)]
    supported_generation_methods: Vec<String>,
    #[serde(flatten)]
    fields: Value,
}

impl GeminiModels {
    fn page(self) -> Option<(Vec<Model>, Option<String>)> {
        if self.models.is_empty() {
            return None;
        }
        let mut data = Vec::new();
        for model in self.models {
            let id = model
                .name
                .strip_prefix("models/")
                .filter(|id| valid_id(id))?;
            if model
                .supported_generation_methods
                .iter()
                .any(|method| method == "generateContent")
            {
                data.push(Model {
                    id: id.to_owned(),
                    fields: model.fields,
                });
            }
        }
        Some((data, self.next_page_token.filter(|token| !token.is_empty())))
    }
}

fn gemini(fields: &Value) -> ModelCapabilities {
    let thinking_supported = fields["thinking"].as_bool();
    ModelCapabilities {
        input_token_limit: token_limit(&fields["inputTokenLimit"], 16_000_000),
        max_output_tokens: token_limit(&fields["outputTokenLimit"], 2_000_000),
        thinking_supported,
        thinking_mode: (thinking_supported == Some(false)).then_some(ModelThinkingMode::Disabled),
        ..ModelCapabilities::default()
    }
}

fn compatible_capabilities(fields: &Value) -> ModelCapabilities {
    // `meta.n_ctx` is the served window; `context_length` can be only the trained
    // maximum (as on llama.cpp router b13171), so without `meta.n_ctx` it is an upper bound.
    let context_window = token_limit(&fields["meta"]["n_ctx"], 16_000_000);
    let max_context_window = context_window
        .is_none()
        .then(|| token_limit(&fields["context_length"], 16_000_000))
        .flatten();
    ModelCapabilities {
        context_window,
        max_context_window,
        ..ModelCapabilities::default()
    }
}

fn compatible_models(page: Models, secret: &ProviderKeySecret) -> Option<Vec<SubscriptionModel>> {
    let (models, _) = page.page()?;
    let models = normalized_models(models, secret, compatible_capabilities);
    (!models.is_empty()).then_some(models)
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
    models: Vec<Model>,
    secret: &ProviderKeySecret,
    provider: ProviderKeyProvider,
) -> Vec<SubscriptionModel> {
    normalized_models(models, secret, |fields| match provider {
        ProviderKeyProvider::OpenAi => ModelCapabilities::default(),
        ProviderKeyProvider::Gemini => gemini(fields),
        ProviderKeyProvider::Anthropic => anthropic(fields),
        ProviderKeyProvider::OpenAiCompatible => compatible_capabilities(fields),
    })
}

fn normalized_models(
    models: Vec<Model>,
    secret: &ProviderKeySecret,
    capabilities: impl Fn(&Value) -> ModelCapabilities,
) -> Vec<SubscriptionModel> {
    let mut models: Vec<_> = models
        .into_iter()
        .filter(|model| is_text_model(&model.id) && !model.id.contains(secret.expose()))
        .collect();
    models.sort_by(|a, b| a.id.encode_utf16().cmp(b.id.encode_utf16()));
    models.dedup_by(|a, b| a.id == b.id);
    models
        .into_iter()
        .map(|model| {
            let capabilities = capabilities(&model.fields);
            SubscriptionModel {
                id: model.id,
                display_name: None,
                efforts: capabilities.effort_names(),
                capabilities: capabilities.into_option(),
                quota: None,
            }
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
            async move {
                verifier
                    .verify(ProviderKeyProvider::OpenAi, None, &secret)
                    .await
            }
        };
        let compatible_secret =
            serde_json::from_value::<ProviderKeySecret>(json!("sk-fixture-valid-test-key"))
                .unwrap();
        assert!(matches!(
            verifier
                .verify(
                    ProviderKeyProvider::OpenAiCompatible,
                    None,
                    &compatible_secret
                )
                .await,
            Verification::Unavailable
        ));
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

    #[tokio::test]
    async fn verify_openai_compatible_does_not_follow_redirects() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route(
                "/v1/models",
                get({
                    let requests = Arc::clone(&requests);
                    move || async move {
                        requests.fetch_add(1, Ordering::SeqCst);
                        (StatusCode::FOUND, [(LOCATION, "/redirected")]).into_response()
                    }
                }),
            )
            .route(
                "/redirected",
                get({
                    let requests = Arc::clone(&requests);
                    move || async move {
                        requests.fetch_add(1, Ordering::SeqCst);
                        Json(json!({"data": [{"id": "redirected-model"}]})).into_response()
                    }
                }),
            );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let verifier =
            ProviderKeyVerifier::new(Url::parse("https://api.openai.com/v1").unwrap()).unwrap();
        let secret =
            serde_json::from_value::<ProviderKeySecret>(json!("sk-fixture-valid-test-key"))
                .unwrap();
        let outcome = verifier
            .verify(
                ProviderKeyProvider::OpenAiCompatible,
                Some(&format!("http://{addr}/v1")),
                &secret,
            )
            .await;
        server.abort();
        assert!(matches!(outcome, Verification::Unavailable));
        assert_eq!(requests.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn normalizes_text_models_without_truncating_discovery() {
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
                fields: Value::Null,
            })
            .collect();
        let models = text_models(data, &secret, ProviderKeyProvider::OpenAi);
        assert_eq!(models.len(), 301);
        assert_eq!(models.first().unwrap().id, "text-000");
        assert_eq!(models.last().unwrap().id, "text-300");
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
            {"id": "claude-opus-5-5", "max_input_tokens":1000000, "max_tokens":128000, "capabilities": {
                "effort": {"supported": true, "low": {"supported": true}, "high": {"supported": true}},
                "thinking": {"supported": true, "types": {"adaptive": {"supported": true}}}}},
            {"id": "claude-plain"}
        ]}"#;
        let models = |provider| {
            text_models(
                serde_json::from_slice::<Models>(body)
                    .unwrap()
                    .page()
                    .unwrap()
                    .0,
                &secret,
                provider,
            )
        };
        let claude = models(ProviderKeyProvider::Anthropic);
        assert_eq!(claude[0].efforts, ["low", "high"]);
        let caps = claude[0].capabilities.as_ref().unwrap();
        assert_eq!(caps.context_window, Some(1_000_000));
        assert_eq!(caps.max_output_tokens, Some(128_000));
        assert!(claude[1].capabilities.is_none());
        assert!(
            models(ProviderKeyProvider::OpenAi)
                .iter()
                .all(|m| m.capabilities.is_none() && m.efforts.is_empty())
        );
    }

    #[test]
    fn gemini_input_is_separate_and_invalid_limits_do_not_erase_siblings() {
        for invalid in [
            json!(0),
            json!(-42),
            json!(1.5),
            json!(16_000_001),
            json!("123"),
            Value::Null,
        ] {
            let list: GeminiModels = serde_json::from_value(json!({"models":[
                {"name":"models/future", "inputTokenLimit":invalid,"outputTokenLimit":16384,"thinking":true,"supportedGenerationMethods":["generateContent"]},
                {"name":"models/plain", "inputTokenLimit":900_000,"outputTokenLimit":invalid,"thinking":false,"supportedGenerationMethods":["generateContent"]},
                {"name":"models/embed", "supportedGenerationMethods":["embedContent"]},
                {"name":"models/no-methods"}
            ],"nextPageToken":"page2"})).unwrap();
            let (page, next) = list.page().unwrap();
            assert_eq!(next.as_deref(), Some("page2"));
            let secret = serde_json::from_value(json!("fixture-test-key-123456")).unwrap();
            let models = text_models(page, &secret, ProviderKeyProvider::Gemini);
            assert_eq!(models.len(), 2);
            assert_eq!(
                serde_json::to_value(&models[0].capabilities).unwrap(),
                json!({"maxOutputTokens":16384,"thinkingSupported":true})
            );
            assert_eq!(
                serde_json::to_value(&models[1].capabilities).unwrap(),
                json!({"inputTokenLimit":900_000,"thinkingSupported":false,"thinkingMode":"disabled"})
            );
        }
    }

    #[test]
    fn incomplete_anthropic_pages_cannot_replace_discovery() {
        for page in [
            json!({"data":[]}),
            json!({"data":[{"id":"a"}],"has_more":true}),
            json!({"data":[{"id":"a"}],"has_more":true,"last_id":"b"}),
        ] {
            assert!(
                serde_json::from_value::<Models>(page)
                    .unwrap()
                    .page()
                    .is_none()
            );
        }
    }

    #[test]
    fn invalid_id_invalidates_the_whole_model_list() {
        let list: Models =
            serde_json::from_value(json!({"data": [{"id":"valid"}, {"id":"😀".repeat(101)}]}))
                .unwrap();
        assert!(list.page().is_none());
    }

    #[test]
    fn compatible_models_use_n_ctx_or_bound_context_length_and_ignore_n_ctx_train() {
        let secret =
            serde_json::from_str::<ProviderKeySecret>(r#""sk-fixture-local-secret-01""#).unwrap();
        let page: Models = serde_json::from_value(json!({
            "object": "list",
            "data": [
                {"id": "qwen4@slot0", "context_length": 1_048_576, "meta": {"n_ctx": 131_072, "n_ctx_train": 1_048_576}},
                {"id": "gpt-oss-20b", "context_length": 131_072, "meta": {"n_ctx": 32_768, "n_ctx_train": 131_072}},
                {"id": "qwen3.8", "context_length": 262_144},
                {"id": "train-only", "meta": {"n_ctx_train": 1_048_576}},
                {"id": "ollama-plain", "object": "model"},
                {"id": format!("secret-echo-{}", secret.expose())}
            ]
        }))
        .unwrap();

        let models = compatible_models(page, &secret).unwrap();
        let entries: Vec<(&str, Value)> = models
            .iter()
            .map(|model| {
                (
                    model.id.as_str(),
                    serde_json::to_value(&model.capabilities).unwrap(),
                )
            })
            .collect();
        assert_eq!(
            entries,
            vec![
                ("gpt-oss-20b", json!({"contextWindow": 32_768})),
                ("ollama-plain", Value::Null),
                ("qwen3.8", json!({"maxContextWindow": 262_144})),
                ("qwen4@slot0", json!({"contextWindow": 131_072})),
                ("train-only", Value::Null),
            ]
        );
    }

    #[test]
    fn compatible_models_reject_empty_and_secret_only_lists() {
        let secret =
            serde_json::from_str::<ProviderKeySecret>(r#""sk-fixture-local-secret-01""#).unwrap();
        for body in [
            json!({"data": []}),
            json!({"data": [{"id": format!("echo-{}", secret.expose())}]}),
            json!({"data": [{"id": "valid"}, {"id": ""}]}),
        ] {
            let page: Models = serde_json::from_value(body).unwrap();
            assert!(compatible_models(page, &secret).is_none());
        }
    }
}
