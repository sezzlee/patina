// Adapted from pi-antigravity src/client/client.ts and src/auth/oauth.ts at
// 09c16ae49b6bcc9c93171e4b9ffdae2bd2fefedf (MIT).

use std::time::Duration;

use reqwest::RequestBuilder;
use serde_json::{Value, json};
use sha1::{Digest, Sha1};
use uuid::Uuid;

use super::AntigravityAuth;

pub(super) const USER_AGENT: &str = "antigravity/cli/1.5.5 (aidev_client; os_type=linux; arch=amd64; cl=982146307; auth_method=consumer)";
const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(5);

pub struct Project {
    pub id: String,
    pub email: Option<String>,
    /// `false` when Cloud Code could not be asked and `id` is the configured or derived
    /// fallback, which may not be the account's own project.
    pub discovered: bool,
}

impl AntigravityAuth {
    pub async fn project(&self, access_token: &str) -> Project {
        let (info, discovered) = tokio::join!(
            read_json(
                self.client
                    .get(&self.userinfo_url)
                    .bearer_auth(access_token)
            ),
            self.discover_project(access_token),
        );
        let email = info
            .as_ref()
            .and_then(|info| nonempty_string(&info["email"]))
            .map(str::to_owned);
        let found = discovered.is_some();
        let id = discovered
            .or_else(|| self.fallback_project.clone())
            .unwrap_or_else(|| {
                stable_project_id(email.as_deref().unwrap_or("antigravity-default"))
            });
        Project {
            id,
            email,
            discovered: found,
        }
    }

    async fn discover_project(&self, token: &str) -> Option<String> {
        let metadata = json!({ "ideType": "ANTIGRAVITY" });
        for base in &self.project_bases {
            let Some(loaded) = read_json(
                self.cloud_code(base, "loadCodeAssist", token)
                    .json(&json!({ "metadata": metadata })),
            )
            .await
            else {
                continue;
            };
            if let Some(id) = extract_project_id(&loaded) {
                return Some(id.to_owned());
            }
            let tier = loaded["allowedTiers"]
                .as_array()
                .and_then(|tiers| {
                    tiers
                        .iter()
                        .find(|tier| tier["isDefault"].as_bool() == Some(true))
                })
                .and_then(|tier| nonempty_string(&tier["id"]))
                .unwrap_or("free-tier");
            if let Some(id) = self.onboard(base, token, &metadata, tier).await {
                return Some(id);
            }
            for project_base in &self.project_bases {
                if let Some(projects) = read_json(
                    self.cloud_code(project_base, "listCloudAICompanionProjects", token)
                        .json(&json!({})),
                )
                .await
                {
                    return extract_project_id(&projects).map(str::to_owned);
                }
            }
            return None;
        }
        None
    }

    fn cloud_code(&self, base: &str, method: &str, token: &str) -> RequestBuilder {
        self.client
            .post(format!("{base}/v1internal:{method}"))
            .bearer_auth(token)
            .header("User-Agent", USER_AGENT)
    }

    async fn onboard(
        &self,
        base: &str,
        token: &str,
        metadata: &Value,
        tier: &str,
    ) -> Option<String> {
        let mut operation = read_json(
            self.cloud_code(base, "onboardUser", token)
                .json(&json!({ "tierId": tier, "metadata": metadata })),
        )
        .await?;
        for _ in 0..5 {
            if operation["done"].as_bool() == Some(true)
                || operation.get("response").is_some()
                || operation.get("error").is_some()
            {
                break;
            }
            let name = operation["name"].as_str()?;
            let id = name.strip_prefix("operations/")?;
            if id.is_empty()
                || !id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
            {
                return None;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            operation = read_json(
                self.client
                    .get(format!("{base}/v1internal/{name}"))
                    .bearer_auth(token)
                    .header("User-Agent", USER_AGENT),
            )
            .await?;
        }
        extract_project_id(&operation["response"])
            .or_else(|| extract_project_id(&operation))
            .map(str::to_owned)
    }
}

async fn read_json(request: RequestBuilder) -> Option<Value> {
    request
        .timeout(DISCOVERY_TIMEOUT)
        .send()
        .await
        .ok()?
        .error_for_status()
        .ok()?
        .json()
        .await
        .ok()
}

fn nonempty_string(value: &Value) -> Option<&str> {
    value.as_str().filter(|value| !value.is_empty())
}

fn extract_project_id(value: &Value) -> Option<&str> {
    let direct = [
        "antigravityProjectId",
        "projectId",
        "backendProjectId",
        "userDefinedCloudaicompanionProject",
        "cloudaicompanionProject",
        "project",
    ]
    .iter()
    .map(|key| &value[*key])
    .find(|id| !id.is_null());
    if let Some(id) =
        direct.and_then(|id| nonempty_string(id).or_else(|| nonempty_string(&id["id"])))
    {
        return Some(id);
    }
    ["projects", "projectIds", "cloudaicompanionProjects"]
        .iter()
        .filter_map(|key| value[*key].as_array())
        .flatten()
        .find_map(|item| extract_project_id(item).or_else(|| nonempty_string(item)))
}

fn stable_project_id(seed: &str) -> String {
    let digest = Sha1::digest(format!("antigravity:{seed}"));
    let mut project: [u8; 16] = std::array::from_fn(|index| digest[index]);
    project[6] = (project[6] & 0x0f) | 0x50;
    project[8] = (project[8] & 0x3f) | 0x80;
    Uuid::from_bytes(project).to_string()
}
