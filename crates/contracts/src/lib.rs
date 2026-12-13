use serde::{Deserialize, Serialize};

/// Keep sandbox host approvals separate from the model and device-auth endpoints.
#[must_use]
pub fn is_model_provider_host(host: &str) -> bool {
    // Provider endpoints, including subscription authentication and project discovery.
    const HOSTS: &[&str] = &[
        "api.openai.com",
        "api.anthropic.com",
        "generativelanguage.googleapis.com",
        "chatgpt.com",
        "auth.openai.com",
        "accounts.google.com",
        "oauth2.googleapis.com",
        "cloudcode-pa.googleapis.com",
        "daily-cloudcode-pa.googleapis.com",
    ];
    HOSTS.iter().any(|suffix| {
        host == *suffix
            || host
                .strip_suffix(suffix)
                .is_some_and(|prefix| prefix.ends_with('.'))
    })
}
use uuid::Uuid;

pub mod admin;
pub mod v1;

macro_rules! uuid_id {
    ($($name:ident),+ $(,)?) => {
        $(
            #[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
            #[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
            #[serde(transparent)]
            pub struct $name(pub Uuid);

            impl From<Uuid> for $name {
                fn from(value: Uuid) -> Self {
                    Self(value)
                }
            }
        )+
    };
}

uuid_id!(
    ApplicationId,
    SessionId,
    RunId,
    AttemptId,
    WorkId,
    WorkflowId
);

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "openapi", schema(pattern = "^[a-z0-9][a-z0-9-]{0,62}$"))]
#[serde(transparent)]
pub struct ProfileId(pub String);

impl From<String> for ProfileId {
    fn from(value: String) -> Self {
        Self(value)
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    Queued,
    Running,
    WaitingApproval,
    WaitingMcpTask,
    Recovering,
    NeedsAttention,
    Succeeded,
    Failed,
    Cancelled,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_and_statuses_use_the_v1_wire_strings() -> Result<(), serde_json::Error> {
        let id = Uuid::nil();
        assert_eq!(serde_json::to_value(ApplicationId(id))?, id.to_string());
        assert_eq!(serde_json::to_value(ProfileId("test".into()))?, "test");
        for (status, wire) in [
            (RunStatus::Queued, "queued"),
            (RunStatus::Running, "running"),
            (RunStatus::WaitingApproval, "waiting_approval"),
            (RunStatus::WaitingMcpTask, "waiting_mcp_task"),
            (RunStatus::Recovering, "recovering"),
            (RunStatus::NeedsAttention, "needs_attention"),
            (RunStatus::Succeeded, "succeeded"),
            (RunStatus::Failed, "failed"),
            (RunStatus::Cancelled, "cancelled"),
        ] {
            let value = serde_json::to_value(status)?;
            assert_eq!(value, wire);
            assert_eq!(serde_json::from_value::<RunStatus>(value)?, status);
        }
        Ok(())
    }
}
