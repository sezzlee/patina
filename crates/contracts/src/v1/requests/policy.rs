use std::collections::HashSet;

use serde::{Deserialize, Serialize};

use super::{InvalidField, PositiveInt, present};

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExecutionPolicy {
    #[cfg_attr(
        feature = "openapi",
        schema(value_type = u64, minimum = 1, maximum = 1)
    )]
    version: PositiveInt,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    tools: Option<Tools>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, value_type = Option<u64>, minimum = 1, maximum = 3600)
    )]
    gateway_tool_timeout_seconds: Option<PositiveInt>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    /// Defaults to gateway authorization when the registered gateway may authorize writes.
    pub approvals: Option<Approvals>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    gateway_approval_kind: Option<GatewayApprovalKind>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    network: Option<Network>,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Tools {
    /// Omit to inherit the application ceiling.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    native: Option<Native>,
    /// Omit to allow every enabled tool within the profile and agent policies.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    gateway: Option<Gateway>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    web_search: Option<WebSearch>,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "kebab-case")]
enum Native {
    None,
    Full,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum Approvals {
    Decline,
    Forward,
    /// The registered application gateway enforces authorization and approvals for its writes.
    Gateway,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
enum GatewayApprovalKind {
    GatewayTool,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
enum Gateway {
    All,
    Allowlist { tools: Vec<String> },
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
struct WebSearch {
    mode: SearchMode,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, min_items = 1, max_items = 100)
    )]
    domains: Option<Vec<String>>,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
enum SearchMode {
    Off,
    Cached,
    Live,
}

#[derive(Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Network {
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(
        feature = "openapi",
        schema(nullable = false, min_items = 1, max_items = 50)
    )]
    allow: Option<Vec<String>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    package_sources: Option<bool>,
}

/// Fixed HTTPS destinations expanded by an approved package-source request.
pub const PACKAGE_SOURCE_HOSTS: [&str; 10] = [
    "pypi.org",
    "files.pythonhosted.org",
    "registry.npmjs.org",
    "github.com",
    "api.github.com",
    "codeload.github.com",
    "raw.githubusercontent.com",
    "objects.githubusercontent.com",
    "release-assets.githubusercontent.com",
    "gist.githubusercontent.com",
];

impl ExecutionPolicy {
    pub(in crate::v1) fn validate(&self) -> Result<(), InvalidField> {
        if self.version.get() != 1 {
            return Err(InvalidField("policy.version"));
        }
        let tools = self.tools.as_ref();
        if let Some(Gateway::Allowlist { tools }) = tools.and_then(|t| t.gateway.as_ref())
            && tools.iter().any(String::is_empty)
        {
            return Err(InvalidField("policy.tools.gateway.tools"));
        }
        if let Some(search) = tools.and_then(|t| t.web_search.as_ref())
            && let Some(domains) = search.domains.as_deref()
            && (search.mode == SearchMode::Off || !valid_hosts(domains, 100))
        {
            return Err(InvalidField("policy.tools.webSearch.domains"));
        }
        if self
            .gateway_tool_timeout_seconds
            .is_some_and(|seconds| seconds.get() > 3600)
        {
            return Err(InvalidField("policy.gatewayToolTimeoutSeconds"));
        }
        if let Some(network) = &self.network {
            network.validate()?;
            if tools.and_then(|t| t.native.as_ref()) != Some(&Native::Full) {
                return Err(InvalidField("policy.network"));
            }
        }
        Ok(())
    }
}

impl Network {
    fn validate(&self) -> Result<(), InvalidField> {
        if self.package_sources == Some(false) {
            return Err(InvalidField("policy.network.packageSources"));
        }
        if self
            .allow
            .as_deref()
            .is_some_and(|hosts| !valid_hosts(hosts, 50))
        {
            return Err(InvalidField("policy.network.allow"));
        }
        let mut hosts: HashSet<&str> = self.allow.iter().flatten().map(String::as_str).collect();
        if self.package_sources == Some(true) {
            hosts.extend(PACKAGE_SOURCE_HOSTS);
        }
        if !(1..=50).contains(&hosts.len()) {
            return Err(InvalidField("policy.network"));
        }
        Ok(())
    }
}

fn valid_hosts(hosts: &[String], max: usize) -> bool {
    (1..=max).contains(&hosts.len())
        && hosts.iter().collect::<HashSet<_>>().len() == hosts.len()
        && hosts.iter().all(|host| valid_host(host))
}

pub(crate) fn valid_host(host: &str) -> bool {
    let Some((prefix, tld)) = host.rsplit_once('.') else {
        return false;
    };
    host.len() <= 253
        && (2..=63).contains(&tld.len())
        && tld.bytes().all(|b| b.is_ascii_lowercase())
        && prefix.split('.').all(|label| {
            (1..=63).contains(&label.len())
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        })
}
