use patina_contracts::{
    admin::SubscriptionProvider,
    is_model_provider_host,
    v1::{Approvals, PACKAGE_SOURCE_HOSTS},
};
use serde::{Deserialize, Deserializer};
use serde_json::Value;
use sqlx::FromRow;

use super::profiles::ADAPTER;
use crate::StoreError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoxToolAccess {
    None,
    Full,
}

impl BoxToolAccess {
    #[must_use]
    pub fn enabled(self) -> bool {
        self == Self::Full
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EffectiveSearchMode {
    Cached,
    Live,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EffectiveWebSearch {
    Off,
    Enabled {
        mode: EffectiveSearchMode,
        domains: Vec<String>,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EnvelopeViolation {
    NativeTools,
    WebSearch,
    GatewayToolTimeout,
    ApprovalForwarding,
    GatewayOwnedWrites,
    BoxNetwork,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UnsupportedFeature {
    ReasoningEffort,
    UnsupportedAdapter,
    Subscription,
    Gateway,
    ApprovalForwarding,
}

#[derive(Debug, Eq, PartialEq)]
pub enum PolicyRefusal {
    PolicyOutsideEnvelope { violations: Vec<EnvelopeViolation> },
    PolicyUnsupported,
    VersionUnavailable,
    SubscriptionNotAllowed,
    UnsupportedFeature(UnsupportedFeature),
}

#[derive(FromRow)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Each flag is an independent operator permission."
)]
pub(crate) struct Envelope {
    max_native_tools: String,
    max_web_search: String,
    max_gateway_tool_timeout_seconds: i32,
    allow_subscription: bool,
    allow_approval_forwarding: bool,
    gateway_owns_writes: bool,
    box_network_hosts: Vec<String>,
    box_network_package_sources: bool,
}

#[derive(Clone, Copy, Deserialize, PartialEq, PartialOrd)]
#[serde(rename_all = "kebab-case")]
enum NativeTools {
    None,
    #[serde(alias = "read-only-shell")]
    Full,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(rename_all = "lowercase")]
enum WebSearch {
    Off,
    Cached,
    Live,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchPolicy {
    mode: WebSearch,
    #[serde(default, deserialize_with = "present")]
    domains: Option<Vec<String>>,
}

impl SearchPolicy {
    fn valid(&self) -> bool {
        match self.mode {
            WebSearch::Off => self.domains.is_none(),
            WebSearch::Cached | WebSearch::Live => self
                .domains
                .as_deref()
                .is_none_or(|domains| valid_hosts(domains, 100)),
        }
    }
}

#[derive(Deserialize)]
#[serde(tag = "mode", rename_all = "lowercase", deny_unknown_fields)]
enum GatewayPolicy {
    All,
    Allowlist { tools: Vec<String> },
}

impl GatewayPolicy {
    fn grants_tools(&self) -> bool {
        match self {
            Self::All => true,
            Self::Allowlist { tools } => !tools.is_empty(),
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Tools {
    #[serde(default, deserialize_with = "present")]
    native: Option<NativeTools>,
    #[serde(default, deserialize_with = "present")]
    web_search: Option<SearchPolicy>,
    #[serde(default, deserialize_with = "present")]
    gateway: Option<GatewayPolicy>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum GatewayApprovalKind {
    GatewayTool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Network {
    #[serde(default, deserialize_with = "present")]
    allow: Option<Vec<String>>,
    #[serde(default, deserialize_with = "present")]
    package_sources: Option<bool>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Policy {
    version: u8,
    #[serde(default)]
    tools: Tools,
    #[serde(default, deserialize_with = "present")]
    gateway_tool_timeout_seconds: Option<i32>,
    #[serde(default, deserialize_with = "present")]
    approvals: Option<Approvals>,
    #[serde(default, deserialize_with = "present")]
    gateway_approval_kind: Option<GatewayApprovalKind>,
    #[serde(default, deserialize_with = "present")]
    network: Option<Network>,
}

fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}

impl Network {
    fn valid(&self) -> bool {
        let hosts = self.allow.as_deref().unwrap_or_default();
        let packages = self.package_sources == Some(true);
        self.package_sources != Some(false)
            && (packages || !hosts.is_empty())
            && self
                .allow
                .as_deref()
                .is_none_or(|allow| valid_hosts(allow, 50))
            && !hosts.iter().any(|host| is_model_provider_host(host))
            && (!packages
                || PACKAGE_SOURCE_HOSTS.len()
                    + hosts
                        .iter()
                        .filter(|host| !PACKAGE_SOURCE_HOSTS.contains(&host.as_str()))
                        .count()
                    <= 50)
    }

    fn approved(&self, hosts: &[String], package_sources: bool) -> bool {
        (self.package_sources != Some(true) || package_sources)
            && self.allow.iter().flatten().all(|host| hosts.contains(host))
    }

    fn effective_hosts(self) -> Vec<String> {
        let mut hosts = self.allow.unwrap_or_default();
        if self.package_sources == Some(true) {
            hosts.extend(PACKAGE_SOURCE_HOSTS.into_iter().map(str::to_owned));
        }
        hosts.sort_unstable();
        hosts.dedup();
        hosts
    }
}

pub(crate) async fn approved_box_hosts(
    tx: &mut sqlx::PgConnection,
    application: patina_contracts::ApplicationId,
    policy: Option<&Value>,
) -> Result<Option<Vec<String>>, StoreError> {
    let Some(network) = policy.and_then(|policy| policy.get("network")) else {
        return Ok(Some(Vec::new()));
    };
    let Ok(network) = Network::deserialize(network) else {
        return Ok(None);
    };
    if !network.valid() {
        return Ok(None);
    }
    let approval: Option<(Vec<String>, bool)> = sqlx::query_as(
        "SELECT box_network_hosts, box_network_package_sources FROM application WHERE id = $1",
    )
    .bind(application.0)
    .fetch_optional(tx)
    .await?;
    Ok(approval
        .filter(|(hosts, package_sources)| network.approved(hosts, *package_sources))
        .map(|_| network.effective_hosts()))
}

fn valid_host(host: &str) -> bool {
    host.len() <= 253
        && host.rsplit_once('.').is_some_and(|(prefix, tld)| {
            (2..=63).contains(&tld.len())
                && tld.bytes().all(|b| b.is_ascii_lowercase())
                && prefix.split('.').all(|label| {
                    !label.is_empty()
                        && label.len() <= 63
                        && !label.starts_with('-')
                        && !label.ends_with('-')
                        && label
                            .bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
                })
        })
}

fn valid_hosts(hosts: &[String], max: usize) -> bool {
    !hosts.is_empty()
        && hosts.len() <= max
        && hosts
            .iter()
            .enumerate()
            .all(|(index, host)| valid_host(host) && !hosts[..index].contains(host))
}

impl Policy {
    fn valid(&self) -> bool {
        self.version == 1
            && self
                .gateway_tool_timeout_seconds
                .is_none_or(|n| (1..=3600).contains(&n))
            && self
                .tools
                .web_search
                .as_ref()
                .is_none_or(SearchPolicy::valid)
            && match &self.tools.gateway {
                None | Some(GatewayPolicy::All) => true,
                Some(GatewayPolicy::Allowlist { tools }) => {
                    tools.iter().all(|tool| !tool.is_empty())
                }
            }
            && self.network.as_ref().is_none_or(|network| {
                self.tools.native == Some(NativeTools::Full) && network.valid()
            })
    }
}

fn envelope_violations(
    policy: &Policy,
    envelope: &Envelope,
) -> Result<Vec<EnvelopeViolation>, StoreError> {
    let max_native_tools =
        native_tools(&envelope.max_native_tools).ok_or(StoreError::InvalidPolicy)?;
    let max_web_search =
        web_search_mode(&envelope.max_web_search).ok_or(StoreError::InvalidPolicy)?;
    let mut violations = Vec::new();
    if policy
        .tools
        .native
        .is_some_and(|native| native > max_native_tools)
    {
        violations.push(EnvelopeViolation::NativeTools);
    }
    if policy
        .tools
        .web_search
        .as_ref()
        .is_some_and(|search| search.mode > max_web_search)
    {
        violations.push(EnvelopeViolation::WebSearch);
    }
    if policy
        .gateway_tool_timeout_seconds
        .is_some_and(|timeout| timeout > envelope.max_gateway_tool_timeout_seconds)
    {
        violations.push(EnvelopeViolation::GatewayToolTimeout);
    }
    if policy.approvals == Some(Approvals::Forward) && !envelope.allow_approval_forwarding {
        violations.push(EnvelopeViolation::ApprovalForwarding);
    }
    if policy.approvals == Some(Approvals::Gateway) && !envelope.gateway_owns_writes {
        violations.push(EnvelopeViolation::GatewayOwnedWrites);
    }
    if policy.network.as_ref().is_some_and(|network| {
        !network.approved(
            &envelope.box_network_hosts,
            envelope.box_network_package_sources,
        )
    }) {
        violations.push(EnvelopeViolation::BoxNetwork);
    }
    Ok(violations)
}

fn native_tools(value: &str) -> Option<NativeTools> {
    match value {
        "none" => Some(NativeTools::None),
        "read-only-shell" | "full" => Some(NativeTools::Full),
        _ => None,
    }
}

fn web_search_mode(value: &str) -> Option<WebSearch> {
    match value {
        "off" => Some(WebSearch::Off),
        "cached" => Some(WebSearch::Cached),
        "live" => Some(WebSearch::Live),
        _ => None,
    }
}

pub(crate) fn effective_web_search(
    settings: &Value,
    execution_policy: Option<&Value>,
    max_web_search: &str,
) -> EffectiveWebSearch {
    let Some(maximum) = web_search_mode(max_web_search) else {
        return EffectiveWebSearch::Off;
    };
    if maximum == WebSearch::Off {
        return EffectiveWebSearch::Off;
    }
    let explicit = match execution_policy {
        Some(policy) => match Policy::deserialize(policy) {
            Ok(policy) if policy.valid() => policy.tools.web_search,
            _ => return EffectiveWebSearch::Off,
        },
        None => None,
    };
    let requested = if let Some(search) = explicit {
        search
    } else if let Some(value) = settings.pointer("/toolPolicy/webSearch") {
        match SearchPolicy::deserialize(value) {
            Ok(search) if search.valid() => search,
            _ => return EffectiveWebSearch::Off,
        }
    } else {
        SearchPolicy {
            mode: WebSearch::Live,
            domains: None,
        }
    };
    match requested.mode.min(maximum) {
        WebSearch::Off => EffectiveWebSearch::Off,
        WebSearch::Cached => EffectiveWebSearch::Enabled {
            mode: EffectiveSearchMode::Cached,
            domains: requested.domains.unwrap_or_default(),
        },
        WebSearch::Live => EffectiveWebSearch::Enabled {
            mode: EffectiveSearchMode::Live,
            domains: requested.domains.unwrap_or_default(),
        },
    }
}

pub(crate) fn box_tool_access(
    enabled: bool,
    execution_policy: Option<&Value>,
    maximum: &str,
) -> BoxToolAccess {
    if enabled
        && native_tools(maximum) == Some(NativeTools::Full)
        && execution_policy.is_none_or(|p| {
            Policy::deserialize(p)
                .is_ok_and(|policy| policy.tools.native != Some(NativeTools::None))
        })
    {
        BoxToolAccess::Full
    } else {
        BoxToolAccess::None
    }
}

pub(crate) fn refuse_policy(
    envelope: &Envelope,
    adapter: &str,
    credential_ref: Option<&str>,
    settings: &Value,
    policy: Option<&Value>,
) -> Result<Option<PolicyRefusal>, StoreError> {
    let rust_box = adapter == ADAPTER
        && patina_contracts::admin::SandboxMode::from_settings(settings)
            != patina_contracts::admin::SandboxMode::Off;
    if policy.is_some() && adapter != ADAPTER {
        return Ok(Some(PolicyRefusal::PolicyUnsupported));
    }
    let subscription = credential_ref.and_then(SubscriptionProvider::split_credential_ref);
    let names_subscription = credential_ref
        .and_then(SubscriptionProvider::parse_credential_ref)
        .is_some();
    if names_subscription && !envelope.allow_subscription {
        return Ok(Some(PolicyRefusal::SubscriptionNotAllowed));
    }
    let feature = if let Some(value) = policy {
        let policy = Policy::deserialize(value)?;
        if !policy.valid() {
            return Err(StoreError::InvalidPolicy);
        }
        let violations = envelope_violations(&policy, envelope)?;
        if !violations.is_empty() {
            return Ok(Some(PolicyRefusal::PolicyOutsideEnvelope { violations }));
        }
        if adapter == ADAPTER
            && !rust_box
            && (policy.tools.native == Some(NativeTools::Full) || policy.network.is_some())
        {
            return Ok(Some(PolicyRefusal::PolicyUnsupported));
        }
        if policy.approvals == Some(Approvals::Forward)
            && (adapter != ADAPTER || policy.gateway_approval_kind.is_none())
        {
            Some(UnsupportedFeature::ApprovalForwarding)
        } else if adapter != ADAPTER && policy.tools.gateway.is_some_and(|g| g.grants_tools()) {
            Some(UnsupportedFeature::Gateway)
        } else {
            None
        }
    } else {
        settings
            .pointer("/toolPolicy/gateway")
            .map(GatewayPolicy::deserialize)
            .transpose()?
            .filter(|gateway| adapter != ADAPTER && gateway.grants_tools())
            .map(|_| UnsupportedFeature::Gateway)
    };
    let unsupported_subscription = subscription.is_some() && adapter != ADAPTER;
    Ok(feature
        .or(unsupported_subscription.then_some(UnsupportedFeature::Subscription))
        .map(PolicyRefusal::UnsupportedFeature))
}

#[cfg(test)]
mod tests;
