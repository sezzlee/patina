use patina_contracts::is_model_provider_host;
use patina_execution::network::public_unicast;
use patina_tools::mcp;
use serde_json::Value;

const INTERNAL_SUFFIXES: [&str; 8] = [
    ".localhost",
    ".local",
    ".internal",
    ".lan",
    ".home.arpa",
    ".intranet",
    ".corp",
    ".private",
];

// Firecrawl resolves the name again, so this cannot stop DNS rebinding; the
// boundary is deploy/firecrawl/egress.nft. It turns away names that already
// point inside before a page fetch is spent on them.
pub(super) async fn resolves_publicly(raw: &str) -> bool {
    let Some(host) = mcp::http_domain_host(raw) else {
        return false;
    };
    let Ok(addresses) = tokio::net::lookup_host((host.as_str(), 443)).await else {
        return false;
    };
    let mut any = false;
    for address in addresses {
        if !public_unicast(address.ip()) {
            return false;
        }
        any = true;
    }
    any
}

#[must_use]
pub(crate) fn url_allowed(raw: &str, allowed_domains: &[String]) -> bool {
    let Some(host) = mcp::http_domain_host(raw) else {
        return false;
    };
    if host.is_empty() || host.split('.').any(str::is_empty) {
        return false;
    }
    if host == "localhost"
        || INTERNAL_SUFFIXES
            .iter()
            .any(|suffix| host.ends_with(suffix) || host == suffix[1..])
    {
        return false;
    }
    if !host.contains('.') {
        return false;
    }
    if is_model_provider_host(&host) {
        return false;
    }
    if allowed_domains.is_empty() {
        return true;
    }
    allowed_domains.iter().any(|domain| {
        normalize_domain(domain).is_some_and(|allowed| domain_matches(&host, &allowed))
    })
}

fn normalize_domain(domain: &str) -> Option<String> {
    let normalized = domain.trim().to_ascii_lowercase();
    let trimmed = normalized.strip_suffix('.').unwrap_or(&normalized);
    if trimmed.is_empty() || trimmed.split('.').any(str::is_empty) {
        return None;
    }
    Some(trimmed.to_owned())
}

fn domain_matches(host: &str, allowed: &str) -> bool {
    host == allowed
        || host
            .strip_suffix(allowed)
            .is_some_and(|prefix| prefix.ends_with('.'))
}

#[must_use]
pub(crate) fn rendered_response_allowed(rendered: &str, allowed_domains: &[String]) -> bool {
    let Ok(value) = serde_json::from_str::<Value>(rendered) else {
        return allowed_domains.is_empty();
    };
    metadata_urls_allowed(&value, allowed_domains)
}

fn metadata_urls_allowed(value: &Value, allowed_domains: &[String]) -> bool {
    match value {
        Value::Object(map) => {
            if let Some(metadata) = map.get("metadata")
                && !metadata_object_allowed(metadata, allowed_domains)
            {
                return false;
            }
            if let Some(data) = map.get("data")
                && !metadata_urls_allowed(data, allowed_domains)
            {
                return false;
            }
            true
        }
        Value::Array(items) => items.iter().all(|item| {
            if !metadata_urls_allowed(item, allowed_domains) {
                return false;
            }
            if let Some(text) = item.get("text").and_then(Value::as_str)
                && let Ok(parsed) = serde_json::from_str::<Value>(text)
            {
                return metadata_urls_allowed(&parsed, allowed_domains);
            }
            true
        }),
        _ => true,
    }
}

fn metadata_object_allowed(metadata: &Value, allowed_domains: &[String]) -> bool {
    let Some(object) = metadata.as_object() else {
        return true;
    };
    for key in ["sourceURL", "url"] {
        if let Some(url) = object.get(key).and_then(Value::as_str)
            && !url.is_empty()
            && !url_allowed(url, allowed_domains)
        {
            return false;
        }
    }
    true
}
