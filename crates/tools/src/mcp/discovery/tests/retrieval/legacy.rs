// Frozen from origin/main at 7ea8de47, including the original first-page encoding.
use super::*;
fn score(query: &str, definition: &Definition, target: &Target) -> Option<usize> {
    if query.is_empty() {
        return Some(0);
    }
    let original = target.original.to_lowercase();
    let server = target.server.to_lowercase();
    if query == original || query == format!("{server}.{original}") {
        return Some(usize::MAX);
    }
    let description = definition
        .tool
        .description
        .as_deref()
        .unwrap_or_default()
        .to_lowercase();
    query
        .split_whitespace()
        .map(|word| {
            if original.contains(word) {
                Some(4)
            } else if server.contains(word) {
                Some(2)
            } else if description.contains(word) {
                Some(1)
            } else {
                None
            }
        })
        .sum()
}

pub fn search<'a>(
    eligible: impl Iterator<Item = (&'a Definition, &'a Target)>,
    input: &Value,
    budget: usize,
    unavailable: &BTreeMap<String, &'static str>,
) -> Result<String, &'static str> {
    let query = input["query"]
        .as_str()
        .unwrap_or_default()
        .trim()
        .to_lowercase();
    let server = input["server"].as_str();
    let limit = usize::try_from(input["limit"].as_u64().unwrap_or(5))
        .unwrap_or(5)
        .clamp(1, 20);
    let mut matches: Vec<_> = eligible
        .filter(|(_, target)| server.is_none_or(|name| name == target.server))
        .filter_map(|(definition, target)| {
            Some((score(&query, definition, target)?, definition, target))
        })
        .collect();
    matches.sort_unstable_by_key(|(rank, _, target)| {
        (
            std::cmp::Reverse(*rank),
            &target.server,
            &target.original,
            &target.reference,
        )
    });
    let mut digest = Sha256::new();
    digest.update(json!([query, server]).to_string());
    for (_, _, target) in &matches {
        digest.update(&target.reference);
    }
    let missing: Vec<_> = unavailable
        .iter()
        .filter(|(name, _)| server.is_none_or(|filter| filter == name.as_str()))
        .collect();
    for entry in &missing {
        digest.update(json!(entry).to_string());
    }
    let total = matches.len() + missing.len();
    let key = hex::encode(digest.finalize());
    let cursor = |index: usize| format!("{key}:{index}");
    let start = match input["cursor"].as_str() {
        None => 0,
        Some(value) => value
            .split_once(':')
            .and_then(|(_, index)| index.parse::<usize>().ok())
            .filter(|&index| (1..total).contains(&index) && cursor(index) == value)
            .ok_or("Invalid or stale cursor. Search again without cursor.")?,
    };
    let mut entries = Vec::new();
    let mut page = json!({"tools":[],"next_cursor":null}).to_string();
    if page.len() > budget {
        return Err("Not enough context for discovery.");
    }
    for index in start..total.min(start.saturating_add(limit)) {
        let next = (index + 1 < total).then(|| cursor(index + 1));
        let Some((_, definition, target)) = matches.get(index) else {
            let (name, reason) = missing[index - matches.len()];
            entries.push(json!({"server":name,"error":"unavailable","reason":reason}));
            let candidate = json!({"tools":entries,"next_cursor":next}).to_string();
            if candidate.len() > budget {
                return if entries.len() > 1 {
                    Ok(page)
                } else {
                    Err("Not enough context for discovery.")
                };
            }
            page = candidate;
            continue;
        };
        let mut entry = json!({"server":target.server,"name":target.original,"ref":target.reference,
            "effect":if definition.mutates() {"write"} else {"read"},
            "description":definition.tool.description,"inputSchema":definition.tool.input_schema.as_ref()});
        if let Source::Workflow {
            identity, output, ..
        } = &target.source
        {
            entry["kind"] = json!("workflow");
            entry["version"] = identity["version"].clone();
            entry["outputSchema"] = output.clone();
        }
        loop {
            entries.push(entry);
            let candidate = json!({"tools":entries,"next_cursor":next}).to_string();
            if candidate.len() <= budget {
                page = candidate;
                break;
            }
            if entries.len() > 1 {
                return Ok(page);
            }
            if entries[0]["error"].is_string() {
                return Err("Not enough context for discovery.");
            }
            entries.clear();
            entry = json!({"server":target.server,"name":target.original,"error":"definition_too_large"});
        }
    }
    Ok(page)
}
