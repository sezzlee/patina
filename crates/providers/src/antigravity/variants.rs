use thiserror::Error;

/// The thinking levels Antigravity names a model variant by, lowest first.
pub const THINKING_LEVELS: [&str; 4] = ["low", "medium", "high", "xhigh"];

const DEFAULT_LEVEL: &str = "high";

#[derive(Debug, Error, PartialEq, Eq)]
#[error("the model family does not offer this reasoning effort")]
pub struct UnsupportedEffort;

#[must_use]
pub fn variant_id(family: &str, level: &str) -> String {
    format!("{family}-{level}")
}

/// The level a model id names, for ids shaped like `{family}-{level}`.
#[must_use]
pub fn level_of(model: &str) -> Option<&'static str> {
    let (family, suffix) = model.rsplit_once('-')?;
    if family.is_empty() {
        return None;
    }
    THINKING_LEVELS.into_iter().find(|level| *level == suffix)
}

/// The concrete model a run of `family` calls, given the levels the family offers.
///
/// Without a requested effort the family's `high` variant runs, or its last level when it has
/// no `high`. An effort the family does not offer is never mapped to another level.
pub fn resolve_variant(
    family: &str,
    offered: &[String],
    effort: Option<&str>,
) -> Result<String, UnsupportedEffort> {
    let level = match effort {
        Some(effort) => offered
            .iter()
            .find(|level| level.as_str() == effort)
            .ok_or(UnsupportedEffort)?,
        None => offered
            .iter()
            .find(|level| level.as_str() == DEFAULT_LEVEL)
            .or_else(|| offered.last())
            .ok_or(UnsupportedEffort)?,
    };
    Ok(variant_id(family, level))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn offered(levels: &[&str]) -> Vec<String> {
        levels.iter().map(|level| (*level).to_owned()).collect()
    }

    #[test]
    fn a_requested_effort_picks_that_variant_and_never_another() {
        let levels = offered(&["low", "medium", "high"]);
        assert_eq!(
            resolve_variant("gemini-4-carbon", &levels, Some("medium")).as_deref(),
            Ok("gemini-4-carbon-medium")
        );
        for rejected in ["none", "minimal", "xhigh", "max"] {
            assert_eq!(
                resolve_variant("gemini-4-carbon", &levels, Some(rejected)),
                Err(UnsupportedEffort),
                "{rejected}"
            );
        }
    }

    #[test]
    fn without_an_effort_the_family_runs_high_or_its_last_level() {
        assert_eq!(
            resolve_variant("a", &offered(&["low", "medium", "high", "xhigh"]), None).as_deref(),
            Ok("a-high")
        );
        assert_eq!(
            resolve_variant("a", &offered(&["low", "medium"]), None).as_deref(),
            Ok("a-medium")
        );
        assert_eq!(resolve_variant("a", &[], None), Err(UnsupportedEffort));
    }

    #[test]
    fn only_ids_ending_in_a_level_name_one() {
        assert_eq!(level_of("gemini-4-neon-xhigh"), Some("xhigh"));
        assert_eq!(level_of("claude-opus-5-5-low"), Some("low"));
        assert_eq!(level_of("gemini-4-neon"), None);
        assert_eq!(level_of("gemini-4-hydrogen-tiered-high"), Some("high"));
        assert_eq!(level_of("high"), None);
        assert_eq!(level_of("-high"), None);
    }
}
