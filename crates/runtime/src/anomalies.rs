use patina_contracts::v1::RunAnomalyKind as Kind;
use serde::{Deserialize, Serialize};

pub const RETRY_THRESHOLD: i32 = 3;
const MIN_BASELINE: usize = 5;

#[derive(Clone, Copy, Serialize, Deserialize)]
struct Rate {
    amount: i64,
    units: i64,
}

impl Rate {
    fn scalar(amount: i64) -> Self {
        Self { amount, units: 1 }
    }

    fn compare(&self, other: &Self) -> std::cmp::Ordering {
        (i128::from(self.amount) * i128::from(other.units))
            .cmp(&(i128::from(other.amount) * i128::from(self.units)))
    }
}

#[must_use]
pub fn exceeds_rate(spent: i64, elapsed: i64, ceiling: i64, duration: i64) -> bool {
    let current = Rate {
        amount: spent,
        units: elapsed,
    };
    let budget = Rate {
        amount: ceiling,
        units: duration,
    };
    elapsed > 0 && current.compare(&budget).is_gt()
}

#[derive(Clone, Copy, Serialize, Deserialize)]
pub struct Median {
    lower: Rate,
    upper: Rate,
}

impl Median {
    #[must_use]
    pub fn of(samples: Vec<i64>) -> Option<Self> {
        Self::of_rates(samples.into_iter().map(Rate::scalar).collect())
    }

    fn of_rates(mut samples: Vec<Rate>) -> Option<Self> {
        if samples.len() < MIN_BASELINE {
            return None;
        }
        let middle = samples.len() / 2;
        let even = samples.len().is_multiple_of(2);
        let (lower, upper, _) = samples.select_nth_unstable_by(middle, Rate::compare);
        let lower = if even {
            lower.iter().copied().max_by(Rate::compare)?
        } else {
            *upper
        };
        Some(Self {
            lower,
            upper: *upper,
        })
    }

    fn above(self, value: Rate) -> Option<bool> {
        // Keep both middle rates exact, including when the sample count is even.
        let a = i128::from(self.lower.units);
        let b = i128::from(self.upper.units);
        let left = (2 * i128::from(value.amount))
            .checked_mul(a)?
            .checked_mul(b)?;
        let sum =
            (i128::from(self.lower.amount) * b).checked_add(i128::from(self.upper.amount) * a)?;
        Some(left > sum.checked_mul(5)?.checked_mul(i128::from(value.units))?)
    }

    #[must_use]
    pub fn exceeded_by(self, value: i64) -> bool {
        self.above(Rate::scalar(value)) == Some(true)
    }
}

#[derive(Clone, Copy)]
pub struct Sample {
    pub active_ms: i64,
    pub cost: Option<i64>,
    pub credits: Option<i64>,
}

impl Sample {
    fn burn(self) -> Option<Rate> {
        (self.active_ms > 0).then_some(Rate {
            amount: self.credits?,
            units: self.active_ms,
        })
    }
}

#[derive(Serialize, Deserialize)]
pub struct Baseline {
    #[serde(skip_serializing_if = "Option::is_none")]
    cost: Option<Median>,
    #[serde(skip_serializing_if = "Option::is_none")]
    duration: Option<Median>,
    #[serde(skip_serializing_if = "Option::is_none")]
    burn: Option<Median>,
}

impl Baseline {
    pub fn from_peers(peers: impl Iterator<Item = (bool, Sample)>) -> Self {
        let peers: Vec<_> = peers.collect();
        let median = |metric: fn(Sample) -> Option<Rate>| {
            let matched = peers
                .iter()
                .filter(|(matched, _)| *matched)
                .filter_map(|(_, p)| metric(*p))
                .collect();
            Median::of_rates(matched)
                .or_else(|| {
                    Median::of_rates(peers.iter().filter_map(|(_, p)| metric(*p)).collect())
                })
                .filter(|m| m.upper.amount > 0)
        };
        Self {
            cost: median(|p| p.cost.map(Rate::scalar)),
            duration: median(|p| Some(Rate::scalar(p.active_ms))),
            burn: median(Sample::burn),
        }
    }

    pub fn outliers(&self, sample: Sample, calls: i64) -> impl Iterator<Item = Kind> {
        [
            (Kind::CostOutlier, self.cost, sample.cost.map(Rate::scalar)),
            (
                Kind::DurationOutlier,
                self.duration,
                Some(Rate::scalar(sample.active_ms)),
            ),
            (
                Kind::BudgetBurnRate,
                self.burn,
                sample
                    .burn()
                    .filter(|_| sample.active_ms >= 60_000 && calls >= 3),
            ),
        ]
        .into_iter()
        .filter_map(|(kind, median, value)| median?.above(value?)?.then_some(kind))
    }
}

#[must_use]
pub fn repeated_request(current: &[[u8; 32]], previous: &[[u8; 32]], earlier: &[[u8; 32]]) -> bool {
    current
        .iter()
        .any(|call| previous.contains(call) && earlier.contains(call))
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Signature {
    pub call: [u8; 32],
    pub result: [u8; 32],
}

#[must_use]
pub fn repetitions(window: &[(i64, Option<Signature>)], period: usize) -> Option<(i64, usize)> {
    let prefix = window.get(..period)?;
    match prefix {
        [(_, Some(_))] => {}
        [(_, Some(a)), (_, Some(b))] if a.call != b.call => {}
        _ => return None,
    }
    let count = window
        .iter()
        .zip(prefix.iter().cycle())
        .take_while(|((_, a), (_, b))| a == b)
        .count();
    let oldest = window[count - 1].0;
    (count >= period * 3 && oldest != prefix[0].0).then_some((oldest, count))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workflow_outliers_need_five_peers_and_exceed_five_times_the_median() {
        for (value, peers, expected) in [
            (500, vec![1, 2, 3, 4], false),
            (10, vec![1, 2, 2, 5, 100], false),
            (11, vec![1, 2, 2, 5, 100], true),
            (12, vec![1, 2, 2, 3, 5, 100], false),
            (13, vec![1, 2, 2, 3, 5, 100], true),
            (i64::MAX, vec![i64::MAX; 6], false),
            (1, vec![0; 5], true),
        ] {
            assert_eq!(
                Median::of(peers).is_some_and(|m| m.exceeded_by(value)),
                expected
            );
        }
    }

    #[test]
    fn standalone_metrics_select_valid_peers_independently_and_ignore_zero_medians() {
        let matched = Sample {
            cost: None,
            active_ms: 60_001,
            credits: Some(2),
        };
        let others = Sample {
            cost: Some(3),
            active_ms: 900_000,
            credits: Some(900),
        };
        let peers =
            std::iter::repeat_n((true, matched), 5).chain(std::iter::repeat_n((false, others), 6));
        let baseline = Baseline::from_peers(peers);
        for (ms, credits, calls, expected) in [
            (60_001, 10, 3, false),
            (60_001, 11, 3, true),
            (60_001, 11, 2, false),
            (59_999, 11, 3, false),
        ] {
            let sample = Sample {
                active_ms: ms,
                credits: Some(credits),
                cost: Some(16),
            };
            let mut anomalies = baseline.outliers(sample, calls);
            assert!(matches!(anomalies.next(), Some(Kind::CostOutlier)));
            assert_eq!(
                matches!(anomalies.next(), Some(Kind::BudgetBurnRate)),
                expected
            );
        }
        let zero = Sample {
            cost: Some(0),
            active_ms: 0,
            credits: None,
        };
        let baseline = Baseline::from_peers(std::iter::repeat_n((true, zero), 5));
        assert_eq!(baseline.outliers(others, 3).count(), 0);
    }

    #[test]
    fn unchanged_round_needs_three_complete_repetitions_with_matching_results() {
        for (calls, period, expected) in [
            ("aa", 1, false),
            ("aaa", 1, true),
            ("aaA", 1, false),
            ("ababa", 2, false),
            ("ababab", 2, true),
            ("ababAb", 2, false),
        ] {
            let window: Vec<_> = calls
                .bytes()
                .zip((1..=6).rev())
                .map(|(c, step)| {
                    (
                        step,
                        Some(Signature {
                            call: [c.to_ascii_lowercase(); 32],
                            result: [c; 32],
                        }),
                    )
                })
                .collect();
            assert_eq!(repetitions(&window, period).is_some(), expected, "{calls}");
        }
    }

    #[test]
    fn burn_rate_compares_shares_without_rounding_or_overflow() {
        for (spent, elapsed, ceiling, duration, expected) in [
            (1, 0, 2, 3, false),
            (1, 2, 2, 4, false),
            (1, 2, 2, 5, true),
            (i64::MAX, 2, i64::MAX, 3, true),
        ] {
            assert_eq!(exceeds_rate(spent, elapsed, ceiling, duration), expected);
        }
    }
}
