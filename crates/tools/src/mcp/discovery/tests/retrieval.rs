//! First-page retrieval on authored queries. Split before scoring by sampling
//! one third of each contiguous category with Python Random(135).sample.
use super::*;

#[path = "legacy.rs"]
mod legacy;

const TOOLS: &str = include_str!("../../../../../../apps/evals/data/discovery/catalog.tsv");
const QUERIES: &str = include_str!("queries.tsv");

#[derive(Default, Debug)]
struct Metrics {
    found: [u32; 3],
    reciprocal: f64,
    empty: u32,
    false_offers: u32,
    bytes: usize,
}

impl Metrics {
    fn record(&mut self, page: &str, expected: &str) -> Vec<String> {
        self.bytes += page.len();
        let page: Value = serde_json::from_str(page).unwrap();
        let names: Vec<_> = page["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| {
                assert!(t["ref"].is_string());
                format!(
                    "{}.{}",
                    t["server"].as_str().unwrap(),
                    t["name"].as_str().unwrap()
                )
            })
            .collect();
        self.empty += u32::from(names.is_empty());
        if expected == "-" {
            self.false_offers += u32::from(!names.is_empty());
        } else if let Some(rank) = first(&names, expected) {
            for (count, k) in self.found.iter_mut().zip([1, 3, 5]) {
                *count += u32::from(rank <= k);
            }
            self.reciprocal += 1.0 / f64::from(rank);
        }
        names
    }
}

// For a multi-intent request the first useful tool earns the hit. Also
// check each named target below, so one intent cannot hide a lost result.
fn first(names: &[String], expected: &str) -> Option<u32> {
    (1..)
        .zip(names)
        .find(|(_, name)| expected.split_whitespace().any(|e| e == *name))
        .map(|(rank, _)| rank)
}

fn compare(split: &str, positives: u32, negatives: u32) -> Metrics {
    let schema =
        json!({"type":"object","properties":{},"required":[],"additionalProperties":false});
    let catalog = Catalog::new(TOOLS.lines().map(|line| {
        let [server, name, description] = line.split('\t').collect::<Vec<_>>().try_into().unwrap();
        remote(server, name, description, &schema)
    }))
    .unwrap();
    assert_eq!(catalog.deferred().count(), 60);
    let mut old = Metrics::default();
    let mut new = Metrics::default();
    let mut counts = [0, 0];
    for line in QUERIES.lines() {
        let [set, _, query, expected] = line.split('\t').collect::<Vec<_>>().try_into().unwrap();
        if set != split {
            continue;
        }
        counts[usize::from(expected == "-")] += 1;
        for target in expected.split_whitespace().filter(|&s| s != "-") {
            assert!(
                catalog
                    .deferred()
                    .any(|(_, t)| target == format!("{}.{}", t.server, t.original)),
                "{target}"
            );
        }
        let input = json!({"query":query});
        let missing = BTreeMap::new();
        let before = old.record(
            &legacy::search(catalog.deferred(), &input, MODEL_BYTES, &missing).unwrap(),
            expected,
        );
        let after = new.record(
            &search(catalog.deferred(), &input, MODEL_BYTES, &missing).unwrap(),
            expected,
        );
        for target in expected.split_whitespace() {
            if let Some(rank) = first(&before, target) {
                assert!(
                    first(&after, target).is_some_and(|r| r <= rank),
                    "{query} {before:?} -> {after:?}"
                );
            }
        }
        println!("{query} ({expected}) {before:?} -> {after:?}");
    }
    assert_eq!(counts, [positives, negatives]);
    for (name, metrics) in [("main", &mut old), ("candidate", &mut new)] {
        metrics.reciprocal /= f64::from(positives);
        println!("{split} {name} {metrics:?}");
    }
    new
}

#[test]
fn retrieval_dev() {
    let m = compare("dev", 30, 4);
    let [one, three, five] = m.found;
    assert!(
        one >= 27 && three >= 28 && five >= 29 && m.reciprocal >= 0.925,
        "{m:?}"
    );
    assert!(m.false_offers <= 2 && m.bytes <= 36_000, "{m:?}");
}

#[test]
fn retrieval_holdout() {
    let m = compare("holdout", 15, 2);
    let [one, three, five] = m.found;
    assert!(
        one >= 13 && three >= 14 && five >= 14 && m.reciprocal >= 0.888,
        "{m:?}"
    );
    assert!(m.false_offers == 0 && m.bytes <= 15_000, "{m:?}");
}
