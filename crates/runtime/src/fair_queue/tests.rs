use std::collections::VecDeque;

use super::*;
use ServiceClass::{Background, Interactive};

fn application(name: char) -> ApplicationId {
    ApplicationId(
        format!("00000000-0000-0000-0000-{:012x}", u32::from(name))
            .parse()
            .unwrap(),
    )
}

#[derive(Default)]
struct Queue {
    sequence: i64,
}

impl Queue {
    fn run(&mut self, name: char) -> FairCandidate<'static> {
        self.sequence += 1;
        FairCandidate {
            run_id: RunId(
                format!("00000000-0000-0000-0000-{:012x}", self.sequence)
                    .parse()
                    .unwrap(),
            ),
            application_id: application(name),
            tenant_id: "tenant",
            actor_id: "actor",
            service_class: Interactive,
            weight: 1,
            queued_at: self.sequence,
        }
    }

    fn runs(&mut self, name: char, count: usize) -> Vec<FairCandidate<'static>> {
        (0..count).map(|_| self.run(name)).collect()
    }

    fn background(&mut self, name: char) -> FairCandidate<'static> {
        FairCandidate {
            service_class: Background,
            ..self.run(name)
        }
    }
}

fn state(capacity: i32, free: i32) -> FairState<'static> {
    FairState {
        capacity,
        free,
        ..FairState::default()
    }
}

#[test]
fn serves_small_application_next_to_hundred_run_backlog() {
    let mut queue = Queue::default();
    let mut candidates = queue.runs('a', 100);
    let single = queue.run('b');
    candidates.push(single);
    assert!(
        pick_fair_runs(&candidates, &state(4, 4))
            .take(2)
            .any(|c| c.run_id == single.run_id)
    );
}

#[test]
fn divides_slots_by_application_weight() {
    let mut queue = Queue::default();
    let mut candidates = queue.runs('a', 20);
    candidates.extend(queue.runs('b', 20));
    let state = FairState {
        application_weights: HashMap::from([(application('a'), 2)]),
        ..state(9, 9)
    };
    let picks: Vec<_> = pick_fair_runs(&candidates, &state).collect();
    assert_eq!(
        picks
            .iter()
            .filter(|c| c.application_id == application('a'))
            .count(),
        6
    );
    assert_eq!(
        picks
            .iter()
            .filter(|c| c.application_id == application('b'))
            .count(),
        3
    );
}

#[test]
fn keeps_tenant_weight_inside_its_application() {
    let mut queue = Queue::default();
    let mut candidates: Vec<_> = (0..10)
        .map(|_| FairCandidate {
            tenant_id: "paid",
            weight: 4,
            ..queue.run('a')
        })
        .collect();
    candidates.extend((0..10).map(|_| FairCandidate {
        tenant_id: "free",
        ..queue.run('a')
    }));
    candidates.extend(queue.runs('b', 10));
    let state = state(10, 10);
    let picks: Vec<_> = pick_fair_runs(&candidates, &state).collect();
    assert_eq!(
        picks
            .iter()
            .filter(|c| c.application_id == application('b'))
            .count(),
        5
    );
    assert_eq!(picks.iter().filter(|c| c.tenant_id == "paid").count(), 4);
    assert_eq!(picks.iter().filter(|c| c.tenant_id == "free").count(), 1);
}

#[test]
fn counts_slots_already_held() {
    let mut queue = Queue::default();
    let candidates = [queue.run('a'), queue.run('b')];
    let state = FairState {
        usage: HashMap::from([(
            candidates[0].application_key(),
            FairUsage {
                running: 3,
                seconds: 0.0,
            },
        )]),
        ..state(4, 4)
    };
    assert_eq!(
        pick_fair_runs(&candidates, &state)
            .next()
            .map(|c| c.application_id),
        Some(application('b'))
    );
}

#[test]
fn serves_actor_with_less_recent_slot_time() {
    let mut queue = Queue::default();
    let busy = FairCandidate {
        actor_id: "busy",
        ..queue.run('a')
    };
    let quiet = FairCandidate {
        actor_id: "quiet",
        ..queue.run('a')
    };
    let used = FairUsage {
        running: 0,
        seconds: 900.0,
    };
    let state = FairState {
        usage: HashMap::from([
            (busy.application_key(), used),
            (busy.tenant_key(), used),
            (busy.actor_key(), used),
        ]),
        ..state(4, 1)
    };
    assert_eq!(
        pick_fair_runs(&[busy, quiet], &state)
            .next()
            .map(|c| c.run_id),
        Some(quiet.run_id)
    );
}

#[test]
fn keeps_one_in_five_slots_for_waiting_background_work() {
    let mut queue = Queue::default();
    let mut candidates = queue.runs('a', 10);
    candidates.extend((0..10).map(|_| queue.background('a')));
    let state = state(5, 5);
    let picks: Vec<_> = pick_fair_runs(&candidates, &state).collect();
    assert_eq!(
        picks
            .iter()
            .filter(|c| c.service_class == Background)
            .count(),
        1
    );
    assert_eq!(
        picks
            .iter()
            .filter(|c| c.service_class == Interactive)
            .count(),
        4
    );
}

#[test]
fn lends_idle_slots_between_classes() {
    let mut queue = Queue::default();
    let interactive = queue.runs('a', 10);
    let background: Vec<_> = (0..10).map(|_| queue.background('a')).collect();
    assert_eq!(pick_fair_runs(&interactive, &state(5, 5)).count(), 5);
    assert_eq!(pick_fair_runs(&background, &state(5, 5)).count(), 4);
}

#[test]
fn reserves_last_free_slot_for_interactive_work() {
    let background = [Queue::default().background('a')];
    let busy = FairState {
        interactive: FairUsage {
            running: 2,
            ..FairUsage::default()
        },
        background: FairUsage {
            running: 2,
            ..FairUsage::default()
        },
        ..state(5, 1)
    };
    assert!(pick_fair_runs(&background, &busy).next().is_none());
    assert_eq!(
        pick_fair_runs(&background, &FairState { free: 2, ..busy }).count(),
        1
    );
}

#[test]
fn gives_single_slot_to_background_about_one_time_in_five() {
    let mut queue = Queue::default();
    let mut state = state(1, 1);
    let mut background = 0;
    for _ in 0..100 {
        let candidates = [queue.run('a'), queue.background('b')];
        let class = pick_fair_runs(&candidates, &state)
            .next()
            .unwrap()
            .service_class;
        match class {
            Interactive => state.interactive.seconds += 10.0,
            Background => {
                background += 1;
                state.background.seconds += 10.0;
            }
        }
    }
    assert!((15..=25).contains(&background));
}

#[test]
fn lets_background_use_single_idle_slot() {
    let candidate = Queue::default().background('a');
    assert_eq!(
        pick_fair_runs(&[candidate], &state(1, 1))
            .next()
            .map(|c| c.service_class),
        Some(Background)
    );
}

#[test]
fn background_share_takes_precedence_over_last_slot() {
    let mut queue = Queue::default();
    let candidates = [queue.run('a'), queue.background('a')];
    let state = FairState {
        interactive: FairUsage {
            running: 4,
            ..FairUsage::default()
        },
        ..state(5, 1)
    };
    assert_eq!(
        pick_fair_runs(&candidates, &state)
            .next()
            .map(|c| c.service_class),
        Some(Background)
    );
}

#[test]
fn divides_slots_by_weight_under_steady_load() {
    let mut queue = Queue::default();
    let mut running = VecDeque::new();
    let mut state = FairState {
        application_weights: HashMap::from([(application('a'), 2)]),
        ..state(2, 2)
    };
    for _ in 0..600 {
        let candidates = [queue.run('a'), queue.run('b')];
        let app = pick_fair_runs(&candidates, &state)
            .next()
            .unwrap()
            .application_id;
        let next = FairUsageKey::Application(app);
        running.push_back(next);
        state.usage.entry(next).or_default().running += 1;
        state.free -= 1;
        if running.len() == 2 {
            for key in &running {
                state.usage.entry(*key).or_default().seconds += 1.0;
            }
            let oldest = running.pop_front().unwrap();
            state.usage.entry(oldest).or_default().running -= 1;
            state.free += 1;
        }
    }
    let a = state.usage[&FairUsageKey::Application(application('a'))].seconds;
    let b = state.usage[&FairUsageKey::Application(application('b'))].seconds;
    assert!((a / (a + b) - 2.0 / 3.0).abs() < 0.05);
}

#[test]
fn caps_picks_at_capacity() {
    let candidates = Queue::default().runs('a', 10);
    assert_eq!(pick_fair_runs(&candidates, &state(2, 5)).count(), 2);
}

#[test]
fn picks_only_unique_candidates_within_the_free_slot_budget() {
    let mut seed = 47_u32;
    let mut random = || {
        seed ^= seed << 13;
        seed ^= seed >> 17;
        seed ^= seed << 5;
        seed
    };
    let applications = ['a', 'b', 'c'];
    let scopes = ["one", "two", "three"];
    let mut queue = Queue::default();
    for _ in 0..200 {
        let capacity = i32::try_from(random() % 20).unwrap();
        let free = i32::try_from(random() % 24).unwrap();
        let mut candidates = Vec::new();
        for _ in 0..(random() % 30) {
            let candidate = FairCandidate {
                queued_at: i64::from(random() % 12),
                tenant_id: scopes[usize::try_from(random() % 3).unwrap()],
                actor_id: scopes[usize::try_from(random() % 3).unwrap()],
                service_class: if random() % 3 == 0 {
                    Background
                } else {
                    Interactive
                },
                weight: i16::try_from(1 + random() % 4).unwrap(),
                ..queue.run(applications[usize::try_from(random() % 3).unwrap()])
            };
            candidates.push(candidate);
            if random() % 5 == 0 {
                candidates.push(candidate);
            }
        }
        let state = state(capacity, free);
        let mut picked = HashSet::new();
        for candidate in pick_fair_runs(&candidates, &state) {
            assert!(picked.insert(candidate.run_id));
            assert!(candidates.iter().any(|c| c.run_id == candidate.run_id));
        }
        assert!(picked.len() <= usize::try_from(free.min(capacity)).unwrap());
    }
}
