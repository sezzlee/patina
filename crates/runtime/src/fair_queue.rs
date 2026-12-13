use std::{
    cmp::Ordering,
    collections::{HashMap, HashSet},
};

use patina_contracts::{ApplicationId, RunId};

pub const FAIR_USAGE_HALF_LIFE_SECONDS: i32 = 600;
pub const BACKGROUND_SHARE: f64 = 0.2;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ServiceClass {
    #[default]
    Interactive,
    Background,
}

#[derive(Clone, Copy, Debug)]
pub struct FairCandidate<'a> {
    pub run_id: RunId,
    pub application_id: ApplicationId,
    pub tenant_id: &'a str,
    pub actor_id: &'a str,
    pub service_class: ServiceClass,
    pub weight: i16,
    pub queued_at: i64,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum FairUsageKey<'a> {
    Application(ApplicationId),
    Tenant(ApplicationId, &'a str),
    Actor(ApplicationId, &'a str, &'a str),
}

impl<'a> FairCandidate<'a> {
    fn application_key(&self) -> FairUsageKey<'a> {
        FairUsageKey::Application(self.application_id)
    }

    fn tenant_key(&self) -> FairUsageKey<'a> {
        FairUsageKey::Tenant(self.application_id, self.tenant_id)
    }

    fn actor_key(&self) -> FairUsageKey<'a> {
        FairUsageKey::Actor(self.application_id, self.tenant_id, self.actor_id)
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct FairUsage {
    pub running: i32,
    pub seconds: f64,
}

impl FairUsage {
    pub fn add(&mut self, other: Self) {
        self.running += other.running;
        self.seconds += other.seconds;
    }
}

#[derive(Debug, Default)]
pub struct FairState<'a> {
    pub capacity: i32,
    pub free: i32,
    pub interactive: FairUsage,
    pub background: FairUsage,
    pub application_weights: HashMap<ApplicationId, i32>,
    pub usage: HashMap<FairUsageKey<'a>, FairUsage>,
}

pub fn choose_class(
    capacity: i32,
    free: i32,
    interactive: FairUsage,
    background: FairUsage,
    waiting: impl Iterator<Item = ServiceClass>,
) -> Option<ServiceClass> {
    use ServiceClass::{Background, Interactive};

    let mut interactive_waiting = false;
    let mut background_waiting = false;
    for class in waiting {
        match class {
            Interactive => interactive_waiting = true,
            Background => background_waiting = true,
        }
        if interactive_waiting && background_waiting {
            break;
        }
    }
    if capacity <= 1 {
        return match (interactive_waiting, background_waiting) {
            (false, false) => None,
            (false, true) => Some(Background),
            (true, false) => Some(Interactive),
            (true, true) => {
                let total = interactive.seconds + background.seconds;
                if background.seconds < BACKGROUND_SHARE * total {
                    Some(Background)
                } else {
                    Some(Interactive)
                }
            }
        };
    }
    let reserved = (f64::from(capacity) * BACKGROUND_SHARE).floor().max(1.0);
    if background_waiting && f64::from(background.running) < reserved {
        Some(Background)
    } else if interactive_waiting {
        Some(Interactive)
    } else if background_waiting && free > 1 {
        Some(Background)
    } else {
        None
    }
}

type Rank = (f64, f64, i64);

fn compare_rank(a: Rank, b: Rank) -> Ordering {
    a.0.total_cmp(&b.0)
        .then_with(|| a.1.total_cmp(&b.1))
        .then_with(|| a.2.cmp(&b.2))
}

fn least_served<'pick, 'data: 'pick>(
    candidates: impl Iterator<Item = &'pick FairCandidate<'data>>,
    usage: &HashMap<FairUsageKey<'data>, FairUsage>,
    key_of: impl Fn(&FairCandidate<'data>) -> FairUsageKey<'data>,
    weight_of: impl Fn(&FairCandidate<'data>) -> f64,
) -> Option<&'pick FairCandidate<'data>> {
    let mut seen = HashSet::new();
    candidates
        .filter_map(|candidate| {
            let key = key_of(candidate);
            // The queue is sorted, so the first member supplies the group's weight and age.
            if !seen.insert(key) {
                return None;
            }
            let used = usage.get(&key).copied().unwrap_or_default();
            let weight = weight_of(candidate);
            let rank = (
                (f64::from(used.running) + 1.0) / weight,
                used.seconds / weight,
                candidate.queued_at,
            );
            Some((rank, candidate))
        })
        .min_by(|(a, _), (b, _)| compare_rank(*a, *b))
        .map(|(_, candidate)| candidate)
}

/// Returns the fair dispatch order. Each yielded run occupies a projected slot.
pub fn pick_fair_runs<'pick, 'data: 'pick>(
    candidates: &'pick [FairCandidate<'data>],
    state: &'pick FairState<'data>,
) -> impl Iterator<Item = &'pick FairCandidate<'data>> {
    let mut queue: Vec<_> = candidates.iter().collect();
    queue.sort_by_key(|c| (c.queued_at, c.run_id.0));
    let mut usage = state.usage.clone();
    let (mut interactive, mut background) = (state.interactive, state.background);
    let mut free = state.free.min(state.capacity).max(0);

    std::iter::from_fn(move || {
        if free == 0 {
            return None;
        }
        let class = choose_class(
            state.capacity,
            free,
            interactive,
            background,
            queue.iter().map(|c| c.service_class),
        )?;
        let eligible = || queue.iter().copied().filter(|c| c.service_class == class);
        let application = least_served(eligible(), &usage, FairCandidate::application_key, |c| {
            f64::from(
                *state
                    .application_weights
                    .get(&c.application_id)
                    .unwrap_or(&1),
            )
        })?;
        let in_application =
            || eligible().filter(|c| c.application_id == application.application_id);
        let tenant = least_served(in_application(), &usage, FairCandidate::tenant_key, |c| {
            f64::from(c.weight)
        })?;
        let next = least_served(
            in_application().filter(|c| c.tenant_id == tenant.tenant_id),
            &usage,
            FairCandidate::actor_key,
            |c| f64::from(c.weight),
        )?;

        queue.retain(|c| c.run_id != next.run_id);
        for key in [next.application_key(), next.tenant_key(), next.actor_key()] {
            usage.entry(key).or_default().running += 1;
        }
        match class {
            ServiceClass::Interactive => interactive.running += 1,
            ServiceClass::Background => background.running += 1,
        }
        free -= 1;
        Some(next)
    })
}

#[cfg(test)]
mod tests;
