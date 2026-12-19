use std::{sync::Arc, time::Duration};

use tokio::{
    sync::MutexGuard,
    time::{Instant, sleep, timeout_at},
};
use uuid::Uuid;

use super::{CreateError, Lease, Leases, Reservations};
use crate::{
    backend::{BoxShape, BoxSpec, RunningBox},
    config::Limits,
};

#[derive(Clone, Copy)]
pub(super) struct Usage {
    pub slots: usize,
    pub cpu_millis: u32,
    pub memory_mib: u32,
}

impl Usage {
    fn fits(self, limits: &Limits, shape: &BoxShape) -> bool {
        self.slots < limits.slots
            && shape.cpu_millis <= limits.cpu_millis.saturating_sub(self.cpu_millis)
            && shape.memory_mib <= limits.memory_mib.saturating_sub(self.memory_mib)
    }
}

enum State {
    Filling,
    Waiting(RunningBox),
    Retiring,
    Quarantined(u64),
}

impl State {
    fn ready(&self) -> bool {
        matches!(self, Self::Waiting(runner) if !runner.exited.is_cancelled())
    }
}

struct Slot {
    name: String,
    shape: BoxShape,
    state: State,
}

#[derive(Default)]
pub(super) struct WarmPool {
    slots: Vec<Slot>,
    target: Option<BoxShape>,
    generation: u64,
    refill: bool,
}

impl WarmPool {
    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    pub fn has_name(&self, name: &str) -> bool {
        self.slots.iter().any(|slot| slot.name == name)
    }

    pub fn waiting(&self) -> usize {
        self.slots.iter().filter(|slot| slot.state.ready()).count()
    }

    pub fn filling(&self) -> usize {
        self.slots
            .iter()
            .filter(|slot| matches!(slot.state, State::Filling))
            .count()
    }

    pub fn quarantined(&self) -> usize {
        self.slots
            .iter()
            .filter(|slot| matches!(slot.state, State::Quarantined(_)))
            .count()
    }

    pub fn charged(&self, mut usage: Usage, all: bool) -> Usage {
        for slot in &self.slots {
            if all || !slot.state.ready() {
                usage.slots += 1;
                usage.cpu_millis = usage.cpu_millis.saturating_add(slot.shape.cpu_millis);
                usage.memory_mib = usage.memory_mib.saturating_add(slot.shape.memory_mib);
            }
        }
        usage
    }

    fn requested(&mut self, shape: &BoxShape) -> u64 {
        self.generation += 1;
        self.refill = false;
        if self.target.as_ref() != Some(shape) {
            self.target = Some(shape.clone());
        }
        self.retire_stale();
        self.generation
    }

    fn retire_stale(&mut self) {
        for slot in &mut self.slots {
            if let State::Waiting(runner) = &slot.state {
                let current = self.target.as_ref() == Some(&slot.shape);
                if current && runner.exited.is_cancelled() {
                    self.refill = false;
                }
                if !current || runner.exited.is_cancelled() {
                    slot.state = State::Retiring;
                }
            }
        }
    }

    fn take(&mut self, shape: &BoxShape) -> Option<(String, RunningBox)> {
        let index = self
            .slots
            .iter()
            .position(|slot| slot.shape == *shape && slot.state.ready())?;
        let Slot { name, state, .. } = self.slots.swap_remove(index);
        let State::Waiting(runner) = state else {
            return None;
        };
        Some((name, runner))
    }

    fn reclaimable(&self) -> bool {
        self.slots.iter().any(|slot| match slot.state {
            State::Filling | State::Retiring => true,
            State::Waiting(_) => !slot.state.ready(),
            State::Quarantined(last) => last < self.generation,
        })
    }
}

enum Work {
    Remove { name: String, generation: u64 },
    Fill { spec: BoxSpec, generation: u64 },
}

type Admission<'a> = (
    MutexGuard<'a, Reservations>,
    Option<(String, RunningBox)>,
    u64,
);

pub(super) enum BoxCleanup {
    Remove,
    QuarantineWarm,
}

impl Leases {
    pub async fn advertise_shape(&self, digest: &str, cpu_millis: u32, memory_mib: u32) {
        if self.limits.warm_slots == 0 {
            return;
        }
        let Some(shape) = self.box_shape(digest, cpu_millis, memory_mib) else {
            return;
        };
        let mut reservations = self.reservations.lock().await;
        let warm = &mut reservations.warm;
        // Repeated probes must not restart failed fills or interfere with a lease.
        if warm.target.as_ref() != Some(&shape) {
            warm.requested(&shape);
            warm.refill = true;
            self.warm_changed.notify_one();
        }
    }

    pub(super) async fn reserve(
        &self,
        shape: &BoxShape,
        id: Uuid,
        name: &str,
        deadline: Instant,
        allow_warm: bool,
    ) -> Result<Admission<'_>, CreateError> {
        let mut generation = None;
        loop {
            let change = self.capacity_changed.notified();
            tokio::pin!(change);
            let _ = change.as_mut().enable();
            let mut reservations = self.reservations.lock().await;
            if self.stopping.is_cancelled()
                || reservations.leases.contains_key(&id)
                || reservations.name_in_use(name)
            {
                return Err(CreateError::Unavailable);
            }
            if Instant::now() >= deadline {
                return Err(CreateError::Revoked);
            }
            let revision = *generation.get_or_insert_with(|| {
                if self.limits.warm_slots == 0 {
                    return 0;
                }
                let revision = if allow_warm {
                    reservations.warm.requested(shape)
                } else {
                    reservations.warm.generation
                };
                self.warm_changed.notify_one();
                revision
            });
            let usage = reservations.usage();
            if allow_warm
                && reservations
                    .warm
                    .charged(usage, false)
                    .fits(&self.limits, shape)
                && let Some(ready) = reservations.warm.take(shape)
            {
                return Ok((reservations, Some(ready), revision));
            }
            if reservations
                .warm
                .charged(usage, true)
                .fits(&self.limits, shape)
            {
                return Ok((reservations, None, revision));
            }
            if !allow_warm && usage.fits(&self.limits, shape) {
                reservations.warm.refill = false;
                if let Some(slot) = reservations
                    .warm
                    .slots
                    .iter_mut()
                    .find(|slot| slot.state.ready())
                {
                    slot.state = State::Retiring;
                    self.warm_changed.notify_one();
                }
            }
            if !reservations.warm.reclaimable() {
                return Err(CreateError::Capacity);
            }
            drop(reservations);
            timeout_at(deadline, change)
                .await
                .map_err(|_| CreateError::Revoked)?;
        }
    }

    pub(super) async fn warm_after(&self, generation: u64) {
        if generation != 0 {
            let mut reservations = self.reservations.lock().await;
            if reservations.warm.generation == generation {
                reservations.warm.refill = true;
                self.warm_changed.notify_one();
            }
        }
    }

    pub(super) async fn provide_box(
        &self,
        lease: &Lease,
        waiting: Option<RunningBox>,
    ) -> Result<RunningBox, BoxCleanup> {
        if let Some(session_box) = &lease.session_box {
            return self
                .provide_session_box(lease, session_box)
                .await
                .map_err(|_| BoxCleanup::Remove);
        }
        let started = Instant::now();
        let warm = waiting.is_some();
        let result = self.obtain_box(lease, waiting).await;
        let source = match (warm, &result) {
            (false, _) => "cold",
            (true, Ok((_, true))) => "warm",
            (true, _) => "warm_fallback",
        };
        tracing::info!(
            lease_id = %lease.created.identity.lease_id,
            source,
            outcome = if result.is_ok() { "ready" } else { "failed" },
            duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            "box provided"
        );
        result.map(|(running, _)| running)
    }

    async fn obtain_box(
        &self,
        lease: &Lease,
        waiting: Option<RunningBox>,
    ) -> Result<(RunningBox, bool), BoxCleanup> {
        if lease.is_revoked() {
            return Err(BoxCleanup::Remove);
        }
        if let Some(runner) = waiting {
            if !runner.exited.is_cancelled()
                && self.backend.promote(&lease.spec).await.is_ok()
                && !runner.exited.is_cancelled()
            {
                return Ok((runner, true));
            }
            self.backend
                .remove(&lease.spec.name)
                .await
                .map_err(|_| BoxCleanup::QuarantineWarm)?;
            // Retain the charge until the old sandbox is verified gone.
            if !lease.is_live() {
                return Err(BoxCleanup::Remove);
            }
        }
        self.backend
            .create(&lease.spec)
            .await
            .map(|running| (running, false))
            .map_err(|_| BoxCleanup::Remove)
    }

    pub(super) async fn quarantine_waiter(&self, lease: &Lease, generation: u64) {
        let mut reservations = self.reservations.lock().await;
        reservations.leases.remove(&lease.created.identity.lease_id);
        reservations.cpu_millis -= lease.spec.shape.cpu_millis;
        reservations.memory_mib -= lease.spec.shape.memory_mib;
        reservations.warm.slots.push(Slot {
            name: lease.spec.name.clone(),
            shape: lease.spec.shape.clone(),
            state: State::Quarantined(generation),
        });
        tracing::warn!("waiting sandbox quarantined");
        self.warm_changed.notify_one();
        self.capacity_changed.notify_waiters();
    }

    pub(super) async fn maintain_warm(self: Arc<Self>) {
        while !self.stopping.is_cancelled() {
            match self.next_warm_work().await {
                Some(Work::Fill { spec, generation }) => self.fill_warm(&spec, generation).await,
                Some(Work::Remove { name, generation }) => {
                    self.remove_warm(&name, generation).await;
                }
                None => {
                    tokio::select! {
                        () = self.stopping.cancelled() => break,
                        () = self.warm_changed.notified() => {}
                        () = sleep(Duration::from_secs(1)) => {}
                    }
                }
            }
        }
    }

    pub(super) async fn shutdown_warm(&self) {
        let names: Vec<_> = self
            .reservations
            .lock()
            .await
            .warm
            .slots
            .iter()
            .map(|slot| slot.name.clone())
            .collect();
        for name in names {
            self.remove_warm(&name, u64::MAX).await;
        }
    }

    async fn next_warm_work(&self) -> Option<Work> {
        let mut reservations = self.reservations.lock().await;
        let generation = reservations.warm.generation;
        reservations.warm.retire_stale();
        if let Some(slot) = reservations
            .warm
            .slots
            .iter()
            .find(|slot| match slot.state {
                State::Retiring => true,
                State::Quarantined(last) => last < generation,
                _ => false,
            })
        {
            return Some(Work::Remove {
                name: slot.name.clone(),
                generation,
            });
        }
        let shape = reservations.warm.target.as_ref()?;
        if !reservations.warm.refill
            || reservations.warm.waiting() >= self.limits.warm_slots
            || !reservations
                .warm
                .charged(reservations.usage(), true)
                .fits(&self.limits, shape)
        {
            return None;
        }
        let name = format!("{}{}", self.prefix, Uuid::now_v7());
        if reservations.name_in_use(&name) {
            reservations.warm.refill = false;
            return None;
        }
        let shape = shape.clone();
        reservations.warm.slots.push(Slot {
            name: name.clone(),
            shape: shape.clone(),
            state: State::Filling,
        });
        Some(Work::Fill {
            spec: BoxSpec {
                name,
                shape,
                network_hosts: Vec::new(),
            },
            generation,
        })
    }

    async fn fill_warm(&self, spec: &BoxSpec, generation: u64) {
        let built = self.backend.prewarm(spec).await;
        let mut reservations = self.reservations.lock().await;
        let pool = &mut reservations.warm;
        if !built
            .as_ref()
            .is_ok_and(|runner| !runner.exited.is_cancelled())
            && pool.generation == generation
        {
            // A failed speculative fill is retried only after another lease request.
            pool.refill = false;
        }
        let current = pool.target.as_ref() == Some(&spec.shape) && !self.stopping.is_cancelled();
        if let Some(slot) = pool.slots.iter_mut().find(|slot| slot.name == spec.name) {
            slot.state = match built {
                Ok(runner) if current && !runner.exited.is_cancelled() => State::Waiting(runner),
                _ => State::Retiring,
            };
        }
        self.capacity_changed.notify_waiters();
    }

    async fn remove_warm(&self, name: &str, generation: u64) {
        let removed = self.backend.remove(name).await.is_ok();
        let mut reservations = self.reservations.lock().await;
        let slots = &mut reservations.warm.slots;
        if let Some(index) = slots.iter().position(|slot| slot.name == name) {
            if removed {
                slots.swap_remove(index);
            } else {
                slots[index].state = State::Quarantined(generation);
                tracing::warn!("waiting sandbox quarantined");
            }
        }
        self.capacity_changed.notify_waiters();
    }
}
