use std::time::Duration;

use tokio::time::Instant;

pub(super) struct Memory {
    pub limit_mib: f64,
    pub used_mib: f64,
}

pub(super) struct Policy {
    ceiling: i32,
    run_mib: f64,
    memory_target: f64,
    cpu_target: f64,
    ramp: Duration,
    open_samples: u8,
    slots: i32,
    last_increase: Option<Instant>,
}

fn headroom(memory: &[Memory], target: f64) -> f64 {
    memory
        .iter()
        .map(|m| m.limit_mib * target - m.used_mib)
        .reduce(f64::min)
        .unwrap_or_default()
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "admission rounds down to whole slots"
)]
fn available(memory: &[Memory], target: f64, run_mib: f64) -> i32 {
    (headroom(memory, target) / run_mib).max(0.0) as i32
}

impl Policy {
    pub(super) fn new(
        hard_max: i32,
        min: i32,
        run_mib: f64,
        memory_target: f64,
        cpu_target: f64,
        ramp: Duration,
        memory: &[Memory],
    ) -> Option<Self> {
        let ceiling = available(memory, memory_target, run_mib).min(hard_max);
        if ceiling < min {
            return None;
        }
        Some(Self {
            ceiling,
            run_mib,
            memory_target,
            cpu_target,
            ramp,
            open_samples: 0,
            slots: 0,
            last_increase: None,
        })
    }

    pub(super) fn close(&mut self) {
        self.open_samples = 0;
        self.slots = 0;
    }

    pub(super) fn sample(
        &mut self,
        now: Instant,
        held: i32,
        memory: &[Memory],
        cpu: Option<f64>,
    ) -> i32 {
        let Some(cpu) = cpu.filter(|cpu| *cpu < self.cpu_target) else {
            self.close();
            return 0;
        };
        let free = available(memory, self.memory_target, self.run_mib);
        if free == 0 {
            self.close();
            return 0;
        }
        if self.open_samples < 2 {
            let memory_reopen = (self.memory_target - 0.05).max(self.memory_target * 0.5);
            let cpu_reopen = (self.cpu_target - 0.05).max(self.cpu_target * 0.5);
            if cpu <= cpu_reopen && headroom(memory, memory_reopen) >= 0.0 {
                self.open_samples += 1;
            } else {
                self.open_samples = 0;
            }
            if self.open_samples < 2 {
                return 0;
            }
        }
        let allowed = held.saturating_add(free).min(self.ceiling);
        if allowed < self.slots {
            self.slots = allowed;
        } else if allowed > self.slots
            && self
                .last_increase
                .is_none_or(|last| now.duration_since(last) >= self.ramp)
        {
            self.slots = self.slots.max(held).saturating_add(1).min(allowed);
            self.last_increase = Some(now);
        }
        self.slots
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RAMP: Duration = Duration::from_secs(2);

    fn memory(used_mib: f64) -> [Memory; 1] {
        [Memory {
            limit_mib: 800.0,
            used_mib,
        }]
    }

    #[test]
    fn startup_minimum_must_fit() {
        assert!(Policy::new(4, 2, 100.0, 0.75, 0.8, RAMP, &memory(401.0)).is_none());
        assert_eq!(
            Policy::new(4, 2, 100.0, 0.75, 0.8, RAMP, &memory(400.0))
                .unwrap()
                .ceiling,
            2
        );
    }

    #[test]
    fn pressure_closes_immediately_and_capacity_ramps_up() {
        let now = Instant::now();
        let mut policy = Policy::new(4, 1, 100.0, 0.75, 0.8, RAMP, &memory(200.0)).unwrap();
        assert_eq!(policy.sample(now, 0, &memory(200.0), Some(0.5)), 0);
        assert_eq!(policy.sample(now, 0, &memory(200.0), Some(0.5)), 1);
        assert_eq!(
            policy.sample(now + RAMP / 2, 1, &memory(300.0), Some(0.5)),
            1
        );
        assert_eq!(policy.sample(now + RAMP, 1, &memory(300.0), Some(0.5)), 2);
        assert_eq!(policy.sample(now + RAMP, 2, &memory(501.0), Some(0.5)), 0);
        assert_eq!(
            policy.sample(now + RAMP * 2, 2, &memory(400.0), Some(0.8)),
            0
        );
        assert_eq!(
            policy.sample(now + RAMP * 3, 2, &memory(400.0), Some(0.77)),
            0
        );
        assert_eq!(
            policy.sample(now + RAMP * 4, 2, &memory(400.0), Some(0.5)),
            0
        );
        assert_eq!(
            policy.sample(now + RAMP * 5, 2, &memory(400.0), Some(0.5)),
            3
        );
        assert_eq!(policy.sample(now + RAMP * 6, 3, &memory(400.0), None), 0);
    }
}
