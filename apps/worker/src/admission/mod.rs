#[cfg(any(target_os = "linux", test))]
mod linux;
#[cfg(any(target_os = "linux", test))]
mod policy;

use std::{env, time::Duration};

use chrono::{DateTime, Utc};
use thiserror::Error;
use tokio::{sync::watch, time::Instant};

#[cfg(any(target_os = "linux", test))]
use crate::setting;

#[derive(Debug, Error)]
pub(crate) enum AdmissionError {
    #[error("invalid worker admission setting {0}")]
    Setting(&'static str),
    #[cfg(not(target_os = "linux"))]
    #[error("resource worker admission requires Linux")]
    Unsupported,
    #[cfg(any(target_os = "linux", test))]
    #[error("could not read Linux worker resource limits")]
    Read,
    #[cfg(any(target_os = "linux", test))]
    #[error("worker memory budget cannot accommodate WORKER_MIN_SLOTS")]
    MemoryBudget,
}

#[derive(Clone, Copy)]
pub(super) struct Sample {
    slots: i32,
    observed: Instant,
    sampled_at: DateTime<Utc>,
}

impl Sample {
    pub(super) fn slots(self, now: Instant, max_age: Duration) -> i32 {
        if now.duration_since(self.observed) < max_age {
            self.slots
        } else {
            0
        }
    }

    pub(super) fn registration(
        self,
        max_age: Duration,
    ) -> patina_store::execution::WorkerAdmission {
        patina_store::execution::WorkerAdmission {
            slots: self.slots(Instant::now(), max_age),
            sampled_at: self.sampled_at,
            max_age_ms: i64::try_from(max_age.as_millis()).unwrap_or(i64::MAX),
        }
    }
}

#[derive(Clone)]
pub(super) struct Published {
    pub sample_period: Duration,
    pub sample: watch::Receiver<Sample>,
}

impl Published {
    pub(super) fn max_age(&self) -> Duration {
        self.sample_period * 2
    }
}

pub(crate) struct ResourceAdmission {
    #[cfg(not(any(target_os = "linux", test)))]
    unavailable: std::convert::Infallible,
    #[cfg(any(target_os = "linux", test))]
    reader: linux::Reader,
    #[cfg(any(target_os = "linux", test))]
    initial: linux::Reading,
    #[cfg(any(target_os = "linux", test))]
    policy: policy::Policy,
    #[cfg(any(target_os = "linux", test))]
    sample_period: Duration,
}

impl ResourceAdmission {
    pub(crate) fn from_env(hard_max: i32) -> Result<Option<Self>, AdmissionError> {
        const MODE: &str = "WORKER_ADMISSION_MODE";
        match env::var(MODE).as_deref() {
            Err(env::VarError::NotPresent) | Ok("fixed") => Ok(None),
            Ok("resource") => Self::resource(hard_max).map(Some),
            _ => Err(AdmissionError::Setting(MODE)),
        }
    }

    #[cfg(not(any(target_os = "linux", test)))]
    fn resource(_: i32) -> Result<Self, AdmissionError> {
        Err(AdmissionError::Unsupported)
    }

    #[cfg(any(target_os = "linux", test))]
    fn resource(hard_max: i32) -> Result<Self, AdmissionError> {
        const RUN_MEMORY: &str = "WORKER_RUN_MEMORY_MIB";
        #[cfg(not(target_os = "linux"))]
        if cfg!(not(target_os = "linux")) {
            return Err(AdmissionError::Unsupported);
        }
        let run_mib = env::var(RUN_MEMORY)
            .ok()
            .and_then(|value| value.parse::<u32>().ok())
            .filter(|value| *value > 0)
            .ok_or(AdmissionError::Setting(RUN_MEMORY))?;
        let min = integer("WORKER_MIN_SLOTS", 1, hard_max)?;
        let memory_target = fraction("WORKER_MEMORY_TARGET", 0.75)?;
        let cpu_target = fraction("WORKER_CPU_TARGET", 0.80)?;
        let sample_period = period("WORKER_ADMISSION_SAMPLE_MS", 1_000)?;
        let ramp = period("WORKER_ADMISSION_RAMP_MS", 2_000)?;
        let reader =
            linux::Reader::new(std::path::Path::new("/proc")).map_err(|_| AdmissionError::Read)?;
        let initial = reader.read().map_err(|_| AdmissionError::Read)?;
        let policy = policy::Policy::new(
            hard_max,
            min,
            f64::from(run_mib),
            memory_target,
            cpu_target,
            ramp,
            &initial.memory,
        )
        .ok_or(AdmissionError::MemoryBudget)?;
        Ok(Self {
            reader,
            initial,
            policy,
            sample_period,
        })
    }

    #[cfg(not(any(target_os = "linux", test)))]
    pub(super) fn spawn(
        self,
        _: std::sync::Arc<tokio::sync::Semaphore>,
        _: i32,
    ) -> (Published, tokio::task::JoinHandle<()>) {
        match self.unavailable {}
    }

    #[cfg(any(target_os = "linux", test))]
    pub(super) fn spawn(
        self,
        permits: std::sync::Arc<tokio::sync::Semaphore>,
        hard_max: i32,
    ) -> (Published, tokio::task::JoinHandle<()>) {
        let Self {
            reader,
            initial,
            mut policy,
            sample_period,
        } = self;
        let now = Instant::now();
        let (sender, sample) = watch::channel(Sample {
            slots: 0,
            observed: now,
            sampled_at: Utc::now(),
        });
        let task = tokio::spawn(async move {
            let mut previous = Some(initial);
            let mut interval = tokio::time::interval_at(now + sample_period, sample_period);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let reader = std::sync::Arc::new(reader);
            loop {
                tokio::select! {
                    () = sender.closed() => return,
                    _ = interval.tick() => {}
                }
                let reader = std::sync::Arc::clone(&reader);
                let held = hard_max - i32::try_from(permits.available_permits()).unwrap_or(0);
                let Ok(Ok(reading)) = tokio::task::spawn_blocking(move || reader.read()).await
                else {
                    previous = None;
                    policy.close();
                    sender.send_modify(|sample| sample.slots = 0);
                    tracing::debug!(reason = "resource", "worker resource sample unavailable");
                    continue;
                };
                let cpu = previous.as_ref().and_then(|last| reading.cpu_since(last));
                let observed = reading.observed;
                let slots = policy.sample(observed, held, &reading.memory, cpu);
                previous = Some(reading);
                if sender
                    .send(Sample {
                        slots,
                        observed,
                        sampled_at: Utc::now(),
                    })
                    .is_err()
                {
                    return;
                }
                tracing::debug!(
                    slots_in_use = held,
                    admission_slots = slots,
                    "worker resource admission sampled"
                );
            }
        });
        (
            Published {
                sample_period,
                sample,
            },
            task,
        )
    }
}

#[cfg(any(target_os = "linux", test))]
fn integer(name: &'static str, default: i32, max: i32) -> Result<i32, AdmissionError> {
    setting(name, default, 1, max).map_err(|_| AdmissionError::Setting(name))
}

#[cfg(any(target_os = "linux", test))]
fn period(name: &'static str, default: i32) -> Result<Duration, AdmissionError> {
    integer(name, default, i32::MAX).map(|ms| Duration::from_millis(u64::from(ms.unsigned_abs())))
}

#[cfg(any(target_os = "linux", test))]
fn fraction(name: &'static str, default: f64) -> Result<f64, AdmissionError> {
    match env::var(name) {
        Err(env::VarError::NotPresent) => Ok(default),
        Ok(value) => value
            .parse::<f64>()
            .ok()
            .filter(|value| *value > 0.0 && *value <= 1.0)
            .ok_or(AdmissionError::Setting(name)),
        Err(env::VarError::NotUnicode(_)) => Err(AdmissionError::Setting(name)),
    }
}

#[cfg(test)]
#[test]
fn stale_sample_admits_nothing() {
    let now = Instant::now();
    let sample = Sample {
        slots: 3,
        observed: now,
        sampled_at: Utc::now(),
    };
    let max_age = Duration::from_secs(2);
    assert_eq!(sample.slots(now, max_age), 3);
    assert_eq!(sample.slots(now + max_age, max_age), 0);
}

#[cfg(all(test, not(target_os = "linux")))]
#[test]
fn resource_mode_requires_linux() {
    assert!(matches!(
        ResourceAdmission::resource(4),
        Err(AdmissionError::Unsupported)
    ));
}
