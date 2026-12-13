use std::{
    ffi::OsString,
    fs, io,
    os::unix::ffi::OsStringExt,
    path::{Path, PathBuf},
    thread,
};

use tokio::time::Instant;

use super::policy::Memory;

pub(super) struct Reader {
    proc: PathBuf,
    cgroups: Vec<PathBuf>,
}

pub(super) struct Reading {
    pub memory: Vec<Memory>,
    pub observed: Instant,
    cpu: Cpu,
}

enum Cpu {
    Cgroup(Vec<(PathBuf, f64, u64)>),
    Host { busy: u64, total: u64, cores: usize },
}

impl Reading {
    pub fn cpu_since(&self, previous: &Self) -> Option<f64> {
        let elapsed = self.observed.checked_duration_since(previous.observed)?;
        match (&self.cpu, &previous.cpu) {
            (Cpu::Cgroup(current), Cpu::Cgroup(last)) if current.len() == last.len() => {
                let mut peak: f64 = 0.0;
                for ((path, cores, usage), (prev_path, prev_cores, prev_usage)) in
                    current.iter().zip(last)
                {
                    if path != prev_path || (cores - prev_cores).abs() > f64::EPSILON {
                        return None;
                    }
                    let used = std::time::Duration::from_micros(usage.checked_sub(*prev_usage)?);
                    peak = peak.max(used.div_duration_f64(elapsed) / cores);
                }
                peak.is_finite().then_some(peak)
            }
            (
                Cpu::Host { busy, total, cores },
                Cpu::Host {
                    busy: last_busy,
                    total: last_total,
                    cores: last_cores,
                },
            ) if cores == last_cores => {
                let busy = std::time::Duration::from_nanos(busy.checked_sub(*last_busy)?);
                let total = std::time::Duration::from_nanos(total.checked_sub(*last_total)?);
                (!total.is_zero()).then(|| busy.div_duration_f64(total))
            }
            _ => None,
        }
    }
}

impl Reader {
    pub fn new(proc: &Path) -> io::Result<Self> {
        let cgroup = fs::read_to_string(proc.join("self/cgroup"))?;
        let mounts = fs::read_to_string(proc.join("self/mountinfo"))?;
        let mut cgroups = Vec::new();
        if let Some(own) = cgroup.lines().find_map(|line| line.strip_prefix("0::")) {
            for line in mounts.lines() {
                let Some((entry, kind)) = line.split_once(" - ") else {
                    continue;
                };
                if kind.split_whitespace().next() != Some("cgroup2") {
                    continue;
                }
                let mut fields = entry.split_whitespace().skip(3);
                let root = mount_path(fields.next().ok_or_else(invalid)?)?;
                let mount = mount_path(fields.next().ok_or_else(invalid)?)?;
                let Ok(relative) = Path::new(own).strip_prefix(root) else {
                    continue;
                };
                if relative
                    .components()
                    .any(|part| !matches!(part, std::path::Component::Normal(_)))
                {
                    continue;
                }
                let own = mount.join(relative);
                for directory in own.ancestors().take_while(|p| p.starts_with(&mount)) {
                    if !cgroups.iter().any(|p| p == directory) {
                        cgroups.push(directory.to_path_buf());
                    }
                }
            }
        }
        Ok(Self {
            proc: proc.to_path_buf(),
            cgroups,
        })
    }

    pub fn read(&self) -> io::Result<Reading> {
        let mut memory = Vec::new();
        let mut cpu = Vec::new();
        for directory in &self.cgroups {
            if let Some(limit) = optional(&directory.join("memory.max"))?
                && let Some(limit) = number_or_max(limit.trim())?
            {
                let used =
                    number::<u64>(fs::read_to_string(directory.join("memory.current"))?.trim())?;
                memory.push(Memory {
                    limit_mib: mib(limit),
                    used_mib: mib(used),
                });
            }
            if let Some(limit) = optional(&directory.join("cpu.max"))?
                && let Some(cores) = cpu_quota(&limit)?
            {
                let usage = fs::read_to_string(directory.join("cpu.stat"))?;
                let usage = field(&usage, "usage_usec")?;
                cpu.push((directory.clone(), cores, number::<u64>(usage)?));
            }
        }
        if memory.is_empty() {
            let meminfo = fs::read_to_string(self.proc.join("meminfo"))?;
            let total = number::<u64>(field(&meminfo, "MemTotal:")?)?;
            let available = number::<u64>(field(&meminfo, "MemAvailable:")?)?;
            if total == 0 || available > total {
                return Err(invalid());
            }
            memory.push(Memory {
                limit_mib: mib(total) * 1024.0,
                used_mib: mib(total - available) * 1024.0,
            });
        }
        let cpu = if cpu.is_empty() {
            let stat = fs::read_to_string(self.proc.join("stat"))?;
            let line = stat.lines().next().ok_or_else(invalid)?;
            let mut fields = line.split_whitespace();
            if fields.next() != Some("cpu") {
                return Err(invalid());
            }
            let mut total = 0_u64;
            let mut idle = 0;
            for index in 0..8 {
                let ticks = number::<u64>(fields.next().ok_or_else(invalid)?)?;
                total = total.checked_add(ticks).ok_or_else(invalid)?;
                if index == 3 || index == 4 {
                    idle += ticks;
                }
            }
            Cpu::Host {
                busy: total - idle,
                total,
                cores: thread::available_parallelism()?.get(),
            }
        } else {
            Cpu::Cgroup(cpu)
        };
        Ok(Reading {
            memory,
            observed: Instant::now(),
            cpu,
        })
    }
}

#[expect(
    clippy::cast_precision_loss,
    reason = "memory admission estimates are in MiB"
)]
fn mib(bytes: u64) -> f64 {
    bytes as f64 / 1_048_576.0
}

fn cpu_quota(value: &str) -> io::Result<Option<f64>> {
    let mut fields = value.split_whitespace();
    let quota = fields.next().ok_or_else(invalid)?;
    let period = number::<u64>(fields.next().ok_or_else(invalid)?)?;
    if period == 0 || fields.next().is_some() {
        return Err(invalid());
    }
    if quota == "max" {
        return Ok(None);
    }
    let quota = number::<u64>(quota)?;
    if quota == 0 {
        return Err(invalid());
    }
    Ok(Some(
        std::time::Duration::from_micros(quota)
            .div_duration_f64(std::time::Duration::from_micros(period)),
    ))
}

fn number_or_max(value: &str) -> io::Result<Option<u64>> {
    if value == "max" {
        Ok(None)
    } else {
        number(value).map(Some)
    }
}

fn field<'a>(contents: &'a str, key: &str) -> io::Result<&'a str> {
    contents
        .lines()
        .find_map(|line| {
            let mut fields = line.split_whitespace();
            (fields.next()? == key).then(|| fields.next()).flatten()
        })
        .ok_or_else(invalid)
}

fn number<T: std::str::FromStr>(value: &str) -> io::Result<T> {
    value.parse().map_err(|_| invalid())
}

fn optional(path: &Path) -> io::Result<Option<String>> {
    match fs::read_to_string(path) {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid Linux resource counters",
    )
}

fn mount_path(field: &str) -> io::Result<PathBuf> {
    let mut bytes = field.as_bytes().iter().copied();
    let mut path = Vec::with_capacity(field.len());
    while let Some(byte) = bytes.next() {
        if byte == b'\\' {
            let mut decoded = 0_u16;
            for _ in 0..3 {
                let digit = bytes
                    .next()
                    .filter(|b| (b'0'..=b'7').contains(b))
                    .ok_or_else(invalid)?;
                decoded = decoded * 8 + u16::from(digit - b'0');
            }
            path.push(u8::try_from(decoded).map_err(|_| invalid())?);
        } else {
            path.push(byte);
        }
    }
    Ok(PathBuf::from(OsString::from_vec(path)))
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Fixture(PathBuf);

    impl Fixture {
        fn new() -> Self {
            let root =
                std::env::temp_dir().join(format!("worker-admission-{}", uuid::Uuid::now_v7()));
            fs::create_dir(&root).unwrap();
            Self(root)
        }

        fn write(&self, name: &str, data: &str) {
            let path = self.0.join(name);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, data).unwrap();
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn resolves_nested_cgroup_and_checks_finite_ancestors() {
        let fixture = Fixture::new();
        fixture.write("self/cgroup", "0::/slice/worker\n");
        let mount = fixture.0.join("v2 mount");
        let mount = mount.to_string_lossy().replace(' ', "\\040");
        fixture.write(
            "self/mountinfo",
            &format!("23 2 0:29 /slice {mount} rw - cgroup2 none rw\n"),
        );
        fixture.write("v2 mount/worker/memory.max", "max\n");
        fixture.write("v2 mount/memory.max", "8388608\n");
        fixture.write("v2 mount/memory.current", "2097152\n");
        fixture.write("v2 mount/worker/cpu.max", "max 100000\n");
        fixture.write("v2 mount/cpu.max", "50000 100000\n");
        fixture.write("v2 mount/cpu.stat", "usage_usec 321\nuser_usec 100\n");
        let reader = Reader::new(&fixture.0).unwrap();
        let first = reader.read().unwrap();
        let mut second = reader.read().unwrap();
        assert_eq!(first.memory.len(), 1);
        assert!((first.memory[0].limit_mib - 8.0).abs() < f64::EPSILON);
        assert!((first.memory[0].used_mib - 2.0).abs() < f64::EPSILON);
        fixture.write("v2 mount/cpu.stat", "usage_usec 250321\n");
        second.cpu = reader.read().unwrap().cpu;
        second.observed = first.observed + std::time::Duration::from_secs(1);
        assert!((second.cpu_since(&first).unwrap() - 0.5).abs() < f64::EPSILON);
    }

    #[test]
    fn falls_back_to_host_and_rejects_malformed_counters() {
        let fixture = Fixture::new();
        fixture.write("self/cgroup", "0::/\n");
        fixture.write("self/mountinfo", "");
        fixture.write("meminfo", "MemTotal: 8192 kB\nMemAvailable: 6144 kB\n");
        fixture.write("stat", "cpu 1 2 3 4 5 6 7 8 9 10\n");
        let reader = Reader::new(&fixture.0).unwrap();
        let first = reader.read().unwrap();
        fixture.write("stat", "cpu 4 2 3 7 5 6 7 8 9 10\n");
        let second = reader.read().unwrap();
        assert!((first.memory[0].used_mib - 2.0).abs() < f64::EPSILON);
        assert!((second.cpu_since(&first).unwrap() - 0.5).abs() < f64::EPSILON);
        assert!(cpu_quota("max 0").is_err());
        assert!(number_or_max("unknown").is_err());
    }
}
