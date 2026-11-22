//! The runner's view of an attempt's resources: periodic readings of its
//! scope, of any cgroup a descendant escaped into, and the cleanup that a
//! cgroup makes possible beyond the process group.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use crate::domain::now_ms;
use crate::process::artifacts::{self, OomKind, USAGE_FILE, Usage};
use crate::process::cgroup::{self, Reading};

const SAMPLE_EVERY: Duration = Duration::from_millis(1000);
/// Walking `/proc` costs a few milliseconds; nested scopes live for seconds
/// at least.
const SCAN_EVERY: Duration = Duration::from_millis(2000);

pub struct Meter {
    cgroup: String,
    started: Instant,
    granted_millis: u32,
    ramp: Duration,
    settled_oom_score_adj: i32,
    settled: bool,
    next_sample: Instant,
    next_scan: Instant,
    last_cpu: Option<(Instant, u64)>,
    usage: Usage,
    /// Escaped cgroups and the descendant PIDs last seen in each.
    escaped: BTreeMap<String, Vec<i32>>,
    /// Last reading of each escaped cgroup the job has to itself. Kept after
    /// the cgroup goes away, so its cumulative counters stay counted.
    escaped_readings: BTreeMap<String, Reading>,
    /// Escaped cgroups shared with processes that are not the job's: only
    /// the job's own processes' resident memory is charged.
    escaped_shared: BTreeSet<String>,
    shared_resident: u64,
}

impl Meter {
    pub fn new(cgroup: String, granted_millis: u32, ramp_ms: u64, settled_oom_score_adj: i32) -> Self {
        let now = Instant::now();
        Self {
            cgroup,
            started: now,
            granted_millis,
            ramp: Duration::from_millis(ramp_ms),
            settled_oom_score_adj,
            settled: false,
            next_sample: now,
            next_scan: now,
            last_cpu: None,
            usage: Usage {
                cpu_granted_millis: granted_millis,
                ..Usage::default()
            },
            escaped: BTreeMap::new(),
            escaped_readings: BTreeMap::new(),
            escaped_shared: BTreeSet::new(),
            shared_resident: 0,
        }
    }

    pub fn cgroup(&self) -> &str {
        &self.cgroup
    }

    /// Sample if one is due, and lower the OOM priority once past the ramp.
    pub fn tick(&mut self, dir: &Path, log: &dyn Fn(&str)) {
        let now = Instant::now();
        if now < self.next_sample {
            return;
        }
        self.next_sample = now + SAMPLE_EVERY;
        if now >= self.next_scan {
            self.next_scan = now + SCAN_EVERY;
            self.scan(log);
        }
        self.sample();
        if !self.settled && self.started.elapsed() >= self.ramp {
            self.settled = true;
            for pid in self.pids() {
                let _ = fs::write(
                    format!("/proc/{pid}/oom_score_adj"),
                    self.settled_oom_score_adj.to_string(),
                );
            }
        }
        if let Err(err) = artifacts::write_telemetry(dir, USAGE_FILE, &self.usage) {
            log(&format!("writing {USAGE_FILE}: {err}"));
        }
    }

    fn scan(&mut self, log: &dyn Fn(&str)) {
        let table = cgroup::process_table();
        let escaped = cgroup::escaped_cgroups(&table, &self.cgroup);
        let ours: BTreeSet<i32> = escaped.values().flatten().copied().collect();
        self.escaped_shared.clear();
        self.shared_resident = 0;
        for (path, pids) in &escaped {
            if !self.escaped.contains_key(path) && !self.usage.escaped.contains(path) {
                log(&format!(
                    "descendants {pids:?} escaped the attempt scope into {path}; \
                     charging that cgroup to this attempt"
                ));
                self.usage.escaped.push(path.clone());
            }
            let shared = table
                .iter()
                .any(|entry| &entry.cgroup == path && !ours.contains(&entry.pid));
            if shared {
                self.escaped_shared.insert(path.clone());
                self.shared_resident += pids.iter().map(|&pid| process_resident(pid)).sum::<u64>();
            }
        }
        self.escaped = escaped;
    }

    fn sample(&mut self) {
        let Some(mut reading) = cgroup::read(&self.cgroup) else {
            return;
        };
        for path in self.escaped.keys() {
            if self.escaped_shared.contains(path) {
                continue;
            }
            if let Some(escaped) = cgroup::read(path) {
                self.escaped_readings.insert(path.clone(), escaped);
            }
        }
        for escaped in self.escaped_readings.values() {
            reading.absorb(escaped);
        }
        // Gone cgroups hold no memory now; their counters still count.
        let gone_resident: u64 = self
            .escaped_readings
            .iter()
            .filter(|(path, _)| !self.escaped.contains_key(*path))
            .map(|(_, r)| r.resident)
            .sum();
        reading.resident = reading.resident.saturating_sub(gone_resident) + self.shared_resident;

        let now = Instant::now();
        if let Some((at, cpu)) = self.last_cpu {
            let window = now.duration_since(at).as_micros().max(1) as u64;
            let rate = reading.cpu_usage_usec.saturating_sub(cpu) * 1000 / window;
            self.usage.cpu_peak_millis = self.usage.cpu_peak_millis.max(rate as u32);
        }
        self.last_cpu = Some((now, reading.cpu_usage_usec));
        let u = &mut self.usage;
        u.resident = reading.resident;
        u.resident_peak = u.resident_peak.max(reading.resident);
        u.anon_peak = u.anon_peak.max(reading.anon);
        u.memory_peak = u.memory_peak.max(reading.memory_peak);
        u.cpu_usage_usec = u.cpu_usage_usec.max(reading.cpu_usage_usec);
        u.cpu_throttled_usec = u.cpu_throttled_usec.max(reading.cpu_throttled_usec);
        u.high_events = u.high_events.max(reading.high_events);
        u.max_events = u.max_events.max(reading.max_events);
        u.oom_kills = u.oom_kills.max(reading.oom_kills);
        u.own_limit_ooms = u.own_limit_ooms.max(reading.own_limit_ooms);
        u.wall_ms = self.started.elapsed().as_millis() as u64;
        u.sampled_at = now_ms();
        u.cpu_granted_millis = self.granted_millis;
    }

    /// The attempt's processes outside its process group's reach: the
    /// scope's members and the escaped descendants.
    fn pids(&self) -> Vec<i32> {
        let mut pids = cgroup::procs(&self.cgroup);
        for (path, escaped) in &self.escaped {
            // Re-verify: a PID seen in an escaped cgroup may have exited and
            // been reused since the scan.
            pids.extend(
                escaped
                    .iter()
                    .filter(|&&pid| cgroup::process_cgroup(pid).as_deref() == Some(path)),
            );
        }
        pids
    }

    /// Whether any of the attempt's processes is left.
    pub fn populated(&self) -> bool {
        cgroup::populated(&self.cgroup) || !self.pids().is_empty()
    }

    /// Signal every process of the attempt, including members that left its
    /// process group. With SIGKILL, the scope is killed through
    /// `cgroup.kill`, which also catches processes forked mid-signal.
    pub fn signal_all(&self, signal: i32) {
        if signal == libc::SIGKILL {
            cgroup::kill(&self.cgroup);
        }
        for pid in self.pids() {
            unsafe {
                libc::kill(pid, signal);
            }
        }
    }

    /// Final figures, sampled once more now.
    pub fn finish(&mut self) -> Usage {
        self.sample();
        self.usage.clone()
    }
}

/// Resident memory of one process: anonymous plus shared memory pages.
fn process_resident(pid: i32) -> u64 {
    let Ok(status) = fs::read_to_string(format!("/proc/{pid}/status")) else {
        return 0;
    };
    status
        .lines()
        .filter(|line| line.starts_with("RssAnon:") || line.starts_with("RssShmem:"))
        .filter_map(|line| line.split_whitespace().nth(1)?.parse::<u64>().ok())
        .sum::<u64>()
        * 1024
}

/// How a failed attempt ran out of memory, if it did.
pub fn classify_oom(usage: &Usage, stderr_tail: &str) -> Option<OomKind> {
    if usage.own_limit_ooms > 0 && usage.oom_kills > 0 {
        return Some(OomKind::OwnCap);
    }
    if usage.oom_kills > 0 {
        return Some(OomKind::External);
    }
    const CUDA: &[&str] = &[
        "CUDA out of memory",
        "torch.OutOfMemoryError",
        "torch.cuda.OutOfMemoryError",
        "CUDA_ERROR_OUT_OF_MEMORY",
        "cudaErrorMemoryAllocation",
        "RESOURCE_EXHAUSTED: Out of memory",
    ];
    CUDA.iter()
        .any(|needle| stderr_tail.contains(needle))
        .then_some(OomKind::Cuda)
}

/// The last `max` bytes of a log, lossily decoded.
pub fn log_tail(path: &Path, max: u64) -> String {
    use std::io::{Read, Seek, SeekFrom};
    let Ok(mut file) = fs::File::open(path) else {
        return String::new();
    };
    let len = file.metadata().map_or(0, |m| m.len());
    let _ = file.seek(SeekFrom::Start(len.saturating_sub(max)));
    let mut buf = Vec::new();
    let _ = file.take(max).read_to_end(&mut buf);
    String::from_utf8_lossy(&buf).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oom_kinds_tell_the_jobs_own_cap_from_everyone_elses() {
        let mut usage = Usage::default();
        assert_eq!(classify_oom(&usage, ""), None);
        // A kill with no local `oom` event: the slice or host ran out.
        usage.oom_kills = 1;
        assert_eq!(classify_oom(&usage, ""), Some(OomKind::External));
        // memory.events.local `oom`: its own MemoryMax.
        usage.own_limit_ooms = 1;
        assert_eq!(classify_oom(&usage, ""), Some(OomKind::OwnCap));
        // Reaching the cap and reclaiming successfully is not an OOM.
        let reclaimed = Usage {
            max_events: 40,
            ..Usage::default()
        };
        assert_eq!(classify_oom(&reclaimed, ""), None);
        let tail = "torch.OutOfMemoryError: CUDA out of memory. Tried to allocate 2.00 GiB";
        assert_eq!(classify_oom(&Usage::default(), tail), Some(OomKind::Cuda));
    }

    #[test]
    fn cpu_saturation_is_average_use_against_the_grant() {
        let usage = Usage {
            cpu_granted_millis: 4000,
            wall_ms: 10_000,
            cpu_usage_usec: 32_000_000,
            ..Usage::default()
        };
        assert!(usage.cpu_saturated());
        let idle = Usage {
            cpu_usage_usec: 31_000_000,
            ..usage.clone()
        };
        assert!(!idle.cpu_saturated());
    }
}
