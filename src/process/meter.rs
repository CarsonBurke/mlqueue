//! The runner's view of an attempt's resources: periodic readings of its
//! scope, of any cgroup a descendant escaped into, and the cleanup that a
//! cgroup makes possible beyond the process group.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use crate::domain::now_ms;
use crate::process::artifacts::{
    self, OomKind, STDERR_LOG_FILE, STDOUT_LOG_FILE, StallSpec, USAGE_FILE, Usage,
};
use crate::process::cgroup::{self, Reading};

const SAMPLE_EVERY: Duration = Duration::from_millis(1000);
/// Walking `/proc` costs a few milliseconds; nested scopes live for seconds
/// at least.
const SCAN_EVERY: Duration = Duration::from_millis(2000);
/// Below this an attempt's scope counts as idle: 1% of one CPU. A hung
/// Python process (a deadlocked DataLoader, a NCCL wait) sits near zero; a
/// GPU-bound one spins a core launching kernels.
const IDLE_CPU_MILLIS: u64 = 10;
/// `nvidia-smi pmon` takes a second or two; once a minute is plenty for a
/// window measured in minutes.
const GPU_CHECK_EVERY: Duration = Duration::from_secs(60);
const GPU_CHECK_TIMEOUT: Duration = Duration::from_secs(15);
const DUMP_TIMEOUT: Duration = Duration::from_secs(20);
const DUMP_MAX_PIDS: usize = 8;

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
    stall: Option<StallSpec>,
    /// The leader: the attempt's wherever it moves.
    leader: Option<i32>,
    /// Last time the attempt used CPU, wrote output or used the GPU.
    last_active: Instant,
    output_len: u64,
    next_gpu_check: Instant,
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
            stall: None,
            leader: None,
            last_active: now,
            output_len: 0,
            next_gpu_check: now,
        }
    }

    pub fn with_leader(mut self, pid: i32) -> Self {
        self.leader = Some(pid);
        self
    }

    pub fn with_stall(mut self, stall: Option<StallSpec>) -> Self {
        self.stall = stall;
        self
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
        let output_len = [STDOUT_LOG_FILE, STDERR_LOG_FILE]
            .iter()
            .filter_map(|name| fs::metadata(dir.join(name)).ok())
            .map(|meta| meta.len())
            .sum();
        if output_len != self.output_len {
            self.output_len = output_len;
            self.last_active = now;
        }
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
        // A zombie leader's cgroup says nothing about where its work went.
        let roots: Vec<i32> = self
            .leader
            .filter(|&pid| {
                crate::process::identity::proc_stat(pid).is_some_and(|stat| !stat.zombie)
            })
            .into_iter()
            .collect();
        let escaped = cgroup::escaped_cgroups(&table, &self.cgroup, &roots);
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
        // The attempt's own scope may be gone already: emptied because the
        // command moved itself into a scope of its own, and collected. What
        // escaped is still measured.
        let Some(mut reading) = cgroup::read(&self.cgroup).or_else(|| {
            (!self.escaped.is_empty() || !self.escaped_readings.is_empty())
                .then(Reading::default)
        }) else {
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
            if rate >= IDLE_CPU_MILLIS {
                self.last_active = now;
            }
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

    /// How long the attempt has been idle, once that reaches its stall
    /// window: under 1% of a CPU, no output, and no GPU use by any of its
    /// processes. `None` while it is active or stall detection is off.
    pub fn stalled(&mut self) -> Option<Duration> {
        let spec = self.stall.as_ref()?;
        let idle = self.last_active.elapsed();
        if idle < Duration::from_millis(spec.after_ms) {
            return None;
        }
        if let Some(probe) = spec.gpu_probe.clone() {
            let now = Instant::now();
            if now >= self.next_gpu_check {
                self.next_gpu_check = now + GPU_CHECK_EVERY;
                let pids: BTreeSet<i32> = self.pids().into_iter().collect();
                if gpu_busy(&probe, &pids) {
                    self.last_active = now;
                    return None;
                }
            }
        }
        Some(idle)
    }

    /// Put every process's stack in stderr.log before the kill: py-spy for
    /// Python processes, else SIGABRT to the leader (faulthandler prints
    /// the Python stacks; native code dumps core if allowed). Returns what
    /// was done, for the result message.
    pub fn dump_stacks(&self, dir: &Path, leader: i32, log: &dyn Fn(&str)) -> String {
        use std::io::Write;
        let mut dumped = 0;
        if let Some(tool) = self.stall.as_ref().and_then(|spec| spec.dump.as_deref()) {
            let mut stderr = fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(dir.join(STDERR_LOG_FILE))
                .ok();
            let mut pids = self.pids();
            pids.sort_unstable();
            pids.dedup();
            for pid in pids.into_iter().take(DUMP_MAX_PIDS) {
                let pid_text = pid.to_string();
                match run_with_timeout(tool, &["dump", "--pid", &pid_text], DUMP_TIMEOUT) {
                    Ok((true, text)) => {
                        dumped += 1;
                        if let Some(file) = &mut stderr {
                            let _ = writeln!(file, "\n[mlq] stalled; {tool} dump --pid {pid}:\n{text}");
                        }
                    }
                    Ok((false, text)) => log(&format!(
                        "{tool} dump --pid {pid} failed: {}",
                        text.lines().last().unwrap_or("")
                    )),
                    Err(err) => log(&format!("{tool} dump --pid {pid}: {err}")),
                }
            }
        }
        if dumped > 0 {
            return format!("stacks of {dumped} processes dumped to stderr.log");
        }
        log(&format!("no stack dump attached; delivering SIGABRT to leader {leader}"));
        unsafe {
            libc::kill(leader, libc::SIGABRT);
        }
        // Let faulthandler write before the rest of the group is signalled.
        std::thread::sleep(Duration::from_secs(2));
        "no stack dumper attached; SIGABRT sent to the leader".to_string()
    }

    /// Final figures, sampled once more now.
    pub fn finish(&mut self) -> Usage {
        self.sample();
        self.usage.clone()
    }
}

/// Whether any of `pids` has GPU SM utilisation, per `nvidia-smi pmon`. A
/// probe that fails says nothing, which is read as no activity: the CPU and
/// output checks already found the attempt idle.
fn gpu_busy(probe: &str, pids: &BTreeSet<i32>) -> bool {
    match run_with_timeout(probe, &["pmon", "-c", "1", "-s", "u"], GPU_CHECK_TIMEOUT) {
        Ok((true, text)) => pmon_busy(&text, pids),
        _ => false,
    }
}

/// `# gpu pid type sm mem ...` rows; `-` is no sample, i.e. idle.
fn pmon_busy(text: &str, pids: &BTreeSet<i32>) -> bool {
    text.lines()
        .filter(|line| !line.trim_start().starts_with('#'))
        .filter_map(|line| {
            let fields: Vec<&str> = line.split_whitespace().collect();
            let pid = fields.get(1)?.parse::<i32>().ok()?;
            let sm = fields.get(3)?.parse::<u32>().ok()?;
            Some((pid, sm))
        })
        .any(|(pid, sm)| sm > 0 && pids.contains(&pid))
}

/// Run a tool with a deadline; `(succeeded, stdout and stderr)`.
fn run_with_timeout(
    program: &str,
    args: &[&str],
    timeout: Duration,
) -> std::io::Result<(bool, String)> {
    use std::io::Read;
    use std::process::{Command, Stdio};
    let mut child = Command::new(program)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    // Drain both pipes on threads so a large dump cannot block the child.
    let mut out = child.stdout.take().expect("piped");
    let mut err = child.stderr.take().expect("piped");
    let out = std::thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = out.read_to_end(&mut buf);
        buf
    });
    let err = std::thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = err.read_to_end(&mut buf);
        buf
    });
    let deadline = Instant::now() + timeout;
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break Some(status);
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            break None;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    let mut text = String::from_utf8_lossy(&out.join().unwrap_or_default()).into_owned();
    text.push_str(&String::from_utf8_lossy(&err.join().unwrap_or_default()));
    match status {
        Some(status) => Ok((status.success(), text)),
        None => Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "timed out")),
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
    fn pmon_counts_only_our_processes_with_sm_use() {
        let text = "# gpu         pid   type     sm    mem    enc    dec    command\n\
                    # Idx           #    C/G      %      %      %      %    name\n\
                    \x20   0      23371   C+G      -      -      -      -    cagents-ui\n\
                    \x20   0       4242     C      37     12      -      -    python\n\
                    \x20   0       5151     C      0      0      -      -    python\n";
        assert!(pmon_busy(text, &BTreeSet::from([4242])));
        assert!(!pmon_busy(text, &BTreeSet::from([5151, 23371])), "0 and - are idle");
        assert!(!pmon_busy(text, &BTreeSet::from([9])), "someone else's GPU use");
    }

    #[test]
    fn an_idle_attempt_stalls_only_after_its_window_and_output_resets_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut meter = Meter::new("/nonexistent.scope".into(), 1000, 0, 0).with_stall(Some(
            StallSpec {
                after_ms: 200,
                dump: None,
                gpu_probe: None,
            },
        ));
        let log = |_: &str| {};
        meter.tick(dir.path(), &log);
        assert_eq!(meter.stalled(), None);
        std::thread::sleep(Duration::from_millis(250));
        assert!(meter.stalled().is_some());
        // New output is activity.
        fs::write(dir.path().join(STDERR_LOG_FILE), "step 1\n").unwrap();
        meter.next_sample = Instant::now();
        meter.tick(dir.path(), &log);
        assert_eq!(meter.stalled(), None);
        // Without a stall window nothing ever stalls.
        let mut off = Meter::new("/nonexistent.scope".into(), 1000, 0, 0);
        std::thread::sleep(Duration::from_millis(10));
        assert_eq!(off.stalled(), None);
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
