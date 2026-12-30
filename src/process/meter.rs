//! The runner's view of an attempt's resources: periodic readings of its
//! scope, of any cgroup a descendant escaped into, and the cleanup that a
//! cgroup makes possible beyond the process group.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use crate::domain::{AttemptId, now_ms};
use crate::process::artifacts::{
    self, Contention, OomKind, STDERR_LOG_FILE, STDOUT_LOG_FILE, StallSpec, USAGE_FILE, Usage,
};
use crate::process::cgroup::{self, Files, Reading};

const SAMPLE_EVERY: Duration = Duration::from_millis(1000);
/// Nested scopes live for seconds at least.
const SCAN_EVERY: Duration = Duration::from_millis(2000);
/// How stale the attempt directory's copy of the measurements may get: what
/// a reboot costs an attempt's recorded peaks.
const CHECKPOINT_EVERY: Duration = Duration::from_secs(60);
/// Below this an attempt's scope counts as idle: 1% of one CPU. A hung
/// Python process (a deadlocked DataLoader, a NCCL wait) sits near zero; a
/// GPU-bound one spins a core launching kernels.
const IDLE_CPU_MILLIS: u64 = 10;
/// `nvidia-smi pmon` takes a second or two; once a minute is plenty for a
/// window measured in minutes.
const GPU_CHECK_EVERY: Duration = Duration::from_secs(60);
const GPU_CHECK_TIMEOUT: Duration = Duration::from_secs(15);
const DUMP_TIMEOUT: Duration = Duration::from_secs(20);
/// Across all processes: past it, the remaining ones get no py-spy dump.
const DUMP_BUDGET: Duration = Duration::from_secs(60);
const DUMP_MAX_PIDS: usize = 8;
/// The daemon rewrites its contention file every few seconds while it
/// supervises work; an older one says nothing about now.
const CONTENTION_FRESH_MS: i64 = 120_000;
const CONTENTION_CHECK_EVERY: Duration = Duration::from_secs(10);
/// I/O below this rate is a heartbeat (a metrics logger, an nvml poll, a
/// `/proc` read), not progress: a hung trainer keeps one.
const IO_ACTIVE_BYTES_PER_SEC: u64 = 64 << 10;
/// I/O is judged over this window, so slow but steady progress counts.
const IO_WINDOW: Duration = Duration::from_secs(30);

pub struct Meter {
    cgroup: String,
    /// Of the attempt's scope, and of each cgroup it escaped into.
    files: Files,
    escaped_files: BTreeMap<String, Files>,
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
    /// Last time the attempt used CPU, wrote output, did I/O or used the
    /// GPU.
    last_active: Instant,
    output_len: u64,
    /// Bytes through io.stat and every process's rchar/wchar (files, pipes
    /// and sockets): a quiet download or a job blocked on a slow disk is
    /// not hung.
    io_seen: Option<(Instant, u64)>,
    next_gpu_check: Instant,
    attempt_id: AttemptId,
    contended: bool,
    next_contention_check: Instant,
    live_usage: Option<PathBuf>,
    /// How many escaped cgroups, and how many the attempt has to itself, the
    /// attempt directory's copy lists. Both lists only grow.
    escapes_recorded: (usize, usize),
    next_checkpoint: Instant,
}

impl Meter {
    pub fn new(cgroup: String, granted_millis: u32, ramp_ms: u64, settled_oom_score_adj: i32) -> Self {
        let now = Instant::now();
        Self {
            files: Files::new(cgroup::absolute(&cgroup)),
            escaped_files: BTreeMap::new(),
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
            io_seen: None,
            next_gpu_check: now,
            attempt_id: 0,
            contended: false,
            next_contention_check: now,
            live_usage: None,
            escapes_recorded: (0, 0),
            next_checkpoint: now + CHECKPOINT_EVERY,
        }
    }

    /// Publish measurements to `path` rather than the attempt directory.
    pub fn with_live_usage(mut self, path: Option<PathBuf>) -> Self {
        self.live_usage = path;
        self
    }

    pub fn with_leader(mut self, pid: i32) -> Self {
        self.leader = Some(pid);
        self
    }

    pub fn with_stall(mut self, stall: Option<StallSpec>, attempt_id: AttemptId) -> Self {
        self.stall = stall;
        self.attempt_id = attempt_id;
        self
    }

    pub fn cgroup(&self) -> &str {
        &self.cgroup
    }

    /// When [`Self::tick`] next has something to do.
    pub fn next_sample(&self) -> Instant {
        self.next_sample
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
        self.publish(dir, log);
    }

    /// Publish the latest measurements to the runtime directory, and now and
    /// then to the attempt directory, whose copy is all that is left of an
    /// attempt lost to a reboot. That copy is also written when the escaped
    /// cgroups change, since orphan cleanup must find them, and while the
    /// live file cannot be.
    fn publish(&mut self, dir: &Path, log: &dyn Fn(&str)) {
        let live = self.live_usage.as_deref().is_some_and(|path| {
            path.parent().zip(path.file_name().and_then(|name| name.to_str())).is_some_and(
                |(parent, name)| artifacts::write_telemetry(parent, name, &self.usage).is_ok(),
            )
        });
        let escapes = (self.usage.escaped.len(), self.usage.escaped_own.len());
        let now = Instant::now();
        if live && escapes == self.escapes_recorded && now < self.next_checkpoint {
            return;
        }
        match artifacts::write_telemetry(dir, USAGE_FILE, &self.usage) {
            Ok(()) => {
                self.escapes_recorded = escapes;
                self.next_checkpoint = now + CHECKPOINT_EVERY;
            }
            Err(err) => log(&format!("writing {USAGE_FILE}: {err}")),
        }
    }

    fn scan(&mut self, log: &dyn Fn(&str)) {
        let runner = std::process::id() as i32;
        if self.escaped.is_empty()
            && !cgroup::may_have_escaped(runner, self.leader, &self.cgroup)
        {
            return;
        }
        let table = cgroup::process_table();
        let alive =
            |pid: &i32| crate::process::identity::proc_stat(*pid).is_some_and(|stat| !stat.zombie);
        // A zombie leader's cgroup says nothing about where its work went.
        let mut roots: Vec<i32> = self.leader.filter(alive).into_iter().collect();
        // Descendants already seen escaped stay roots: when their parent
        // exits they are reparented to this runner (a subreaper) and no
        // longer descend from the leader.
        roots.extend(self.escaped.values().flatten().copied().filter(alive));
        // Adopted orphans the scan never saw: the runner's children outside
        // its own cgroup (its helpers, py-spy and nvidia-smi, run inside it).
        let runner_cgroup = cgroup::process_cgroup(runner);
        roots.extend(
            table
                .iter()
                .filter(|entry| entry.ppid == runner && Some(entry.pid) != self.leader)
                .filter(|entry| Some(&entry.cgroup) != runner_cgroup.as_ref())
                .map(|entry| entry.pid),
        );
        roots.sort_unstable();
        roots.dedup();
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
            } else if path.ends_with(".scope") && !self.usage.escaped_own.contains(path) {
                self.usage.escaped_own.push(path.clone());
            }
        }
        self.escaped = escaped;
        self.close_unread();
    }

    /// Close the files of escaped cgroups no longer read: each holds several
    /// descriptors, and a sweep may open a scope per trial. What a gone cgroup
    /// last read stays in `escaped_readings`.
    fn close_unread(&mut self) {
        let (escaped, shared) = (&self.escaped, &self.escaped_shared);
        self.escaped_files.retain(|path, _| escaped.contains_key(path) && !shared.contains(path));
    }

    fn sample(&mut self) {
        // The attempt's own scope may be gone already: emptied because the
        // command moved itself into a scope of its own, and collected. What
        // escaped is still measured.
        let Some(mut reading) = cgroup::read(&mut self.files).or_else(|| {
            (!self.escaped.is_empty() || !self.escaped_readings.is_empty())
                .then(Reading::default)
        }) else {
            return;
        };
        for path in self.escaped.keys() {
            if self.escaped_shared.contains(path) {
                continue;
            }
            let files = self
                .escaped_files
                .entry(path.clone())
                .or_insert_with(|| Files::new(cgroup::absolute(path)));
            if let Some(escaped) = cgroup::read(files) {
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
        if let Some(spec) = &self.stall {
            // Judged several times within the stall window, however short.
            let window = IO_WINDOW.min(Duration::from_millis(spec.after_ms / 4));
            let since = self.io_seen.map(|(since, _)| now.duration_since(since));
            if since.is_none_or(|since| since >= window) {
                let io = reading.io_bytes
                    + self.pids().into_iter().filter_map(process_io).sum::<u64>();
                if let (Some(since), Some((_, seen))) = (since, self.io_seen) {
                    // A process exiting lowers the sum: that is activity too.
                    if io < seen || io - seen >= IO_ACTIVE_BYTES_PER_SEC * since.as_secs().max(1) {
                        self.last_active = now;
                    }
                }
                self.io_seen = Some((now, io));
            }
        }
        let u = &mut self.usage;
        u.resident = reading.resident;
        u.resident_peak = u.resident_peak.max(reading.resident);
        u.anon_peak = u.anon_peak.max(reading.anon);
        u.memory_peak = u.memory_peak.max(reading.memory_peak);
        u.cpu_usage_usec = u.cpu_usage_usec.max(reading.cpu_usage_usec);
        u.cpu_throttled_usec = u.cpu_throttled_usec.max(reading.cpu_throttled_usec);
        if let Some(wait) = reading.cpu_wait_usec {
            u.cpu_wait_usec = Some(u.cpu_wait_usec.unwrap_or(0).max(wait));
        }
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
    /// window while queued work waits for what it holds: under 1% of a
    /// CPU, no output, no I/O and no GPU use by any of its processes.
    /// `None` while it is active, uncontended, or stall detection is off.
    pub fn stalled(&mut self) -> Option<Duration> {
        let spec = self.stall.as_ref()?;
        let idle = self.last_active.elapsed();
        if idle < Duration::from_millis(spec.after_ms) {
            return None;
        }
        let now = Instant::now();
        if now >= self.next_contention_check {
            self.next_contention_check = now + CONTENTION_CHECK_EVERY;
            self.contended = spec
                .contention
                .as_deref()
                .and_then(|path| artifacts::read_artifact::<Contention>(Path::new(path)).ok().flatten())
                .is_some_and(|c| contends(&c, self.attempt_id, now_ms()));
        }
        if !self.contended {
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

    /// What a stack dump needs, taken now so it can run off the
    /// supervision loop.
    pub fn dump_plan(&self, dir: &Path, leader: i32) -> DumpPlan {
        let mut pids = self.pids();
        pids.sort_unstable();
        pids.dedup();
        DumpPlan {
            stderr: dir.join(STDERR_LOG_FILE),
            tool: self.stall.as_ref().and_then(|spec| spec.dump.clone()),
            pids,
            leader,
        }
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

/// Whether the daemon's contention file, fresh, lists the attempt.
fn contends(contention: &Contention, attempt: AttemptId, now: i64) -> bool {
    // A timestamp from the future (a clock step) is not fresh either.
    (0..=CONTENTION_FRESH_MS).contains(&now.saturating_sub(contention.at_ms))
        && contention.attempts.contains(&attempt)
}

/// What the supervision loop and a running [`dump_stacks`] tell each other.
#[derive(Default)]
pub struct DumpProgress {
    /// The dump fell back to SIGABRT, so the command ends because of it.
    pub aborted: std::sync::atomic::AtomicBool,
    /// The command has ended: there is nothing left to dump or signal.
    pub ended: std::sync::atomic::AtomicBool,
}

pub struct DumpPlan {
    stderr: std::path::PathBuf,
    tool: Option<String>,
    pids: Vec<i32>,
    leader: i32,
}

/// Put the attempt's stacks in stderr.log before the kill: py-spy for each
/// process it can attach to, within [`DUMP_BUDGET`]; if it attached to
/// none, SIGABRT to the attempt's Python processes (the leader if none
/// is), whose faulthandler prints every thread's stack. Their core limit
/// is zeroed first: a CUDA process's core runs to tens of GiB. Returns what
/// was done, for the result message. Blocks; run it off the supervision
/// loop.
pub fn dump_stacks(
    plan: DumpPlan,
    progress: &DumpProgress,
    log: &dyn Fn(&str),
) -> String {
    use std::io::Write;
    use std::sync::atomic::Ordering::SeqCst;
    let started = Instant::now();
    let mut dumped = 0;
    if let Some(tool) = plan.tool.as_deref() {
        let mut stderr = fs::OpenOptions::new().create(true).append(true).open(&plan.stderr).ok();
        for &pid in plan.pids.iter().take(DUMP_MAX_PIDS) {
            if progress.ended.load(SeqCst) {
                break;
            }
            if started.elapsed() >= DUMP_BUDGET {
                log(&format!("stack dump budget of {DUMP_BUDGET:?} spent; skipping the rest"));
                break;
            }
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
    // A dump of a command that has just ended fails too, and its PIDs may be
    // someone else's by now.
    if progress.ended.load(SeqCst) {
        return "the command ended before its stacks were dumped".to_string();
    }
    let mut targets: Vec<i32> = plan.pids.iter().copied().filter(|&pid| is_python(pid)).collect();
    if targets.is_empty() {
        targets.push(plan.leader);
    }
    log(&format!("no stack dump attached; SIGABRT to {targets:?} with cores disabled"));
    let no_core = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    progress.aborted.store(true, SeqCst);
    for &pid in &targets {
        unsafe {
            libc::prlimit(pid, libc::RLIMIT_CORE, &no_core, std::ptr::null_mut());
            libc::kill(pid, libc::SIGABRT);
        }
    }
    // Let faulthandler write before the rest of the group is signalled.
    std::thread::sleep(Duration::from_secs(2));
    format!("no stack dumper attached; SIGABRT sent to {targets:?}")
}

/// A Python interpreter, by its command name or executable.
fn is_python(pid: i32) -> bool {
    let comm = fs::read_to_string(format!("/proc/{pid}/comm")).unwrap_or_default();
    let exe = fs::read_link(format!("/proc/{pid}/exe"))
        .ok()
        .and_then(|path| path.file_name().map(|name| name.to_string_lossy().into_owned()))
        .unwrap_or_default();
    comm.trim().starts_with("python") || exe.starts_with("python")
}

/// Bytes a process has read and written through any file descriptor.
fn process_io(pid: i32) -> Option<u64> {
    let io = fs::read_to_string(format!("/proc/{pid}/io")).ok()?;
    Some(
        io.lines()
            .filter(|line| line.starts_with("rchar:") || line.starts_with("wchar:"))
            .filter_map(|line| line.split_whitespace().nth(1)?.parse::<u64>().ok())
            .sum(),
    )
}

/// Run a tool with a deadline; `(succeeded, stdout and stderr)`.
fn run_with_timeout(
    program: &str,
    args: &[&str],
    timeout: Duration,
) -> std::io::Result<(bool, String)> {
    let args: Vec<String> = args.iter().map(|arg| arg.to_string()).collect();
    let done = cgroup::run_bounded(program, &args, timeout)?;
    Ok((done.ok(), done.stdout + &done.stderr))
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
    fn a_dump_never_aborts_a_command_that_has_ended() {
        let dir = tempfile::tempdir().unwrap();
        let mut bystander = std::process::Command::new("sleep").arg("30").spawn().unwrap();
        let pid = bystander.id() as i32;
        let plan = || DumpPlan {
            stderr: dir.path().join(STDERR_LOG_FILE),
            tool: Some("false".into()),
            pids: vec![pid],
            leader: pid,
        };
        let progress = DumpProgress::default();
        progress.ended.store(true, std::sync::atomic::Ordering::SeqCst);
        dump_stacks(plan(), &progress, &|_| {});
        assert!(!progress.aborted.load(std::sync::atomic::Ordering::SeqCst));
        assert!(bystander.try_wait().unwrap().is_none());
        bystander.kill().unwrap();
        bystander.wait().unwrap();
    }

    #[test]
    fn files_of_a_gone_escaped_cgroup_are_closed() {
        let mut meter = Meter::new("/nonexistent".into(), 1000, 0, 0);
        for path in ["/kept", "/gone", "/shared"] {
            meter.escaped_files.insert(path.into(), Files::new(path.into()));
        }
        meter.escaped = BTreeMap::from([("/kept".into(), vec![1]), ("/shared".into(), vec![2])]);
        meter.escaped_shared.insert("/shared".into());
        meter.close_unread();
        assert_eq!(meter.escaped_files.keys().collect::<Vec<_>>(), ["/kept"]);
    }

    #[test]
    fn an_idle_attempt_stalls_only_after_its_window_while_contended() {
        let dir = tempfile::tempdir().unwrap();
        let contention = dir.path().join("contention.json");
        let write = |attempts: Vec<AttemptId>, at_ms: i64| {
            fs::write(&contention, serde_json::to_vec(&Contention { at_ms, attempts }).unwrap())
                .unwrap();
        };
        write(vec![], now_ms());
        let mut meter = Meter::new("/nonexistent.scope".into(), 1000, 0, 0).with_stall(
            Some(StallSpec {
                after_ms: 200,
                dump: None,
                gpu_probe: None,
                contention: Some(contention.display().to_string()),
            }),
            7,
        );
        let log = |_: &str| {};
        meter.tick(dir.path(), &log);
        assert_eq!(meter.stalled(), None);
        std::thread::sleep(Duration::from_millis(250));
        // Idle past its window, but nothing waits for what it holds.
        assert_eq!(meter.stalled(), None);
        write(vec![3, 7], now_ms());
        meter.next_contention_check = Instant::now();
        assert!(meter.stalled().is_some());
        // A stale file says nothing about now.
        write(vec![7], now_ms() - CONTENTION_FRESH_MS - 1);
        meter.next_contention_check = Instant::now();
        assert_eq!(meter.stalled(), None);
        write(vec![7], now_ms());
        meter.next_contention_check = Instant::now();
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

    /// A second's measurements must not reach the disk: across the running
    /// attempts they were most of what mlqueue wrote.
    #[test]
    fn live_usage_stays_out_of_the_attempt_directory() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = tempfile::tempdir().unwrap();
        let live = runtime.path().join("7.json");
        let durable = dir.path().join(USAGE_FILE);
        let read = |path: &Path| artifacts::read_artifact::<Usage>(path).unwrap();
        let log = |message: &str| panic!("{message}");
        let mut meter = Meter::new("/nonexistent.scope".into(), 1000, 0, 0)
            .with_live_usage(Some(live.clone()));
        meter.tick(dir.path(), &log);
        assert_eq!(read(&live), Some(meter.usage.clone()));
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);

        // An escape is recorded durably, once.
        meter.usage.escaped_own.push("/own.scope".into());
        meter.publish(dir.path(), &log);
        assert_eq!(read(&durable).unwrap().escaped_own, ["/own.scope"]);
        meter.usage.resident = 9;
        meter.publish(dir.path(), &log);
        assert_eq!(read(&live).unwrap().resident, 9);
        assert_eq!(read(&durable).unwrap().resident, 0);

        // A reboot must not cost more than the last minute.
        meter.next_checkpoint = Instant::now();
        meter.publish(dir.path(), &log);
        assert_eq!(read(&durable).unwrap().resident, 9);
        meter.usage.resident = 10;
        meter.publish(dir.path(), &log);
        assert_eq!(read(&durable).unwrap().resident, 9);

        // Without a runtime directory (a logout removes it), it stands in.
        drop(runtime);
        meter.publish(dir.path(), &log);
        assert_eq!(read(&durable).unwrap().resident, 10);
    }

    #[test]
    fn io_counts_reads_and_writes_on_every_device() {
        let text = "259:0 rbytes=4096 wbytes=1024 rios=1 wios=1 dbytes=0 dios=0\n\
                    8:0 rbytes=10 wbytes=0 rios=1 wios=0 dbytes=99 dios=1\n";
        assert_eq!(cgroup::io_stat_bytes(text), 5130);
        assert_eq!(cgroup::io_stat_bytes(""), 0);
        // This process has read its own binary at least.
        assert!(process_io(std::process::id() as i32).is_some_and(|bytes| bytes > 0));
    }

    #[test]
    fn a_run_is_starved_when_it_waited_for_cpu_not_when_it_used_it() {
        // A pool sized to its grant: all of it used, no task waiting.
        let pooled = Usage {
            cpu_granted_millis: 4000,
            wall_ms: 10_000,
            cpu_usage_usec: 40_000_000,
            cpu_wait_usec: Some(200_000),
            ..Usage::default()
        };
        assert!(!pooled.cpu_starved());
        // More runnable threads than CPUs: waited 30% of the run.
        let crowded = Usage {
            cpu_wait_usec: Some(3_000_000),
            ..pooled.clone()
        };
        assert!(crowded.cpu_starved());
        // A fractional grant's quota throttled it.
        let throttled = Usage {
            cpu_throttled_usec: 2_000_000,
            ..pooled.clone()
        };
        assert!(throttled.cpu_starved());
        // An older runner without the wait: average use against the grant.
        let legacy = Usage {
            cpu_wait_usec: None,
            cpu_usage_usec: 32_000_000,
            ..pooled.clone()
        };
        assert!(legacy.cpu_starved());
        let legacy_idle = Usage {
            cpu_usage_usec: 31_000_000,
            ..legacy.clone()
        };
        assert!(!legacy_idle.cpu_starved());
    }
}
