//! Kernel readings and systemd scopes for controlled admission.
//!
//! Everything here reads kernel counters (cgroup v2 files, `/proc/meminfo`,
//! PSI) or asks the user manager for a transient scope. The policy that
//! interprets the readings is pure and lives in `crate::controller`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde::{Deserialize, Serialize};

pub const CGROUP_ROOT: &str = "/sys/fs/cgroup";

/// Kernel files of one directory, kept open: they are read every second for
/// as long as an attempt runs, and looking one up costs several times what
/// reading it does.
#[derive(Debug)]
pub struct Files {
    dir: PathBuf,
    open: Vec<(&'static str, File)>,
    buf: Vec<u8>,
}

impl Files {
    pub fn new(dir: PathBuf) -> Self {
        Self { dir, open: Vec::new(), buf: Vec::new() }
    }

    /// What `name` says now, or `None` if it is not there. A file whose
    /// cgroup is gone fails to read, so one made in its place is found.
    pub fn read(&mut self, name: &'static str) -> Option<&str> {
        if let Some(at) = self.open.iter().position(|(open, _)| *open == name) {
            if read_whole(&self.open[at].1, &mut self.buf).is_ok() {
                return self.text();
            }
            self.open.swap_remove(at);
        }
        let file = File::open(self.dir.join(name)).ok()?;
        read_whole(&file, &mut self.buf).ok()?;
        self.open.push((name, file));
        self.text()
    }

    pub fn number(&mut self, name: &'static str) -> Option<u64> {
        self.read(name)?.trim().parse().ok()
    }

    fn text(&self) -> Option<&str> {
        std::str::from_utf8(&self.buf).ok()
    }
}

/// Read a file from its start. The files read this way are one record each,
/// which the kernel returns whole if it fits: a read that leaves room is the
/// last.
fn read_whole(file: &File, buf: &mut Vec<u8>) -> io::Result<()> {
    let mut len = 0;
    loop {
        if buf.len() < len + 4096 {
            buf.resize(len + 8192, 0);
        }
        match file.read_at(&mut buf[len..], len as u64) {
            Ok(n) => {
                len += n;
                if len < buf.len() {
                    break;
                }
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
    buf.truncate(len);
    Ok(())
}

/// The ten-second PSI averages of one cgroup (or the host), in hundredths of
/// a percent so the policy stays in integers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Pressure {
    pub memory_some: u32,
    pub memory_full: u32,
    pub cpu_some: u32,
    pub io_full: u32,
}

impl Pressure {
    /// The worst of each field across several cgroups.
    pub fn max(self, other: Pressure) -> Pressure {
        Pressure {
            memory_some: self.memory_some.max(other.memory_some),
            memory_full: self.memory_full.max(other.memory_full),
            cpu_some: self.cpu_some.max(other.cpu_some),
            io_full: self.io_full.max(other.io_full),
        }
    }
}

/// `avg10` of the `some` and `full` lines of a PSI file, in hundredths.
fn parse_psi(text: &str) -> (u32, u32) {
    let mut some = 0;
    let mut full = 0;
    for line in text.lines() {
        let mut fields = line.split_whitespace();
        let kind = fields.next();
        let avg10 = fields
            .find_map(|field| field.strip_prefix("avg10="))
            .and_then(|value| value.parse::<f64>().ok())
            .map(|value| (value * 100.0).round().max(0.0) as u32)
            .unwrap_or(0);
        match kind {
            Some("some") => some = avg10,
            Some("full") => full = avg10,
            _ => {}
        }
    }
    (some, full)
}

/// The cumulative `total=` (microseconds) of a PSI file's `some` line.
fn psi_some_total(text: &str) -> Option<u64> {
    let line = text.lines().find(|line| line.starts_with("some "))?;
    line.split_whitespace()
        .find_map(|field| field.strip_prefix("total="))?
        .parse()
        .ok()
}

/// PSI of a cgroup. Missing files read as zero pressure: a cgroup that does
/// not exist stalls nobody.
pub fn pressure(files: &mut Files) -> Pressure {
    let mut read = |name| files.read(name).map_or((0, 0), parse_psi);
    let (memory_some, memory_full) = read("memory.pressure");
    let (cpu_some, _) = read("cpu.pressure");
    let (_, io_full) = read("io.pressure");
    Pressure {
        memory_some,
        memory_full,
        cpu_some,
        io_full,
    }
}

/// Where a cgroup stands against its own memory limits.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LimitReading {
    /// memory.current less reclaimable page cache: a job streaming a
    /// dataset fills its cgroup with cache that costs nothing to drop.
    pub resident: u64,
    /// The lower of memory.high and memory.max, if either is set.
    pub limit: Option<u64>,
    /// memory.events `high` plus `max`: reclaim forced by those limits.
    pub limit_events: u64,
    /// memory.max alone, if set.
    pub max: Option<u64>,
    /// memory.events `max` alone.
    pub max_events: u64,
    /// memory.pressure `full` avg10, in hundredths of a percent.
    pub memory_full: u32,
}

impl LimitReading {
    /// Room under memory.max for another job.
    pub fn room(&self) -> Option<u64> {
        Some(self.max?.saturating_sub(self.resident))
    }

    /// The reading against memory.max and the memory.high derived from it
    /// alone: where the job's own declaration stands, whatever lower
    /// memory.high the daemon set for now.
    pub fn against_declared(self) -> Self {
        Self {
            limit: self.max.map(memory_high),
            limit_events: self.max_events,
            ..self
        }
    }
}

pub fn limit_reading(files: &mut Files) -> Option<LimitReading> {
    let current = files.number("memory.current")?;
    let resident = resident(current, files.read("memory.stat").unwrap_or_default());
    let high = files.number("memory.high");
    let max = files.number("memory.max");
    let (mut high_events, mut max_events) = (0, 0);
    for (key, value) in keyed(files.read("memory.events").unwrap_or_default()) {
        match key {
            "high" => high_events = value,
            "max" => max_events = value,
            _ => {}
        }
    }
    let (_, memory_full) = files.read("memory.pressure").map_or((0, 0), parse_psi);
    Some(LimitReading {
        resident,
        limit: [high, max].into_iter().flatten().min(),
        limit_events: high_events + max_events,
        max,
        max_events,
        memory_full,
    })
}

/// `/proc/meminfo` fields in bytes: (MemTotal, MemAvailable).
pub fn meminfo() -> io::Result<(u64, u64)> {
    let text = fs::read_to_string("/proc/meminfo")?;
    let field = |name: &str| {
        text.lines()
            .find_map(|line| line.strip_prefix(name))
            .and_then(|rest| rest.trim().trim_end_matches("kB").trim().parse::<u64>().ok())
            .map(|kib| kib * 1024)
    };
    match (field("MemTotal:"), field("MemAvailable:")) {
        (Some(total), Some(available)) => Ok((total, available)),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "MemTotal or MemAvailable missing from /proc/meminfo",
        )),
    }
}

/// The cgroup v2 path of a process, relative to the cgroup root (leading
/// slash, as `/proc/PID/cgroup` prints it).
pub fn process_cgroup(pid: i32) -> Option<String> {
    let text = fs::read_to_string(format!("/proc/{pid}/cgroup")).ok()?;
    text.lines()
        .find_map(|line| line.strip_prefix("0::"))
        .map(|path| path.trim().to_string())
}

pub fn absolute(cgroup: &str) -> PathBuf {
    Path::new(CGROUP_ROOT).join(cgroup.trim_start_matches('/'))
}

/// The user manager's cgroup (`.../user@UID.service`), found from our own
/// cgroup. Desktop slices named in the config are relative to it.
pub fn user_manager_cgroup() -> Option<String> {
    let own = process_cgroup(std::process::id() as i32)?;
    let marker = own.find("/user@")?;
    let end = own[marker..].find(".service")? + marker + ".service".len();
    Some(own[..end].to_string())
}

/// Whether a cgroup still holds a live process. A removed cgroup is empty;
/// an unreadable one is treated as populated, so a lease is never released
/// on a reading error.
pub fn populated(cgroup: &str) -> bool {
    match fs::read_to_string(absolute(cgroup).join("cgroup.events")) {
        Ok(text) => text.lines().any(|line| line.trim() == "populated 1"),
        Err(err) if err.kind() == io::ErrorKind::NotFound => false,
        Err(_) => true,
    }
}

pub fn procs(cgroup: &str) -> Vec<i32> {
    fs::read_to_string(absolute(cgroup).join("cgroup.procs"))
        .map(|text| text.lines().filter_map(|line| line.trim().parse().ok()).collect())
        .unwrap_or_default()
}

/// SIGKILL every process in the cgroup, including ones forked while the
/// kill runs (`cgroup.kill`, Linux 5.14+). Errors are ignored: an absent
/// cgroup is already empty, and emptiness is re-checked by the caller.
pub fn kill(cgroup: &str) {
    let _ = fs::write(absolute(cgroup).join("cgroup.kill"), "1");
}

/// One reading of an attempt's scope.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Reading {
    /// memory.current less reclaimable page cache: anon, shmem, kernel.
    pub resident: u64,
    pub anon: u64,
    /// The kernel's high-water mark of memory.current (page cache included).
    pub memory_peak: u64,
    pub cpu_usage_usec: u64,
    pub cpu_throttled_usec: u64,
    /// cpu.pressure `some` total: time some task was runnable but waited
    /// for a CPU. Under a cpuset there is no quota to throttle, so this is
    /// what says the grant bounded the job. `None` without PSI.
    pub cpu_wait_usec: Option<u64>,
    /// memory.events: reclaim at MemoryHigh, hits of MemoryMax, OOM kills.
    pub high_events: u64,
    pub max_events: u64,
    pub oom_kills: u64,
    /// memory.events.local `oom`: this cgroup's own MemoryMax could not be
    /// met by reclaim. Zero with `oom_kills > 0` means an ancestor (the
    /// jobs slice) or the whole host ran out, not the job's own cap.
    pub own_limit_ooms: u64,
    /// io.stat bytes read and written, over all devices.
    pub io_bytes: u64,
}

impl Reading {
    /// Fold the reading of a cgroup the job escaped into (a nested
    /// `systemd-run --scope`) into the attempt's own.
    pub fn absorb(&mut self, other: &Reading) {
        self.resident += other.resident;
        self.anon += other.anon;
        self.memory_peak += other.memory_peak;
        self.cpu_usage_usec += other.cpu_usage_usec;
        self.cpu_throttled_usec += other.cpu_throttled_usec;
        self.cpu_wait_usec = match (self.cpu_wait_usec, other.cpu_wait_usec) {
            (Some(a), Some(b)) => Some(a + b),
            (a, b) => a.or(b),
        };
        self.high_events += other.high_events;
        self.max_events += other.max_events;
        self.oom_kills += other.oom_kills;
        self.own_limit_ooms += other.own_limit_ooms;
        self.io_bytes += other.io_bytes;
    }
}

/// Bytes read and written per `io.stat`: `MAJ:MIN rbytes=.. wbytes=.. ...`
/// per device.
pub fn io_stat_bytes(text: &str) -> u64 {
    text.split_whitespace()
        .filter_map(|field| {
            let (key, value) = field.split_once('=')?;
            matches!(key, "rbytes" | "wbytes").then(|| value.parse::<u64>().ok())?
        })
        .sum()
}

fn keyed(text: &str) -> impl Iterator<Item = (&str, u64)> {
    text.lines().filter_map(|line| {
        let (key, value) = line.split_once(' ')?;
        Some((key, value.trim().parse().ok()?))
    })
}

/// `memory.current` less reclaimable page cache (file pages that are not
/// shmem): what the cgroup holds that the kernel cannot drop on demand.
pub fn resident(current: u64, stat: &str) -> u64 {
    let (mut file, mut shmem) = (0, 0);
    for (key, value) in keyed(stat) {
        match key {
            "file" => file = value,
            "shmem" => shmem = value,
            _ => {}
        }
    }
    current.saturating_sub(file.saturating_sub(shmem))
}

pub fn read(files: &mut Files) -> Option<Reading> {
    let current = files.number("memory.current")?;
    let stat = files.read("memory.stat")?;
    let anon = keyed(stat)
        .find(|(key, _)| *key == "anon")
        .map_or(0, |(_, value)| value);
    let mut reading = Reading {
        resident: resident(current, stat),
        anon,
        ..Reading::default()
    };
    reading.memory_peak = files.number("memory.peak").unwrap_or(current);
    for (key, value) in keyed(files.read("cpu.stat").unwrap_or_default()) {
        match key {
            "usage_usec" => reading.cpu_usage_usec = value,
            "throttled_usec" => reading.cpu_throttled_usec = value,
            _ => {}
        }
    }
    reading.cpu_wait_usec = files.read("cpu.pressure").and_then(psi_some_total);
    for (key, value) in keyed(files.read("memory.events").unwrap_or_default()) {
        match key {
            "high" => reading.high_events = value,
            "max" => reading.max_events = value,
            "oom_kill" => reading.oom_kills = value,
            _ => {}
        }
    }
    reading.own_limit_ooms = keyed(files.read("memory.events.local").unwrap_or_default())
        .find(|(key, _)| *key == "oom")
        .map_or(0, |(_, value)| value);
    reading.io_bytes = files.read("io.stat").map_or(0, io_stat_bytes);
    Some(reading)
}

/// One process as `/proc` shows it: enough to follow descendants across
/// cgroups.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcEntry {
    pub pid: i32,
    pub ppid: i32,
    pub cgroup: String,
}

/// Every process on the host: several milliseconds for a desktop's thousand
/// processes. A runner asks [`may_have_escaped`] first.
pub fn process_table() -> Vec<ProcEntry> {
    let Ok(dir) = fs::read_dir("/proc") else {
        return Vec::new();
    };
    dir.filter_map(|entry| {
        let pid: i32 = entry.ok()?.file_name().to_str()?.parse().ok()?;
        let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        // comm may contain spaces and parentheses; fields resume after the
        // last ')'.
        let rest = &stat[stat.rfind(')')? + 2..];
        let ppid = rest.split(' ').nth(1)?.parse().ok()?;
        Some(ProcEntry {
            pid,
            ppid,
            cgroup: process_cgroup(pid)?,
        })
    })
    .collect()
}

/// The children of a process, or `None` if the kernel does not list them
/// (`CONFIG_PROC_CHILDREN`). A process that is gone has none. A child that
/// exits during the read can hide a sibling from it.
fn children(pid: i32) -> Option<Vec<i32>> {
    let mut children = Vec::new();
    // The list is kept per thread: a child belongs to the one that forked it.
    for thread in fs::read_dir(format!("/proc/{pid}/task")).into_iter().flatten().flatten() {
        match fs::read_to_string(thread.path().join("children")) {
            Ok(text) => children.extend(text.split_whitespace().filter_map(|pid| pid.parse::<i32>().ok())),
            // The thread is gone, or the kernel lacks the file.
            Err(_) if thread.path().join("stat").exists() => return None,
            Err(_) => {}
        }
    }
    Some(children)
}

/// Whether [`escaped_cgroups`] could find anything for this runner's
/// attempt. It walks only the runner's descendants and the attempt's scope,
/// so its cost follows the job's size rather than the host's: a runner whose
/// job stays put never needs [`process_table`]. As the job's subreaper the
/// runner keeps every orphan the job leaves, so whatever the job forked is
/// below it. When in doubt, the answer is yes.
pub fn may_have_escaped(runner: i32, leader: Option<i32>, attempt_cgroup: &str) -> bool {
    any_outside(runner, leader, attempt_cgroup, procs(attempt_cgroup))
}

/// Whether a descendant of `runner` or of the `members` is outside the
/// attempt's cgroup.
fn any_outside(
    runner: i32,
    leader: Option<i32>,
    attempt_cgroup: &str,
    members: Vec<i32>,
) -> bool {
    let runner_cgroup = process_cgroup(runner);
    let mut stack = members;
    let mut seen = HashSet::new();
    loop {
        while let Some(pid) = stack.pop() {
            if !seen.insert(pid) {
                continue;
            }
            if process_cgroup(pid)
                .is_some_and(|cgroup| cgroup != "/" && !within(&cgroup, attempt_cgroup))
            {
                return true;
            }
            let Some(children) = children(pid) else {
                return true;
            };
            stack.extend(children);
        }
        // Until the runner has no child left to visit: a parent exiting
        // during the walk hands it the children not yet seen.
        let Some(children) = children(runner) else {
            return true;
        };
        stack.extend(children.into_iter().filter(|pid| {
            // The runner's helpers (py-spy, nvidia-smi) run in its own cgroup.
            !seen.contains(pid) && (Some(*pid) == leader || process_cgroup(*pid) != runner_cgroup)
        }));
        if stack.is_empty() {
            return false;
        }
    }
}

fn within(cgroup: &str, root: &str) -> bool {
    cgroup == root
        || cgroup
            .strip_prefix(root)
            .is_some_and(|rest| rest.starts_with('/'))
}

/// The cgroups that descendants of the attempt live in outside the attempt's
/// own cgroup, with the descendant PIDs found there. A job escapes its scope
/// by asking systemd for another (`systemd-run --scope`, a wrapper such as
/// CASMI's cpujob): such a child stays a descendant, so the process tree
/// still names it, and its cgroup is charged to the attempt. A cgroup that
/// contains the attempt's own (an ancestor) is never reported.
///
/// `roots` are processes known to be the attempt's wherever they are: the
/// leader, which `systemd-run --scope` moves out of the attempt scope
/// itself, leaving that scope empty.
pub fn escaped_cgroups(
    table: &[ProcEntry],
    attempt_cgroup: &str,
    roots: &[i32],
) -> BTreeMap<String, Vec<i32>> {
    let mut children: HashMap<i32, Vec<&ProcEntry>> = HashMap::new();
    for entry in table {
        children.entry(entry.ppid).or_default().push(entry);
    }
    let mut stack: Vec<&ProcEntry> = table
        .iter()
        .filter(|entry| within(&entry.cgroup, attempt_cgroup) || roots.contains(&entry.pid))
        .collect();
    let mut seen: HashSet<i32> = stack.iter().map(|entry| entry.pid).collect();
    let mut escaped: BTreeMap<String, Vec<i32>> = BTreeMap::new();
    for root in stack.iter().filter(|entry| !within(&entry.cgroup, attempt_cgroup)) {
        if root.cgroup != "/" {
            escaped.entry(root.cgroup.clone()).or_default().push(root.pid);
        }
    }
    while let Some(entry) = stack.pop() {
        for &child in children.get(&entry.pid).into_iter().flatten() {
            if !seen.insert(child.pid) {
                continue;
            }
            if !within(&child.cgroup, attempt_cgroup)
                && !within(attempt_cgroup, &child.cgroup)
                && child.cgroup != "/"
            {
                escaped
                    .entry(child.cgroup.clone())
                    .or_default()
                    .push(child.pid);
            }
            stack.push(child);
        }
    }
    escaped
}

/// The online CPUs grouped by physical core (SMT siblings together), sorted.
pub fn cpu_topology() -> Vec<Vec<u32>> {
    let online = fs::read_to_string("/sys/devices/system/cpu/online")
        .ok()
        .and_then(|text| parse_cpu_list(text.trim()))
        .unwrap_or_else(|| {
            let n = std::thread::available_parallelism().map_or(1, |n| n.get()) as u32;
            (0..n).collect()
        });
    let mut cores: Vec<Vec<u32>> = Vec::new();
    for &cpu in &online {
        if cores.iter().any(|core| core.contains(&cpu)) {
            continue;
        }
        let siblings = fs::read_to_string(format!(
            "/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list"
        ))
        .ok()
        .and_then(|text| parse_cpu_list(text.trim()))
        .unwrap_or_else(|| vec![cpu]);
        let mut core: Vec<u32> = siblings.into_iter().filter(|c| online.contains(c)).collect();
        if core.is_empty() {
            core.push(cpu);
        }
        core.sort_unstable();
        cores.push(core);
    }
    cores.sort();
    cores
}

/// `0-3,8,10-11` -> [0, 1, 2, 3, 8, 10, 11].
pub fn parse_cpu_list(text: &str) -> Option<Vec<u32>> {
    let mut cpus = Vec::new();
    for part in text.split(',').filter(|part| !part.is_empty()) {
        match part.split_once('-') {
            Some((a, b)) => {
                let (a, b): (u32, u32) = (a.parse().ok()?, b.parse().ok()?);
                if a > b {
                    return None;
                }
                cpus.extend(a..=b);
            }
            None => cpus.push(part.parse().ok()?),
        }
    }
    Some(cpus)
}

/// What a transient scope for one attempt enforces.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopeSpec {
    /// `mlq-<job>-<attempt>-<token>.scope`.
    pub unit: String,
    pub slice: String,
    /// MemoryMax; MemoryHigh is derived (`memory_high`); swap is disabled.
    #[serde(default)]
    pub memory_max: Option<u64>,
    /// The grant in millicores. A whole-CPU grant is enforced by
    /// `cpus` alone; a fractional one adds a CPUQuota.
    pub cpu_millis: u32,
    /// AllowedCPUs: the cgroup cpuset. Unlike a quota it shrinks what
    /// `sched_getaffinity`, `nproc` and `os.process_cpu_count` report, so
    /// pools sized from the machine see the grant; unlike an affinity mask
    /// the job cannot widen it. Empty means unrestricted.
    pub cpus: Vec<u32>,
    /// The command's oom_score_adj while it ramps; the runner lowers it to
    /// `settled_oom_score_adj` once the attempt is past its ramp, so a
    /// host-wide OOM kills the newest job before a long-running one.
    pub oom_score_adj: i32,
    #[serde(default)]
    pub settled_oom_score_adj: i32,
}

/// The systemd `ay` bitmask for a CPU set: bit `c % 8` of byte `c / 8`.
pub fn cpu_mask(cpus: &[u32]) -> Vec<u8> {
    let Some(&top) = cpus.iter().max() else {
        return Vec::new();
    };
    let mut mask = vec![0u8; top as usize / 8 + 1];
    for &cpu in cpus {
        mask[cpu as usize / 8] |= 1 << (cpu % 8);
    }
    mask
}

/// `0-3,8` for the cpu list, the form `cpuset.cpus` and `taskset` take.
pub fn format_cpu_list(cpus: &[u32]) -> String {
    let mut sorted = cpus.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    let mut parts: Vec<String> = Vec::new();
    let mut i = 0;
    while i < sorted.len() {
        let start = sorted[i];
        let mut end = start;
        while i + 1 < sorted.len() && sorted[i + 1] == end + 1 {
            i += 1;
            end = sorted[i];
        }
        parts.push(if start == end {
            start.to_string()
        } else {
            format!("{start}-{end}")
        });
        i += 1;
    }
    parts.join(",")
}

/// MemoryHigh for a MemoryMax: 5% below it, and at least 128 MiB below. A
/// fraction like 80% throttled jobs at their real peak (CASMI, 2026-11-22);
/// the soft limit is only there to drop page cache before the kernel kills.
pub fn memory_high(memory_max: u64) -> u64 {
    let slack = (memory_max / 20).max(128 << 20);
    memory_max.saturating_sub(slack)
}

/// `busctl` arguments for `StartTransientUnit(unit, "fail", props, [])`.
pub fn transient_scope_args(spec: &ScopeSpec, pid: u32) -> Vec<String> {
    let mut props: Vec<Vec<String>> = vec![
        vec!["PIDs".into(), "au".into(), "1".into(), pid.to_string()],
        vec!["Slice".into(), "s".into(), spec.slice.clone()],
        vec![
            "Description".into(),
            "s".into(),
            format!("mlqueue attempt {}", spec.unit),
        ],
        // A scope the kernel OOM-killed would otherwise stay listed as
        // failed until reset; its counters were already sampled.
        vec!["CollectMode".into(), "s".into(), "inactive-or-failed".into()],
        // One OOM kill ends the whole job rather than leaving it half-alive.
        vec!["OOMPolicy".into(), "s".into(), "kill".into()],
    ];
    if !spec.cpus.is_empty() {
        let mask = cpu_mask(&spec.cpus);
        let mut prop = vec!["AllowedCPUs".into(), "ay".into(), mask.len().to_string()];
        prop.extend(mask.iter().map(u8::to_string));
        props.push(prop);
    }
    // A quota stalls a job that bursts above it even when CPUs sit idle, and
    // GPU feeders suffer most; whole-CPU grants rely on the cpuset instead.
    let whole = u64::try_from(spec.cpus.len()).unwrap_or(0) * 1000;
    if spec.cpus.is_empty() || u64::from(spec.cpu_millis) < whole {
        props.push(vec![
            "CPUQuotaPerSecUSec".into(),
            "t".into(),
            (u64::from(spec.cpu_millis) * 1000).to_string(),
        ]);
    }
    if let Some(max) = spec.memory_max {
        props.push(vec!["MemoryMax".into(), "t".into(), max.to_string()]);
        props.push(vec![
            "MemoryHigh".into(),
            "t".into(),
            memory_high(max).to_string(),
        ]);
        props.push(vec!["MemorySwapMax".into(), "t".into(), "0".into()]);
    }
    let mut args: Vec<String> = [
        "--user",
        "call",
        "org.freedesktop.systemd1",
        "/org/freedesktop/systemd1",
        "org.freedesktop.systemd1.Manager",
        "StartTransientUnit",
        "ssa(sv)a(sa(sv))",
    ]
    .into_iter()
    .map(String::from)
    .collect();
    args.push(spec.unit.clone());
    args.push("fail".into());
    args.push(props.len().to_string());
    for prop in props {
        args.extend(prop);
    }
    args.push("0".into());
    args
}

/// Ask the user manager to move `pid` into a new scope, then confirm from
/// the kernel that it moved. Returns the scope's cgroup path.
pub fn start_scope(spec: &ScopeSpec, pid: u32) -> io::Result<String> {
    let output = Command::new("busctl")
        .args(transient_scope_args(spec, pid))
        .output()?;
    if !output.status.success() {
        return Err(io::Error::other(format!(
            "StartTransientUnit {} failed: {}",
            spec.unit,
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    // The manager attaches the PIDs while starting the unit; the reply
    // normally arrives after that. Poll briefly in case it does not.
    let wanted = format!("/{}.scope", spec.unit.trim_end_matches(".scope"));
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        match process_cgroup(pid as i32) {
            Some(path) if path.ends_with(&wanted) => {
                // A drop-in can move a scope elsewhere (this host sends
                // `run-*` scopes to agents.slice). The slice's limits are
                // what bound all jobs together, so a scope outside it must
                // not run the command.
                if !path.contains(&format!("/{}/", spec.slice)) {
                    stop_unit(&spec.unit);
                    return Err(io::Error::other(format!(
                        "scope {} landed in {path}, outside {}",
                        spec.unit, spec.slice
                    )));
                }
                verify_limits(spec, &path)?;
                return Ok(path);
            }
            Some(_) if std::time::Instant::now() < deadline => {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            other => {
                return Err(io::Error::other(format!(
                    "process {pid} is in {other:?}, not scope {}",
                    spec.unit
                )));
            }
        }
    }
}

/// Read back what the kernel enforces: a limit systemd silently dropped
/// would otherwise go unnoticed until the job outgrew it.
fn verify_limits(spec: &ScopeSpec, path: &str) -> io::Result<()> {
    let dir = absolute(path);
    if let Some(max) = spec.memory_max {
        let applied = fs::read_to_string(dir.join("memory.max"))?;
        // The kernel rounds limits down to whole pages.
        let applied: u64 = applied.trim().parse().unwrap_or(u64::MAX);
        if applied > max || max - applied >= 1 << 16 {
            return Err(io::Error::other(format!(
                "{path}: memory.max is {applied}, wanted {max}"
            )));
        }
    }
    if !spec.cpus.is_empty()
        && let Ok(text) = fs::read_to_string(dir.join("cpuset.cpus"))
        && parse_cpu_list(text.trim()).is_some_and(|mut cpus| {
            cpus.sort_unstable();
            let mut wanted = spec.cpus.clone();
            wanted.sort_unstable();
            cpus != wanted
        })
    {
        return Err(io::Error::other(format!(
            "{path}: cpuset.cpus is {}, wanted {}",
            text.trim(),
            format_cpu_list(&spec.cpus)
        )));
    }
    Ok(())
}

/// What a bounded child run produced. `success` is `None` when the exit
/// status was lost: mlqd ignores SIGCHLD so detached runners reap
/// themselves, and the kernel then reaps every child, so waiting for one
/// fails with ECHILD. Callers judge such a run by its output.
pub struct Finished {
    pub success: Option<bool>,
    pub stdout: String,
    pub stderr: String,
}

impl Finished {
    /// Succeeded, or exited with an unknown status and printed no error.
    pub fn ok(&self) -> bool {
        self.success.unwrap_or(self.stderr.trim().is_empty())
    }
}

/// Run `program` with a deadline, draining its pipes on threads so a large
/// output cannot block it. Works under an ignored SIGCHLD.
pub fn run_bounded(
    program: &str,
    args: &[String],
    timeout: std::time::Duration,
) -> io::Result<Finished> {
    use std::io::Read;
    use std::process::Stdio;
    let mut child = Command::new(program)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let drain = |pipe: Option<Box<dyn Read + Send>>| {
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            if let Some(mut pipe) = pipe {
                let _ = pipe.read_to_end(&mut buf);
            }
            String::from_utf8_lossy(&buf).into_owned()
        })
    };
    let out = drain(child.stdout.take().map(|p| Box::new(p) as Box<dyn Read + Send>));
    let err = drain(child.stderr.take().map(|p| Box::new(p) as Box<dyn Read + Send>));
    let deadline = std::time::Instant::now() + timeout;
    let success = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Some(status.success()),
            Ok(None) => {}
            Err(err) if err.raw_os_error() == Some(libc::ECHILD) => {
                // Auto-reaped: it has exited, and its pipes close with it.
                break None;
            }
            Err(err) => return Err(err),
        }
        if std::time::Instant::now() >= deadline {
            // A wedged tool (a hung driver, a stuck bus) costs a reading,
            // never the caller.
            let _ = child.kill();
            let _ = child.wait();
            return Err(io::Error::new(io::ErrorKind::TimedOut, format!("{program} timed out")));
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    };
    Ok(Finished {
        success,
        stdout: out.join().unwrap_or_default(),
        stderr: err.join().unwrap_or_default(),
    })
}

pub fn stop_unit(unit: &str) {
    let _ = Command::new("systemctl")
        .args(["--user", "stop", "--no-block", unit])
        .output();
}

/// Apply runtime properties to the jobs slice, creating it as a transient
/// unit if no unit file defines it. `properties` are `Name=value` pairs as
/// `systemctl set-property` takes them.
pub fn configure_slice(slice: &str, properties: &[String]) -> io::Result<()> {
    const BUS_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
    if properties.is_empty() {
        return Ok(());
    }
    let set_args: Vec<String> = ["--user", "set-property", "--runtime", slice]
        .iter()
        .map(|arg| arg.to_string())
        .chain(properties.iter().cloned())
        .collect();
    if run_bounded("systemctl", &set_args, BUS_TIMEOUT)?.ok() {
        return Ok(());
    }
    // Not loaded: start it as a transient slice, then set the properties.
    let start_args: Vec<String> = [
        "--user",
        "call",
        "org.freedesktop.systemd1",
        "/org/freedesktop/systemd1",
        "org.freedesktop.systemd1.Manager",
        "StartTransientUnit",
        "ssa(sv)a(sa(sv))",
        slice,
        "fail",
        "1",
        "Description",
        "s",
        "mlqueue jobs",
        "0",
    ]
    .iter()
    .map(|arg| arg.to_string())
    .collect();
    let start = run_bounded("busctl", &start_args, BUS_TIMEOUT)?;
    if !start.ok() {
        return Err(io::Error::other(format!("creating {slice}: {}", start.stderr.trim())));
    }
    let set = run_bounded("systemctl", &set_args, BUS_TIMEOUT)?;
    if set.ok() {
        Ok(())
    } else {
        Err(io::Error::other(format!(
            "setting {slice} properties: {}",
            set.stderr.trim()
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bounded_run_survives_an_ignored_sigchld() {
        // Fork a helper so the test process's own SIGCHLD stays untouched.
        let pid = unsafe { libc::fork() };
        if pid == 0 {
            unsafe { libc::signal(libc::SIGCHLD, libc::SIG_IGN) };
            let args = vec!["-c".to_string(), "echo hi".to_string()];
            let code = match run_bounded("sh", &args, std::time::Duration::from_secs(10)) {
                Ok(done) if done.ok() && done.stdout == "hi\n" => 0,
                _ => 1,
            };
            unsafe { libc::_exit(code) };
        }
        let mut status = 0;
        unsafe { libc::waitpid(pid, &mut status, 0) };
        assert!(libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0);
    }

    #[test]
    fn open_files_follow_their_directory() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("memory.max");
        let mut files = Files::new(dir.path().to_path_buf());
        assert_eq!(files.number("memory.max"), None);
        for text in ["1\n".to_string(), "x".repeat(20_000), "22\n".to_string()] {
            fs::write(&path, &text).unwrap();
            assert_eq!(files.read("memory.max"), Some(text.as_str()));
        }
        assert_eq!(files.number("memory.max"), Some(22));
        assert_eq!(files.number("memory.current"), None);
        assert_eq!(files.open.len(), 1);

        // A real cgroup file, and one that exists only for a live process.
        let mut child = Command::new("sleep").arg("30").spawn().unwrap();
        let mut proc = Files::new(format!("/proc/{}", child.id()).into());
        assert!(proc.read("cgroup").unwrap().starts_with("0::/"));
        child.kill().unwrap();
        child.wait().unwrap();
        assert_eq!(proc.read("cgroup"), None, "gone, though still open");
        assert!(proc.open.is_empty());
    }

    #[test]
    fn slice_room_does_not_count_reclaimable_page_cache() {
        // rt3: 44 GiB slice, 43 GiB current of which 30 GiB is file cache
        // (1 GiB of it shmem): 30 GiB of room, not 1.
        let g = 1u64 << 30;
        let stat = format!("anon {}\nfile {}\nshmem {}\n", 12 * g, 30 * g, g);
        let room = |current, stat| LimitReading { max: Some(44 * g), resident: resident(current, stat), ..Default::default() }.room();
        assert_eq!(room(43 * g, stat.as_str()), Some(30 * g));
        assert_eq!(room(50 * g, "anon 0\n"), Some(0));
    }

    #[test]
    fn psi_some_total_is_the_cumulative_stall() {
        let text = "some avg10=8.31 avg60=6.49 avg300=10.19 total=40968855656\n\
                    full avg10=1.76 avg60=0.76 avg300=1.54 total=4972397664\n";
        assert_eq!(psi_some_total(text), Some(40_968_855_656));
        assert_eq!(psi_some_total(""), None);
    }

    #[test]
    fn psi_reads_ten_second_averages_in_hundredths() {
        let text = "some avg10=17.17 avg60=15.21 avg300=26.16 total=1\n\
                    full avg10=0.05 avg60=14.34 avg300=21.78 total=2\n";
        assert_eq!(parse_psi(text), (1717, 5));
        assert_eq!(parse_psi(""), (0, 0));
    }

    #[test]
    fn memory_high_is_five_percent_below_but_at_least_128_mib() {
        let gib = 1u64 << 30;
        assert_eq!(memory_high(12 * gib), 12 * gib - 12 * gib / 20);
        // 5% of 1 GiB is 51 MiB, so the 128 MiB floor applies.
        assert_eq!(memory_high(gib), gib - (128 << 20));
        // Never the 80% that throttled jobs at their own peak.
        assert!(memory_high(20 * gib) > 20 * gib * 9 / 10);
    }

    #[test]
    fn cpu_lists_parse_ranges_and_reject_garbage() {
        assert_eq!(parse_cpu_list("0-3,8,10-11"), Some(vec![0, 1, 2, 3, 8, 10, 11]));
        assert_eq!(parse_cpu_list("3-1"), None);
        assert_eq!(parse_cpu_list("x"), None);
    }

    #[test]
    fn scope_arguments_carry_every_limit() {
        let spec = ScopeSpec {
            unit: "mlq-1-2-ab.scope".into(),
            slice: "mlqueue.slice".into(),
            memory_max: Some(1 << 30),
            cpu_millis: 2500,
            cpus: vec![0, 1, 9],
            oom_score_adj: 800,
            settled_oom_score_adj: 300,
        };
        let args = transient_scope_args(&spec, 42);
        let joined = args.join(" ");
        assert!(joined.contains("PIDs au 1 42"));
        // CPUs 0, 1 and 9: bits 0 and 1 of byte 0, bit 1 of byte 1.
        assert!(joined.contains("AllowedCPUs ay 2 3 2"));
        // 2.5 CPUs on a 3-CPU set is fractional, so a quota enforces it.
        assert!(joined.contains("CPUQuotaPerSecUSec t 2500000"));
        assert!(joined.contains(&format!("MemoryMax t {}", 1u64 << 30)));
        assert!(joined.contains(&format!("MemoryHigh t {}", memory_high(1 << 30))));
        assert!(joined.contains("MemorySwapMax t 0"));
        // The property count matches the properties that follow it.
        let count: usize = args[9].parse().unwrap();
        assert_eq!(count, 10);
        assert_eq!(args.last().unwrap(), "0");
        // A whole-CPU grant is the cpuset alone, with no quota to stall it.
        let whole = ScopeSpec {
            memory_max: None,
            cpu_millis: 3000,
            ..spec
        };
        let args = transient_scope_args(&whole, 42);
        assert_eq!(args[9], "6");
        let joined = args.join(" ");
        assert!(!joined.contains("MemoryMax"));
        assert!(!joined.contains("CPUQuota"));
    }

    #[test]
    fn cpu_lists_format_as_ranges() {
        assert_eq!(format_cpu_list(&[3, 0, 1, 2, 8, 10, 11]), "0-3,8,10-11");
        assert_eq!(format_cpu_list(&[5]), "5");
        assert_eq!(cpu_mask(&[0, 7, 8]), vec![0x81, 0x01]);
    }

    #[test]
    fn descendants_in_other_cgroups_are_charged_to_the_attempt() {
        let attempt = "/user.slice/mlqueue.slice/mlq-1-1-ab.scope";
        let entry = |pid, ppid, cgroup: &str| ProcEntry {
            pid,
            ppid,
            cgroup: cgroup.into(),
        };
        let table = vec![
            entry(1, 0, "/init.scope"),
            // The runner, in the daemon's service; the job's leader in the
            // attempt scope, and a worker under it.
            entry(10, 1, "/user.slice/mlqd.service"),
            entry(11, 10, attempt),
            entry(12, 11, attempt),
            // The worker ran `systemd-run --scope`: the child stays a
            // descendant but lives in a scope of its own, and its own child
            // with it.
            entry(13, 12, "/user.slice/agents.slice/run-x.scope"),
            entry(14, 13, "/user.slice/agents.slice/run-x.scope"),
            // A sub-cgroup the job made inside its own scope is not escape.
            entry(15, 11, &format!("{attempt}/worker")),
            // A process that merely shares the slice is not the job's.
            entry(20, 1, "/user.slice/agents.slice/run-x.scope"),
            entry(21, 1, "/user.slice/other.scope"),
        ];
        let escaped = escaped_cgroups(&table, attempt, &[]);
        assert_eq!(
            escaped,
            BTreeMap::from([("/user.slice/agents.slice/run-x.scope".to_string(), vec![13, 14])])
        );
        assert!(escaped_cgroups(&table, "/no/such.scope", &[]).is_empty());
        // `systemd-run --scope` as the command itself: the leader moves
        // out and the attempt scope empties. Found from the leader.
        let table = vec![
            entry(10, 1, "/user.slice/mlqd.service"),
            entry(11, 10, "/user.slice/agents.slice/run-y.scope"),
            entry(12, 11, "/user.slice/agents.slice/run-y.scope"),
        ];
        assert_eq!(
            escaped_cgroups(&table, attempt, &[11]),
            BTreeMap::from([("/user.slice/agents.slice/run-y.scope".to_string(), vec![11, 12])])
        );
    }

    #[test]
    fn an_escape_is_noticed_from_the_runners_descendants() {
        use std::process::{Command, Stdio};
        // A runner stand-in whose leader has a child of its own. Everything
        // runs in this test's cgroup.
        let mut runner = Command::new("sh")
            .args(["-c", "sh -c 'sleep 60 & wait' & wait"])
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let pid = runner.id() as i32;
        let only_child = |pid| {
            for _ in 0..500 {
                if let [child] = children(pid).expect("the kernel lists children")[..] {
                    return child;
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            panic!("{pid} has no child");
        };
        let leader = only_child(pid);
        let worker = only_child(leader);
        let own = process_cgroup(pid).unwrap();

        let stayed = any_outside(pid, Some(leader), &own, Vec::new());
        let left = any_outside(pid, Some(leader), "/no/such.scope", Vec::new());
        // Without a leader to know it by, a child in the runner's cgroup is a
        // helper.
        let helper = any_outside(pid, None, "/no/such.scope", Vec::new());
        for pid in [worker, leader] {
            unsafe { libc::kill(pid, libc::SIGKILL) };
        }
        runner.wait().unwrap();
        assert!(!stayed);
        assert_eq!(left, own != "/");
        assert!(!helper);
        assert_eq!(children(pid), Some(Vec::new()), "a process that is gone");
    }

    #[test]
    fn children_of_every_thread_are_listed() {
        let (send, pid) = std::sync::mpsc::channel();
        let (done, finish) = std::sync::mpsc::channel::<()>();
        let thread = std::thread::spawn(move || {
            let mut child = std::process::Command::new("sleep").arg("60").spawn().unwrap();
            send.send(child.id() as i32).unwrap();
            let _ = finish.recv();
            child.kill().unwrap();
            child.wait().unwrap();
        });
        let pid = pid.recv().unwrap();
        let listed = children(std::process::id() as i32).unwrap().contains(&pid);
        done.send(()).unwrap();
        thread.join().unwrap();
        assert!(listed);
    }

    #[test]
    fn own_cgroup_and_user_manager_are_found() {
        let own = process_cgroup(std::process::id() as i32).unwrap();
        assert!(own.starts_with('/'));
        if let Some(manager) = user_manager_cgroup() {
            assert!(own.starts_with(&manager));
            assert!(manager.ends_with(".service"));
        }
        assert!(populated(&own));
        assert!(!populated("/definitely/not/a/cgroup"));
    }
}
