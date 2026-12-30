//! The daemon's side of resource admission: gathering host and attempt
//! readings for the pure controller, forecasting jobs from history,
//! allocating cpusets, and the optional VRAM probe.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs;
use std::path::PathBuf;

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use rusqlite::Connection;

use super::nvml;
use super::probe::{self, Probe};
use crate::config::{AdmissionMode, Config};
use crate::controller::{self, Blocker, Demand, Host, Running, ScopePressure, Window};
use crate::db::{self, HistoryKey, JobRow};
use crate::domain::{AttemptId, AttemptState, JobId, now_ms};
use crate::paths::Paths;
use crate::process::artifacts::{self, USAGE_FILE, Usage};
use crate::process::cgroup::{self, Files, Pressure, ScopeSpec};
use crate::process::identity;
use crate::protocol::{ControllerView, LiveJobMetrics, TelemetryView};
use crate::resources::{self, Forecast};

/// Samples of history consulted per forecast.
const HISTORY: u32 = 5;
/// How long a protected job's "exceeds the host" verdict must hold, and
/// how much newer than its first sighting a VRAM probe must be, before it
/// drops the reservation. 23102 exited 139 ms before 23088's reservation
/// was dropped on a probe that still showed its 17G: backfill took the card.
pub const EXCEEDS_CONFIRM_MS: i64 = 5_000;
const VRAM_PROBE_TIMEOUT: Duration = Duration::from_secs(5);
/// A probe reading older than this is not used for admission.
const VRAM_STALE: Duration = Duration::from_secs(15);
/// A scope within this share (per mille) of its own memory limit is at it.
const AT_LIMIT_PERMILLE: u64 = 950;
/// How long a scope seen at its own limit still counts as at it: PSI avg10
/// takes about this long to decay once the reclaim stops.
const AT_LIMIT_HOLD: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Default)]
pub struct VramReading {
    pub at: Option<Instant>,
    pub at_ms: i64,
    pub free: u64,
    pub total: u64,
    pub gpu_util_pct: Option<u32>,
    pub gpu_power_w: Option<u32>,
    /// Per process: (pid, bytes).
    pub processes: Vec<(i32, u64)>,
}

pub struct Admission {
    pub window: Window,
    /// Why the last pass started nothing, if a gate closed.
    pub gate: Option<(Blocker, String)>,
    /// Why each job the last open pass checked did not fit.
    pub waits: BTreeMap<JobId, Blocker>,
    pub view: Option<ControllerView>,
    /// Forecasts of queued jobs; cleared whenever an attempt finishes,
    /// since that is when history changes.
    forecasts: HashMap<JobId, Forecast>,
    /// Per running attempt, CPU usage readings at least [`RATE_STEP_MS`]
    /// apart over the last [`RATE_WINDOW_MS`]: its recent CPU rate.
    cpu_samples: HashMap<AttemptId, VecDeque<(i64, u64)>>,
    topology: Vec<Vec<u32>>,
    desktop: Vec<Files>,
    slice: Option<PathBuf>,
    /// The slice's own files, and those of each scope in it.
    slice_files: Option<Files>,
    scope_files: HashMap<String, Files>,
    pub vram: Option<Arc<Probe>>,
    /// Peak VRAM the probe attributed to each attempt.
    pub vram_peaks: HashMap<AttemptId, u64>,
    /// Attempts a fresh probe reading taken after their start has seen,
    /// attributed or not. Only these may learn a VRAM peak of zero.
    vram_covered: HashSet<AttemptId>,
    /// The latest reading's attribution, and when it was taken.
    vram_used: HashMap<AttemptId, u64>,
    vram_probe_at: i64,
    /// The protected job last judged to exceed the drained host, and when
    /// (ms) that verdict was first reached.
    pub exceeds_since: Option<(JobId, i64)>,
    /// An OOM kill the job's own cap did not cause happened since the last
    /// pass: a back-off event for the window.
    pub oom_backoff: bool,
    /// Per scope in the slice: its memory.events limit count at the last
    /// reading, and when it was last seen at its own limit.
    /// Also whether the count was the declared one (`max` only).
    limit_seen: HashMap<String, (u64, Option<Instant>, bool)>,
    /// What the daemon last set each scope's memory.high and oom_score_adj
    /// to, past its ramp.
    elastic: Elastic,
    /// Each attempt's resident peak as its ramp ended.
    ramp_peaks: HashMap<AttemptId, u64>,
    /// `[admission] memory_reserve`: within [`host_short`]'s margin of it
    /// the host is short, and no job's pressure is its own doing alone.
    memory_reserve: u64,
    /// `[pressure] jobs_memory_full`: a scope at it is stalling.
    jobs_memory_full: u32,
    /// The host read short, and since when it has read clear: it stays
    /// short until clear for [`controller::EPISODE_CALM`], so the gate
    /// doesn't flip between counting the slice and ignoring it while
    /// `MemAvailable` hovers at the line.
    short: (bool, Option<Instant>),
    /// When the host was last read: over a longer gap nothing was held.
    read_at: Option<Instant>,
    /// The last reading of each scope in the slice.
    pub scopes: Vec<ScopePressure>,
    /// Queued children the last pass found could start beside their
    /// running parent. A parent waiting on any other queued child is left
    /// to the stall detector: that child waits on the parent's end.
    pub fits_beside_parent: HashSet<JobId>,
    /// Host and per-job readings for `status`, in any mode.
    pub telemetry: Option<TelemetryView>,
    /// Per leased attempt, for [`LiveJobMetrics::cpu_used_millis`].
    cpu_now: HashMap<AttemptId, CpuNow>,
}

/// An attempt's last CPU reading, and its rate over the span before it.
#[derive(Debug, Clone, Copy)]
struct CpuNow {
    at: i64,
    usec: u64,
    rate: Option<u32>,
}

/// Readings at least this far apart give the current CPU rate: the runner
/// writes usage every second, so two writes smooth a single reading's jitter.
const CPU_NOW_STEP_MS: i64 = 2_000;
/// A usage file older than this is from a runner that stopped writing.
const CPU_NOW_STALE_MS: i64 = 10_000;

impl Admission {
    pub fn new(config: &Config) -> Self {
        let manager = cgroup::user_manager_cgroup();
        let desktop = manager
            .as_deref()
            .map(|manager| {
                config
                    .admission
                    .pressure
                    .desktop_cgroups
                    .iter()
                    .map(|name| Files::new(cgroup::absolute(&format!("{manager}/{name}"))))
                    .collect()
            })
            .unwrap_or_default();
        let slice = manager
            .as_deref()
            .map(|manager| cgroup::absolute(&format!("{manager}{}", slice_path(&config.isolation.slice))));
        let vram = config.admission.vram_probe.clone().map(|probe| Probe::spawn(Gpu::new(probe)));
        Self {
            window: Window::new(config.admission.initial_window, config.admission.max_window),
            gate: None,
            waits: BTreeMap::new(),
            view: None,
            forecasts: HashMap::new(),
            topology: allowed_topology(),
            desktop,
            slice_files: slice.clone().map(Files::new),
            slice,
            scope_files: HashMap::new(),
            vram,
            vram_peaks: HashMap::new(),
            vram_covered: HashSet::new(),
            vram_used: HashMap::new(),
            vram_probe_at: 0,
            exceeds_since: None,
            cpu_samples: HashMap::new(),
            oom_backoff: false,
            limit_seen: HashMap::new(),
            scopes: Vec::new(),
            memory_reserve: config.admission.limits().memory_reserve,
            fits_beside_parent: HashSet::new(),
            telemetry: None,
            cpu_now: HashMap::new(),
            elastic: Elastic::default(),
            ramp_peaks: HashMap::new(),
            jobs_memory_full: config.admission.limits().jobs_memory_full,
            short: (false, None),
            read_at: None,
        }
    }

    pub fn history_changed(&mut self) {
        self.forecasts.clear();
    }

    pub fn forecast(&mut self, conn: &Connection, config: &Config, job: &JobRow) -> Result<Forecast> {
        if let Some(forecast) = self.forecasts.get(&job.id) {
            return Ok(*forecast);
        }
        let (exact, similar) = resources::command_keys(&job.args, &job.cwd);
        let exact = db::resource_history(conn, HistoryKey::Exact, &exact, HISTORY)?;
        let mut similar_samples = Vec::new();
        if exact.is_empty() {
            similar_samples = db::resource_history(conn, HistoryKey::Similar, &similar, HISTORY)?;
            if similar_samples.is_empty() {
                similar_samples = db::resource_history(conn, HistoryKey::Name, &job.name, HISTORY)?;
            }
        }
        let forecast = resources::forecast(
            &job.declared,
            &exact,
            &similar_samples,
            &config.admission.forecast_policy(),
        );
        self.forecasts.insert(job.id, forecast);
        Ok(forecast)
    }

    /// The attempt's highest CPU rate, in millicores, over spans of at
    /// least [`RATE_STEP_MS`] within the last [`RATE_WINDOW_MS`]. `None`
    /// (charged its grant) until the readings cover that window, or the
    /// whole run since `started` if shorter: a daemon restart or a gap in
    /// sampling (paused, blocked) would otherwise charge a job that bursts
    /// every few minutes at whatever one quiet span showed. `None` too
    /// once its runner stopped refreshing the usage file.
    pub fn cpu_rate(&mut self, attempt: AttemptId, usage: &Usage, started: Option<i64>, now: i64) -> Option<u32> {
        let samples = self.cpu_samples.entry(attempt).or_default();
        let at = usage.sampled_at;
        if now.saturating_sub(at) > RATE_GAP_MS {
            samples.clear();
            return None;
        }
        if samples.back().is_some_and(|&(last, _)| at - last > RATE_GAP_MS || at < last) {
            samples.clear();
        }
        if samples.back().is_none_or(|&(last, _)| at - last >= RATE_STEP_MS) {
            samples.push_back((at, usage.cpu_usage_usec));
        }
        // Keep one reading at or before the window's start, to span it.
        while samples.len() > 2 && samples[1].0 <= at - RATE_WINDOW_MS {
            samples.pop_front();
        }
        let ran = started.map_or(RATE_WINDOW_MS, |started| at.saturating_sub(started));
        let covered = samples.front().map_or(0, |&(first, _)| at - first);
        if covered < RATE_WINDOW_MS.min(ran.saturating_sub(RATE_STEP_MS)) {
            return None;
        }
        samples
            .iter()
            .zip(samples.iter().skip(1))
            .filter_map(|(&(t0, u0), &(t1, u1))| {
                let span = u64::try_from(t1 - t0).ok().filter(|&span| span > 0)?;
                // usec of CPU per ms of wall is millicores.
                u32::try_from(u1.saturating_sub(u0) / span).ok()
            })
            .max()
    }

    /// Drop rate readings and ramp peaks of attempts no longer leased.
    pub fn retain_cpu_samples(&mut self, live: &HashSet<AttemptId>) {
        self.cpu_samples.retain(|attempt, _| live.contains(attempt));
        self.ramp_peaks.retain(|attempt, _| live.contains(attempt));
    }

    /// Note the attempt's resident peak the first time a pass sees it past
    /// its ramp, if that is soon enough after the ramp's end to be its
    /// ramp-end peak (not after a daemon restart, say).
    pub fn note_ramp_peak(&mut self, attempt: AttemptId, started: Option<i64>, usage: &Usage, ramp_ms: u64, now: i64) {
        let Some(started) = started else {
            return;
        };
        let ran = u64::try_from(now.saturating_sub(started)).unwrap_or(0);
        if ran >= ramp_ms && ran < ramp_ms + RAMP_PEAK_SLACK_MS && !self.ramp_peaks.contains_key(&attempt) {
            self.ramp_peaks.insert(attempt, usage.resident_peak.max(usage.resident));
        }
    }

    pub fn take_ramp_peak(&mut self, attempt: AttemptId) -> Option<u64> {
        self.ramp_peaks.remove(&attempt)
    }

    /// Set each leased scope's memory.high and oom_score_adj from its
    /// charge (see [`elastic_highs`]). `headroom` is the memory the fit
    /// has left once every charge is held.
    pub fn apply_elastic(&mut self, scopes: &[ElasticScope], headroom: i128, isolation: &crate::config::Isolation) {
        let Some(slice) = self.slice.clone() else {
            return;
        };
        let now = Instant::now();
        let mut plan: Vec<(ElasticScope, u64)> = Vec::new();
        for scope in scopes {
            let files = self
                .scope_files
                .entry(scope.unit.clone())
                .or_insert_with(|| Files::new(slice.join(&scope.unit)));
            let Some(max) = files.number("memory.max") else {
                continue;
            };
            plan.push((scope.clone(), cgroup::memory_high(max)));
        }
        plan.sort_by_key(|(scope, _)| scope.started_at);
        let inputs: Vec<(u64, u64)> = plan.iter().map(|(scope, ceiling)| (scope.charge, *ceiling)).collect();
        let highs = elastic_highs(&inputs, headroom);
        let overcommitted: Vec<usize> =
            (0..plan.len()).filter(|&i| plan[i].0.charge < plan[i].0.forecast).collect();
        let mut live = HashSet::new();
        for (i, ((scope, ceiling), high)) in plan.iter().zip(highs).enumerate() {
            live.insert(scope.unit.clone());
            let dir = slice.join(&scope.unit);
            let last = self.elastic.highs.get(&scope.unit).copied().unwrap_or(*ceiling);
            if high.abs_diff(last) >= ELASTIC_STEP || (high == *ceiling && last != *ceiling) {
                match fs::write(dir.join("memory.high"), format!("{high}\n")) {
                    Ok(()) => {
                        tracing::debug!("{}: memory.high {last} -> {high}", scope.unit);
                        self.elastic.highs.insert(scope.unit.clone(), high);
                    }
                    Err(err) => tracing::debug!("{}: writing memory.high: {err}", scope.unit),
                }
            }
            // Newest overcommitted highest, all below a ramping job's: a
            // slice OOM then takes the newcomer, which requeues cheaply, not
            // a job hours in that its room was lent from.
            let adj = overcommitted.iter().position(|&k| k == i).map_or(isolation.settled_oom_score_adj, |rank| {
                let (settled, ramp) = (isolation.settled_oom_score_adj, isolation.ramp_oom_score_adj);
                settled + (ramp - settled).max(0) * (rank as i32 + 1) / (overcommitted.len() as i32 + 1)
            });
            let fresh = self.elastic.adjs.get(&scope.unit).is_some_and(|&(value, at)| {
                value == adj && now.saturating_duration_since(at) < ELASTIC_ADJ_REFRESH
            });
            let settled = adj == isolation.settled_oom_score_adj && !self.elastic.adjs.contains_key(&scope.unit);
            if !fresh && !settled {
                write_oom_score_adj(&dir, adj);
                self.elastic.adjs.insert(scope.unit.clone(), (adj, now));
            }
        }
        self.elastic.highs.retain(|unit, _| live.contains(unit));
        self.elastic.adjs.retain(|unit, _| live.contains(unit));
    }

    /// Whether the host counts as short, given whether it reads short now.
    fn short_held(&mut self, short_now: bool, now: Instant) -> bool {
        let last = self.read_at.replace(now);
        if last.is_some_and(|at| now.saturating_duration_since(at) >= controller::EPISODE_CALM) {
            self.short = (false, None);
        }
        let (short, clear_since) = &mut self.short;
        if short_now {
            *short = true;
            *clear_since = None;
        } else if *short {
            let since = *clear_since.get_or_insert(now);
            if now.saturating_duration_since(since) >= controller::EPISODE_CALM {
                *short = false;
                *clear_since = None;
            }
        }
        *short
    }

    pub fn cached(&self, job: JobId) -> Option<Forecast> {
        self.forecasts.get(&job).copied()
    }

    pub fn forget(&mut self, job: JobId) {
        self.forecasts.remove(&job);
    }

    /// Read the host. Cheap: /proc/meminfo, a few PSI and memory files per
    /// cgroup, the probe's shared reading.
    pub fn host(&mut self) -> Host {
        let (mem_total, mem_available) = cgroup::meminfo().unwrap_or((0, 0));
        let desktop = self
            .desktop
            .iter_mut()
            .map(cgroup::pressure)
            .fold(Pressure::default(), Pressure::max);
        let (mut jobs, slice) = self
            .slice_files
            .as_mut()
            .map(|files| (cgroup::pressure(files), cgroup::limit_reading(files)))
            .unwrap_or_default();
        let slice_at_cap = slice.as_ref().is_some_and(at_limit);
        self.scopes = self.read_scopes(Instant::now());
        let short = self.short_held(host_short(mem_available, self.memory_reserve), Instant::now());
        let squeezed = slice_at_cap || short;
        jobs.memory_full =
            controller::jobs_memory_full(jobs.memory_full, squeezed, &self.scopes, self.jobs_memory_full);
        // Page cache counts toward memory.current but is reclaimed when a job
        // needs the memory: counting it would read a slice that streamed a
        // dataset as full forever.
        let slice_room = slice.and_then(|slice| slice.room());
        let vram = self.vram_reading();
        Host {
            mem_available,
            mem_total,
            vram_free: vram.as_ref().map(|reading| reading.free),
            vram_total: vram.as_ref().map(|reading| reading.total),
            slice_room,
            vram_probed: self.vram.is_some(),
            // Set by the pass, which knows the leases.
            vram_ending: 0,
            desktop,
            jobs,
        }
    }

    /// Read every child cgroup of the slice, and whether an attempt
    /// scope's own limit explains its memory pressure: its resident memory
    /// is within 5% of it, its memory.events count of reclaim there climbed
    /// since the last reading, or either held within [`AT_LIMIT_HOLD`].
    fn read_scopes(&mut self, now: Instant) -> Vec<ScopePressure> {
        let Some(slice) = self.slice.as_deref() else {
            return Vec::new();
        };
        let mut scopes = Vec::new();
        let mut seen = HashMap::new();
        let mut open = std::mem::take(&mut self.scope_files);
        for entry in fs::read_dir(slice).into_iter().flatten().flatten() {
            if !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                continue;
            }
            let name = entry.file_name().to_string_lossy().into_owned();
            let mut files = open.remove(&name).unwrap_or_else(|| Files::new(entry.path()));
            let reading = cgroup::limit_reading(&mut files);
            self.scope_files.insert(name.clone(), files);
            let Some(mut reading) = reading else {
                continue;
            };
            // Below a memory.high the daemon lowered, the job reclaims for
            // the queue's shortage, not its own declaration: judged against
            // that alone, its pressure counts and no "raise --memory".
            let lowered = self.elastic.lowered(&name, reading.max);
            if lowered {
                reading = reading.against_declared();
            }
            let job = job_of_scope(&name);
            let (events, mut last) = match self.limit_seen.get(&name) {
                Some(&(events, last, basis)) if basis == lowered => (events, last),
                // First sight, or the count's basis changed: no climb yet.
                Some(&(_, last, _)) => (reading.limit_events, last),
                None => (reading.limit_events, None),
            };
            if at_limit(&reading) || reading.limit_events > events {
                last = Some(now);
            }
            scopes.push(ScopePressure {
                job,
                memory_full: reading.memory_full,
                at_own_limit: job.is_some()
                    && last.is_some_and(|at| now.saturating_duration_since(at) < AT_LIMIT_HOLD),
            });
            seen.insert(name, (reading.limit_events, last, lowered));
        }
        self.limit_seen = seen;
        scopes.sort_by_key(|scope| scope.job);
        scopes
    }

    fn vram_reading(&self) -> Option<VramReading> {
        let reading = self.vram.as_ref()?.reading()?;
        reading
            .at
            .filter(|at| at.elapsed() <= VRAM_STALE)
            .map(|_| reading)
    }

    /// VRAM the latest probe attributes to each attempt, by scope name.
    /// Fold a new probe reading into per-attempt VRAM, in any admission
    /// mode and while paused: history is learned from it either way. `live`
    /// lists each leased attempt with its command start; `usage` names the
    /// cgroups its descendants escaped into.
    pub fn observe_vram(
        &mut self,
        live: impl Iterator<Item = (AttemptId, Option<i64>)>,
        usage: &HashMap<AttemptId, Usage>,
    ) {
        let Some(reading) = self.vram_reading() else {
            // Stale: nothing is covered by this pass.
            self.vram_used.clear();
            return;
        };
        if reading.at_ms == self.vram_probe_at {
            return;
        }
        self.vram_probe_at = reading.at_ms;
        let live: Vec<(AttemptId, Option<i64>)> = live.collect();
        let escaped: HashMap<&str, AttemptId> = live
            .iter()
            .filter_map(|(attempt, _)| Some((*attempt, usage.get(attempt)?)))
            .flat_map(|(attempt, usage)| usage.escaped.iter().map(move |c| (c.as_str(), attempt)))
            .collect();
        let mut used: HashMap<AttemptId, u64> = HashMap::new();
        for &(pid, bytes) in &reading.processes {
            if let Some(attempt) = attribute_pid(pid, &escaped) {
                *used.entry(attempt).or_default() += bytes;
            }
        }
        for (&attempt, &bytes) in &used {
            let peak = self.vram_peaks.entry(attempt).or_default();
            *peak = (*peak).max(bytes);
        }
        for (attempt, started) in live {
            if started.is_some_and(|at| at < reading.at_ms) {
                self.vram_covered.insert(attempt);
            }
        }
        self.vram_used = used;
    }

    /// Refresh [`Self::telemetry`]. It only reads: /proc/meminfo, the probe's
    /// shared reading, and each lease's usage file, so it never moves
    /// admission state (pressure hysteresis, CPU-rate windows) and may run
    /// in any mode, paused or not. `leases` lists each leased attempt with
    /// its job and command start.
    pub fn refresh_telemetry(
        &mut self,
        leases: impl Iterator<Item = (AttemptId, JobId, Option<i64>)>,
        usage: &HashMap<AttemptId, Usage>,
        now: i64,
    ) {
        let (mem_total, mem_available) = cgroup::meminfo().unwrap_or((0, 0));
        let vram = self.vram_reading();
        let (probe_at, vram_used) = self.vram_by_attempt();
        let mut leased = HashSet::new();
        let jobs = leases
            .map(|(attempt, job, started)| {
                leased.insert(attempt);
                let usage = usage.get(&attempt);
                let cpu_used_millis = usage.and_then(|usage| self.cpu_now(attempt, usage, now));
                LiveJobMetrics {
                    job,
                    resident: usage.map_or(0, |usage| usage.resident),
                    cpu_used_millis,
                    cpu_granted_millis: usage.map_or(0, |usage| usage.cpu_granted_millis),
                    // As the fit sees it: only a reading taken after the
                    // command started says anything about its use.
                    vram_used: started
                        .filter(|started| vram.is_some() && *started < probe_at)
                        .map(|_| vram_used.get(&attempt).copied().unwrap_or(0)),
                }
            })
            .collect();
        self.cpu_now.retain(|attempt, _| leased.contains(attempt));
        self.telemetry = Some(TelemetryView {
            at: now,
            mem_available,
            mem_total,
            vram_free: vram.as_ref().map(|reading| reading.free),
            vram_total: vram.as_ref().map(|reading| reading.total),
            gpu_util_pct: vram.as_ref().and_then(|reading| reading.gpu_util_pct),
            gpu_power_w: vram.as_ref().and_then(|reading| reading.gpu_power_w),
            jobs,
        });
    }

    /// The attempt's CPU rate over its latest readings at least
    /// [`CPU_NOW_STEP_MS`] apart, in millicores. Separate from
    /// [`Self::cpu_rate`], whose windowed maximum is what admission charges.
    fn cpu_now(&mut self, attempt: AttemptId, usage: &Usage, now: i64) -> Option<u32> {
        if now.saturating_sub(usage.sampled_at) > CPU_NOW_STALE_MS {
            self.cpu_now.remove(&attempt);
            return None;
        }
        let reading = CpuNow { at: usage.sampled_at, usec: usage.cpu_usage_usec, rate: None };
        let last = self.cpu_now.entry(attempt).or_insert(reading);
        let span = usage.sampled_at - last.at;
        if span < 0 || usage.cpu_usage_usec < last.usec {
            // A restarted runner or a reused attempt dir: start over.
            *last = reading;
        } else if span >= CPU_NOW_STEP_MS {
            // usec of CPU per ms of wall is millicores.
            let rate = (usage.cpu_usage_usec - last.usec) / span as u64;
            *last = CpuNow { rate: Some(u32::try_from(rate).unwrap_or(u32::MAX)), ..reading };
        }
        last.rate
    }

    /// Whether a job that needs VRAM should wait for the reading being taken
    /// rather than be judged without one.
    pub fn awaits_vram(&self) -> bool {
        self.vram_reading().is_none() && self.vram.as_ref().is_some_and(|probe| probe.awaits_first())
    }

    pub fn vram_by_attempt(&self) -> (i64, HashMap<AttemptId, u64>) {
        if self.vram_reading().is_none() {
            return (0, HashMap::new());
        }
        (self.vram_probe_at, self.vram_used.clone())
    }

    /// What a finished attempt teaches about VRAM: its peak if one was
    /// attributed; zero only if a fresh probe saw it run and none of its
    /// processes left for a cgroup the attribution might have missed;
    /// otherwise unknown. A zero learned wrongly lets two trainers onto
    /// one card.
    pub fn finish_vram(&mut self, attempt: AttemptId, escaped: bool) -> Option<u64> {
        let covered = self.vram_covered.remove(&attempt);
        let peak = self.vram_peaks.remove(&attempt);
        peak.filter(|&bytes| bytes > 0)
            .or((covered && !escaped).then_some(0))
    }

    /// Choose CPUs for a new attempt, given the cpusets already pinned.
    pub fn allocate(&self, pinned: &[String], count: u32) -> Vec<u32> {
        let mut load: BTreeMap<u32, u32> = BTreeMap::new();
        for list in pinned {
            for cpu in cgroup::parse_cpu_list(list).unwrap_or_default() {
                *load.entry(cpu).or_default() += 1;
            }
        }
        resources::allocate_cpus(&self.topology, &load, count)
    }
}

/// The attempt a GPU process belongs to: its own cgroup is an attempt
/// scope, or one an attempt's descendants escaped into, or one of its
/// ancestors is in either. Reads only that line of ancestors: most GPU
/// processes are the desktop's, and are looked up at every probe.
fn attribute_pid(pid: i32, escaped: &HashMap<&str, AttemptId>) -> Option<AttemptId> {
    let mut current = pid;
    for _ in 0..64 {
        let cgroup = cgroup::process_cgroup(current)?;
        if let Some(attempt) = attempt_of_cgroup(&cgroup).or_else(|| escaped.get(cgroup.as_str()).copied()) {
            return Some(attempt);
        }
        current = identity::proc_stat(current)?.ppid;
        if current <= 1 {
            return None;
        }
    }
    None
}

/// The online CPUs this daemon may use, by core: attempts cannot be granted
/// CPUs outside the daemon's own affinity (the user manager's cpuset).
fn allowed_topology() -> Vec<Vec<u32>> {
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    let ok = unsafe { libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set) } == 0;
    cgroup::cpu_topology()
        .into_iter()
        .map(|core| {
            core.into_iter()
                .filter(|&cpu| !ok || unsafe { libc::CPU_ISSET(cpu as usize, &set) })
                .collect::<Vec<_>>()
        })
        .filter(|core| !core.is_empty())
        .collect()
}

/// Where systemd puts a slice unit below the manager: `a-b.slice` lives
/// in `a.slice/a-b.slice`.
pub fn slice_path(slice: &str) -> String {
    let stem = slice.trim_end_matches(".slice");
    let mut path = String::new();
    let mut prefix = String::new();
    for part in stem.split('-') {
        if !prefix.is_empty() {
            prefix.push('-');
        }
        prefix.push_str(part);
        path.push('/');
        path.push_str(&prefix);
        path.push_str(".slice");
    }
    path
}

/// `mlq-<job>-<attempt>-<token>.scope` anywhere in a cgroup path.
pub fn attempt_of_cgroup(path: &str) -> Option<AttemptId> {
    let scope = path
        .split('/')
        .find(|part| part.starts_with("mlq-") && part.ends_with(".scope"))?;
    scope.trim_start_matches("mlq-").split('-').nth(1)?.parse().ok()
}

/// The job of an attempt scope's unit name.
fn job_of_scope(name: &str) -> Option<JobId> {
    name.strip_prefix("mlq-")?
        .strip_suffix(".scope")?
        .split('-')
        .next()?
        .parse()
        .ok()
}

fn at_limit(reading: &cgroup::LimitReading) -> bool {
    reading.limit.is_some_and(|limit| {
        u128::from(reading.resident) * 1000 >= u128::from(limit) * u128::from(AT_LIMIT_PERMILLE)
    })
}

pub fn scope_unit(job: JobId, attempt: AttemptId, token: &str) -> String {
    let short: String = token.chars().filter(char::is_ascii_alphanumeric).take(8).collect();
    format!("mlq-{job}-{attempt}-{short}.scope")
}

pub fn scope_spec(
    config: &Config,
    unit: String,
    forecast: &Forecast,
    cap: Option<u64>,
    cpus: &str,
) -> ScopeSpec {
    ScopeSpec {
        unit,
        slice: config.isolation.slice.clone(),
        memory_max: cap,
        cpu_millis: forecast.cpu_millis,
        cpus: cgroup::parse_cpu_list(cpus).unwrap_or_default(),
        oom_score_adj: config.isolation.ramp_oom_score_adj,
        settled_oom_score_adj: config.isolation.settled_oom_score_adj,
    }
}

/// The runner's latest reading of an attempt: the live file's, or the
/// attempt directory's if that is newer (a runner that predates the live
/// file, or cannot write it). Compared by the runner's monotonic clock. A
/// live file its runner keeps refreshing needs no comparison.
pub fn usage(paths: &Paths, attempt: AttemptId) -> Option<Usage> {
    let read = |path: PathBuf| artifacts::read_artifact::<Usage>(&path).ok().flatten();
    let live = read(paths.live_usage(attempt));
    if live.as_ref().is_some_and(|usage| (0..LIVE_USAGE_FRESH_MS).contains(&(now_ms() - usage.sampled_at))) {
        return live;
    }
    let durable = read(paths.attempt_dir(attempt).join(USAGE_FILE));
    [live, durable].into_iter().flatten().max_by_key(|usage| usage.wall_ms)
}

/// Runners write usage every second; one this recent is being refreshed.
const LIVE_USAGE_FRESH_MS: i64 = 5_000;

/// How an attempt ended, as far as learning from it goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ending {
    pub state: AttemptState,
    /// Killed for making no progress.
    pub stalled: bool,
    /// Ran out of memory: its own cap, the slice's, or the card's.
    pub oom: bool,
    /// The probe saw it use VRAM.
    pub used_gpu: bool,
}

/// Whether a finished attempt's peaks may teach the next forecast. A
/// sample is trusted over a declaration, so a wrong one is worse than
/// none: the job is charged what it did not show and starts beside work it
/// cannot fit beside. Only a run that did its work counts: one that
/// succeeded, or failed after the ramp where most jobs reach their peak.
/// Never a cancel or a stall kill, whose run may have been waiting all
/// along, nor a mostly idle run that never touched the GPU (a GPU-bound
/// job may barely use a CPU). An OOM always counts: at its own cap the
/// peak is the job's, and one cut short by contention is kept as a lower
/// bound (`Sample::bound`).
pub fn learnable(usage: &Usage, ending: Ending, ramp_ms: u64) -> bool {
    if usage.resident_peak == 0 || ending.state == AttemptState::Cancelled {
        return false;
    }
    if ending.oom {
        return true;
    }
    let idle = !ending.used_gpu
        && usage.cpu_usage_usec < resources::IDLE_MILLIS.saturating_mul(usage.wall_ms);
    match ending.state {
        _ if ending.stalled || idle => false,
        AttemptState::Succeeded => true,
        _ => usage.wall_ms >= ramp_ms,
    }
}

/// Readings for the CPU rate are kept at least this far apart, so one
/// rate spans a burst rather than a sampling tick.
pub const RATE_STEP_MS: i64 = 15_000;
/// How far back the recent CPU rate looks: a job is charged its busiest
/// span in this window, so a burst every few minutes stays charged.
pub const RATE_WINDOW_MS: i64 = 300_000;
/// Readings further apart than this (or a usage file this stale) are a gap
/// in sampling, not a span: the history restarts after it.
const RATE_GAP_MS: i64 = 4 * RATE_STEP_MS;
/// Smallest CPU charge, and the step charges round up to.
const CPU_CHARGE_STEP: u32 = 250;

/// The host is short of memory once `MemAvailable` is within half the
/// reserve of it: a job or two ramping can take it under, so the jobs'
/// memory stalls may be the machine's and not each job's own.
fn host_short(mem_available: u64, reserve: u64) -> bool {
    mem_available <= reserve.saturating_add(reserve / 2)
}

/// What a running attempt past its ramp is charged against the CPU budget:
/// its recent rate with a quarter's margin, rounded up, never above its
/// grant (it cannot use more than its cpuset) nor below a quarter CPU.
pub fn cpu_charge(rate: u32, grant: u32) -> u32 {
    let margined = rate.saturating_add(rate / 4);
    margined.div_ceil(CPU_CHARGE_STEP).max(1).saturating_mul(CPU_CHARGE_STEP).min(grant.max(CPU_CHARGE_STEP))
}

/// Slack past a time limit and its kill grace, for the runner's poll and
/// the scope's teardown.
const DEADLINE_SLACK_MS: u64 = 5_000;

/// The longest a command may run: its time limit, the SIGTERM grace that
/// follows it, and slack. The runner enforces it, so unlike a forecast wall
/// it is a bound.
pub fn bounded_wall(time_limit_ms: Option<i64>, grace_ms: u64) -> Option<u64> {
    time_limit_ms
        .and_then(|limit| u64::try_from(limit).ok())
        .map(|limit| limit.saturating_add(grace_ms).saturating_add(DEADLINE_SLACK_MS))
}

/// Build the controller's view of one leased attempt. `bound_ms` is
/// [`bounded_wall`] of its time limit: it ends by then at the latest.
/// `cpu_rate` is [`Admission::cpu_rate`].
#[allow(clippy::too_many_arguments)]
pub fn running(
    attempt: AttemptId,
    forecast: Option<Forecast>,
    started_at: Option<i64>,
    usage: Option<&Usage>,
    vram: Option<u64>,
    bound_ms: Option<u64>,
    cpu_rate: Option<u32>,
    ramp_ms: u64,
    now: i64,
) -> Running {
    let forecast = forecast.map(demand).unwrap_or_default();
    let in_ramp = started_at.is_none_or(|at| now.saturating_sub(at) < ramp_ms as i64);
    let wall = match (forecast.wall_ms, bound_ms) {
        (Some(wall), Some(bound)) => Some(wall.min(bound)),
        (wall, bound) => wall.or(bound),
    };
    Running {
        attempt_id: attempt,
        forecast,
        resident: usage.map_or(0, |usage| usage.resident),
        vram,
        // A tiny job's ramp cannot surprise anyone: it is not in the window.
        ramping: !forecast.tiny && in_ramp,
        // While it ramps, or until its rate is known, it may use its whole
        // grant.
        cpu_charge: match cpu_rate {
            Some(rate) if !in_ramp => cpu_charge(rate, forecast.cpu_millis),
            _ => forecast.cpu_millis,
        },
        memory_charge: memory_charge(&forecast, usage, in_ramp),
        ends_at: started_at.zip(wall).map(|(at, wall)| {
            at.saturating_add(i64::try_from(wall).unwrap_or(i64::MAX))
        }),
    }
}

/// How long after its ramp ends a pass may first see an attempt and still
/// take its resident peak for the ramp-end one.
const RAMP_PEAK_SLACK_MS: u64 = 60_000;
/// memory.high moves at least this far, so a pass doesn't rewrite it for
/// every page.
const ELASTIC_STEP: u64 = 64 << 20;
/// oom_score_adj is rewritten this often, for processes forked since and
/// the runner's own settle at ramp end.
const ELASTIC_ADJ_REFRESH: Duration = Duration::from_secs(15);

/// A leased attempt's scope, for the elastic memory.high.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ElasticScope {
    pub unit: String,
    pub started_at: i64,
    /// What the fit charges it ([`memory_charge`]).
    pub charge: u64,
    /// What it would be charged without the measured charge: lent room
    /// when the charge is lower.
    pub forecast: u64,
}

#[derive(Debug, Default)]
struct Elastic {
    highs: HashMap<String, u64>,
    adjs: HashMap<String, (i32, Instant)>,
}

impl Elastic {
    /// The daemon holds the scope's memory.high below what its memory.max
    /// implies.
    fn lowered(&self, unit: &str, max: Option<u64>) -> bool {
        match (self.highs.get(unit), max) {
            (Some(&high), Some(max)) => high < cgroup::memory_high(max),
            _ => false,
        }
    }
}

/// memory.high for each scope, oldest first, from its `(charge, ceiling)`
/// (ceiling: the memory.high its memory.max implies). A scope charged its
/// ceiling keeps it. One charged less (its room lent to the queue) may
/// grow to its charge, plus what is left of `headroom` once older scopes
/// took theirs. Past that it reclaims in its own scope before the slice
/// overflows and the kernel picks a victim among its neighbours: the
/// newest job is throttled first, a job hours in last. The sum of what is
/// handed out never exceeds `headroom`.
pub fn elastic_highs(scopes: &[(u64, u64)], headroom: i128) -> Vec<u64> {
    let mut left = u64::try_from(headroom.max(0)).unwrap_or(u64::MAX);
    scopes
        .iter()
        .map(|&(charge, ceiling)| {
            if charge >= ceiling {
                return ceiling;
            }
            let share = (ceiling - charge).min(left);
            left -= share;
            charge + share
        })
        .collect()
}

/// Write `adj` to every process in the cgroup `dir`, best effort.
fn write_oom_score_adj(dir: &std::path::Path, adj: i32) {
    let Ok(procs) = fs::read_to_string(dir.join("cgroup.procs")) else {
        return;
    };
    for pid in procs.lines().filter(|line| !line.is_empty()) {
        let _ = fs::write(format!("/proc/{pid}/oom_score_adj"), adj.to_string());
    }
}

/// What a running attempt is charged against memory. In its ramp, or if
/// a run of it grew well past its ramp-end peak (np-rank), its forecast:
/// the declaration while unconfirmed. Past it, its peak so far with a
/// quarter's margin, no less than its learned peak and never above the
/// forecast: declarations ran 3-10x real use, and holding them for a whole
/// run kept the GPU at 15% with eight GPU jobs queued. The scope's
/// memory.max stays the declaration; the elastic memory.high makes a job
/// growing past its charge reclaim in its own scope first.
pub fn memory_charge(forecast: &Demand, usage: Option<&Usage>, in_ramp: bool) -> u64 {
    let Some(usage) = usage else {
        return forecast.memory;
    };
    let charge = if in_ramp || forecast.late_peak {
        forecast.memory
    } else {
        let peak = usage.resident_peak.max(usage.resident);
        let margined = (u128::from(peak) * u128::from(resources::MEASURED_MEMORY_PERMILLE) / 1000) as u64;
        margined.max(forecast.memory_floor).min(forecast.memory)
    };
    charge.max(usage.resident)
}

/// The protected job to keep protecting though it exceeds the drained
/// host, or `None` once the verdict is confirmed: held for
/// [`EXCEEDS_CONFIRM_MS`] and, with a fresh VRAM probe, seen on one that
/// much newer than its first sighting. Readings lag an exit (the probe runs
/// every two seconds; CUDA frees on teardown), and a dropped reservation
/// hands what it held to backfill.
pub fn unconfirmed_exceeds(
    since: &mut Option<(JobId, i64)>,
    reserved: Option<JobId>,
    exceeds: bool,
    probe_at: Option<i64>,
    now: i64,
) -> Option<JobId> {
    let Some(job) = reserved.filter(|_| exceeds) else {
        *since = None;
        return None;
    };
    let first = match *since {
        Some((seen, at)) if seen == job => at,
        _ => {
            *since = Some((job, now));
            now
        }
    };
    let confirmed = now >= first + EXCEEDS_CONFIRM_MS
        && probe_at.is_none_or(|at| at >= first + EXCEEDS_CONFIRM_MS);
    (!confirmed).then_some(job)
}

pub fn demand(forecast: Forecast) -> Demand {
    Demand {
        memory: forecast.memory_bytes,
        vram: forecast.vram_bytes,
        cpu_millis: forecast.cpu_millis,
        memory_floor: forecast.memory_floor,
        vram_floor: forecast.vram_floor,
        wall_ms: forecast.wall_ms,
        wall_bounded: false,
        tiny: forecast.tiny,
        late_peak: forecast.late_peak,
    }
}

pub fn controlled(config: &Config) -> bool {
    config.admission.mode == AdmissionMode::Controlled
}

/// Apply the slice's limits. Only MemoryMax among the memory controls: a
/// slice-wide MemoryHigh throttles every job at once, which reads as jobs
/// pressure and shuts admission while doing nothing for the desktop.
pub fn configure_slice(config: &Config) {
    let iso = &config.isolation;
    let mut props = Vec::new();
    if let Some(weight) = iso.slice_cpu_weight {
        props.push(format!("CPUWeight={weight}"));
    }
    if let Some(weight) = iso.slice_io_weight {
        props.push(format!("IOWeight={weight}"));
    }
    if let Some(max) = iso.slice_memory_max {
        props.push(format!("MemoryMax={}", max.0));
        props.push("MemorySwapMax=0".to_string());
    }
    if let Err(err) = cgroup::configure_slice(&iso.slice, &props) {
        tracing::warn!("configuring {}: {err}", iso.slice);
    }
}

/// The configured probe.
struct Gpu {
    probe: String,
    rich: RichQuery,
    /// A path names a particular program, perhaps a stand-in: that is run.
    driver: Option<Driver>,
}

impl Gpu {
    fn new(probe: String) -> Self {
        let driver = (probe == NVIDIA_SMI).then(Driver::default);
        Self { probe, rich: RichQuery::default(), driver }
    }
}

impl probe::Source for Gpu {
    fn read(&mut self) -> Option<VramReading> {
        if let Some(reading) = self.driver.as_mut().and_then(|driver| driver.read(Instant::now())) {
            return Some(reading);
        }
        let try_rich = self.rich.due(Instant::now());
        match probe_once(&self.probe, try_rich) {
            Ok((reading, was_rich)) => {
                if try_rich {
                    self.rich.answered(was_rich, Instant::now());
                }
                Some(reading)
            }
            Err(err) => {
                tracing::debug!("VRAM probe: {err}");
                None
            }
        }
    }

    fn holds(&self) -> bool {
        self.driver.as_ref().is_some_and(|driver| driver.helper.is_some())
    }

    fn release(&mut self) {
        if let Some(driver) = &mut self.driver {
            driver.helper = None;
        }
    }
}

const NVIDIA_SMI: &str = "nvidia-smi";
/// How long `nvidia-smi` stands in for a library that could not be loaded or
/// failed before it is tried again.
const DRIVER_RETRY: Duration = Duration::from_secs(60);

/// The driver's library in place of `nvidia-smi`, while it answers.
#[derive(Default)]
struct Driver {
    helper: Option<nvml::Helper>,
    retry_at: Option<Instant>,
}

impl Driver {
    fn read(&mut self, now: Instant) -> Option<VramReading> {
        if self.retry_at.is_some_and(|at| now < at) {
            return None;
        }
        let cards = match self.helper.take() {
            Some(helper) => Ok(helper),
            None => nvml::Helper::spawn(),
        }
        .and_then(|mut helper| {
            let cards = helper.cards(VRAM_PROBE_TIMEOUT)?;
            self.helper = Some(helper);
            Ok(cards)
        });
        match cards {
            Ok(cards) => {
                self.retry_at = None;
                reading_of(&cards)
            }
            Err(err) => {
                // Said once, not at every retry of a host without the library.
                if self.retry_at.is_none() {
                    tracing::warn!("running nvidia-smi for VRAM readings instead of NVML: {err}");
                }
                self.retry_at = Some(now + DRIVER_RETRY);
                None
            }
        }
    }
}

/// Summed over the cards: placement across them is not modelled.
fn reading_of(cards: &[nvml::Card]) -> Option<VramReading> {
    if cards.is_empty() {
        return None;
    }
    let utils: Vec<u32> = cards.iter().filter_map(|card| card.util_pct).collect();
    let powers: Vec<u32> = cards.iter().filter_map(|card| card.power_mw).collect();
    Some(VramReading {
        at: Some(Instant::now()),
        at_ms: now_ms(),
        free: cards.iter().map(|card| card.free).sum(),
        total: cards.iter().map(|card| card.total).sum(),
        gpu_util_pct: (!utils.is_empty()).then(|| utils.iter().sum::<u32>() / utils.len() as u32),
        gpu_power_w: (!powers.is_empty()).then(|| (powers.iter().sum::<u32>() + 500) / 1000),
        processes: cards.iter().flat_map(|card| card.processes.iter().copied()).collect(),
    })
}

/// How long a probe that refused the utilization/power query is spared it.
/// Custom probe scripts and some drivers never answer it, and each refusal
/// costs a whole probe call (up to its timeout) before the plain query.
const RICH_QUERY_RETRY: Duration = Duration::from_secs(600);

/// Whether the probe answers the utilization/power query, as last seen.
#[derive(Debug, Default)]
struct RichQuery {
    /// Refused, and not to be asked again before this.
    retry_at: Option<Instant>,
}

impl RichQuery {
    fn due(&self, now: Instant) -> bool {
        self.retry_at.is_none_or(|at| now >= at)
    }

    fn answered(&mut self, rich: bool, now: Instant) {
        self.retry_at = (!rich).then(|| now + RICH_QUERY_RETRY);
    }
}

fn run_with_timeout(probe: &str, args: &[&str]) -> std::io::Result<String> {
    let args: Vec<String> = args.iter().map(|arg| arg.to_string()).collect();
    let done = cgroup::run_bounded(probe, &args, VRAM_PROBE_TIMEOUT)?;
    // An unknown status (auto-reaped) is judged by the parse that follows.
    if done.success == Some(false) {
        return Err(std::io::Error::other(format!("{probe} failed: {}", done.stderr.trim())));
    }
    Ok(done.stdout)
}

const GPU_QUERY: &str = "--query-gpu=memory.free,memory.total";
const RICH_GPU_QUERY: &str = "--query-gpu=memory.free,memory.total,utilization.gpu,power.draw";
const CSV: &str = "--format=csv,noheader,nounits";

/// One reading, and whether it came from the utilization/power query.
/// `rich` asks for it first, falling back to the plain query; the process
/// list is taken right after whichever answered, so free memory and its
/// attribution are as close together as two calls allow.
fn probe_once(probe: &str, rich: bool) -> std::io::Result<(VramReading, bool)> {
    let rich_gpu = rich
        .then(|| run_with_timeout(probe, &[RICH_GPU_QUERY, CSV]).ok())
        .flatten()
        .filter(|gpu| parse_probe_reading(gpu, "").is_some());
    let (gpu, was_rich) = match rich_gpu {
        Some(gpu) => (gpu, true),
        None => (run_with_timeout(probe, &[GPU_QUERY, CSV])?, false),
    };
    let apps = run_with_timeout(probe, &["--query-compute-apps=pid,used_memory", CSV])?;
    parse_probe_reading(&gpu, &apps)
        .map(|reading| (reading, was_rich))
        .ok_or_else(|| std::io::Error::other("unparseable nvidia-smi output"))
}

/// Free and total VRAM, and per-process use as `(pid, bytes)`.
#[cfg(test)]
pub type Parsed = (u64, u64, Vec<(i32, u64)>);

/// `free, total` MiB per GPU (summed over GPUs: placement across cards is
/// not modelled), optional `utilization.gpu` (%) and `power.draw` (W),
/// and `pid, MiB` lines, to bytes.
pub fn parse_probe_reading(gpu: &str, apps: &str) -> Option<VramReading> {
    let mut free = 0u64;
    let mut total = 0u64;
    let mut cards = 0u32;
    let mut util_sum = 0u64;
    let mut util_cards = 0u32;
    let mut power_sum = 0.0f64;
    let mut power_cards = 0u32;
    for line in gpu.lines().filter(|line| !line.trim().is_empty()) {
        let mut cols = line.split(',');
        let f = cols.next()?.trim().parse::<u64>().ok()?;
        let t = cols.next()?.trim().parse::<u64>().ok()?;
        free = free.saturating_add(f);
        total = total.saturating_add(t);
        cards += 1;
        if let Some(u) = cols.next().and_then(|s| s.trim().parse::<u64>().ok()) {
            util_sum = util_sum.saturating_add(u);
            util_cards += 1;
        }
        if let Some(p) = cols.next().and_then(|s| s.trim().parse::<f64>().ok())
            && p.is_finite()
            && p >= 0.0
        {
            power_sum += p;
            power_cards += 1;
        }
    }
    if cards == 0 {
        return None;
    }
    let processes = apps
        .lines()
        .filter_map(|line| {
            let (pid, used) = line.split_once(',')?;
            Some((
                pid.trim().parse().ok()?,
                used.trim().parse::<u64>().ok()?.saturating_mul(resources::MIB),
            ))
        })
        .collect();
    Some(VramReading {
        at: Some(Instant::now()),
        at_ms: now_ms(),
        free: free.saturating_mul(resources::MIB),
        total: total.saturating_mul(resources::MIB),
        gpu_util_pct: (util_cards > 0).then(|| (util_sum / u64::from(util_cards)) as u32),
        gpu_power_w: (power_cards > 0).then(|| power_sum.round() as u32),
        processes,
    })
}

/// `free, total` MiB per GPU (summed over GPUs: placement across cards is
/// not modelled) and `pid, MiB` lines, to bytes.
#[cfg(test)]
pub fn parse_probe(gpu: &str, apps: &str) -> Option<Parsed> {
    let reading = parse_probe_reading(gpu, apps)?;
    Some((reading.free, reading.total, reading.processes))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A jobs slice on disk: `scopes` are (unit, memory.current,
    /// memory.max, memory.events high count, memory.pressure full %).
    fn fake_slice(dir: &std::path::Path, slice_full: f64, scopes: &[(&str, u64, u64, u64, f64)]) {
        let psi = |full: f64| {
            format!(
                "some avg10={full:.2} avg60=0.00 avg300=0.00 total=1\n\
                 full avg10={full:.2} avg60=0.00 avg300=0.00 total=1\n"
            )
        };
        fs::write(dir.join("memory.pressure"), psi(slice_full)).unwrap();
        fs::write(dir.join("memory.max"), format!("{}\n", 54u64 << 30)).unwrap();
        fs::write(dir.join("memory.current"), format!("{}\n", 10u64 << 30)).unwrap();
        fs::write(dir.join("memory.stat"), "file 0\nshmem 0\n").unwrap();
        for &(unit, current, max, high_events, full) in scopes {
            let scope = dir.join(unit);
            fs::create_dir_all(&scope).unwrap();
            fs::write(scope.join("memory.current"), format!("{current}\n")).unwrap();
            fs::write(scope.join("memory.max"), format!("{max}\n")).unwrap();
            fs::write(scope.join("memory.high"), format!("{}\n", cgroup::memory_high(max))).unwrap();
            fs::write(
                scope.join("memory.events"),
                format!("low 0\nhigh {high_events}\nmax 0\noom 0\noom_kill 0\n"),
            )
            .unwrap();
            fs::write(scope.join("memory.pressure"), psi(full)).unwrap();
        }
    }

    #[test]
    fn cards_are_summed_and_their_utilization_averaged() {
        let gib = 1u64 << 30;
        let card = nvml::Card { free: 4 * gib, total: 32 * gib, util_pct: Some(90), power_mw: Some(300_400), processes: vec![(7, gib)] };
        let quiet = nvml::Card { util_pct: None, power_mw: Some(20_200), processes: vec![(7, 2 * gib), (8, gib)], ..card.clone() };
        let reading = reading_of(&[card, quiet]).unwrap();
        assert_eq!((reading.free, reading.total), (8 * gib, 64 * gib));
        assert_eq!((reading.gpu_util_pct, reading.gpu_power_w), (Some(90), Some(321)));
        assert_eq!(reading.processes, [(7, gib), (7, 2 * gib), (8, gib)]);
        assert!(reading_of(&[]).is_none());
    }

    fn fake_admission(slice: &std::path::Path) -> Admission {
        let mut adm = Admission::new(&Config::default());
        adm.desktop.clear();
        // The real host's MemAvailable must not decide a test.
        adm.memory_reserve = 0;
        adm.slice = Some(slice.to_path_buf());
        adm.slice_files = Some(Files::new(slice.to_path_buf()));
        adm
    }

    /// A time limit bounds when an attempt ends, with its kill grace; a
    /// forecast wall within it still decides.
    #[test]
    fn a_time_limit_bounds_the_end_of_a_running_attempt() {
        let bound = bounded_wall(Some(900_000), 30_000);
        assert_eq!(bound, Some(935_000));
        let forecast = resources::forecast(&resources::Declared::default(), &[], &[], &resources::ForecastPolicy::default());
        let end = |forecast: Forecast, bound| running(1, Some(forecast), Some(1_000), None, None, bound, None, 30_000, 2_000).ends_at;
        assert_eq!(end(forecast, None), None);
        assert_eq!(end(forecast, bound), Some(936_000));
        let short = Forecast { wall_ms: Some(60_000), ..forecast };
        assert_eq!(end(short, bound), Some(61_000));
    }

    /// Live, 2026-11-22: GPU jobs granted 4 CPUs averaged 0.2-1.4, and the
    /// summed grants held the GPU at 13% with nine GPU jobs queued. Past
    /// its ramp a job is charged its busiest recent span, with margin.
    #[test]
    fn a_running_job_is_charged_its_recent_cpu_use_after_its_ramp() {
        assert_eq!(cpu_charge(0, 4000), 250, "a floor");
        assert_eq!(cpu_charge(700, 4000), 1000, "875 rounds up");
        assert_eq!(cpu_charge(3900, 4000), 4000, "never above the grant");
        let mut adm = Admission::new(&Config::default());
        let at = |sampled_at: i64, cpu_secs: u64| Usage {
            sampled_at,
            cpu_usage_usec: cpu_secs * 1_000_000,
            ..Usage::default()
        };
        assert_eq!(adm.cpu_rate(7, &at(0, 0), Some(0), 0), None, "one reading is no rate");
        assert_eq!(adm.cpu_rate(7, &at(5_000, 5), Some(0), 5_000), None, "too close to span a burst");
        // 15 s at one CPU, then 15 s at three.
        assert_eq!(adm.cpu_rate(7, &at(15_000, 15), Some(0), 15_000), Some(1000));
        assert_eq!(adm.cpu_rate(7, &at(30_000, 60), Some(0), 30_000), Some(3000));
        // The burst is charged until it leaves the five-minute window.
        let mut cpu = 60;
        let mut rate = None;
        for step in 3..=22 {
            cpu += 15;
            rate = adm.cpu_rate(7, &at(step * 15_000, cpu), Some(0), step * 15_000);
            if step * 15_000 < 30_000 + RATE_WINDOW_MS {
                assert_eq!(rate, Some(3000), "step {step}");
            }
        }
        assert_eq!(rate, Some(1000));
        // Ramping, or without a rate, it is charged its grant.
        let forecast = resources::forecast(&resources::Declared::default(), &[], &[], &resources::ForecastPolicy::default());
        let charge = |started: i64, rate| running(1, Some(forecast), Some(started), None, None, None, rate, 30_000, 100_000).cpu_charge;
        assert_eq!(charge(0, Some(700)), 1000);
        assert_eq!(charge(0, None), 4000);
        assert_eq!(charge(90_000, Some(700)), 4000, "still ramping");
        adm.retain_cpu_samples(&HashSet::new());
        assert_eq!(adm.cpu_rate(7, &at(400_000, 500), Some(0), 400_000), None);
    }

    /// Red team: after a daemon restart (or a gap in sampling) one quiet
    /// span would charge a job that bursts every two minutes a quarter
    /// CPU, and every running job at once. Until the readings cover the
    /// rate window again, it is charged its grant.
    #[test]
    fn a_rate_needs_its_window_covered_after_a_gap() {
        let mut adm = Admission::new(&Config::default());
        let at = |sampled_at: i64, cpu_secs: u64| Usage {
            sampled_at,
            cpu_usage_usec: cpu_secs * 1_000_000,
            ..Usage::default()
        };
        let hour = 3_600_000;
        // Fresh history on an hour-old attempt.
        let mut rate = None;
        for step in 0..=20 {
            let t = hour + step * 15_000;
            rate = adm.cpu_rate(7, &at(t, step as u64 * 15), Some(0), t);
            if step * 15_000 < RATE_WINDOW_MS {
                assert_eq!(rate, None, "step {step}");
            }
        }
        assert_eq!(rate, Some(1000));
        // A two-minute gap restarts it.
        let t = hour + 20 * 15_000 + 120_000;
        assert_eq!(adm.cpu_rate(7, &at(t, 100), Some(0), t), None);
        assert_eq!(adm.cpu_rate(7, &at(t + 15_000, 101), Some(0), t + 15_000), None);
        // A usage file its runner stopped refreshing.
        assert_eq!(adm.cpu_rate(7, &at(t + 15_000, 101), Some(0), t + 120_000), None);
    }

    /// Live, 2026-11-22: three jobs charged their 8G declarations used
    /// 1.1-1.9G and held the GPU at 15%. Past its ramp a job is charged its
    /// peak so far with margin; np-rank, at 2G now but 11.2G at its peak,
    /// stays charged near its 13G cap.
    #[test]
    fn past_its_ramp_a_job_is_charged_its_peak_with_margin() {
        let gib = 1u64 << 30;
        let declared = Demand { memory: 8 * gib, ..Demand::default() };
        let used = |resident: u64, peak: u64| Usage { resident, resident_peak: peak, ..Usage::default() };
        let quiet = used(gib, 2 * gib);
        assert_eq!(memory_charge(&declared, Some(&quiet), true), 8 * gib, "ramping: the declaration");
        assert_eq!(memory_charge(&declared, Some(&quiet), false), 5 * gib / 2);
        assert_eq!(memory_charge(&declared, None, false), 8 * gib, "unmeasured");
        let late = Demand { late_peak: true, ..declared };
        assert_eq!(memory_charge(&late, Some(&quiet), false), 8 * gib, "a late peak in its history");
        let learned = Demand { memory_floor: 3 * gib, ..declared };
        assert_eq!(memory_charge(&learned, Some(&quiet), false), 3 * gib, "no less than its learned peak");
        let np_rank = Demand { memory: 13 * gib, ..Demand::default() };
        assert_eq!(memory_charge(&np_rank, Some(&used(2 * gib, 11 * gib + gib / 5)), false), 13 * gib);
        assert_eq!(memory_charge(&declared, Some(&used(9 * gib, 9 * gib)), false), 9 * gib, "never below what it holds");
    }

    /// Room lent past the charges goes oldest first, and never sums past
    /// the headroom; a scope charged its ceiling keeps it.
    #[test]
    fn elastic_highs_lend_the_headroom_oldest_first() {
        let gib = 1u64 << 30;
        let scopes = [(2 * gib, 7 * gib), (3 * gib, 3 * gib), (gib, 10 * gib)];
        assert_eq!(elastic_highs(&scopes, 4 * i128::from(gib)), vec![6 * gib, 3 * gib, gib]);
        assert_eq!(elastic_highs(&scopes, 6 * i128::from(gib)), vec![7 * gib, 3 * gib, 2 * gib]);
        assert_eq!(elastic_highs(&scopes, -i128::from(gib)), vec![2 * gib, 3 * gib, gib]);
        assert_eq!(elastic_highs(&scopes, i128::MAX), vec![7 * gib, 3 * gib, 10 * gib]);
    }

    /// The daemon writes memory.high, restores it once room returns, and
    /// judges a scope at a high it lowered against its declaration: that
    /// reclaim is the queue's shortage, its PSI counts, and its owner is
    /// not told to raise --memory.
    #[test]
    fn a_lowered_memory_high_is_written_and_not_the_jobs_own_limit() {
        let dir = tempfile::tempdir().unwrap();
        let gib = 1u64 << 30;
        let (old, new) = ("mlq-1-1-abcdef12.scope", "mlq-2-2-abcdef12.scope");
        fake_slice(dir.path(), 0.0, &[(old, gib, 8 * gib, 0, 0.0), (new, gib, 8 * gib, 0, 0.0)]);
        let mut adm = fake_admission(dir.path());
        let scope = |unit: &str, started_at| ElasticScope { unit: unit.into(), started_at, charge: 2 * gib, forecast: 8 * gib };
        let isolation = Config::default().isolation;
        let high = |unit: &str| -> u64 { fs::read_to_string(dir.path().join(unit).join("memory.high")).unwrap().trim().parse().unwrap() };
        adm.apply_elastic(&[scope(new, 2), scope(old, 1)], i128::from(gib), &isolation);
        assert_eq!((high(old), high(new)), (3 * gib, 2 * gib), "the newest gets none of the room");
        // The new job reclaims at 2G: high events climb, resident at the line.
        let limits = Config::default().admission.limits();
        let at_high = (new, 2 * gib, 8 * gib, 50u64, 30.0);
        fake_slice(dir.path(), 30.0, &[(old, gib, 8 * gib, 0, 0.0), at_high]);
        adm.host();
        fake_slice(dir.path(), 30.0, &[(old, gib, 8 * gib, 0, 0.0), (new, 2 * gib, 8 * gib, 90, 30.0)]);
        let trip = crate::controller::pressure_trip(&adm.host(), &limits);
        assert!(adm.scopes.iter().all(|scope| !scope.at_own_limit));
        assert!(trip.is_none(), "one scope stalling alone, nothing short: {trip:?}");
        // Room returns: both are restored to what their memory.max implies.
        adm.apply_elastic(&[scope(new, 2), scope(old, 1)], 100 * i128::from(gib), &isolation);
        let ceiling = cgroup::memory_high(8 * gib);
        assert_eq!((high(old), high(new)), (ceiling, ceiling));
        assert!(!adm.elastic.lowered(new, Some(8 * gib)));
    }

    /// The hold spans passes, not the time an empty queue ran none.
    #[test]
    fn a_short_host_is_held_short_only_while_it_is_watched() {
        let mut adm = Admission::new(&Config::default());
        let t0 = Instant::now();
        assert!(adm.short_held(true, t0));
        let later = t0 + controller::EPISODE_CALM;
        assert!(!adm.short_held(false, later), "calm was not seen beginning");
        assert!(adm.short_held(true, later + controller::EPISODE_CALM));
    }

    /// The ramp-end peak is noted only by a pass that sees the attempt
    /// soon after its ramp ends, and once.
    #[test]
    fn the_ramp_end_peak_is_noted_once_near_the_ramp_end() {
        let mut adm = Admission::new(&Config::default());
        let used = |peak: u64| Usage { resident_peak: peak, ..Usage::default() };
        adm.note_ramp_peak(1, Some(0), &used(1), 120_000, 100_000);
        assert_eq!(adm.ramp_peaks.get(&1), None, "still ramping");
        adm.note_ramp_peak(1, Some(0), &used(2), 120_000, 121_000);
        adm.note_ramp_peak(1, Some(0), &used(3), 120_000, 125_000);
        assert_eq!(adm.take_ramp_peak(1), Some(2));
        adm.note_ramp_peak(2, Some(0), &used(5), 120_000, 3_600_000);
        assert_eq!(adm.take_ramp_peak(2), None, "first seen an hour in: after a restart");
    }

    /// A tiny job holds no ramp-window slot, even just started.
    #[test]
    fn a_tiny_job_is_never_ramping() {
        let declared = resources::Declared {
            memory_bytes: Some(1 << 28),
            cpu_millis: Some(1000),
            vram_bytes: Some(0),
            ..resources::Declared::default()
        };
        let forecast = resources::forecast(&declared, &[], &[], &resources::ForecastPolicy::default());
        assert!(forecast.tiny);
        let just_started = |forecast| running(1, Some(forecast), Some(0), None, None, None, None, 30_000, 1_000).ramping;
        assert!(!just_started(forecast));
        assert!(just_started(Forecast { tiny: false, ..forecast }));
    }

    /// Red team rt12 (live, 23035): one job thrashing at its own 3G cap
    /// pushed the slice's memory full to 75-91%, and the gate held every
    /// start while the host had 25 GB available.
    #[test]
    fn rt12_a_job_thrashing_at_its_own_cap_does_not_hold_the_queue() {
        let dir = tempfile::tempdir().unwrap();
        let cap = 3u64 << 30;
        fake_slice(
            dir.path(),
            75.0,
            &[
                ("mlq-23035-18206-87a4d1ba.scope", cap - (20 << 20), cap, 8306, 91.0),
                ("mlq-23033-18204-2940d534.scope", 4 << 30, 14 << 30, 0, 0.0),
            ],
        );
        let limits = Config::default().admission.limits();
        let mut adm = fake_admission(dir.path());
        let host = adm.host();
        assert_eq!(crate::controller::pressure_trip(&host, &limits), None);
    }

    /// Red team B2: the jobs slice sits near its cap on page cache alone
    /// (rt3: 43 of 44 GiB, 30 of it cache, and cache of finished scopes
    /// stays charged). Measured raw, it read as squeezed and the slice's
    /// PSI, the thrashing job's, held every start again.
    #[test]
    fn rt12_a_slice_full_of_page_cache_is_not_squeezed() {
        let dir = tempfile::tempdir().unwrap();
        let cap = 3u64 << 30;
        fake_slice(dir.path(), 75.0, &[("mlq-23035-18206-87a4d1ba.scope", cap - (20 << 20), cap, 8306, 91.0)]);
        fs::write(dir.path().join("memory.max"), format!("{}\n", 44u64 << 30)).unwrap();
        fs::write(dir.path().join("memory.current"), format!("{}\n", 43u64 << 30)).unwrap();
        fs::write(dir.path().join("memory.stat"), format!("file {}\nshmem 0\n", 30u64 << 30)).unwrap();
        let limits = Config::default().admission.limits();
        let mut adm = fake_admission(dir.path());
        assert_eq!(crate::controller::pressure_trip(&adm.host(), &limits), None);
        // Resident at the cap: squeezed, and the slice counts.
        fs::write(dir.path().join("memory.stat"), "file 0\nshmem 0\n").unwrap();
        assert!(crate::controller::pressure_trip(&adm.host(), &limits).is_some());
    }

    /// Red team S2: with the host at its reserve, a job at its own limit is
    /// squeezed by everyone, not just itself.
    #[test]
    fn a_host_at_its_reserve_counts_scopes_at_their_limit() {
        let dir = tempfile::tempdir().unwrap();
        let cap = 3u64 << 30;
        fake_slice(dir.path(), 40.0, &[("mlq-1-1-abcdef12.scope", cap, cap, 9, 91.0)]);
        let limits = Config::default().admission.limits();
        let mut adm = fake_admission(dir.path());
        assert_eq!(crate::controller::pressure_trip(&adm.host(), &limits), None);
        adm.memory_reserve = u64::MAX;
        assert!(crate::controller::pressure_trip(&adm.host(), &limits).is_some());
    }

    /// Red team S2: page cache filling a scope to its limit is not the job
    /// thrashing there; only resident memory (or climbing limit events)
    /// marks it.
    #[test]
    fn page_cache_alone_does_not_put_a_scope_at_its_limit() {
        let dir = tempfile::tempdir().unwrap();
        let cap = 8u64 << 30;
        let unit = "mlq-5-50-abcdef12.scope";
        fake_slice(dir.path(), 30.0, &[(unit, cap, cap, 0, 30.0)]);
        fs::write(dir.path().join(unit).join("memory.stat"), format!("file {}\nshmem 0\n", 6u64 << 30)).unwrap();
        let limits = Config::default().admission.limits();
        let mut adm = fake_admission(dir.path());
        assert_eq!(crate::controller::pressure_trip(&adm.host(), &limits), None);
        assert!(!adm.scopes[0].at_own_limit);
        adm.memory_reserve = u64::MAX;
        assert!(crate::controller::pressure_trip(&adm.host(), &limits).is_some());
    }

    /// Red team S3: a cgroup in the slice that is no attempt scope (one a
    /// descendant escaped into, a nested slice) still counts.
    #[test]
    fn other_children_of_the_slice_are_never_at_their_own_limit() {
        let dir = tempfile::tempdir().unwrap();
        let cap = 1u64 << 30;
        fake_slice(dir.path(), 30.0, &[("escaped.scope", cap, cap, 50, 30.0)]);
        let limits = Config::default().admission.limits();
        let mut adm = fake_admission(dir.path());
        assert!(crate::controller::pressure_trip(&adm.host(), &limits).is_some(), "it always counts");
        assert_eq!(adm.scopes[0].job, None);
        assert!(!adm.scopes[0].at_own_limit);
        // Its pressure is never discounted as its own: beside a job at its
        // cap it counts.
        let at_cap = ("mlq-2-2-abcdef12.scope", cap, cap, 9, 91.0);
        fake_slice(dir.path(), 30.0, &[("escaped.scope", cap, cap, 50, 30.0), at_cap]);
        let trip = crate::controller::pressure_trip(&adm.host(), &limits).unwrap();
        assert!(trip.starts_with("jobs memory full 30.00%"), "{trip}");
    }

    #[test]
    fn pressure_its_own_limit_does_not_explain_still_holds_starts() {
        let dir = tempfile::tempdir().unwrap();
        let cap = 3u64 << 30;
        let squeezed = ("mlq-23033-18204-2940d534.scope", 4u64 << 30, 14u64 << 30, 0u64, 20.0);
        fake_slice(
            dir.path(),
            75.0,
            &[("mlq-23035-18206-87a4d1ba.scope", cap - (20 << 20), cap, 8306, 91.0), squeezed],
        );
        let limits = Config::default().admission.limits();
        let mut adm = fake_admission(dir.path());
        let trip = crate::controller::pressure_trip(&adm.host(), &limits).unwrap();
        assert!(trip.starts_with("jobs memory full 20.00%"), "{trip}");
        // The thrashing job is named for status; the squeezed one is not.
        assert_eq!(
            adm.scopes.iter().filter(|s| s.at_own_limit).map(|s| s.job).collect::<Vec<_>>(),
            [Some(23035)]
        );
    }

    #[test]
    fn climbing_limit_events_mark_a_scope_at_its_limit_below_the_line() {
        let dir = tempfile::tempdir().unwrap();
        let cap = 8u64 << 30;
        let unit = "mlq-7-70-abcdef12.scope";
        // Well below its cap now (reclaim just dropped it), but reclaiming.
        fake_slice(dir.path(), 40.0, &[(unit, 5 << 30, cap, 100, 40.0)]);
        let limits = Config::default().admission.limits();
        let mut adm = fake_admission(dir.path());
        // First sight: no earlier count to compare with.
        adm.host();
        assert!(!adm.scopes[0].at_own_limit);
        fake_slice(dir.path(), 40.0, &[(unit, 5 << 30, cap, 180, 40.0)]);
        assert_eq!(crate::controller::pressure_trip(&adm.host(), &limits), None);
        // Still held as at its limit while its PSI decays.
        assert_eq!(crate::controller::pressure_trip(&adm.host(), &limits), None);
        assert!(adm.scopes[0].at_own_limit);
    }

    /// Live, 2026-11-22: 23122 read 11-21% memory full at half its 5G cap
    /// (mmap'd parquet refaulting) with 24 GB available and no scope at a
    /// limit, and held every start. A job's own churn is not a shortage;
    /// it counts once the host nears its reserve, or beside a job at its
    /// cap.
    #[test]
    fn a_jobs_own_churn_holds_starts_only_when_memory_is_short() {
        let dir = tempfile::tempdir().unwrap();
        let churn = ("mlq-23122-1-abcdef12.scope", 5u64 << 29, 5u64 << 30, 0u64, 20.9);
        fake_slice(dir.path(), 20.9, &[churn]);
        let limits = Config::default().admission.limits();
        let mut adm = fake_admission(dir.path());
        assert_eq!(crate::controller::pressure_trip(&adm.host(), &limits), None);
        // Near the reserve, within its margin: short. (The real host's
        // MemAvailable moves between readings; the bounds leave it room.)
        let available = cgroup::meminfo().unwrap().1;
        adm.memory_reserve = available / 10 * 9;
        let trip = crate::controller::pressure_trip(&adm.host(), &limits).unwrap();
        assert!(trip.starts_with("jobs memory full 20.90%"), "{trip}");
        // Short is held until clear for a minute (see short_held).
        adm.memory_reserve = available / 3;
        assert!(crate::controller::pressure_trip(&adm.host(), &limits).is_some());
        let mut adm = fake_admission(dir.path());
        adm.memory_reserve = available / 3;
        assert_eq!(crate::controller::pressure_trip(&adm.host(), &limits), None);
        // Beside a job at its own cap, the pressure its limit doesn't explain counts.
        let cap = 3u64 << 30;
        fake_slice(dir.path(), 60.0, &[churn, ("mlq-23123-2-abcdef12.scope", cap, cap, 9, 91.0)]);
        let trip = crate::controller::pressure_trip(&adm.host(), &limits).unwrap();
        assert!(trip.starts_with("jobs memory full 20.90%"), "{trip}");
        // Two jobs stalling at once evict each other: MemAvailable, page
        // cache and all, says nothing then.
        let dir = tempfile::tempdir().unwrap();
        let mut adm = fake_admission(dir.path());
        adm.memory_reserve = available / 3;
        let other = ("mlq-23124-3-abcdef12.scope", 5u64 << 29, 5u64 << 30, 0u64, 12.0);
        fake_slice(dir.path(), 30.0, &[churn, other]);
        let trip = crate::controller::pressure_trip(&adm.host(), &limits).unwrap();
        assert!(trip.starts_with("jobs memory full 20.90%"), "{trip}");
        let quiet = ("mlq-23124-3-abcdef12.scope", 5u64 << 29, 5u64 << 30, 0u64, 9.0);
        fake_slice(dir.path(), 30.0, &[churn, quiet]);
        assert_eq!(crate::controller::pressure_trip(&adm.host(), &limits), None, "one stalls, alone");
    }

    /// Red team L1: the host reads short until clear for a minute, so the
    /// gate doesn't flip between counting the slice and ignoring it while
    /// MemAvailable hovers at the line.
    #[test]
    fn the_host_stays_short_until_clear_for_a_minute() {
        let mut adm = Admission::new(&Config::default());
        let t0 = Instant::now();
        let at = |secs: u64| t0 + Duration::from_secs(secs);
        assert!(!adm.short_held(false, at(0)));
        assert!(adm.short_held(true, at(1)));
        assert!(adm.short_held(false, at(2)));
        assert!(adm.short_held(false, at(61)), "59 s clear");
        assert!(adm.short_held(true, at(62)), "short again: the clock restarts");
        assert!(adm.short_held(false, at(63)));
        assert!(adm.short_held(false, at(122)));
        assert!(!adm.short_held(false, at(123)));
    }

    #[test]
    fn an_exceeds_verdict_drops_a_reservation_only_once_confirmed() {
        let mut since = None;
        let pass = |since: &mut _, exceeds, probe, now| unconfirmed_exceeds(since, Some(7), exceeds, probe, now);
        // First sighting at 1000 on a probe from 900: held.
        assert_eq!(pass(&mut since, true, Some(900), 1000), Some(7));
        // Long enough, but no probe that much newer yet: held.
        assert_eq!(pass(&mut since, true, Some(5900), 6500), Some(7));
        // A probe 5 s past the first sighting still says so: dropped.
        assert_eq!(pass(&mut since, true, Some(6000), 6500), None);
        // Fitting again resets it.
        assert_eq!(pass(&mut since, false, Some(7000), 7000), None);
        assert_eq!(pass(&mut since, true, Some(7900), 8000), Some(7));
        // Without a fresh probe (memory, or no GPU), time alone confirms.
        let mut since = None;
        assert_eq!(pass(&mut since, true, None, 0), Some(7));
        assert_eq!(pass(&mut since, true, None, EXCEEDS_CONFIRM_MS), None);
        // A different protected job starts its own clock.
        assert_eq!(unconfirmed_exceeds(&mut since, Some(8), true, None, EXCEEDS_CONFIRM_MS), Some(8));
        // No reservation, nothing held.
        assert_eq!(unconfirmed_exceeds(&mut since, None, true, None, 0), None);
        assert_eq!(since, None);
    }

    #[test]
    fn the_host_is_short_within_half_its_reserve() {
        let gib = 1u64 << 30;
        assert!(host_short(15 * gib, 10 * gib));
        assert!(!host_short(15 * gib + 1, 10 * gib));
        assert!(host_short(0, 0));
        assert!(host_short(u64::MAX, u64::MAX));
    }

    #[test]
    fn a_slice_at_its_own_cap_holds_starts_whatever_the_scopes() {
        let dir = tempfile::tempdir().unwrap();
        let cap = 3u64 << 30;
        fake_slice(dir.path(), 75.0, &[("mlq-1-1-abcdef12.scope", cap, cap, 9, 91.0)]);
        fs::write(dir.path().join("memory.current"), format!("{}\n", 54u64 << 30)).unwrap();
        let limits = Config::default().admission.limits();
        let mut adm = fake_admission(dir.path());
        assert!(crate::controller::pressure_trip(&adm.host(), &limits).is_some());
    }

    /// Red team S1: a GPU-bound job may barely use a CPU (blocking sync,
    /// async dispatch); a run the probe saw on the card is never idle.
    #[test]
    fn a_run_on_the_gpu_is_never_idle() {
        let usage = Usage {
            resident_peak: 2 << 30,
            cpu_usage_usec: 10 * 600_000,
            wall_ms: 600_000,
            ..Usage::default()
        };
        let ending = |used_gpu| Ending {
            state: AttemptState::Succeeded,
            stalled: false,
            oom: false,
            used_gpu,
        };
        assert!(!learnable(&usage, ending(false), 30_000));
        assert!(learnable(&usage, ending(true), 30_000));
        // Still never from a cancel.
        let cancelled = Ending { state: AttemptState::Cancelled, ..ending(true) };
        assert!(!learnable(&usage, cancelled, 30_000));
        let cancelled_oom = Ending { oom: true, ..cancelled };
        assert!(!learnable(&usage, cancelled_oom, 30_000));
    }

    #[test]
    fn slices_nest_by_dash() {
        assert_eq!(slice_path("mlqueue.slice"), "/mlqueue.slice");
        assert_eq!(slice_path("mlq-jobs.slice"), "/mlq.slice/mlq-jobs.slice");
    }

    #[test]
    fn scope_names_round_trip_to_attempts() {
        let unit = scope_unit(12, 345, "9f1c-77aa-bb");
        assert_eq!(unit, "mlq-12-345-9f1c77aa.scope");
        let path = format!("/user.slice/user@1000.service/mlqueue.slice/{unit}");
        assert_eq!(attempt_of_cgroup(&path), Some(345));
        assert_eq!(attempt_of_cgroup(&format!("{path}/worker")), Some(345));
        assert_eq!(attempt_of_cgroup("/user.slice/app.slice/run-1.scope"), None);
    }

    #[test]
    fn probe_output_parses_to_bytes() {
        let (free, total, procs) =
            parse_probe("28000, 32607\n", "4242, 1500\n77, 300\n").unwrap();
        assert_eq!(free, 28000 * resources::MIB);
        assert_eq!(total, 32607 * resources::MIB);
        assert_eq!(procs, vec![(4242, 1500 * resources::MIB), (77, 300 * resources::MIB)]);
        assert!(parse_probe("[N/A], [N/A]\n", "").is_none());
        assert!(parse_probe("", "").is_none());
        let (_, _, none) = parse_probe("100, 200\n", "").unwrap();
        assert!(none.is_empty());

        let rich = parse_probe_reading("28000, 32607, 64, 210.4\n", "").unwrap();
        assert_eq!(rich.free, 28000 * resources::MIB);
        assert_eq!(rich.total, 32607 * resources::MIB);
        assert_eq!(rich.gpu_util_pct, Some(64));
        assert_eq!(rich.gpu_power_w, Some(210));

        let na = parse_probe_reading("12000, 16000, [N/A], [N/A]\n", "").unwrap();
        assert_eq!(na.gpu_util_pct, None);
        assert_eq!(na.gpu_power_w, None);
    }

    #[test]
    fn cpu_now_is_the_rate_over_readings_two_seconds_apart() {
        let mut adm = Admission::new(&Config::default());
        let at = |ms: i64, cpu_ms: u64| Usage {
            sampled_at: ms,
            cpu_usage_usec: cpu_ms * 1_000,
            ..Usage::default()
        };
        assert_eq!(adm.cpu_now(7, &at(0, 0), 0), None, "one reading is no rate");
        assert_eq!(adm.cpu_now(7, &at(1_000, 1_500), 1_000), None, "too close");
        assert_eq!(adm.cpu_now(7, &at(2_000, 3_000), 2_000), Some(1_500));
        // Kept until the next span closes.
        assert_eq!(adm.cpu_now(7, &at(3_000, 3_100), 3_000), Some(1_500));
        assert_eq!(adm.cpu_now(7, &at(4_000, 3_500), 4_000), Some(250));
        // A runner that stopped writing has no current rate.
        assert_eq!(adm.cpu_now(7, &at(4_000, 3_500), 20_000), None);
        // A counter that went backwards (a new runner) starts over.
        assert_eq!(adm.cpu_now(7, &at(30_000, 10), 30_000), None);
    }

    #[test]
    fn a_probe_that_refuses_the_rich_query_is_spared_it_for_a_while() {
        let now = Instant::now();
        let mut rich = RichQuery::default();
        assert!(rich.due(now));
        rich.answered(false, now);
        assert!(!rich.due(now + Duration::from_secs(60)));
        assert!(rich.due(now + RICH_QUERY_RETRY));
        rich.answered(true, now + RICH_QUERY_RETRY);
        assert!(rich.due(now + RICH_QUERY_RETRY));
    }
}
