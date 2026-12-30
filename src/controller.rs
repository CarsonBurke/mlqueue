//! Controlled admission: a feedback controller over measured host state.
//! Pure; the coordinator gathers the readings and commits the decisions.
//!
//! Each pass has two layers. Pass-level gates decide whether anything may
//! start at all: desktop pressure, jobs-slice pressure and the slow-start
//! window. A closed gate starts nothing and protects no one, because the
//! head failing a gate says nothing about whether it fits. When the gates
//! are open, [`ResourceFit`] generalises the count formula's fit check to
//! measured headroom, and the scheduler's protection and backfill rules run
//! unchanged on top of it.
//!
//! The two failure modes it exists to prevent pull in opposite directions:
//! over-admission (jobs that together exceed RAM, so the kernel or the
//! desktop pays) and under-admission (idle hardware behind reservations
//! sized from guesses). Headroom is therefore measured, not declared: the
//! kernel's MemAvailable already counts what running jobs hold, and only
//! their forecast growth beyond what they hold now is reserved on top.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::domain::{AttemptId, JobId};
use crate::process::cgroup::Pressure;
use crate::scheduler::{Candidate, Fit, can_admit};

/// What a job is forecast to need.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Demand {
    pub memory: u64,
    pub vram: u64,
    pub cpu_millis: u32,
    /// The measured peak under `memory`'s margin; 0 if none was learned.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub memory_floor: u64,
    /// The confirmed VRAM peak under `vram`'s margin; 0 if none
    /// (`Forecast::vram_floor`).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub vram_floor: u64,
    /// Forecast wall time, from runs of the same argv.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wall_ms: Option<u64>,
    /// `wall_ms` is enforced by a time limit, not only estimated.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub wall_bounded: bool,
    /// Known small: starts outside the ramp window (`Forecast::tiny`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub tiny: bool,
    /// Its history grew late (`Forecast::late_peak`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub late_peak: bool,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

/// A running (or launching) attempt as the controller sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Running {
    pub attempt_id: AttemptId,
    pub forecast: Demand,
    /// Resident memory now, including cgroups it escaped into.
    pub resident: u64,
    /// VRAM the latest probe attributed to it; `None` if the probe predates
    /// the attempt or never saw it.
    pub vram: Option<u64>,
    /// Started within the ramp window, or not yet started.
    pub ramping: bool,
    /// When it is forecast to finish: start plus forecast wall time.
    pub ends_at: Option<i64>,
    /// CPU charged against the budget: its measured recent use once past
    /// its ramp, else its grant (`forecast.cpu_millis`, its cpuset).
    pub cpu_charge: u32,
    /// Memory charged: its peak so far with margin once past its ramp (if
    /// its history shows no late growth), else `forecast.memory`; never
    /// below what it holds.
    pub memory_charge: u64,
}

/// One reading of the host.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Host {
    pub mem_available: u64,
    pub mem_total: u64,
    /// Total VRAM per the latest probe.
    pub vram_total: Option<u64>,
    /// The jobs slice's MemoryMax less its memory.current, if it has one.
    pub slice_room: Option<u64>,
    /// Free VRAM per the latest probe, if a probe is configured and fresh.
    pub vram_free: Option<u64>,
    /// A probe is configured. When it is but `vram_free` is `None`, the
    /// reading is stale and jobs that need VRAM wait.
    pub vram_probed: bool,
    /// VRAM the latest probe attributes to attempts that no longer hold a
    /// lease: they ended after the probe, or their CUDA memory is still
    /// being released. Not free yet, but not foreign use either: a drained
    /// card gets it back.
    pub vram_ending: u64,
    /// Worst PSI over the protected desktop cgroups.
    pub desktop: Pressure,
    /// PSI of the jobs slice, except `memory_full`: see
    /// [`jobs_memory_full`].
    pub jobs: Pressure,
}

/// Thresholds and budgets, from `[admission]`. PSI values are avg10 in
/// hundredths of a percent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub memory_reserve: u64,
    pub cpu_budget_millis: u32,
    /// What all running attempts' grants (cpusets) may add up to: past the
    /// host's CPUs they overlap.
    pub cpu_grant_cap_millis: u32,
    pub vram_reserve: u64,
    pub desktop_memory_some: u32,
    pub desktop_cpu_some: u32,
    pub desktop_io_full: u32,
    pub jobs_memory_full: u32,
}

/// Why a pass starts nothing, or why one job waits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Blocker {
    /// A desktop cgroup or the jobs slice is under pressure.
    PressureBackoff,
    /// The slow-start window is full of ramping attempts.
    RampLimit,
    /// Attempts from before controlled admission still hold leases.
    LegacyDrain,
    WaitingForMemory,
    WaitingForCpus,
    WaitingForVram,
    /// Forecast above the run-alone ceiling: starts only on an idle queue,
    /// and protects nothing meanwhile.
    NeedsIdleQueue,
    /// More than the host could free even with all of our work drained:
    /// foreign load holds it. Not protected, so it blocks no one.
    ExceedsHost,
}

impl Blocker {
    pub fn code(self) -> &'static str {
        match self {
            Self::PressureBackoff => "pressure_backoff",
            Self::RampLimit => "ramp_limit",
            Self::LegacyDrain => "legacy_drain",
            Self::WaitingForMemory => "waiting_for_memory",
            Self::WaitingForCpus => "waiting_for_cpus",
            Self::WaitingForVram => "waiting_for_vram",
            Self::ExceedsHost => "exceeds_host",
            Self::NeedsIdleQueue => "needs_idle_queue",
        }
    }
}

/// One child cgroup of the jobs slice: its memory pressure, and whether
/// its own limit explains it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScopePressure {
    /// The job, for an attempt scope; `None` for any other child (a cgroup
    /// a descendant escaped into, a nested slice), never at its own limit.
    pub job: Option<JobId>,
    /// memory.pressure `full` avg10, in hundredths.
    pub memory_full: u32,
    /// At its own memory.high or memory.max, or was recently: reclaim
    /// there is the job's own doing, and stalls only the job.
    pub at_own_limit: bool,
}

/// The jobs memory-full pressure that says the machine is short, for the
/// gate. A job thrashing at its own `--memory` cap stalls itself, and the
/// slice's PSI with it: one under-declared job read as the whole queue
/// short of memory and held every start while the host had 25 GB free.
/// A job well under its cap stalls on memory too, refaulting its own mmap'd
/// files or compacting: 23122 read 11-21% full at half its cap with 24 GB
/// available, and held every start for it. Neither is a shortage more
/// starts would deepen.
///
/// So while memory is plentiful (`squeezed` false: the host clear of its
/// reserve and the slice's resident use under its cap) an attempt scope
/// stalling alone is its own churn. Its pressure counts beside a scope at
/// its own limit, or when another attempt scope stalls (at `threshold`)
/// too: jobs evicting each other's page cache leave `MemAvailable` high,
/// and that contention more starts would deepen. A child of the slice that
/// is no attempt scope always counts, and a scope at its own limit never
/// does. Squeezed, every job reclaims whatever its limit, and the slice's
/// own PSI counts again.
pub fn jobs_memory_full(slice_full: u32, squeezed: bool, scopes: &[ScopePressure], threshold: u32) -> u32 {
    if squeezed {
        return scopes.iter().map(|scope| scope.memory_full).fold(slice_full, u32::max);
    }
    let unexplained = || scopes.iter().filter(|scope| !scope.at_own_limit);
    let stalling = unexplained()
        .filter(|scope| scope.job.is_some() && scope.memory_full >= threshold)
        .count();
    let contended = stalling >= 2 || scopes.iter().any(|scope| scope.at_own_limit);
    unexplained()
        .filter(|scope| contended || scope.job.is_none())
        .map(|scope| scope.memory_full)
        .max()
        .unwrap_or(0)
}

/// Which pressure threshold tripped, for status and logs.
pub fn pressure_trip(host: &Host, limits: &Limits) -> Option<String> {
    let checks = [
        ("desktop memory some", host.desktop.memory_some, limits.desktop_memory_some),
        ("desktop cpu some", host.desktop.cpu_some, limits.desktop_cpu_some),
        ("desktop io full", host.desktop.io_full, limits.desktop_io_full),
        ("jobs memory full", host.jobs.memory_full, limits.jobs_memory_full),
    ];
    checks
        .into_iter()
        .find(|&(_, value, limit)| value >= limit)
        .map(|(name, value, limit)| {
            format!(
                "{name} {:.2}% >= {:.2}%",
                f64::from(value) / 100.0,
                f64::from(limit) / 100.0
            )
        })
}

/// Slow start with multiplicative back-off (AIMD) on the number of
/// attempts allowed to ramp at once. Most jobs reach their peak within two
/// minutes (72% of CASMI's), and PSI avg10 lags by about ten seconds, so a
/// burst of admissions shows its cost only after the fact; the window
/// bounds how much can be in flight when it does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Window {
    pub size: u32,
    pub max: u32,
    /// Inside a pressure episode: the window was already halved for it.
    pub in_episode: bool,
    /// Since when the episode's back-off has been continuously absent.
    calm_since: Option<Instant>,
    /// The last pass, if nothing ran then.
    idle_since: Option<Instant>,
    /// Ramping attempts last pass, with whether a back-off hit them.
    ramping: BTreeMap<AttemptId, bool>,
}

/// An episode ends only after this long continuously without a back-off.
/// A signal hovering at its threshold crosses it every few seconds; ending
/// the episode on the first calm pass halved the window on each crossing,
/// and pinned it at 1 (desktop io-full at 20.2-21.1% against 20, seven
/// times in three minutes, 2026-11-22).
pub const EPISODE_CALM: Duration = Duration::from_secs(60);

impl Window {
    pub fn new(initial: u32, max: u32) -> Self {
        Self {
            size: initial.clamp(1, max.max(1)),
            max: max.max(1),
            in_episode: false,
            calm_since: None,
            idle_since: None,
            ramping: BTreeMap::new(),
        }
    }

    /// Fold one pass's observations in. `ramping` lists the attempts in the
    /// ramp window now, `running` whether any attempt holds a lease, and
    /// `backoff` whether a back-off event happened (pressure, or an OOM kill
    /// the job's own cap did not cause). One episode halves the window once,
    /// however many passes it spans, and lasts until [`EPISODE_CALM`] has
    /// passed without a back-off.
    pub fn observe(&mut self, ramping: &[AttemptId], running: bool, backoff: bool, now: Instant) {
        // Passes stop while nothing runs or waits: after that long without
        // one, the episode is over. A pause stops them too, but ends nothing
        // while attempts run on.
        let idle_since = std::mem::replace(&mut self.idle_since, (!running).then_some(now));
        if idle_since.is_some_and(|at| now.saturating_duration_since(at) >= EPISODE_CALM) {
            (self.in_episode, self.calm_since) = (false, None);
        }
        let hit_now = backoff && running;
        if hit_now {
            if !self.in_episode {
                self.size = (self.size / 2).max(1);
            }
            // Every back-off counts against the ramps it lands in, the
            // episode's first or a later crossing.
            for hit in self.ramping.values_mut() {
                *hit = true;
            }
        }
        if backoff {
            self.calm_since = None;
            self.in_episode |= running;
        } else if self.in_episode {
            let calm = *self.calm_since.get_or_insert(now);
            if now.saturating_duration_since(calm) >= EPISODE_CALM {
                self.in_episode = false;
                self.calm_since = None;
            }
        }
        let current: BTreeSet<AttemptId> = ramping.iter().copied().collect();
        // An attempt that left the ramp without a back-off proves one more
        // concurrent ramp safe. Attempts that ended inside it prove nothing.
        let mut grew = 0;
        self.ramping.retain(|attempt, hit| {
            if current.contains(attempt) {
                return true;
            }
            if !*hit {
                grew += 1;
            }
            false
        });
        for attempt in current {
            self.ramping.entry(attempt).or_insert(hit_now);
        }
        self.size = (self.size + grew).min(self.max);
    }

    /// Ended inside the ramp window: forget it without growing.
    pub fn forget(&mut self, attempt: AttemptId) {
        self.ramping.remove(&attempt);
    }

    /// How many attempts may start this pass.
    pub fn budget(&self, ramping: usize) -> u32 {
        self.size.saturating_sub(u32::try_from(ramping).unwrap_or(u32::MAX))
    }
}

/// The resource-vector fit for one pass.
pub struct ResourceFit<'a> {
    demands: &'a BTreeMap<JobId, Demand>,
    memory: i128,
    /// CPU budget left: running attempts are charged their measured use.
    cpu: i64,
    /// Grants left under the overcommit cap: what cpusets may add up to.
    grants: i64,
    vram: Option<i128>,
    /// Nothing of ours runs and nothing was admitted yet.
    idle: bool,
    /// Three quarters of what the host could offer at all: a job forecast
    /// above it runs alone, on an idle queue, and protects nothing.
    memory_ceiling: u64,
    /// The card less twice its reserve: a job's VRAM charge never exceeds
    /// it, so one learned at nearly the whole card runs once foreign use
    /// (the desktop's) is within the reserve, rather than never. Capped at
    /// the card less one reserve, it would need foreign use of zero, since
    /// free VRAM is compared less the reserve too.
    vram_cap: Option<u64>,
    /// Without a probe VRAM is not admitted on at all.
    vram_probed: bool,
    budget: u32,
    /// Headroom if every attempt of ours ended now: what waiting could
    /// ever provide, short of foreign load going away.
    drained_memory: i128,
    drained_vram: Option<i128>,
    drained_cpu: i64,
    drained_grants: i64,
    now: i64,
    /// What each running attempt frees when it ends, soonest first.
    releases: Vec<Release>,
    /// The protected job and its EASY shadow.
    reserved: Option<Shadow>,
    /// A protected job whose "exceeds the host" verdict is not yet
    /// confirmed: it stays protected rather than drop the reservation.
    unconfirmed: Option<JobId>,
    /// Why each candidate that did not fit waited, in check order.
    pub waits: BTreeMap<JobId, Blocker>,
}

/// A job whose VRAM need exceeds the drained card (`vram_never_fits`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VramShort {
    pub job: JobId,
    /// Its confirmed peak, or its charge when it has none.
    pub need: u64,
    /// Free VRAM less the reserve, with every attempt of ours ended.
    pub drained: u64,
    pub confirmed: bool,
}

/// What one running attempt gives back when it ends.
#[derive(Debug, Clone, Copy)]
struct Release {
    attempt_id: AttemptId,
    /// `i64::MAX` when its wall time was never learned.
    ends_at: i64,
    memory: i128,
    cpu: i64,
    grants: i64,
    vram: i128,
}

/// EASY backfill around the protected job: `start` is the soonest the
/// running attempts' forecast ends free enough for it, and `extra` what is
/// left over at that point once it is admitted. Backfill either ends
/// before `start` or fits in `extra`, so it never delays the protected job
/// beyond what the forecasts already imply.
#[derive(Debug, Clone, Copy)]
struct Shadow {
    job: JobId,
    /// The protected job's priority: an urgent child of lower priority is
    /// held to its shadow like any other backfill.
    priority: i64,
    start: Option<i64>,
    memory: i128,
    cpu: i64,
    grants: i64,
    /// `None`: no fresh probe; VRAM jobs wait on the probe anyway.
    vram: Option<i128>,
}

impl<'a> ResourceFit<'a> {
    /// `demands` holds the forecast of every eligible job; `running` every
    /// attempt holding a lease. `budget` is the window's start budget.
    pub fn new(
        host: &Host,
        limits: &Limits,
        running: &[Running],
        demands: &'a BTreeMap<JobId, Demand>,
        budget: u32,
    ) -> Self {
        // Memory a running attempt is forecast to grow into, beyond what
        // MemAvailable already shows it holding.
        let growth: i128 = running
            .iter()
            .map(|a| i128::from(a.memory_charge.saturating_sub(a.resident)))
            .sum();
        let mut memory = i128::from(host.mem_available) - i128::from(limits.memory_reserve);
        if let Some(room) = host.slice_room {
            memory = memory.min(i128::from(room));
        }
        let vram_growth: i128 = running
            .iter()
            .map(|a| i128::from(a.forecast.vram.saturating_sub(a.vram.unwrap_or(0))))
            .sum();
        let vram = host
            .vram_free
            .map(|free| i128::from(free) - i128::from(limits.vram_reserve) - vram_growth);
        let cpu = i64::from(limits.cpu_budget_millis)
            - running.iter().map(|a| i64::from(a.cpu_charge)).sum::<i64>();
        let grants = i64::from(limits.cpu_grant_cap_millis)
            - running.iter().map(|a| i64::from(a.forecast.cpu_millis)).sum::<i64>();
        let held: i128 = running.iter().map(|a| i128::from(a.resident)).sum();
        let held_vram: i128 = running.iter().map(|a| i128::from(a.vram.unwrap_or(0))).sum();
        // An attempt frees what it holds and what it was still forecast to
        // grow into, both of which the headroom above already subtracts.
        let mut releases: Vec<Release> = running
            .iter()
            .map(|a| Release {
                attempt_id: a.attempt_id,
                ends_at: a.ends_at.unwrap_or(i64::MAX),
                memory: i128::from(a.memory_charge.max(a.resident)),
                cpu: i64::from(a.cpu_charge),
                grants: i64::from(a.forecast.cpu_millis),
                vram: i128::from(a.forecast.vram.max(a.vram.unwrap_or(0))),
            })
            .collect();
        releases.sort_by_key(|release| release.ends_at);
        Self {
            demands,
            drained_memory: memory + held,
            drained_vram: vram.map(|free| free + vram_growth + held_vram + i128::from(host.vram_ending)),
            drained_cpu: i64::from(limits.cpu_budget_millis),
            drained_grants: i64::from(limits.cpu_grant_cap_millis),
            now: 0,
            releases,
            reserved: None,
            unconfirmed: None,
            memory: memory - growth,
            cpu,
            grants,
            vram,
            idle: running.is_empty(),
            memory_ceiling: host.mem_total.saturating_sub(limits.memory_reserve) / 4 * 3,
            vram_cap: host.vram_total.map(|total| {
                total.saturating_sub(limits.vram_reserve.saturating_mul(2)).max(1)
            }),
            vram_probed: host.vram_probed,
            budget,
            waits: BTreeMap::new(),
        }
    }

    /// The pass's clock, for EASY backfill against forecast end times.
    pub fn at(mut self, now: i64) -> Self {
        self.now = now;
        self
    }

    /// Keep protecting `job` though it exceeds the drained host: the
    /// verdict has not held long enough, or across a fresh VRAM probe, to
    /// drop a reservation that was valid a pass earlier.
    pub fn unconfirmed(mut self, job: Option<JobId>) -> Self {
        self.unconfirmed = job;
        self
    }

    /// Whether `job` exceeds what the host gives with every attempt of
    /// ours ended. A stale probe is no verdict: such a job waits.
    pub fn exceeds_host(&self, job: JobId) -> bool {
        let demand = self.charged(job, true);
        let memory = i128::from(demand.memory) <= self.drained_memory;
        let vram = demand.vram == 0
            || !self.vram_probed
            || self.drained_vram.is_none_or(|free| i128::from(demand.vram) <= free);
        !(memory && vram)
    }

    /// Whether `job` could ever start while the attempts in `held` (its
    /// parent and the parent's own waiting ancestors) still run: every
    /// other attempt of ours ended, those holding what they hold or are
    /// forecast to. A child that cannot fit beside its parent waits on the
    /// parent's end, and a parent waiting on that child waits forever.
    pub fn fits_beside(&self, job: JobId, held: &[AttemptId]) -> bool {
        let (mut memory, mut cpu, mut grants, mut vram) = (0i128, 0i64, 0i64, 0i128);
        for release in self.releases.iter().filter(|release| held.contains(&release.attempt_id)) {
            memory += release.memory;
            cpu += release.cpu;
            grants += release.grants;
            vram += release.vram;
        }
        let demand = self.charged(job, false);
        demand.memory <= self.memory_ceiling
            && i128::from(demand.memory) <= self.drained_memory - memory
            && i64::from(demand.cpu_millis) <= (self.drained_cpu - cpu).min(self.drained_grants - grants)
            && (demand.vram == 0
                || !self.vram_probed
                || self.drained_vram.is_none_or(|free| i128::from(demand.vram) <= free - vram))
    }

    /// Whether `job`'s VRAM charge exceeds what the card gives with every
    /// attempt of ours ended: it can never start until foreign use (the
    /// desktop's) shrinks. The need is its confirmed peak if it has one,
    /// else its charge (a declaration or default).
    pub fn vram_never_fits(&self, job: JobId) -> Option<VramShort> {
        let drained = self.drained_vram.filter(|_| self.vram_probed)?;
        let demand = self.demand(job);
        let charged = self.charged(job, true).vram;
        (charged > 0 && i128::from(charged) > drained).then(|| VramShort {
            job,
            need: if demand.vram_floor > 0 { demand.vram_floor } else { charged },
            drained: u64::try_from(drained.max(0)).unwrap_or(0),
            confirmed: demand.vram_floor > 0,
        })
    }

    fn demand(&self, job: JobId) -> Demand {
        self.demands.get(&job).copied().unwrap_or_default()
    }

    fn shortfall(&self, demand: &Demand) -> Option<Blocker> {
        if i128::from(demand.memory) > self.memory {
            return Some(Blocker::WaitingForMemory);
        }
        if i64::from(demand.cpu_millis) > self.cpu.min(self.grants) {
            return Some(Blocker::WaitingForCpus);
        }
        if demand.vram > 0 && self.vram_probed {
            match self.vram {
                Some(free) if i128::from(demand.vram) <= free => {}
                _ => return Some(Blocker::WaitingForVram),
            }
        }
        None
    }
}

impl ResourceFit<'_> {
    /// What `job` is charged. VRAM is charged at most the card less twice
    /// its reserve, and a confirmed peak's margin only as far as the
    /// drained card holds it: min(peak x 1.1, max(peak, drained)). With
    /// the desktop holding a few GiB, the margin alone otherwise passed a
    /// job whose peak fit over for good. A declaration is not cut: it is
    /// what the job asked for. On an idle queue (or judged as one, for protection),
    /// memory is charged down to the measured peak if the margin above it
    /// is what does not fit, but never below it: below the peak the job
    /// would come out of the desktop's reserve. The CPU budget is waived
    /// there too, since the cpuset enforces the grant anyway.
    fn charged(&self, job: JobId, idle: bool) -> Demand {
        let mut demand = self.demand(job);
        if let Some(cap) = self.vram_cap {
            demand.vram = demand.vram.min(cap);
        }
        if demand.vram_floor > 0
            && let Some(drained) = self.drained_vram
        {
            let drained = u64::try_from(drained.max(0)).unwrap_or(u64::MAX);
            demand.vram = demand.vram.min(demand.vram_floor.max(drained));
        }
        if idle {
            let drained = u64::try_from(self.drained_memory.max(0)).unwrap_or(u64::MAX);
            if demand.memory_floor > 0 {
                demand.memory = demand.memory.min(drained).max(demand.memory_floor);
            }
            demand.cpu_millis = 0;
        }
        demand
    }

    /// Whether a backfill candidate ends before the protected job's
    /// forecast start, so it cannot delay it. A lower-priority candidate may
    /// take every pass's shadow, not one bypass, so only an enforced wall
    /// (a time limit) counts for it; an estimate that runs over would delay
    /// the protected job again and again.
    fn ends_in_shadow(&self, shadow: &Shadow, demand: &Demand, priority: i64) -> bool {
        if priority < shadow.priority && !demand.wall_bounded {
            return false;
        }
        match (shadow.start, demand.wall_ms) {
            (Some(start), Some(wall)) => {
                self.now.saturating_add(i64::try_from(wall).unwrap_or(i64::MAX)) <= start
            }
            _ => false,
        }
    }

    /// The first dimension of `demand` the shadow's leftover cannot hold.
    fn beyond_extra(shadow: &Shadow, demand: &Demand) -> Option<Blocker> {
        if i128::from(demand.memory) > shadow.memory {
            return Some(Blocker::WaitingForMemory);
        }
        if i64::from(demand.cpu_millis) > shadow.cpu.min(shadow.grants) {
            return Some(Blocker::WaitingForCpus);
        }
        if demand.vram > 0 && shadow.vram.is_some_and(|free| i128::from(demand.vram) > free) {
            return Some(Blocker::WaitingForVram);
        }
        None
    }
}

impl Fit for ResourceFit<'_> {
    fn fits(&mut self, shadow_limits: &[u32], candidate: &Candidate) -> bool {
        if !can_admit(shadow_limits, candidate.limit) {
            return false;
        }
        let demand = self.charged(candidate.job_id, self.idle);
        let mut blocker = self.shortfall(&demand);
        // Backfill beside the protected job ends before it is forecast to
        // start or fits in what is left over once it does, so it never
        // takes the room the protected job's start depends on.
        // A child its running parent waits on is not held for a protected
        // job of no higher priority: the parent can't progress without it.
        if blocker.is_none()
            && let Some(shadow) = self.reserved
            && !(candidate.urgent && candidate.priority >= shadow.priority)
            && shadow.job != candidate.job_id
            && !self.ends_in_shadow(&shadow, &demand, candidate.priority)
        {
            blocker = Self::beyond_extra(&shadow, &demand);
        }
        match blocker {
            None => true,
            Some(blocker) => {
                self.waits.entry(candidate.job_id).or_insert(blocker);
                false
            }
        }
    }

    fn admit(&mut self, candidate: &Candidate) {
        let demand = self.charged(candidate.job_id, false);
        if let Some(shadow) = self.reserved
            && shadow.job != candidate.job_id
            && !self.ends_in_shadow(&shadow, &demand, candidate.priority)
        {
            let shadow = self.reserved.as_mut().expect("checked above");
            shadow.memory -= i128::from(demand.memory);
            shadow.cpu -= i64::from(demand.cpu_millis);
            shadow.grants -= i64::from(demand.cpu_millis);
            if let Some(vram) = &mut shadow.vram {
                *vram -= i128::from(demand.vram);
            }
        }
        self.memory -= i128::from(demand.memory);
        self.cpu -= i64::from(demand.cpu_millis);
        self.grants -= i64::from(demand.cpu_millis);
        if let Some(vram) = &mut self.vram {
            *vram -= i128::from(demand.vram);
        }
        self.idle = false;
        if !demand.tiny {
            self.budget = self.budget.saturating_sub(1);
        }
    }

    fn protects(&mut self, candidate: &Candidate) -> bool {
        // Judged as if the queue were idle: that is the best waiting can do.
        if self.exceeds_host(candidate.job_id) && self.unconfirmed != Some(candidate.job_id) {
            self.waits.insert(candidate.job_id, Blocker::ExceedsHost);
            return false;
        }
        // Above the memory ceiling a job is admitted only onto an idle
        // queue: run alone. Reserving for it would hold every job behind it
        // for the longest running job's remaining wall time (cpujob,
        // 2026-11-21: a 16G head behind an 8.7 h job stalled the queue for
        // 9 h). It starts when the queue next goes idle by itself. VRAM has
        // no such ceiling: one trainer owning most of the card is the
        // normal case, and EASY backfill keeps the card busy while it waits.
        if self.demand(candidate.job_id).memory > self.memory_ceiling {
            self.waits.insert(candidate.job_id, Blocker::NeedsIdleQueue);
            return false;
        }
        true
    }

    fn reserve(&mut self, candidate: &Candidate) {
        if self.reserved.is_some_and(|shadow| shadow.job == candidate.job_id) {
            return;
        }
        let mut head = self.charged(candidate.job_id, false);
        // It is admitted at its idle charge at the latest, once all drains.
        head.memory = head.memory.min(self.charged(candidate.job_id, true).memory);
        let fits = |memory: i128, cpu: i64, grants: i64, vram: Option<i128>| {
            i128::from(head.memory) <= memory
                && i64::from(head.cpu_millis) <= cpu.min(grants)
                && (head.vram == 0 || vram.is_none_or(|free| i128::from(head.vram) <= free))
        };
        let (mut memory, mut cpu, mut grants, mut vram) = (self.memory, self.cpu, self.grants, self.vram);
        // Already free enough: something other than resources holds it (a
        // count cap), so no end time bounds its start.
        let mut start = None;
        if !fits(memory, cpu, grants, vram) {
            let (known, unknown) = self.releases.split_at(
                self.releases.partition_point(|release| release.ends_at != i64::MAX),
            );
            let mut fitted = false;
            for release in known {
                memory += release.memory;
                cpu += release.cpu;
                grants += release.grants;
                if let Some(free) = &mut vram {
                    *free += release.vram;
                }
                if fits(memory, cpu, grants, vram) {
                    start = Some(release.ends_at);
                    fitted = true;
                    break;
                }
            }
            // Which attempt with no known end finishes first is anyone's
            // guess, and crediting the wrong one lets backfill take room the
            // head needs. Whichever k of them end, they free at least the k
            // smallest of each dimension: that is credited, so the extra is
            // the least the head could have left over.
            if !fitted {
                let ascending = |mut values: Vec<i128>| {
                    values.sort_unstable();
                    values
                };
                let memories = ascending(unknown.iter().map(|r| r.memory).collect());
                let cpus = ascending(unknown.iter().map(|r| i128::from(r.cpu)).collect());
                let granted = ascending(unknown.iter().map(|r| i128::from(r.grants)).collect());
                let vrams = ascending(unknown.iter().map(|r| r.vram).collect());
                for k in 0..unknown.len() {
                    memory += memories[k];
                    cpu += i64::try_from(cpus[k]).unwrap_or(i64::MAX);
                    grants += i64::try_from(granted[k]).unwrap_or(i64::MAX);
                    if let Some(free) = &mut vram {
                        *free += vrams[k];
                    }
                    if fits(memory, cpu, grants, vram) {
                        break;
                    }
                }
            }
        }
        self.reserved = Some(Shadow {
            job: candidate.job_id,
            priority: candidate.priority,
            start,
            memory: memory - i128::from(head.memory),
            cpu: cpu - i64::from(head.cpu_millis),
            grants: grants - i64::from(head.cpu_millis),
            vram: vram.map(|free| if head.vram > 0 { free - i128::from(head.vram) } else { free }),
        });
    }

    fn exhausted(&self) -> bool {
        self.budget == 0
    }

    fn holds_room(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resources::GIB;
    use crate::scheduler::{ActiveLease, ReservationSnapshot, plan_pass_with};

    fn limits() -> Limits {
        Limits {
            memory_reserve: 8 * GIB,
            cpu_budget_millis: 20_000,
            cpu_grant_cap_millis: 40_000,
            vram_reserve: 3 * GIB,
            desktop_memory_some: 200,
            desktop_cpu_some: 2000,
            desktop_io_full: 500,
            jobs_memory_full: 1000,
        }
    }

    fn host(mem_available_gib: u64) -> Host {
        Host {
            mem_available: mem_available_gib * GIB,
            mem_total: 60 * GIB,
            ..Host::default()
        }
    }

    fn demand(memory_gib: u64, cpus: u32) -> Demand {
        Demand {
            memory: memory_gib * GIB,
            vram: 0,
            cpu_millis: cpus * 1000,
            memory_floor: 0,
            vram_floor: 0,
            wall_ms: None,
            wall_bounded: false,
            tiny: false,
            late_peak: false,
        }
    }

    fn running(attempt: AttemptId, forecast: Demand, resident_gib: u64) -> Running {
        Running {
            attempt_id: attempt,
            forecast,
            resident: resident_gib * GIB,
            vram: None,
            ramping: false,
            ends_at: None,
            cpu_charge: forecast.cpu_millis,
            memory_charge: forecast.memory,
        }
    }

    fn cand(job_id: JobId, limit: u32) -> Candidate {
        Candidate {
            job_id,
            ready_seq: job_id,
            limit,
            priority: 0,
            urgent: false,
        }
    }

    fn lease(job_id: JobId) -> ActiveLease {
        ActiveLease {
            job_id,
            limit: u32::MAX,
        }
    }

    fn starts(outcome: &crate::scheduler::PassOutcome) -> Vec<JobId> {
        outcome.starts.iter().map(|s| s.job_id).collect()
    }

    #[test]
    fn pressure_trips_name_the_threshold() {
        let mut h = host(40);
        assert_eq!(pressure_trip(&h, &limits()), None);
        h.desktop.memory_some = 200;
        assert!(pressure_trip(&h, &limits()).unwrap().starts_with("desktop memory some 2.00%"));
        let mut h = host(40);
        h.desktop.memory_some = 199;
        h.jobs.memory_full = 1000;
        assert!(pressure_trip(&h, &limits()).unwrap().starts_with("jobs memory full"));
        // Jobs-slice memory *some* is the jobs' own reclaim, not a trip.
        let mut h = host(40);
        h.jobs.memory_some = 9000;
        assert_eq!(pressure_trip(&h, &limits()), None);
    }

    #[test]
    fn headroom_is_measured_availability_less_reserve_and_forecast_growth() {
        // 30 GiB available, 8 reserved; a running job forecast at 10 holds
        // 4 now, so 6 more are spoken for: 16 GiB of headroom.
        let demands = BTreeMap::from([(1, demand(16, 1)), (2, demand(17, 1))]);
        let run = [running(100, demand(10, 1), 4)];
        let mut fit = ResourceFit::new(&host(30), &limits(), &run, &demands, 8);
        assert!(fit.fits(&[u32::MAX], &cand(1, u32::MAX)));
        assert!(!fit.fits(&[u32::MAX], &cand(2, u32::MAX)));
        assert_eq!(fit.waits[&2], Blocker::WaitingForMemory);
        // A job past its forecast reserves nothing more: MemAvailable
        // already shows what it holds, so 22 GiB are free.
        let run = [running(100, demand(2, 1), 9)];
        let mut fit = ResourceFit::new(&host(30), &limits(), &run, &demands, 8);
        assert!(fit.fits(&[u32::MAX], &cand(2, u32::MAX)));
    }

    #[test]
    fn the_slice_bounds_headroom_too() {
        let demands = BTreeMap::from([(1, demand(5, 1))]);
        let mut h = host(40);
        h.slice_room = Some(4 * GIB);
        let run = [running(100, demand(1, 1), 1)];
        let mut fit = ResourceFit::new(&h, &limits(), &run, &demands, 8);
        assert!(!fit.fits(&[u32::MAX], &cand(1, u32::MAX)));
    }

    #[test]
    fn admissions_in_one_pass_are_cumulative() {
        // 20 GiB of headroom and three 8 GiB jobs: two start.
        let demands: BTreeMap<_, _> = (1..=3).map(|j| (j, demand(8, 2))).collect();
        let run = [running(100, demand(1, 1), 1)];
        let mut fit = ResourceFit::new(&host(28), &limits(), &run, &demands, 8);
        let eligible = [cand(1, u32::MAX), cand(2, u32::MAX), cand(3, u32::MAX)];
        let outcome = plan_pass_with(&[lease(-1)], &eligible, None, &mut fit);
        assert_eq!(starts(&outcome), vec![1, 2]);
        // The third waits on memory and is protected.
        assert_eq!(outcome.create_reservation.unwrap().job_id, 3);
        assert_eq!(fit.waits[&3], Blocker::WaitingForMemory);
    }

    #[test]
    fn cpu_grants_are_budgeted() {
        let demands = BTreeMap::from([(1, demand(1, 8)), (2, demand(1, 4))]);
        let run = [running(100, demand(1, 10), 1)];
        let mut fit = ResourceFit::new(&host(60), &limits(), &run, &demands, 8);
        assert!(fit.fits(&[], &cand(1, u32::MAX)));
        fit.admit(&cand(1, u32::MAX));
        assert!(!fit.fits(&[], &cand(2, u32::MAX)));
        assert_eq!(fit.waits[&2], Blocker::WaitingForCpus);
    }

    #[test]
    fn vram_counts_unattributed_growth_and_waits_on_a_stale_probe() {
        let gpu = Demand {
            memory: GIB,
            vram: 10 * GIB,
            cpu_millis: 1000,
            memory_floor: 0,
            vram_floor: 0,
            wall_ms: None,
            wall_bounded: false,
            tiny: false,
            late_peak: false,
        };
        let demands = BTreeMap::from([(1, gpu)]);
        // 24 GiB free, 3 reserved; a just-started job forecast at 12 that
        // the probe has not attributed yet holds all 12: 9 left.
        let mut h = host(60);
        h.vram_free = Some(24 * GIB);
        h.vram_probed = true;
        let mut fresh = running(100, gpu, 1);
        fresh.forecast.vram = 12 * GIB;
        let mut fit = ResourceFit::new(&h, &limits(), &[fresh.clone()], &demands, 8);
        assert!(!fit.fits(&[], &cand(1, u32::MAX)));
        assert_eq!(fit.waits[&1], Blocker::WaitingForVram);
        // Once the probe sees it at 8, only 4 more are reserved: 13 left.
        fresh.vram = Some(8 * GIB);
        let mut fit = ResourceFit::new(&h, &limits(), &[fresh.clone()], &demands, 8);
        assert!(fit.fits(&[], &cand(1, u32::MAX)));
        // No fresh reading: a job that needs VRAM waits; one that does not
        // is unaffected.
        h.vram_free = None;
        let mut fit = ResourceFit::new(&h, &limits(), &[fresh], &demands, 8);
        assert!(!fit.fits(&[], &cand(1, u32::MAX)));
        let cpu_only = BTreeMap::from([(2, demand(1, 1))]);
        let mut fit = ResourceFit::new(&h, &limits(), &[running(100, gpu, 1)], &cpu_only, 8);
        assert!(fit.fits(&[], &cand(2, u32::MAX)));
    }

    #[test]
    fn a_head_larger_than_the_free_host_is_passed_over_until_it_fits() {
        // 60 GiB host, 8 reserved: the ceiling is 39 GiB. Foreign load
        // leaves 30 available, so even with nothing of ours running a
        // 45 GiB job could not start: it is passed over, not protected,
        // and the job behind it runs (the overnight cpujob deadlock).
        let demands = BTreeMap::from([(1, demand(45, 64)), (2, demand(1, 1))]);
        let eligible = [cand(1, u32::MAX), cand(2, u32::MAX)];
        let mut fit = ResourceFit::new(&host(30), &limits(), &[], &demands, 8);
        let outcome = plan_pass_with(&[], &eligible, None, &mut fit);
        assert_eq!(starts(&outcome), vec![2]);
        assert_eq!(outcome.create_reservation, None);
        assert_eq!(fit.waits[&1], Blocker::ExceedsHost);
        // One GiB short of its whole forecast it still waits: an idle queue
        // waives the CPU budget, never memory, which would come out of the
        // desktop's reserve.
        let mut fit = ResourceFit::new(&host(52), &limits(), &[], &demands, 8);
        let outcome = plan_pass_with(&[], &eligible, None, &mut fit);
        assert_eq!(starts(&outcome), vec![2]);
        // Once 53 are available it runs alone, and the job behind it waits.
        let mut fit = ResourceFit::new(&host(53), &limits(), &[], &demands, 8);
        let outcome = plan_pass_with(&[], &eligible, None, &mut fit);
        assert_eq!(starts(&outcome), vec![1]);
    }

    #[test]
    fn a_run_alone_head_reserves_nothing_and_starts_when_the_queue_idles() {
        // 45 GiB is above the 39 GiB ceiling: only an idle queue admits it.
        // Ours (4 GiB, maybe for hours) runs, so small jobs keep going...
        let ours = [running(9, demand(4, 4), 4)];
        let demands = BTreeMap::from([(1, demand(45, 4)), (2, demand(1, 1))]);
        let eligible = [cand(1, u32::MAX), cand(2, u32::MAX)];
        let leases = [ActiveLease { job_id: 9, limit: u32::MAX }];
        let mut fit = ResourceFit::new(&host(50), &limits(), &ours, &demands, 8);
        let outcome = plan_pass_with(&leases, &eligible, None, &mut fit);
        assert_eq!(starts(&outcome), vec![2]);
        assert_eq!(outcome.create_reservation, None);
        assert_eq!(fit.waits[&1], Blocker::NeedsIdleQueue);
        // ...and once nothing of ours runs, it goes first.
        let mut fit = ResourceFit::new(&host(53), &limits(), &[], &demands, 8);
        let outcome = plan_pass_with(&[], &eligible, None, &mut fit);
        assert_eq!(starts(&outcome), vec![1]);
    }

    #[test]
    fn a_protected_head_keeps_backfill_out_of_the_memory_it_waits_for() {
        // Ours holds 20 GiB; 30 are available, so 22 of headroom. The 30 GiB
        // head fits once ours drains (42), so it is protected. A 13 GiB job
        // that fits the headroom must not take it: 12 are left over once
        // the head starts, and else a stream of such jobs starves the head.
        let ours = [running(9, demand(20, 4), 20)];
        let demands = BTreeMap::from([(1, demand(30, 4)), (2, demand(13, 1)), (3, demand(12, 1))]);
        let eligible = [cand(1, u32::MAX), cand(2, u32::MAX), cand(3, u32::MAX)];
        let mut fit = ResourceFit::new(&host(30), &limits(), &ours, &demands, 8);
        let leases = [ActiveLease { job_id: 9, limit: u32::MAX }];
        let outcome = plan_pass_with(&leases, &eligible, None, &mut fit);
        // Job 3 fits in the leftover; job 2 waits for memory.
        assert_eq!(starts(&outcome), vec![3]);
        assert_eq!(fit.waits[&2], Blocker::WaitingForMemory);
        assert_eq!(outcome.create_reservation.map(|r| r.job_id), Some(1));
        // With room for the head it simply starts, and 7 GiB is left.
        let mut fit = ResourceFit::new(&host(45), &limits(), &ours, &demands, 8);
        let outcome = plan_pass_with(&leases, &eligible, None, &mut fit);
        assert_eq!(starts(&outcome), vec![1]);
    }

    #[test]
    fn a_head_waiting_for_vram_holds_gpu_backfill_but_not_cpu_jobs() {
        let gpu = |vram_gib: u64| Demand {
            memory: GIB,
            vram: vram_gib * GIB,
            cpu_millis: 1000,
            memory_floor: 0,
            vram_floor: 0,
            wall_ms: None,
            wall_bounded: false,
            tiny: false,
            late_peak: false,
        };
        // Drained, 23 GiB would be free and the head takes 20: a 4 GiB job
        // would delay it, so it waits; the CPU job does not touch the card.
        let demands = BTreeMap::from([(1, gpu(20)), (2, gpu(4)), (3, demand(1, 1))]);
        let eligible = [cand(1, u32::MAX), cand(2, u32::MAX), cand(3, u32::MAX)];
        let mut h = host(40);
        h.vram_total = Some(32 * GIB);
        h.vram_free = Some(10 * GIB);
        h.vram_probed = true;
        // Ours holds 16 GiB of VRAM: drained, 23 would be free.
        let mut ours = running(9, gpu(16), 2);
        ours.vram = Some(16 * GIB);
        let leases = [ActiveLease { job_id: 9, limit: u32::MAX }];
        let mut fit = ResourceFit::new(&h, &limits(), &[ours], &demands, 8);
        let outcome = plan_pass_with(&leases, &eligible, None, &mut fit);
        assert_eq!(starts(&outcome), vec![3]);
        assert_eq!(fit.waits[&2], Blocker::WaitingForVram);
    }

    #[test]
    fn backfill_that_ends_before_the_protected_head_starts_may_use_its_room() {
        // Ours (20 GiB) is forecast to end at t=10h. The head needs its
        // room; a 13 GiB job forecast at 2 h ends long before, so it runs
        // now, while one forecast at 12 h, or never measured, waits.
        let hour = 3_600_000;
        let mut ours = running(9, demand(20, 4), 20);
        ours.ends_at = Some(10 * hour);
        let short = Demand { wall_ms: Some(2 * hour as u64), ..demand(13, 1) };
        let long = Demand { wall_ms: Some(12 * hour as u64), ..demand(13, 1) };
        let leases = [ActiveLease { job_id: 9, limit: u32::MAX }];
        for (backfill, expect) in [(short, vec![2]), (long, vec![]), (demand(13, 1), vec![])] {
            let demands = BTreeMap::from([(1, demand(30, 4)), (2, backfill)]);
            let eligible = [cand(1, u32::MAX), cand(2, u32::MAX)];
            let mut fit = ResourceFit::new(&host(30), &limits(), &[ours.clone()], &demands, 8).at(hour);
            let outcome = plan_pass_with(&leases, &eligible, None, &mut fit);
            assert_eq!(starts(&outcome), expect, "{backfill:?}");
            assert_eq!(outcome.create_reservation.map(|r| r.job_id), Some(1));
        }
    }

    #[test]
    fn lower_priority_takes_the_shadow_only_on_an_enforced_wall() {
        // As above, but the 2 h backfill is of lower priority: it may take
        // the head's room only if a time limit enforces its end, since an
        // estimate that runs over would delay the head on every pass.
        let hour = 3_600_000;
        let mut ours = running(9, demand(20, 4), 20);
        ours.ends_at = Some(10 * hour);
        let estimated = Demand { wall_ms: Some(2 * hour as u64), ..demand(13, 1) };
        let enforced = Demand { wall_bounded: true, ..estimated };
        let leases = [ActiveLease { job_id: 9, limit: u32::MAX }];
        for (backfill, expect) in [(estimated, vec![]), (enforced, vec![2])] {
            let demands = BTreeMap::from([(1, demand(30, 4)), (2, backfill)]);
            let mut low = cand(2, u32::MAX);
            low.priority = -1;
            let eligible = [cand(1, u32::MAX), low];
            let mut fit = ResourceFit::new(&host(30), &limits(), &[ours.clone()], &demands, 8).at(hour);
            let outcome = plan_pass_with(&leases, &eligible, None, &mut fit);
            assert_eq!(starts(&outcome), expect, "{backfill:?}");
        }
    }

    #[test]
    fn lower_priority_never_takes_the_lease_count_a_protected_head_needs() {
        // The head runs alone (limit 1) and waits on the running lease,
        // with memory to spare. Lower-priority jobs arriving pass after pass
        // would each hold a lease when it ends, so none starts; the head
        // starts once the lease ends.
        let demands = BTreeMap::from([(1, demand(4, 1)), (2, demand(1, 1)), (3, demand(1, 1))]);
        let run = [running(100, demand(2, 1), 2)];
        let mut low = [cand(2, u32::MAX), cand(3, u32::MAX)];
        for c in &mut low {
            c.priority = -1;
        }
        let eligible = [cand(1, 1), low[0].clone(), low[1].clone()];
        let mut fit = ResourceFit::new(&host(40), &limits(), &run, &demands, 8);
        let outcome = plan_pass_with(&[lease(100)], &eligible, None, &mut fit);
        assert!(starts(&outcome).is_empty());
        let protected = outcome.create_reservation.unwrap();
        let snapshot = ReservationSnapshot { job_id: 1, cutoff_seq: None, consumed: protected.initial_consumed };
        let mut fit = ResourceFit::new(&host(40), &limits(), &[], &demands, 8);
        let outcome = plan_pass_with(&[], &eligible, Some(&snapshot), &mut fit);
        assert_eq!(starts(&outcome), vec![1]);
        // A lower-priority job whose own limit would bar the head waits too.
        let mut narrow = low[0].clone();
        narrow.limit = 1;
        let eligible = [cand(1, u32::MAX), narrow];
        // Head 20 GiB, protectable once ours (12) drains, with room to spare.
        let demands = BTreeMap::from([(1, demand(20, 1)), (2, demand(1, 1))]);
        let run = [running(100, demand(12, 1), 12)];
        let mut fit = ResourceFit::new(&host(18), &limits(), &run, &demands, 8);
        let outcome = plan_pass_with(&[lease(100)], &eligible, None, &mut fit);
        assert_eq!(outcome.create_reservation.as_ref().map(|r| r.job_id), Some(1));
        assert!(starts(&outcome).is_empty(), "a limit-1 job would bar the head");
    }

    #[test]
    fn a_protected_job_that_can_no_longer_fit_releases_its_reservation() {
        let demands = BTreeMap::from([(1, demand(200, 4)), (2, demand(1, 1))]);
        let eligible = [cand(1, u32::MAX), cand(2, u32::MAX)];
        let reservation = ReservationSnapshot {
            job_id: 1,
            cutoff_seq: None,
            consumed: BTreeSet::new(),
        };
        let mut fit = ResourceFit::new(&host(30), &limits(), &[], &demands, 8);
        let outcome = plan_pass_with(&[], &eligible, Some(&reservation), &mut fit);
        assert!(outcome.invalidate_reservation.is_some());
        assert_eq!(starts(&outcome), vec![2]);
    }

    #[test]
    fn foreign_vram_use_holds_back_the_first_gpu_job_too() {
        // Nothing of ours runs, but another user's job holds 28 of 32 GiB.
        let gpu = Demand {
            memory: GIB,
            vram: 8 * GIB,
            cpu_millis: 1000,
            memory_floor: 0,
            vram_floor: 0,
            wall_ms: None,
            wall_bounded: false,
            tiny: false,
            late_peak: false,
        };
        let demands = BTreeMap::from([(1, gpu)]);
        let mut h = host(40);
        h.vram_total = Some(32 * GIB);
        h.vram_free = Some(4 * GIB);
        h.vram_probed = true;
        let mut fit = ResourceFit::new(&h, &limits(), &[], &demands, 8);
        assert!(!fit.fits(&[], &cand(1, u32::MAX)));
        assert_eq!(fit.waits[&1], Blocker::WaitingForVram);
        // A stale probe on an idle queue holds it back as well.
        h.vram_free = None;
        let mut fit = ResourceFit::new(&h, &limits(), &[], &demands, 8);
        assert!(!fit.fits(&[], &cand(1, u32::MAX)));
        h.vram_free = Some(20 * GIB);
        let mut fit = ResourceFit::new(&h, &limits(), &[], &demands, 8);
        assert!(fit.fits(&[], &cand(1, u32::MAX)));
    }

    #[test]
    fn explicit_count_caps_still_bind() {
        let demands = BTreeMap::from([(1, demand(1, 1))]);
        let mut fit = ResourceFit::new(&host(60), &limits(), &[], &demands, 8);
        // An exclusive job running: nothing joins it, however much room.
        assert!(!fit.fits(&[1], &cand(1, u32::MAX)));
        assert!(!fit.fits(&[u32::MAX], &cand(1, 1)));
    }

    #[test]
    fn the_start_budget_ends_a_pass_without_protecting_anyone() {
        let demands: BTreeMap<_, _> = (1..=4).map(|j| (j, demand(1, 1))).collect();
        let mut fit = ResourceFit::new(&host(60), &limits(), &[], &demands, 2);
        let eligible: Vec<_> = (1..=4).map(|j| cand(j, u32::MAX)).collect();
        let outcome = plan_pass_with(&[], &eligible, None, &mut fit);
        assert_eq!(starts(&outcome), vec![1, 2]);
        assert!(outcome.create_reservation.is_none());
    }

    /// Running jobs are charged their measured use, so a 4-CPU job runs
    /// beside four that use one CPU each though their grants fill the
    /// budget; the grants' own cap still holds.
    #[test]
    fn cpu_is_admitted_on_measured_use_under_a_grant_cap() {
        let quiet = |attempt| Running { cpu_charge: 1000, ..running(attempt, demand(1, 4), 1) };
        let ours = [quiet(100), quiet(101), quiet(102), quiet(103), quiet(104)];
        let demands = BTreeMap::from([(1, demand(1, 4))]);
        // 20 granted of a 20 budget, 5 in use: the job starts.
        let mut fit = ResourceFit::new(&host(40), &limits(), &ours, &demands, 8);
        assert!(fit.fits(&[u32::MAX; 5], &cand(1, u32::MAX)));
        // Grants at the cap (here 22): it waits, whatever is in use.
        let capped = Limits { cpu_grant_cap_millis: 22_000, ..limits() };
        let mut fit = ResourceFit::new(&host(40), &capped, &ours, &demands, 8);
        assert!(!fit.fits(&[u32::MAX; 5], &cand(1, u32::MAX)));
        assert_eq!(fit.waits[&1], Blocker::WaitingForCpus);
        // Charged their grants (ramping, or no rate yet): it waits too.
        let busy: Vec<_> = (100..105).map(|attempt| running(attempt, demand(1, 4), 1)).collect();
        let mut fit = ResourceFit::new(&host(40), &limits(), &busy, &demands, 8);
        assert!(!fit.fits(&[u32::MAX; 5], &cand(1, u32::MAX)));
    }

    /// A child its running parent waits on fits beside the protected job's
    /// shadow, not inside it.
    #[test]
    fn a_child_is_not_kept_out_of_the_protected_jobs_room() {
        let ours = [running(9, demand(20, 4), 20)];
        let demands = BTreeMap::from([(1, demand(30, 4)), (2, demand(13, 1))]);
        let child = Candidate { urgent: true, ..cand(2, u32::MAX) };
        let eligible = [cand(1, u32::MAX), child.clone()];
        let mut fit = ResourceFit::new(&host(30), &limits(), &ours, &demands, 8);
        let outcome = plan_pass_with(&[lease(9)], &eligible, None, &mut fit);
        assert_eq!(starts(&outcome), vec![2], "13 GiB beyond the head's 12 of leftover");
        assert_eq!(outcome.create_reservation.map(|r| r.job_id), Some(1));
        // A protected job of higher priority keeps its room.
        let eligible = [Candidate { priority: 1, ..cand(1, u32::MAX) }, child];
        let mut fit = ResourceFit::new(&host(30), &limits(), &ours, &demands, 8);
        let outcome = plan_pass_with(&[lease(9)], &eligible, None, &mut fit);
        assert_eq!(starts(&outcome), Vec::<JobId>::new());
    }

    /// A parent idle on a child that can never start beside it deadlocks
    /// with it: only room the parent's own hold leaves counts, whatever
    /// else of ours ends.
    #[test]
    fn a_child_fits_beside_its_parent_only_in_what_the_parent_leaves() {
        let ours = [running(9, demand(13, 6), 13), running(8, demand(5, 4), 5)];
        let demands = BTreeMap::from([(1, demand(28, 2)), (2, demand(10, 6)), (3, demand(4, 16))]);
        let fit = ResourceFit::new(&host(30), &limits(), &ours, &demands, 8);
        // Drained: 30 - 8 reserve + 18 held = 40; the parent keeps 13.
        assert!(!fit.fits_beside(1, &[9]), "28 GiB beyond the 27 the parent leaves");
        assert!(fit.fits_beside(1, &[8]), "beside the 5 GiB job, 35 is left");
        assert!(fit.fits_beside(2, &[9]));
        assert!(!fit.fits_beside(3, &[9]), "16 CPUs beyond the 14 the parent leaves");
        assert!(fit.fits_beside(2, &[77]), "an unknown parent holds nothing");
        // A waiting grandparent is held too: 10 + 13 + 5 of 40 fits, 28 doesn't.
        assert!(fit.fits_beside(2, &[9, 8]));
        assert!(!fit.fits_beside(1, &[8, 9]));
    }

    /// Live, 2026-11-22: 23088 raised above the protected 23143 but beyond
    /// what the host could ever give it superseded the reservation every
    /// pass, and the pass handed it straight back to 23143: 413 new
    /// reservations in 92 s. A higher-priority job that can neither start
    /// nor be protected is passed over; one that can still supersedes.
    #[test]
    fn a_higher_priority_job_the_fit_wont_protect_keeps_the_reservation() {
        let ours = [running(9, demand(20, 4), 20)];
        let res = ReservationSnapshot { job_id: 1, cutoff_seq: None, consumed: BTreeSet::from([9]) };
        let plan = |higher: Demand| {
            let demands = BTreeMap::from([(1, demand(25, 1)), (2, higher)]);
            let eligible = [Candidate { priority: 4, ..cand(2, u32::MAX) }, Candidate { priority: 3, ..cand(1, u32::MAX) }];
            let mut fit = ResourceFit::new(&host(30), &limits(), &ours, &demands, 8);
            let outcome = plan_pass_with(&[lease(9)], &eligible, Some(&res), &mut fit);
            (outcome.invalidate_reservation, outcome.create_reservation.map(|r| r.job_id), fit.waits.get(&2).copied())
        };
        assert_eq!(plan(demand(60, 1)), (None, None, Some(Blocker::ExceedsHost)));
        assert_eq!(
            plan(demand(30, 1)),
            (Some("higher-priority job superseded protected job"), Some(2), Some(Blocker::WaitingForMemory))
        );
    }

    /// A running attempt holds its memory charge, not its forecast: three
    /// 8G declarations using 2G each leave room for a 10G job.
    #[test]
    fn running_attempts_hold_their_memory_charge() {
        let charged = |attempt, charge_gib: u64| Running { memory_charge: charge_gib * GIB, ..running(attempt, demand(8, 1), 2) };
        let demands = BTreeMap::from([(1, demand(10, 1))]);
        let ours = [charged(7, 8), charged(8, 8), charged(9, 8)];
        let mut fit = ResourceFit::new(&host(30), &limits(), &ours, &demands, 8);
        assert!(!fit.fits(&[], &cand(1, u32::MAX)), "22 free less 18 of growth");
        let ours = [charged(7, 3), charged(8, 3), charged(9, 3)];
        let mut fit = ResourceFit::new(&host(30), &limits(), &ours, &demands, 8);
        assert!(fit.fits(&[], &cand(1, u32::MAX)), "22 free less 3 of growth");
    }

    /// Tiny jobs are exempt from the ramp window: they do not spend the
    /// start budget, but still need their resources to fit.
    #[test]
    fn tiny_jobs_do_not_spend_the_start_budget() {
        let tiny = Demand { tiny: true, ..demand(1, 1) };
        let demands = BTreeMap::from([(1, tiny), (2, tiny), (3, demand(1, 1)), (4, demand(1, 1))]);
        let mut fit = ResourceFit::new(&host(60), &limits(), &[], &demands, 1);
        let eligible: Vec<_> = (1..=4).map(|j| cand(j, u32::MAX)).collect();
        let outcome = plan_pass_with(&[], &eligible, None, &mut fit);
        assert_eq!(starts(&outcome), vec![1, 2, 3]);
        // No room: a tiny job waits on memory like any other.
        let mut fit = ResourceFit::new(&host(8), &limits(), &[], &demands, 8);
        assert!(!fit.fits(&[u32::MAX], &cand(1, u32::MAX)));
        assert_eq!(fit.waits[&1], Blocker::WaitingForMemory);
    }

    /// 23071 (2 CPUs, 15-min limit) sat behind 23060 (8 CPUs, 7 free).
    /// A wall bounded by a time limit that ends before the protected job's
    /// start backfills. With no end known, the head's leftover is judged
    /// at the smallest releases, whichever ends first.
    #[test]
    fn a_time_limited_job_backfills_before_the_protected_start() {
        let mut head = demand(2, 8);
        head.vram = 0;
        let quick = Demand { wall_ms: Some(15 * 60_000), ..demand(2, 2) };
        let demands = BTreeMap::from([(1, head), (2, quick), (3, demand(2, 2))]);
        let hour = 3_600_000;
        // The 1-CPU attempt ends first, at the hour; the head fits then
        // with nothing to spare.
        let run = |bounded: bool| {
            [(100, 4), (101, 1), (102, 4), (103, 4)].map(|(attempt, cpus)| Running {
                ends_at: bounded.then_some(if cpus == 1 { hour } else { 2 * hour }),
                ..running(attempt, demand(1, cpus), 1)
            })
        };
        let eligible = [cand(1, u32::MAX), cand(2, u32::MAX), cand(3, u32::MAX)];
        let active: Vec<_> = (100..104).map(lease).collect();
        let bounded = run(true);
        let mut fit = ResourceFit::new(&host(40), &limits(), &bounded, &demands, 8).at(0);
        let outcome = plan_pass_with(&active, &eligible, None, &mut fit);
        assert_eq!(starts(&outcome), vec![2], "ends in the shadow; 3 has no bound");
        assert_eq!(fit.waits[&3], Blocker::WaitingForCpus);
        // No end known: the head is judged at the smallest release, the
        // same 1-CPU one, so a job without a bound still waits.
        let unbounded = run(false);
        let mut fit = ResourceFit::new(&host(40), &limits(), &unbounded, &demands, 8).at(0);
        let outcome = plan_pass_with(&active, &eligible, None, &mut fit);
        assert!(starts(&outcome).is_empty());
        assert_eq!(fit.waits[&2], Blocker::WaitingForCpus);
    }

    /// Red team: releases with no known end, A (1 CPU, 20G) and B (2 CPUs,
    /// 1G), and a head short one CPU. Crediting A first left 40G of extra;
    /// if B ended first a 25G backfill would leave the head 6G of the 10 it
    /// needs. Each dimension is credited its least: 1G, so 21G of extra.
    #[test]
    fn unknown_ends_credit_the_least_of_each_dimension() {
        let busy = [
            running(100, demand(20, 1), 20),
            running(101, demand(1, 2), 1),
            running(102, demand(1, 16), 1),
        ];
        let leases = [lease(100), lease(101), lease(102)];
        let demands = BTreeMap::from([(1, demand(10, 2)), (2, demand(25, 0)), (3, demand(20, 0))]);
        let mut h = host(38);
        h.mem_total = 64 * GIB;
        let eligible = [cand(1, u32::MAX), cand(2, u32::MAX), cand(3, u32::MAX)];
        let mut fit = ResourceFit::new(&h, &limits(), &busy, &demands, 8);
        let outcome = plan_pass_with(&leases, &eligible, None, &mut fit);
        assert_eq!(fit.waits[&1], Blocker::WaitingForCpus);
        assert_eq!(fit.waits[&2], Blocker::WaitingForMemory);
        assert_eq!(starts(&outcome), vec![3], "20G fits in the 21 the head surely leaves");
    }

    #[test]
    fn lower_priority_backfills_only_in_the_room_a_protected_head_leaves() {
        // Head needs 20 GiB, 10 of headroom; ours holds 12, so it fits once
        // that drains, with 8 to spare: protected. A 2 GiB lower-priority job
        // fits in the spare and starts now; a 9 GiB one would delay the head.
        let demands = BTreeMap::from([(1, demand(20, 1)), (2, demand(2, 1)), (3, demand(9, 1))]);
        let run = [running(100, demand(12, 1), 12)];
        let mut head = cand(1, u32::MAX);
        head.priority = 0;
        let mut small = cand(2, u32::MAX);
        small.priority = -1;
        let mut large = cand(3, u32::MAX);
        large.priority = -1;
        // The large job is ahead in the queue, so it is weighed first.
        (large.ready_seq, small.ready_seq) = (2, 3);
        let eligible = [head.clone(), large.clone(), small.clone()];
        let mut fit = ResourceFit::new(&host(18), &limits(), &run, &demands, 8);
        let outcome = plan_pass_with(&[lease(-1)], &eligible, None, &mut fit);
        assert_eq!(starts(&outcome), vec![2], "only the job inside the spare backfills");
        let protected = outcome.create_reservation.unwrap();
        assert_eq!(protected.job_id, 1);
        // Room returns: the protected head starts first.
        let snapshot = ReservationSnapshot {
            job_id: 1,
            cutoff_seq: None,
            consumed: protected.initial_consumed,
        };
        let eligible = [head, large];
        let mut fit = ResourceFit::new(&host(40), &limits(), &run, &demands, 8);
        let outcome = plan_pass_with(&[lease(-1)], &eligible, Some(&snapshot), &mut fit);
        assert_eq!(starts(&outcome), vec![1, 3]);
        assert!(outcome.satisfy_reservation);
    }

    #[test]
    fn equal_priority_small_jobs_backfill_once_beside_a_count_blocked_head() {
        // The head runs alone (an explicit limit of 1) and waits for the
        // running lease; memory has room for it and for small jobs beside
        // what is held back for it, so those backfill, once each.
        let demands = BTreeMap::from([(1, demand(20, 1)), (2, demand(2, 1)), (3, demand(2, 1))]);
        let run = [running(100, demand(4, 1), 4)];
        let eligible = [cand(1, 1), cand(2, u32::MAX), cand(3, u32::MAX)];
        let mut fit = ResourceFit::new(&host(40), &limits(), &run, &demands, 8);
        let outcome = plan_pass_with(&[lease(-1)], &eligible, None, &mut fit);
        assert_eq!(starts(&outcome), vec![2, 3]);
        assert!(outcome.starts.iter().all(|s| s.bypasses == Some(1)));
        // With less room, backfill would eat into the head's 20: none starts.
        let mut fit = ResourceFit::new(&host(30), &limits(), &run, &demands, 8);
        let outcome = plan_pass_with(&[lease(-1)], &eligible, None, &mut fit);
        assert_eq!(starts(&outcome), vec![2]);
    }

    #[test]
    fn one_pressure_episode_halves_the_window_once() {
        let t0 = Instant::now();
        let mut w = Window::new(8, 16);
        w.observe(&[1, 2], true, true, t0);
        assert_eq!(w.size, 4);
        w.observe(&[1, 2], true, true, t0);
        w.observe(&[1, 2], true, true, t0);
        assert_eq!(w.size, 4, "the same episode does not halve again");
        w.observe(&[1, 2], true, false, t0);
        w.observe(&[1, 2], true, false, t0 + EPISODE_CALM);
        w.observe(&[1, 2], true, true, t0 + EPISODE_CALM);
        assert_eq!(w.size, 2, "a new episode after a minute's calm does");
        // No back-off while nothing runs: the pressure is not the jobs'.
        let mut idle = Window::new(8, 16);
        idle.observe(&[], false, true, t0);
        assert_eq!(idle.size, 8);
    }

    #[test]
    fn clean_ramps_grow_the_window_and_hit_ones_do_not() {
        let t0 = Instant::now();
        let mut w = Window::new(2, 4);
        w.observe(&[1, 2], true, false, t0);
        assert_eq!(w.budget(2), 0);
        // 1 leaves the ramp cleanly: +1.
        w.observe(&[2], true, false, t0);
        assert_eq!(w.size, 3);
        // A back-off while 2 and 3 ramp marks them; their exits add nothing.
        w.observe(&[2, 3], true, true, t0);
        assert_eq!(w.size, 1);
        w.observe(&[], true, false, t0);
        assert_eq!(w.size, 1);
        // Growth is bounded by the maximum.
        let mut w = Window::new(4, 4);
        w.observe(&[1], true, false, t0);
        w.observe(&[], true, false, t0);
        assert_eq!(w.size, 4);
        // An attempt that ended inside its ramp is forgotten without growth.
        let mut w = Window::new(2, 8);
        w.observe(&[7], true, false, t0);
        w.forget(7);
        w.observe(&[], true, false, t0);
        assert_eq!(w.size, 2);
    }

    /// Live, 2026-11-22: desktop io-full hovered at 20.2-21.1% against a
    /// 20% threshold, and every crossing after a calm pass was a new
    /// episode: the window halved on each, and stayed at 1.
    #[test]
    fn a_signal_hovering_at_its_threshold_is_one_episode() {
        let t0 = Instant::now();
        let mut w = Window::new(8, 16);
        for i in 0..20u32 {
            let at = t0 + Duration::from_secs(u64::from(i) * 9);
            w.observe(&[], true, i % 3 == 0, at);
        }
        assert_eq!(w.size, 4, "halved once, not on every crossing");
        assert!(w.in_episode);
        // The last crossing was at 162 s and calm began at 171 s: a full
        // minute of it, and only that, ends the episode.
        let calm = t0 + Duration::from_secs(171);
        w.observe(&[], true, false, calm + EPISODE_CALM - Duration::from_secs(1));
        assert!(w.in_episode);
        w.observe(&[], true, false, calm + EPISODE_CALM);
        assert!(!w.in_episode);
        w.observe(&[], true, true, calm + EPISODE_CALM);
        assert_eq!(w.size, 2, "the next crossing is a new episode");
        // A pause stops the passes too, but attempts ran on under pressure.
        w.observe(&[], true, true, calm + EPISODE_CALM * 2);
        assert_eq!(w.size, 2);
        // An episode doesn't outlast an idle spell, when no pass sees it end.
        w.observe(&[], false, false, calm + EPISODE_CALM * 2);
        w.observe(&[], true, true, calm + EPISODE_CALM * 3);
        assert_eq!(w.size, 1);
    }

    /// A ramp that a later crossing of the same episode lands in is hit:
    /// it proves nothing and does not grow the window.
    #[test]
    fn a_later_crossing_in_an_episode_still_hits_ramps() {
        let t0 = Instant::now();
        let mut w = Window::new(4, 16);
        w.observe(&[], true, true, t0);
        assert_eq!(w.size, 2);
        let s = Duration::from_secs;
        w.observe(&[7], true, false, t0 + s(5));
        w.observe(&[7], true, true, t0 + s(10));
        assert_eq!(w.size, 2, "the same episode");
        w.observe(&[], true, false, t0 + s(40));
        assert_eq!(w.size, 2, "attempt 7 ramped through a back-off");
        w.observe(&[8], true, false, t0 + s(45));
        w.observe(&[], true, false, t0 + s(80));
        assert_eq!(w.size, 3, "attempt 8 ramped clean");
    }

    /// Randomized oracle over the fit: no pass admits a set whose summed
    /// forecasts exceed the headroom, except a lone head on an idle host;
    /// every admitted job satisfies the count formula; and the number of
    /// starts never exceeds the budget.
    #[test]
    fn randomized_passes_never_over_admit() {
        let mut seed: u64 = 0x5eed_cafe;
        let mut next = |bound: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % bound
        };
        for _ in 0..3000 {
            let n_run = next(4) as usize;
            let run: Vec<Running> = (0..n_run)
                .map(|i| running(100 + i as i64, demand(next(10), 1 + next(4) as u32), next(10)))
                .collect();
            let leases: Vec<ActiveLease> = (0..n_run)
                .map(|i| ActiveLease {
                    job_id: -(i as i64 + 1),
                    limit: [1, 3, u32::MAX][next(3) as usize],
                })
                .collect();
            let n = 1 + next(6) as i64;
            let demands: BTreeMap<_, _> =
                (1..=n).map(|j| (j, demand(next(16), 1 + next(8) as u32))).collect();
            let eligible: Vec<Candidate> = (1..=n)
                .map(|j| cand(j, [1, 2, 4, u32::MAX][next(4) as usize]))
                .collect();
            let h = host(next(64));
            let budget = next(5) as u32;
            let mut fit = ResourceFit::new(&h, &limits(), &run, &demands, budget);
            let outcome = plan_pass_with(&leases, &eligible, None, &mut fit);
            assert!(outcome.starts.len() as u32 <= budget);
            let started: Vec<Demand> = outcome.starts.iter().map(|s| demands[&s.job_id]).collect();
            let ceiling = (60 * GIB - 8 * GIB) / 4 * 3;
            if let [only] = started.as_slice()
                && run.is_empty()
            {
                // Even alone, only the part above the ceiling is waived.
                let room = i128::from(h.mem_available) - i128::from(8 * GIB);
                assert!(i128::from(only.memory.min(ceiling)) <= room);
            }
            let lone_head = run.is_empty() && started.len() == 1;
            if !lone_head && !started.is_empty() {
                let growth: i128 = run
                    .iter()
                    .map(|a| i128::from(a.forecast.memory.saturating_sub(a.resident)))
                    .sum();
                let room = i128::from(h.mem_available) - i128::from(8 * GIB) - growth;
                // A head above the ceiling may exceed the room, but then
                // nothing joins it.
                let used: i128 = started
                    .iter()
                    .enumerate()
                    .map(|(i, d)| {
                        i128::from(if i == 0 && run.is_empty() { d.memory.min(ceiling) } else { d.memory })
                    })
                    .sum();
                assert!(used <= room, "over-admitted {used} into {room}");
                let skip = usize::from(run.is_empty());
                let cpu: i64 = run.iter().map(|a| i64::from(a.forecast.cpu_millis)).sum::<i64>()
                    + started[skip..].iter().map(|d| i64::from(d.cpu_millis)).sum::<i64>();
                assert!(cpu <= 20_000, "over-granted {cpu} millicores");
            }
            let mut limits_now: Vec<u32> = leases.iter().map(|l| l.limit).collect();
            for start in &outcome.starts {
                let c = eligible.iter().find(|c| c.job_id == start.job_id).unwrap();
                assert!(can_admit(&limits_now, c.limit));
                limits_now.push(c.limit);
            }
        }
    }
}

/// The red team's proofs, rt1-rt5 (2026-11-22), inverted: each failed
/// against the code it was written for.
#[cfg(test)]
mod redteam {
    use super::*;
    use crate::resources::{self, Declared, ForecastPolicy, GIB};
    use crate::scheduler::{ActiveLease, PassOutcome, ReservationSnapshot, plan_pass_with};

    fn limits() -> Limits {
        Limits {
            memory_reserve: 8 * GIB,
            cpu_budget_millis: 22_000,
            cpu_grant_cap_millis: 48_000,
            vram_reserve: 3 * GIB,
            desktop_memory_some: 200,
            desktop_cpu_some: 2500,
            desktop_io_full: 500,
            jobs_memory_full: 1000,
        }
    }

    fn cand(job_id: JobId) -> Candidate {
        Candidate { job_id, ready_seq: job_id, limit: u32::MAX, priority: 0, urgent: false }
    }

    fn gpu_host(free: u64) -> Host {
        Host {
            mem_available: 50 * GIB,
            mem_total: 60 * GIB,
            vram_total: Some(32 * GIB),
            vram_free: Some(free),
            vram_probed: true,
            ..Host::default()
        }
    }

    fn run(attempt_id: AttemptId, forecast: Demand, resident: u64, vram: Option<u64>) -> Running {
        Running {
            attempt_id,
            forecast,
            resident,
            vram,
            ramping: false,
            ends_at: None,
            cpu_charge: forecast.cpu_millis,
            memory_charge: forecast.memory,
        }
    }

    fn starts(outcome: &PassOutcome) -> Vec<JobId> {
        outcome.starts.iter().map(|start| start.job_id).collect()
    }

    /// Two cold trainers declared at 24 GiB were charged the 4 GiB default
    /// and both started on a 32 GiB card.
    #[test]
    fn rt1_cold_trainers_are_charged_their_declaration() {
        let policy = ForecastPolicy { default_vram: 4 * GIB, ..ForecastPolicy::default() };
        let declared = Declared { vram_bytes: Some(24 * GIB), ..Declared::default() };
        let f = resources::forecast(&declared, &[], &[], &policy);
        assert_eq!(f.vram_bytes, 24 * GIB);
        let d = Demand { memory: f.memory_bytes, vram: f.vram_bytes, cpu_millis: f.cpu_millis, ..Demand::default() };
        let demands = BTreeMap::from([(1, d), (2, d)]);
        let mut fit = ResourceFit::new(&gpu_host(31 * GIB), &limits(), &[], &demands, 2);
        let outcome = plan_pass_with(&[], &[cand(1), cand(2)], None, &mut fit);
        assert_eq!(starts(&outcome), vec![1]);
        assert_eq!(fit.waits[&2], Blocker::WaitingForVram);
    }

    /// A trainer learned at 24.2 GiB was above the old 21.75 GiB VRAM
    /// ceiling: never protected, and starved by small GPU jobs.
    #[test]
    fn rt2_a_large_trainer_is_protected_from_small_gpu_jobs() {
        let big = Demand { memory: 8 * GIB, vram: 24 * GIB + GIB / 5, cpu_millis: 4000, ..Demand::default() };
        let small = Demand { memory: 2 * GIB, vram: 6 * GIB, cpu_millis: 2000, ..Demand::default() };
        let demands = BTreeMap::from([(1, big), (2, small)]);
        let ours = run(50, small, 2 * GIB, Some(6 * GIB));
        let leases = [ActiveLease { job_id: 50, limit: u32::MAX }];
        let mut fit = ResourceFit::new(&gpu_host(25 * GIB + 2 * GIB / 5), &limits(), &[ours], &demands, 4);
        let outcome = plan_pass_with(&leases, &[cand(1), cand(2)], None, &mut fit);
        assert!(starts(&outcome).is_empty());
        assert_eq!(outcome.create_reservation.map(|r| r.job_id), Some(1));
        assert_eq!(fit.waits[&1], Blocker::WaitingForVram);
        assert_eq!(fit.waits[&2], Blocker::WaitingForVram);
    }

    /// A 20 GiB head behind three 12 GiB jobs held 12 GiB and 10 CPUs
    /// idle from a 1 GiB, one-CPU job for the blockers' whole run.
    #[test]
    fn rt3_a_small_job_backfills_into_what_the_head_leaves_over() {
        let r = |id| run(id, Demand { memory: 12 * GIB, cpu_millis: 4000, ..Demand::default() }, 12 * GIB, None);
        let ours = [r(10), r(11), r(12)];
        let leases: Vec<_> = [10, 11, 12].map(|job_id| ActiveLease { job_id, limit: u32::MAX }).to_vec();
        let demands = BTreeMap::from([
            (1, Demand { memory: 20 * GIB, cpu_millis: 4000, ..Demand::default() }),
            (2, Demand { memory: GIB, cpu_millis: 1000, ..Demand::default() }),
        ]);
        let host = Host { mem_available: 20 * GIB, mem_total: 60 * GIB, ..Host::default() };
        let mut fit = ResourceFit::new(&host, &limits(), &ours, &demands, 4);
        let outcome = plan_pass_with(&leases, &[cand(1), cand(2)], None, &mut fit);
        assert_eq!(starts(&outcome), vec![2]);
        assert_eq!(outcome.create_reservation.map(|r| r.job_id), Some(1));
    }

    /// A stale probe made every VRAM job need an idle queue, and dropped
    /// the persisted reservation on each hiccup.
    #[test]
    fn rt4_a_stale_probe_keeps_the_reservation_and_waits() {
        let gpu = Demand { memory: GIB, vram: 8 * GIB, cpu_millis: 1000, ..Demand::default() };
        let demands = BTreeMap::from([(1, gpu), (2, Demand { memory: GIB, cpu_millis: 1000, ..Demand::default() })]);
        let host = Host { vram_free: None, vram_total: None, ..gpu_host(0) };
        let reservation = ReservationSnapshot { job_id: 1, cutoff_seq: None, consumed: Default::default() };
        let mut fit = ResourceFit::new(&host, &limits(), &[], &demands, 4);
        let outcome = plan_pass_with(&[], &[cand(1), cand(2)], Some(&reservation), &mut fit);
        assert_eq!(fit.waits[&1], Blocker::WaitingForVram);
        assert!(outcome.invalidate_reservation.is_none());
        assert_eq!(starts(&outcome), vec![2]);
    }

    /// The idle waiver admitted a learned 50 GiB job with 40 GiB above the
    /// reserve: into the desktop's 8.
    #[test]
    fn rt5_an_idle_queue_never_admits_memory_beyond_the_headroom() {
        let demands = BTreeMap::from([(1, Demand { memory: 50 * GIB, cpu_millis: 4000, ..Demand::default() })]);
        let host = Host { mem_available: 48 * GIB, mem_total: 60 * GIB, ..Host::default() };
        let mut fit = ResourceFit::new(&host, &limits(), &[], &demands, 4);
        let outcome = plan_pass_with(&[], &[cand(1)], None, &mut fit);
        assert!(starts(&outcome).is_empty());
        assert_eq!(fit.waits[&1], Blocker::ExceedsHost);
    }

    /// Second pass, B-a: a trainer learned at 28 GiB on an idle card with
    /// 1.5 GiB of desktop VRAM was capped at the card less its reserve, 29,
    /// against 27.5 free less the reserve: passed over for good.
    #[test]
    fn rt7_a_trainer_that_fills_the_card_runs_once_it_is_ours() {
        let trainer = Demand { memory: 8 * GIB, vram: 28 * GIB, cpu_millis: 4000, ..Demand::default() };
        let demands = BTreeMap::from([(1, trainer)]);
        let mut fit = ResourceFit::new(&gpu_host(32 * GIB - 3 * GIB / 2), &limits(), &[], &demands, 4);
        let outcome = plan_pass_with(&[], &[cand(1)], None, &mut fit);
        assert_eq!(starts(&outcome), vec![1]);
        // Foreign use beyond the reserve still holds it back.
        let mut fit = ResourceFit::new(&gpu_host(28 * GIB), &limits(), &[], &demands, 4);
        assert!(starts(&plan_pass_with(&[], &[cand(1)], None, &mut fit)).is_empty());
    }

    /// A trainer confirmed at 22 GiB is forecast 24.2 with the margin. With
    /// the desktop holding 5 of the 32 GiB card, the drained card gives 24
    /// past the reserve: the margin alone passed it over for good, and it
    /// waited silently. It is charged what the card gives, down to its peak.
    #[test]
    fn a_confirmed_vram_peak_is_charged_its_margin_only_as_far_as_the_card_holds_it() {
        let policy = ForecastPolicy::default();
        let confirmed = resources::Sample {
            resident_peak: 4 * GIB,
            vram_peak: Some(22 * GIB),
            cpu_peak_millis: 3000,
            cpu_granted_millis: 4000,
            wall_ms: 600_000,
            succeeded: true,
            confirms: true,
            ..resources::Sample::default()
        };
        let f = resources::forecast(&Declared::default(), &[confirmed], &[], &policy);
        assert_eq!((f.vram_bytes, f.vram_floor), ((22 * GIB * 11).div_ceil(10), 22 * GIB));
        let trainer = Demand { memory: 8 * GIB, vram: f.vram_bytes, vram_floor: f.vram_floor, cpu_millis: 4000, ..Demand::default() };
        let declared = Demand { vram_floor: 0, ..trainer };
        let demands = BTreeMap::from([(1, trainer), (2, declared)]);

        let mut fit = ResourceFit::new(&gpu_host(27 * GIB), &limits(), &[], &demands, 4);
        assert_eq!(fit.vram_never_fits(1), None);
        let outcome = plan_pass_with(&[], &[cand(1)], None, &mut fit);
        assert_eq!(starts(&outcome), vec![1]);
        // Charged the 24 the card gives, not 24.2: nothing else fits beside.
        assert_eq!(fit.charged(1, false).vram, 24 * GIB);
        // A declaration is what the job asked for: not cut, and flagged.
        let mut fit = ResourceFit::new(&gpu_host(27 * GIB), &limits(), &[], &demands, 4);
        assert!(starts(&plan_pass_with(&[], &[cand(2)], None, &mut fit)).is_empty());
        assert_eq!(fit.waits[&2], Blocker::ExceedsHost);
        assert_eq!(
            fit.vram_never_fits(2),
            Some(VramShort { job: 2, need: f.vram_bytes, drained: 24 * GIB, confirmed: false })
        );

        // A card that cannot hold the peak itself: flagged, not silent.
        let mut fit = ResourceFit::new(&gpu_host(24 * GIB + GIB / 2), &limits(), &[], &demands, 4);
        assert!(starts(&plan_pass_with(&[], &[cand(1)], None, &mut fit)).is_empty());
        assert_eq!(fit.waits[&1], Blocker::ExceedsHost);
        assert_eq!(
            fit.vram_never_fits(1),
            Some(VramShort { job: 1, need: 22 * GIB, drained: 21 * GIB + GIB / 2, confirmed: true })
        );

        // Our own job holding the card is no reason to warn: it drains.
        let ours = run(50, trainer, 4 * GIB, Some(22 * GIB));
        let fit = ResourceFit::new(&gpu_host(5 * GIB), &limits(), &[ours], &demands, 4);
        assert_eq!(fit.vram_never_fits(1), None);
    }

    /// 23102 (17G of VRAM) exited 139 ms before a pass whose probe still
    /// showed its memory on the card: counted as the desktop's, it left
    /// 23088 (22.5G) "cannot fit even once the queue drains", the
    /// reservation dropped, and backfill (23112) took the card.
    #[test]
    fn vram_an_ended_attempt_still_holds_is_not_foreign_use() {
        let head = Demand { memory: 8 * GIB, vram: 22 * GIB + GIB / 2, cpu_millis: 4000, ..Demand::default() };
        let gpu_tests = Demand { memory: 4 * GIB, vram: 4 * GIB, cpu_millis: 2000, ..Demand::default() };
        let demands = BTreeMap::from([(1, head), (2, gpu_tests)]);
        let reservation = ReservationSnapshot { job_id: 1, cutoff_seq: None, consumed: Default::default() };
        // 5.5G of desktop use and 17G of the ended attempt's: 9.5G free.
        let lagging = gpu_host(9 * GIB + GIB / 2);
        let mut fit = ResourceFit::new(&lagging, &limits(), &[], &demands, 4);
        let outcome = plan_pass_with(&[], &[cand(1), cand(2)], Some(&reservation), &mut fit);
        assert!(outcome.invalidate_reservation.is_some(), "the bug: {outcome:?}");

        let ending = Host { vram_ending: 17 * GIB, ..lagging };
        let mut fit = ResourceFit::new(&ending, &limits(), &[], &demands, 4);
        let outcome = plan_pass_with(&[], &[cand(1), cand(2)], Some(&reservation), &mut fit);
        assert!(outcome.invalidate_reservation.is_none(), "{outcome:?}");
        assert!(starts(&outcome).is_empty(), "the card stays the head's: {outcome:?}");
        assert_eq!(fit.waits[&1], Blocker::WaitingForVram);
    }

    /// Whatever else lags an exit, an unconfirmed "exceeds the host"
    /// verdict keeps the reservation and its shadow, and holds backfill.
    #[test]
    fn an_unconfirmed_exceeds_verdict_keeps_the_reservation() {
        let head = Demand { memory: 8 * GIB, vram: 22 * GIB + GIB / 2, cpu_millis: 4000, ..Demand::default() };
        let gpu_tests = Demand { memory: 4 * GIB, vram: 4 * GIB, cpu_millis: 2000, ..Demand::default() };
        let demands = BTreeMap::from([(1, head), (2, gpu_tests)]);
        let reservation = ReservationSnapshot { job_id: 1, cutoff_seq: None, consumed: Default::default() };
        let host = gpu_host(9 * GIB + GIB / 2);
        let fit = ResourceFit::new(&host, &limits(), &[], &demands, 4);
        assert!(fit.exceeds_host(1));
        let mut fit = fit.unconfirmed(Some(1));
        let outcome = plan_pass_with(&[], &[cand(1), cand(2)], Some(&reservation), &mut fit);
        assert!(outcome.invalidate_reservation.is_none(), "{outcome:?}");
        assert!(starts(&outcome).is_empty(), "{outcome:?}");
        // Another job's verdict is not held.
        let mut fit = ResourceFit::new(&host, &limits(), &[], &demands, 4).unconfirmed(Some(2));
        let outcome = plan_pass_with(&[], &[cand(1), cand(2)], Some(&reservation), &mut fit);
        assert!(outcome.invalidate_reservation.is_some(), "{outcome:?}");
    }

    /// Second pass, B-b: a job that peaked at 40 GiB, forecast 50 with the
    /// margin, could never start with 50 available: the margin alone put it
    /// out of reach. Its measured peak still must fit.
    #[test]
    fn rt8_an_idle_queue_charges_down_to_the_measured_peak_but_not_below() {
        let big = Demand { memory: 50 * GIB, memory_floor: 40 * GIB, cpu_millis: 4000, ..Demand::default() };
        let demands = BTreeMap::from([(1, big)]);
        let host = |gib| Host { mem_available: gib * GIB, mem_total: 64 * GIB, ..Host::default() };
        let mut fit = ResourceFit::new(&host(50), &limits(), &[], &demands, 4);
        assert_eq!(starts(&plan_pass_with(&[], &[cand(1)], None, &mut fit)), vec![1]);
        let mut fit = ResourceFit::new(&host(47), &limits(), &[], &demands, 4);
        assert!(starts(&plan_pass_with(&[], &[cand(1)], None, &mut fit)).is_empty());
        assert_eq!(fit.waits[&1], Blocker::ExceedsHost);
    }

}
