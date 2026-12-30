//! Versioned TOML configuration with conservative defaults.

use std::fs;
use std::path::Path;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use crate::{controller, resources};

pub const CONFIG_VERSION: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub version: u32,
    /// SIGTERM-to-SIGKILL grace period for forced cancellation.
    pub cancel_grace_ms: u64,
    /// How long a spawned runner waits for launch authorization before it
    /// gives up and records an authorization-timeout failure.
    pub runner_start_wait_ms: u64,
    /// How long the daemon waits for a spawned runner to publish its identity
    /// before declaring a never-authorized attempt dead.
    pub runner_identity_grace_ms: u64,
    /// How often a runner looks for what nothing announces, such as a process
    /// group draining. Requests, exits and deadlines wake it by themselves.
    pub runner_poll_ms: u64,
    /// How soon a pass that changed something is followed by another, and how
    /// often an attempt nothing announces (an orphan) is looked at.
    pub tick_interval_ms: u64,
    /// Maximum concurrent client connections.
    pub max_connections: usize,
    /// Hard frame limit checked before allocation.
    pub max_frame_bytes: u32,
    /// Idle client connections are closed after this long.
    pub idle_timeout_ms: u64,
    /// Accept `mlq yield` from clients without a terminal, such as agents'
    /// shell tools. Off by default so yielding someone's job stays an
    /// operator decision.
    pub allow_noninteractive_yield: bool,
    /// How the daemon decides what may start. See ARCHITECTURE.md,
    /// "Admission model".
    pub admission: Admission,
    /// Where attempts run and what bounds them.
    pub isolation: Isolation,
}

/// A byte count written as `8G`, `512M` or plain bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Size(pub u64);

impl Serialize for Size {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u64(self.0)
    }
}

impl<'de> Deserialize<'de> for Size {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            Bytes(u64),
            Text(String),
        }
        match Raw::deserialize(deserializer)? {
            Raw::Bytes(bytes) => Ok(Size(bytes)),
            Raw::Text(text) => resources::parse_size(&text)
                .map(Size)
                .map_err(serde::de::Error::custom),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdmissionMode {
    /// The `maxParallelRuns` formula alone: semantics v4, unchanged.
    #[default]
    Count,
    /// The feedback controller: measured headroom, pressure gates and slow
    /// start on top of the formula. Requires `isolation.scopes`.
    Controlled,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Admission {
    pub mode: AdmissionMode,
    /// MemAvailable kept free for the desktop.
    pub memory_reserve: Size,
    /// CPUs running attempts may use together: each is charged its grant
    /// while it ramps, then its measured recent use. Default: the online
    /// CPUs less two.
    pub cpu_budget: Option<f64>,
    /// What the grants (cpusets, which size thread pools) may add up to, as
    /// a multiple of the online CPUs. Past 1 they overlap, and a job's burst
    /// above its measured use competes with its neighbours'.
    pub cpu_overcommit: f64,
    /// Grant for a command with no history and no `--cpus`.
    pub default_cpus: f64,
    /// The same, for a job that declares VRAM: GPU jobs mostly wait on the
    /// card. At most `default_cpus`.
    pub default_gpu_cpus: f64,
    /// Largest grant learning may reach.
    pub max_job_cpus: f64,
    /// Forecast for a command with no history.
    pub default_memory: Size,
    /// `nvidia-smi` to probe free VRAM and per-process use, asking the
    /// driver's library directly where it can be loaded; a path runs that
    /// program. Unset disables VRAM admission.
    pub vram_probe: Option<String>,
    pub vram_reserve: Size,
    /// VRAM charged to a command never measured by the probe, so a cold GPU
    /// job cannot start on a card that is already full.
    pub default_vram: Size,
    /// An attempt counts as ramping for this long after its command starts.
    pub ramp_ms: u64,
    /// Slow-start window: attempts allowed to ramp at once.
    pub initial_window: u32,
    pub max_window: u32,
    /// Requeues, without spending an attempt, after an OOM kill the job's
    /// own cap did not cause, or a CUDA out-of-memory error.
    pub oom_requeues: u32,
    /// Delay before such a requeue, doubled each time.
    pub oom_requeue_delay_ms: u64,
    pub pressure: PressureThresholds,
}

impl Default for Admission {
    fn default() -> Self {
        Self {
            mode: AdmissionMode::Count,
            memory_reserve: Size(8 * resources::GIB),
            cpu_budget: None,
            cpu_overcommit: 2.0,
            default_cpus: 4.0,
            default_gpu_cpus: 2.0,
            max_job_cpus: 16.0,
            default_memory: Size(2 * resources::GIB),
            vram_probe: None,
            vram_reserve: Size(3 * resources::GIB),
            default_vram: Size(0),
            ramp_ms: 30_000,
            initial_window: 2,
            max_window: 8,
            oom_requeues: 3,
            oom_requeue_delay_ms: 30_000,
            pressure: PressureThresholds::default(),
        }
    }
}

impl Admission {
    pub fn cpu_budget_millis(&self) -> u32 {
        let cpus = self.cpu_budget.unwrap_or_else(|| {
            let online = std::thread::available_parallelism().map_or(1, |n| n.get());
            online.saturating_sub(2).max(1) as f64
        });
        (cpus * 1000.0).round() as u32
    }

    pub fn forecast_policy(&self) -> resources::ForecastPolicy {
        resources::ForecastPolicy {
            default_memory: self.default_memory.0,
            default_cpu_millis: (self.default_cpus * 1000.0).round() as u32,
            default_gpu_cpu_millis: (self.default_gpu_cpus * 1000.0).round() as u32,
            max_cpu_millis: (self.max_job_cpus * 1000.0).round() as u32,
            default_vram: if self.vram_probe.is_some() {
                self.default_vram.0
            } else {
                0
            },
            ..resources::ForecastPolicy::default()
        }
    }

    pub fn limits(&self) -> controller::Limits {
        let hundredths = |percent: f64| (percent * 100.0).round() as u32;
        let online = std::thread::available_parallelism().map_or(1, |n| n.get()) as f64;
        controller::Limits {
            memory_reserve: self.memory_reserve.0,
            cpu_budget_millis: self.cpu_budget_millis(),
            cpu_grant_cap_millis: (online * self.cpu_overcommit * 1000.0).round() as u32,
            vram_reserve: self.vram_reserve.0,
            desktop_memory_some: hundredths(self.pressure.desktop_memory_some),
            desktop_cpu_some: hundredths(self.pressure.desktop_cpu_some),
            desktop_io_full: hundredths(self.pressure.desktop_io_full),
            jobs_memory_full: hundredths(self.pressure.jobs_memory_full),
        }
    }
}

/// PSI avg10 thresholds, in percent. Host-wide PSI is not used: on this
/// kind of host it is dominated by jobs throttling at their own limits,
/// which says nothing about the desktop.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PressureThresholds {
    /// Cgroups whose pressure means the person at the machine is waiting,
    /// relative to the user manager's cgroup.
    pub desktop_cgroups: Vec<String>,
    pub desktop_memory_some: f64,
    pub desktop_cpu_some: f64,
    pub desktop_io_full: f64,
    /// Full memory stalls inside the jobs slice: jobs thrashing each other.
    pub jobs_memory_full: f64,
}

impl Default for PressureThresholds {
    fn default() -> Self {
        Self {
            desktop_cgroups: vec!["session.slice".into(), "app.slice".into()],
            desktop_memory_some: 2.0,
            desktop_cpu_some: 25.0,
            desktop_io_full: 5.0,
            jobs_memory_full: 10.0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Isolation {
    /// Run every attempt in its own transient systemd scope: CPU grant as a
    /// cpuset, `--memory` as MemoryMax, measurement, and kill-on-cleanup.
    pub scopes: bool,
    /// The slice the scopes go in.
    pub slice: String,
    /// MemoryMax of the slice: what all jobs together may hold. No
    /// MemoryHigh is set on it, since throttling there stalls every job at
    /// once and reads as pressure that shuts admission.
    pub slice_memory_max: Option<Size>,
    /// MemoryMax of an attempt that declared no `--memory`, so one runaway
    /// job is stopped before it fills the slice and takes others with it.
    pub default_memory_max: Option<Size>,
    pub slice_cpu_weight: Option<u32>,
    pub slice_io_weight: Option<u32>,
    /// oom_score_adj while an attempt ramps, and after: a host-wide OOM
    /// then kills the newest job rather than one ten hours in.
    pub ramp_oom_score_adj: i32,
    pub settled_oom_score_adj: i32,
    /// Kill an attempt whose scope used under 1% of a CPU, with no I/O,
    /// no GPU activity from its processes and no new output, for this
    /// long, while queued work waits for what it holds; 0 disables. A hung
    /// job otherwise holds its grant, its VRAM and its lease until its time
    /// limit, or forever. Jobs override it with `--stall-timeout`.
    pub stall_timeout_ms: u64,
    /// How long queued work must have waited on an attempt before an idle
    /// one is killed for it: a pass that briefly leaves a job unstarted is
    /// not contention.
    pub stall_contention_ms: u64,
    /// Run before the kill to put the stacks in stderr.log (`<tool> dump
    /// --pid N`, py-spy's interface). When it attaches to nothing, the
    /// Python processes get SIGABRT instead, which faulthandler reports.
    pub stall_dump: Option<String>,
}

impl Default for Isolation {
    fn default() -> Self {
        Self {
            scopes: false,
            slice: "mlqueue.slice".into(),
            slice_memory_max: None,
            default_memory_max: None,
            slice_cpu_weight: Some(20),
            slice_io_weight: Some(20),
            ramp_oom_score_adj: 800,
            settled_oom_score_adj: 300,
            stall_timeout_ms: 15 * 60_000,
            stall_contention_ms: 60_000,
            stall_dump: Some("py-spy".into()),
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            version: CONFIG_VERSION,
            cancel_grace_ms: 30_000,
            runner_start_wait_ms: 600_000,
            runner_identity_grace_ms: 15_000,
            runner_poll_ms: 100,
            tick_interval_ms: 150,
            max_connections: 64,
            max_frame_bytes: 1 << 20,
            idle_timeout_ms: 60_000,
            allow_noninteractive_yield: false,
            admission: Admission::default(),
            isolation: Isolation::default(),
        }
    }
}

impl Config {
    /// A missing file yields defaults; a present file must parse exactly
    /// (unknown fields are rejected) and match the supported version.
    pub fn load(path: &Path) -> Result<Self> {
        let config = match fs::read_to_string(path) {
            Ok(text) => toml::from_str::<Config>(&text)
                .with_context(|| format!("parsing {}", path.display()))?,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Config::default(),
            Err(err) => return Err(err).with_context(|| format!("reading {}", path.display())),
        };
        if config.version != CONFIG_VERSION {
            bail!(
                "unsupported config version {} in {} (supported: {})",
                config.version,
                path.display(),
                CONFIG_VERSION
            );
        }
        if config.max_connections == 0 {
            bail!("max_connections must be positive in {}", path.display());
        }
        if config.admission.mode == AdmissionMode::Controlled && !config.isolation.scopes {
            bail!(
                "admission.mode = \"controlled\" needs isolation.scopes = true in {}: \
                 the controller measures each attempt's own cgroup",
                path.display()
            );
        }
        let slice = &config.isolation.slice;
        if !slice.ends_with(".slice") || slice.contains('/') || slice.starts_with("run-") {
            bail!(
                "isolation.slice must be a slice unit name like mlqueue.slice in {}",
                path.display()
            );
        }
        let a = &config.admission;
        if !(a.default_cpus > 0.0 && a.max_job_cpus >= a.default_cpus && a.default_gpu_cpus > 0.0) {
            bail!(
                "admission.default_cpus must be positive and at most max_job_cpus in {}",
                path.display()
            );
        }
        if a.cpu_overcommit.is_nan() || a.cpu_overcommit < 1.0 {
            bail!("admission.cpu_overcommit must be at least 1 in {}", path.display());
        }
        if a.initial_window == 0 || a.max_window < a.initial_window {
            bail!(
                "admission.initial_window must be positive and at most max_window in {}",
                path.display()
            );
        }
        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_file_is_default() {
        let config = Config::load(Path::new("/nonexistent/mlqueue/config.toml")).unwrap();
        assert_eq!(config.version, CONFIG_VERSION);
        assert_eq!(config.cancel_grace_ms, 30_000);
    }

    #[test]
    fn unknown_fields_are_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        fs::write(&path, "version = 1\nnot_a_real_field = true\n").unwrap();
        assert!(Config::load(&path).is_err());
    }

    #[test]
    fn wrong_version_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        fs::write(&path, "version = 999\n").unwrap();
        assert!(Config::load(&path).is_err());
    }

    #[test]
    fn admission_tables_parse_with_sizes_and_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        fs::write(
            &path,
            "[admission]\nmode = \"controlled\"\nmemory_reserve = \"10G\"\ncpu_budget = 20\n\
             [admission.pressure]\ndesktop_cpu_some = 30.5\n\
             [isolation]\nscopes = true\nslice_memory_max = 47244640256\n",
        )
        .unwrap();
        let config = Config::load(&path).unwrap();
        assert_eq!(config.admission.mode, AdmissionMode::Controlled);
        assert_eq!(config.admission.memory_reserve, Size(10 << 30));
        assert_eq!(config.admission.cpu_budget_millis(), 20_000);
        assert_eq!(config.admission.limits().desktop_cpu_some, 3050);
        assert_eq!(config.admission.limits().jobs_memory_full, 1000);
        assert_eq!(config.isolation.slice_memory_max, Some(Size(47_244_640_256)));
        assert_eq!(config.isolation.slice, "mlqueue.slice");
        // Without the tables, admission is the count formula, unchanged.
        assert_eq!(Config::default().admission.mode, AdmissionMode::Count);
        assert!(!Config::default().isolation.scopes);
    }

    #[test]
    fn controlled_admission_without_scopes_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        fs::write(&path, "[admission]\nmode = \"controlled\"\n").unwrap();
        assert!(Config::load(&path).unwrap_err().to_string().contains("isolation.scopes"));
        fs::write(&path, "[isolation]\nslice = \"run-x.slice\"\n").unwrap();
        assert!(Config::load(&path).is_err());
    }

    #[test]
    fn zero_connection_budget_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        fs::write(&path, "max_connections = 0\n").unwrap();
        assert!(
            Config::load(&path)
                .unwrap_err()
                .to_string()
                .contains("max_connections")
        );
    }
}
