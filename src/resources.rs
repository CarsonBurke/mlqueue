//! Resource vocabulary for controlled admission: optional declarations, the
//! history a forecast is learned from, CPU grants, and the thread-pool
//! environment derived from a grant. Pure: no I/O.
//!
//! Declarations are hints and caps, never the basis of correctness. Agents
//! guess resources badly (CASMI's declarations ran 3-10x real use) and size
//! worker pools from the machine, so the daemon forecasts each job from what
//! the same command measured before, and bounds parallelism inside a job by
//! the CPUs it grants rather than by what the job asks for.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

pub const MIB: u64 = 1 << 20;
pub const GIB: u64 = 1 << 30;

/// Optional per-job declarations. `memory_bytes` is a hard cap (the scope's
/// MemoryMax) and an upper bound on the forecast. `vram_bytes` bounds the
/// guess for a command the probe never measured, and flags an overrun; it
/// never raises a forecast, since agents declare 3-10x what jobs use and a
/// card held for a declaration sits idle. `cpu_millis` replaces the
/// learned grant.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Declared {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vram_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_millis: Option<u32>,
    /// Stall window override: an attempt idle this long is killed.
    /// [`STALL_NEVER`] disables it for the job.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stall_timeout_ms: Option<u64>,
}

/// `stall_timeout_ms` meaning "never kill this job for stalling".
pub const STALL_NEVER: u64 = i64::MAX as u64;
/// `set-resources --vram none` on the wire: clears the declaration, where
/// 0 declares that the job uses no VRAM.
pub const VRAM_CLEAR: u64 = u64::MAX;

impl Declared {
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

/// `6G`, `512M`, `1.5G`, `2T`, `4096K` (binary units) or plain bytes.
pub fn parse_size(text: &str) -> Result<u64, String> {
    let text = text.trim();
    let split = text
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(text.len());
    let (number, unit) = text.split_at(split);
    let scale = match unit.trim().to_ascii_uppercase().trim_end_matches("IB").trim_end_matches('B')
    {
        "" => 1u64,
        "K" => 1 << 10,
        "M" => MIB,
        "G" => GIB,
        "T" => 1 << 40,
        _ => return Err(format!("expected a size like 6G, 512M or bytes, got {text:?}")),
    };
    let value: f64 = number
        .parse()
        .map_err(|_| format!("expected a size like 6G, 512M or bytes, got {text:?}"))?;
    let bytes = value * scale as f64;
    if !bytes.is_finite() || bytes < 1.0 || bytes > u64::MAX as f64 {
        return Err(format!("size {text:?} is out of range"));
    }
    Ok(bytes as u64)
}

/// `4`, `0.5`, `2.25` CPUs as millicores.
pub fn parse_cpus(text: &str) -> Result<u32, String> {
    let value: f64 = text
        .trim()
        .parse()
        .map_err(|_| format!("expected a CPU count like 4 or 0.5, got {text:?}"))?;
    let millis = (value * 1000.0).round();
    if !(1.0..=1_000_000.0).contains(&millis) {
        return Err(format!("CPU count {text:?} is out of range"));
    }
    Ok(millis as u32)
}

pub fn format_bytes(bytes: u64) -> String {
    if bytes >= GIB {
        format!("{:.1}G", bytes as f64 / GIB as f64)
    } else {
        format!("{}M", bytes.div_ceil(MIB))
    }
}

pub fn format_cpus(millis: u32) -> String {
    if millis.is_multiple_of(1000) {
        (millis / 1000).to_string()
    } else {
        format!("{:.2}", f64::from(millis) / 1000.0)
    }
}

/// What one finished attempt measured: the unit a forecast learns from.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Sample {
    /// Peak of memory.current less reclaimable page cache.
    pub resident_peak: u64,
    pub vram_peak: Option<u64>,
    /// Highest CPU rate over a sampling window, in millicores.
    pub cpu_peak_millis: u32,
    /// The grant the attempt ran under.
    pub cpu_granted_millis: u32,
    /// The grant bounded it (`Usage::cpu_starved`): a task waited for a
    /// CPU for a tenth of the run, or, from an older runner, it averaged
    /// 80% of the grant.
    pub saturated: bool,
    pub wall_ms: u64,
    /// The run succeeded: its peaks are the job's, VRAM included.
    pub succeeded: bool,
    /// The run succeeded, or was killed at its own memory cap: its memory
    /// peak is the job's. Only such runs confirm memory below the
    /// declaration; only succeeded ones confirm VRAM.
    pub confirms: bool,
    /// Contention cut the run short (a CUDA OOM, the slice or host out of
    /// memory): its peaks are lower bounds.
    pub bound: bool,
    /// The runner measured CPU wait, so `saturated` is the wait rule.
    pub wait_measured: bool,
    /// The resident peak when its ramp ended, if the daemon saw it.
    pub ramp_peak: Option<u64>,
}

impl Sample {
    /// The run grew well past what it held when its ramp ended: by more
    /// than the post-ramp charge's margin, and by [`LATE_GROWTH_MIN`].
    pub fn grew_late(&self) -> bool {
        self.ramp_peak.is_some_and(|ramp| {
            self.resident_peak > scaled(ramp, MEASURED_MEMORY_PERMILLE)
                && self.resident_peak - ramp >= LATE_GROWTH_MIN
        })
    }
}

/// Past its ramp, a running attempt is charged its peak so far times this
/// (permille), if its history shows no late growth.
pub const MEASURED_MEMORY_PERMILLE: u32 = 1250;
/// Growth after the ramp smaller than this is noise, not a late peak.
pub const LATE_GROWTH_MIN: u64 = 512 * MIB;

impl Sample {
    /// The grant bounded what the run could show. Measured runs say so
    /// directly. For older ones, a peak at 95% of the grant counts too:
    /// GPU jobs pinned at their grant average less, waiting on the card.
    pub fn starved(&self) -> bool {
        self.saturated
            || (!self.wait_measured
                && self.cpu_granted_millis > 0
                && u64::from(self.cpu_peak_millis) * 100 >= u64::from(self.cpu_granted_millis) * 95)
    }
}

/// Averaged over its wall time, a run using less CPU than this (in
/// millicores) was mostly waiting: in a wrapper's queue, on a lock, for a
/// card. Its peaks are those of the wait, not of the work.
pub const IDLE_MILLIS: u64 = 50;

/// Knobs for turning history into a forecast.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ForecastPolicy {
    /// Forecast for a command with no history and no declaration.
    pub default_memory: u64,
    pub default_cpu_millis: u32,
    /// The cold grant for a job that declares VRAM or was measured using
    /// it: a GPU job's CPU mostly waits on the card (live, 2026-11-22: 0.2
    /// to 1.4 CPUs average against the 4 granted).
    pub default_gpu_cpu_millis: u32,
    pub max_cpu_millis: u32,
    /// Margin over the largest measured peak, per mille (1250 = 1.25x).
    pub memory_margin_permille: u32,
    /// VRAM charged to an undeclared command whose history never had its
    /// VRAM measured. Zero by default: a GPU job declares `--vram`, and a
    /// guess charged to every CPU job held them off a busy card (23060,
    /// 23071). Always zero when no probe measures VRAM.
    pub default_vram: u64,
}

impl Default for ForecastPolicy {
    fn default() -> Self {
        Self {
            default_memory: 2 * GIB,
            default_cpu_millis: 4000,
            default_gpu_cpu_millis: 2000,
            max_cpu_millis: 16_000,
            memory_margin_permille: 1250,
            default_vram: 0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Basis {
    /// The job's own declaration decided.
    Declared,
    /// Runs of the same argv in the same directory.
    Learned,
    /// Runs of a similar command: same directory and argv up to numbers
    /// (seeds, run indices, output suffixes), or else the same job name.
    LearnedFromSimilar,
    /// No history and no declaration.
    Default,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Forecast {
    pub memory_bytes: u64,
    pub memory_basis: Basis,
    pub vram_bytes: u64,
    /// The measured memory peak behind `memory_bytes`, without the margin;
    /// 0 when not learned. An idle queue charges no less than this.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub memory_floor: u64,
    /// The measured VRAM peak behind `vram_bytes`, without the margin; 0
    /// unless a run that succeeded confirmed it. The margin is charged
    /// only as far as the drained card holds it: a card cannot be capped,
    /// but neither can the margin be found on a card that lacks it.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub vram_floor: u64,
    /// The CPU grant: quota, affinity width and thread-pool size.
    pub cpu_millis: u32,
    pub cpu_basis: Basis,
    /// Expected wall time, from runs of the same argv only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wall_ms: Option<u64>,
    /// Known small (at most [`TINY_MEMORY`] by a cap or a confirmed run,
    /// [`TINY_CPU_MILLIS`], and no VRAM by declaration or a confirmed run):
    /// exempt from the ramp window, never from the pressure gate or the fit.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub tiny: bool,
    /// A run of it grew well past its peak at ramp end: past its ramp it is
    /// still charged its forecast, not its peak so far.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub late_peak: bool,
}

/// At most this much memory, by a hard cap or a confirmed measurement,
/// for a job to be tiny.
pub const TINY_MEMORY: u64 = GIB;
/// At most this CPU grant, for a job to be tiny.
pub const TINY_CPU_MILLIS: u32 = 1000;

impl Forecast {
    /// CPUs in the affinity mask: the quota rounded up to whole CPUs.
    pub fn cpu_count(&self) -> u32 {
        self.cpu_millis.div_ceil(1000).max(1)
    }
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

fn scaled(value: u64, permille: u32) -> u64 {
    (u128::from(value) * u128::from(permille)).div_ceil(1000) as u64
}

/// Forecast a job from its declarations and the history of its command.
/// `exact` holds the newest runs of the same command key, newest first;
/// `similar` those of similar commands, used only when `exact` is empty.
///
/// A declaration never becomes the forecast on its own: agents' guesses ran
/// 3-10x real use, and admitting against them rebuilt the idle-but-reserved
/// ledger the controller replaces. Memory is the measured peak plus margin,
/// bounded by the cap; without history it is the optimistic default, and
/// the ramp window, the cap and the OOM victim order bound the damage of a
/// wrong guess.
pub fn forecast(
    declared: &Declared,
    exact: &[Sample],
    similar: &[Sample],
    policy: &ForecastPolicy,
) -> Forecast {
    let (samples, learned) = if !exact.is_empty() {
        (exact, Basis::Learned)
    } else {
        (similar, Basis::LearnedFromSimilar)
    };
    // A run cut short by contention (a CUDA OOM, the slice or host running
    // out) shows only part of its peak: it is charged no less than its
    // declaration.
    let samples: Vec<Sample> = samples
        .iter()
        .map(|&sample| {
            if !sample.bound {
                return sample;
            }
            Sample {
                resident_peak: sample.resident_peak.max(declared.memory_bytes.unwrap_or(0)),
                vram_peak: sample.vram_peak.map(|v| v.max(declared.vram_bytes.unwrap_or(0))),
                ..sample
            }
        })
        .collect();
    let samples = samples.as_slice();
    let confirming = samples.iter().filter(|sample| sample.confirms).count();

    // An unconstrained run shows what the job takes; a starved one only
    // that it wanted more than its grant. That bound stands unless a run
    // at a larger grant showed the job unconstrained, and with nothing
    // better known it is at least the cold default: a grant the job was
    // starved at never sizes the next one down, or the shrunken grant
    // would teach itself forever.
    let learned_cpu = (!samples.is_empty()).then(|| {
        let shown = samples
            .iter()
            .filter(|sample| !sample.starved())
            .map(|sample| sample.cpu_peak_millis)
            .max()
            .unwrap_or(0);
        let widest_unconstrained = samples
            .iter()
            .filter(|sample| !sample.starved())
            .map(|sample| sample.cpu_granted_millis)
            .max()
            .unwrap_or(0);
        let starved = samples
            .iter()
            .filter(|sample| sample.starved() && sample.cpu_granted_millis >= widest_unconstrained)
            .map(|sample| sample.cpu_granted_millis)
            .max();
        match starved {
            Some(granted) => shown.max(granted.saturating_mul(2)).max(policy.default_cpu_millis),
            None => shown,
        }
    });
    let (cpu_millis, cpu_basis) = match (declared.cpu_millis, learned_cpu) {
        (Some(millis), _) => (millis, Basis::Declared),
        (None, Some(millis)) => (millis.div_ceil(1000) * 1000, learned),
        (None, None) => {
            let gpu = declared.vram_bytes.is_some_and(|vram| vram > 0)
                || samples.iter().any(|sample| sample.vram_peak.is_some_and(|vram| vram > 0));
            let default = if gpu {
                policy.default_gpu_cpu_millis.min(policy.default_cpu_millis)
            } else {
                policy.default_cpu_millis
            };
            (default, Basis::Default)
        }
    };
    let cpu_millis = cpu_millis.clamp(1, policy.max_cpu_millis.max(1));

    // Memory at the grant the job will run at: pools sized from it grow
    // with it, whatever lifted it.
    let learned_memory = memory_at_grant(samples, cpu_millis, policy.memory_margin_permille)
        .filter(|&peak| peak > 0);
    // The declaration is the floor until a run confirms a lower peak, as
    // for VRAM: a run that failed, was cut short, or never reached its
    // largest stage measures less than the job needs. 23060 declared 13G
    // for a stage that peaks at 9G and was charged the 2G cold default.
    let (memory_bytes, memory_basis) = match (learned_memory, declared.memory_bytes) {
        (Some(_), Some(cap)) if confirming == 0 => (cap, Basis::Declared),
        (Some(peak), _) => (
            unconfirmed_floor(peak.max(64 * MIB), declared.memory_bytes, confirming),
            learned,
        ),
        (None, Some(cap)) => (cap, Basis::Declared),
        (None, None) => (policy.default_memory, Basis::Default),
    };
    let memory_floor = learned_memory.map_or(0, |peak| {
        (u128::from(peak) * 1000 / u128::from(policy.memory_margin_permille.max(1000))) as u64
    });
    // The cap is a hard limit: forecasting above it would hold room the job
    // can never use.
    let (memory_bytes, memory_basis) = match declared.memory_bytes {
        Some(cap) if cap <= memory_bytes => (cap, Basis::Declared),
        _ => (memory_bytes, memory_basis),
    };

    // `Some(0)`: measured, used none. All `None`: never measured, so a
    // cold command is charged its declaration, or the default without one:
    // charging a declared trainer less lets two onto a card that holds
    // one, and the CUDA OOM kills whichever allocates next. An
    // over-declaration costs one cold run. A measurement replaces the
    // declaration only once a run that succeeded confirms it: one that
    // failed early, met its memory cap before its GPU phase, or whose GPU
    // processes the probe missed reads low, and the card cannot be capped.
    let vram_confirming = samples
        .iter()
        .filter(|sample| sample.succeeded && sample.vram_peak.is_some())
        .count();
    let vram_peak = samples.iter().filter_map(|sample| sample.vram_peak).max();
    let learned_vram = vram_peak
        .map(|peak| scaled(peak, 1100))
        .map(|peak| match declared.vram_bytes {
            Some(declared) if vram_confirming == 0 => peak.max(declared),
            _ => unconfirmed_floor(peak, declared.vram_bytes, vram_confirming),
        });
    // A measured peak wins even over a smaller declaration: the card cannot
    // be capped, so the job will take that much again.
    let vram_bytes =
        learned_vram.unwrap_or_else(|| declared.vram_bytes.unwrap_or(policy.default_vram));
    // Only where the margin is all that lifts the charge above the peak:
    // a declaration still standing in for an unconfirmed peak is not cut.
    let vram_floor = match vram_peak {
        Some(peak) if vram_confirming > 0 && vram_bytes <= scaled(peak, 1100) => peak.min(vram_bytes),
        _ => 0,
    };

    // Tiny: what it can take is known to be small, not guessed. Memory is
    // bounded by its own cap or by a run that confirmed it, and VRAM is
    // declared or confirmed none. A cold job is charged a guess, so it
    // never is; the ramp window exists for guesses.
    let memory_known_small = declared.memory_bytes.is_some_and(|cap| cap <= TINY_MEMORY)
        || (confirming > 0 && memory_basis != Basis::Default && memory_bytes <= TINY_MEMORY);
    let no_vram = vram_bytes == 0 && (declared.vram_bytes == Some(0) || vram_confirming > 0);
    let tiny = memory_known_small && no_vram && cpu_millis <= TINY_CPU_MILLIS;

    Forecast {
        memory_bytes,
        memory_basis,
        memory_floor: memory_floor.min(memory_bytes),
        vram_bytes,
        vram_floor,
        cpu_millis,
        cpu_basis,
        // Zero: the run did not finish, so its wall says nothing.
        wall_ms: exact.iter().map(|sample| sample.wall_ms).filter(|&wall| wall > 0).max(),
        tiny,
        late_peak: samples.iter().any(Sample::grew_late),
    }
}

/// A learned value below this share of the declaration, from fewer than
/// [`CONFIRMING_RUNS`] confirming runs, is not trusted on its own.
const UNCONFIRMED_BELOW_PERMILLE: u32 = 250;
/// What such a value is charged at least: this share of the declaration.
const UNCONFIRMED_FLOOR_PERMILLE: u32 = 400;
const CONFIRMING_RUNS: usize = 2;

/// `learned`, or a floor under it while too few runs confirm it against
/// the declaration. A run can measure far less than a job needs: it waited
/// inside a wrapper, failed early, or never reached the GPU phase. Charged
/// that, the job starts beside work it cannot fit beside. Only runs that
/// succeeded or met their own memory cap confirm (`Sample::confirms`).
fn unconfirmed_floor(learned: u64, declared: Option<u64>, runs: usize) -> u64 {
    match declared {
        Some(declared)
            if runs < CONFIRMING_RUNS
                && learned < scaled(declared, UNCONFIRMED_BELOW_PERMILLE) =>
        {
            learned.max(scaled(declared, UNCONFIRMED_FLOOR_PERMILLE))
        }
        _ => learned,
    }
}

/// Peak memory forecast at a grant of `cpu_millis`, with margin.
///
/// Memory was measured at the grant each run had, and worker pools sized
/// from the grant grow with it, but rarely in proportion: model weights,
/// datasets and the interpreter do not. With runs at two or more grants the
/// growth per CPU is measured: the steepest slope from a smaller grant to
/// the largest. With one grant, half of proportional growth is assumed. A
/// forecast never falls below the largest peak, and never grows beyond
/// proportional, so a saturated job's doubling grant cannot compound its
/// memory forecast run over run.
fn memory_at_grant(samples: &[Sample], cpu_millis: u32, margin_permille: u32) -> Option<u64> {
    let points: Vec<(u32, u64)> = samples
        .iter()
        .map(|sample| (sample.cpu_granted_millis, scaled(sample.resident_peak, margin_permille)))
        .collect();
    let top = points.iter().map(|&(_, peak)| peak).max()?;
    let Some(reference) = points.iter().map(|&(granted, _)| granted).max().filter(|&g| g > 0)
    else {
        return Some(top);
    };
    if cpu_millis <= reference {
        return Some(top);
    }
    let at_reference = points
        .iter()
        .filter(|&&(granted, _)| granted == reference)
        .map(|&(_, peak)| peak)
        .max()
        .unwrap_or(top);
    let slopes: Vec<f64> = points
        .iter()
        .filter(|&&(granted, _)| granted > 0 && granted < reference)
        .map(|&(granted, peak)| {
            (at_reference as f64 - peak as f64).max(0.0) / f64::from(reference - granted)
        })
        .collect();
    let per_milli = if slopes.is_empty() {
        at_reference as f64 / f64::from(reference) / 2.0
    } else {
        slopes.into_iter().fold(0.0, f64::max)
    };
    let extra = per_milli * f64::from(cpu_millis - reference);
    let proportional = u128::from(at_reference) * u128::from(cpu_millis) / u128::from(reference);
    let grown = (at_reference as f64 + extra).min(proportional as f64) as u64;
    Some(top.max(grown))
}

/// History keys for a command: `exact` names the same argv in the same
/// directory; `similar` masks the numbers that vary between otherwise equal
/// runs without changing what they need: digits inside paths and file names
/// (`runs/exp12`, `fold3.json`), and the values of seed-, index- and
/// name-like flags (`--seed 3`, `--run-id=7`). Other numbers, such as batch
/// sizes and worker counts, are kept: they drive memory. Hex digests, so argv
/// never lands in an index verbatim.
pub fn command_keys(argv: &[String], cwd: &str) -> (String, String) {
    use sha2::{Digest, Sha256};
    let digest = |cwd: &str, parts: &mut dyn Iterator<Item = String>| {
        let mut hasher = Sha256::new();
        hasher.update(cwd.as_bytes());
        for part in parts {
            hasher.update([0]);
            hasher.update(part.as_bytes());
        }
        hex::encode(&hasher.finalize()[..16])
    };
    let mut masked = Vec::with_capacity(argv.len());
    let mut mask_next = false;
    for arg in argv {
        let (flag, value) = match arg.split_once('=') {
            Some((flag, value)) if flag.starts_with('-') => (Some(flag), Some(value)),
            _ if arg.starts_with('-') && !arg[1..].starts_with(|c: char| c.is_ascii_digit()) => {
                (Some(arg.as_str()), None)
            }
            _ => (None, None),
        };
        let masked_arg = match (flag, value) {
            (Some(flag), Some(value)) if varies(flag) => format!("{flag}={}", mask_digits(value)),
            (Some(flag), Some(value)) if is_pathlike(value) => {
                format!("{flag}={}", mask_digits(value))
            }
            (Some(_), _) => arg.clone(),
            (None, _) if mask_next || is_pathlike(arg) => mask_digits(arg),
            (None, _) => arg.clone(),
        };
        mask_next = flag.is_some_and(varies) && value.is_none();
        masked.push(masked_arg);
    }
    (
        digest(cwd, &mut argv.iter().cloned()),
        digest(&mask_digits(cwd), &mut masked.into_iter()),
    )
}

/// Shortest run of hex characters, with a digit in it, taken for a digest:
/// a content-addressed snapshot or a commit, which names a copy of the
/// same code (casmi's `.snap/4b2ed6303037`), not a different job.
const HEX_DIGEST_MIN: usize = 7;

/// Digits as `#`, and hex digests as one `#`.
fn mask_digits(text: &str) -> String {
    let text = mask_hex_digests(text);
    mask_digit_runs(&text)
}

fn mask_hex_digests(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut run = String::new();
    let flush = |run: &mut String, out: &mut String| {
        if run.len() >= HEX_DIGEST_MIN && run.chars().any(|c| c.is_ascii_digit()) {
            out.push('#');
        } else {
            out.push_str(run);
        }
        run.clear();
    };
    for c in text.chars() {
        if c.is_ascii_hexdigit() {
            run.push(c);
        } else {
            flush(&mut run, &mut out);
            out.push(c);
        }
    }
    flush(&mut run, &mut out);
    out
}

fn mask_digit_runs(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut digits = false;
    for c in text.chars() {
        if c.is_ascii_digit() {
            if !digits {
                out.push('#');
            }
            digits = true;
        } else {
            out.push(c);
            digits = false;
        }
    }
    out
}

fn is_pathlike(text: &str) -> bool {
    text.contains('/') || text.rsplit_once('.').is_some_and(|(stem, ext)| {
        !stem.is_empty() && ext.chars().all(|c| c.is_ascii_alphabetic()) && !ext.is_empty()
    })
}

/// Flags whose values name a run rather than shape it.
fn varies(flag: &str) -> bool {
    let name = flag.trim_start_matches('-').to_ascii_lowercase().replace('_', "-");
    const WORDS: &[&str] = &[
        "seed", "run", "trial", "fold", "id", "index", "idx", "rank", "shard", "name", "tag",
        "out", "output", "dir", "path", "log", "save", "checkpoint", "ckpt", "resume", "suffix",
    ];
    name.split('-').any(|word| WORDS.contains(&word))
}

/// Environment variables that size native thread pools, and Python's
/// `os.cpu_count()` override (3.13+). Affinity bounds pools sized from
/// `sched_getaffinity` (nproc, `os.process_cpu_count`, joblib, torch);
/// these bound the ones sized from the machine's CPU count.
pub const THREAD_POOL_VARS: &[&str] = &[
    "OMP_NUM_THREADS",
    "MKL_NUM_THREADS",
    "OPENBLAS_NUM_THREADS",
    "BLIS_NUM_THREADS",
    "VECLIB_MAXIMUM_THREADS",
    "NUMEXPR_NUM_THREADS",
    "NUMEXPR_MAX_THREADS",
    "NUMBA_NUM_THREADS",
    "RAYON_NUM_THREADS",
    "POLARS_MAX_THREADS",
    "TORCHINDUCTOR_COMPILE_THREADS",
    "TF_NUM_INTRAOP_THREADS",
    "GOMAXPROCS",
    "PYTHON_CPU_COUNT",
];

/// Size every thread pool to the grant. A smaller positive value the job
/// set itself (one thread per worker, say) is kept; a larger one is capped.
pub fn apply_thread_env(env: &mut BTreeMap<String, String>, cpus: u32) {
    for name in THREAD_POOL_VARS {
        let keep = env
            .get(*name)
            .and_then(|value| value.parse::<u32>().ok())
            .is_some_and(|value| value > 0 && value <= cpus);
        if !keep {
            env.insert((*name).to_string(), cpus.to_string());
        }
    }
    env.insert("MLQ_CPUS".into(), cpus.to_string());
}

/// Choose `count` CPUs for a new attempt. `cores` lists the online CPUs by
/// physical core; `load` counts the running attempts already pinned to each.
/// Least-loaded CPUs win, so pins overlap only once every CPU is taken; among
/// equals, the sibling of a CPU already chosen comes first, so a job fills
/// whole cores and leaves other cores to other jobs.
pub fn allocate_cpus(cores: &[Vec<u32>], load: &BTreeMap<u32, u32>, count: u32) -> Vec<u32> {
    let all: Vec<(usize, u32)> = cores
        .iter()
        .enumerate()
        .flat_map(|(core, cpus)| cpus.iter().map(move |&cpu| (core, cpu)))
        .collect();
    if all.is_empty() {
        return Vec::new();
    }
    let mut load = load.clone();
    let mut chosen: Vec<(usize, u32)> = Vec::new();
    let count = (count as usize).max(1);
    while chosen.len() < count {
        let core_load = |core: usize| -> u32 {
            cores[core]
                .iter()
                .map(|cpu| load.get(cpu).copied().unwrap_or(0))
                .sum()
        };
        let candidates = all.iter().filter(|entry| {
            // A CPU is chosen twice only when the grant exceeds the host.
            chosen.len() >= all.len() || !chosen.contains(entry)
        });
        let &(core, cpu) = candidates
            .min_by_key(|&&(core, cpu)| {
                (
                    load.get(&cpu).copied().unwrap_or(0),
                    !chosen.iter().any(|&(c, _)| c == core),
                    core_load(core),
                    cpu,
                )
            })
            .expect("at least one CPU");
        chosen.push((core, cpu));
        *load.entry(cpu).or_default() += 1;
    }
    let mut cpus: Vec<u32> = chosen.into_iter().map(|(_, cpu)| cpu).collect();
    cpus.sort_unstable();
    cpus.dedup();
    cpus
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(resident_gib: u64) -> Sample {
        Sample {
            resident_peak: resident_gib * GIB,
            cpu_peak_millis: 2000,
            cpu_granted_millis: 4000,
            wall_ms: 60_000,
            succeeded: true,
            confirms: true,
            ..Sample::default()
        }
    }

    #[test]
    fn sizes_and_cpus_parse() {
        assert_eq!(parse_size("6G"), Ok(6 * GIB));
        assert_eq!(parse_size("1.5g"), Ok(3 * GIB / 2));
        assert_eq!(parse_size("512MiB"), Ok(512 * MIB));
        assert_eq!(parse_size("4096"), Ok(4096));
        assert!(parse_size("6Q").is_err());
        assert!(parse_size("0").is_err());
        assert_eq!(parse_cpus("4"), Ok(4000));
        assert_eq!(parse_cpus("0.5"), Ok(500));
        assert!(parse_cpus("0").is_err());
    }

    /// A run that grew well past its ramp-end peak marks the command as
    /// peaking late: its next runs stay charged their forecast past the
    /// ramp. Small growth, or no ramp-end reading, doesn't.
    #[test]
    fn a_run_that_grew_after_its_ramp_marks_a_late_peak() {
        let with_ramp = |peak_gib: u64, ramp: Option<u64>| Sample { ramp_peak: ramp, ..sample(peak_gib) };
        let policy = ForecastPolicy::default();
        let late = |samples: &[Sample]| forecast(&Declared::default(), samples, &[], &policy).late_peak;
        assert!(late(&[with_ramp(6, Some(2 * GIB))]));
        assert!(!late(&[with_ramp(2, Some(2 * GIB - 100 * MIB))]), "within noise");
        assert!(!late(&[with_ramp(3, Some(5 * GIB / 2))]), "within the margin");
        assert!(!late(&[with_ramp(6, None)]), "unknown is not late");
        assert!(late(&[with_ramp(2, None), with_ramp(6, Some(GIB))]), "any run");
    }

    #[test]
    fn an_unknown_command_gets_the_defaults() {
        let f = forecast(&Declared::default(), &[], &[], &ForecastPolicy::default());
        assert_eq!(f.memory_bytes, 2 * GIB);
        assert_eq!(f.memory_basis, Basis::Default);
        assert_eq!(f.cpu_millis, 4000);
        assert_eq!(f.vram_bytes, 0);
        assert_eq!(f.wall_ms, None);
    }

    #[test]
    fn history_beats_an_overstated_declaration() {
        // Declared 12 GiB, measured 2 and 3 GiB: the forecast is 1.25 x 3.
        let declared = Declared {
            memory_bytes: Some(12 * GIB),
            ..Declared::default()
        };
        let f = forecast(
            &declared,
            &[sample(2), sample(3)],
            &[],
            &ForecastPolicy::default(),
        );
        assert_eq!(f.memory_bytes, 3 * GIB * 5 / 4);
        assert_eq!(f.memory_basis, Basis::Learned);
        assert_eq!(f.wall_ms, Some(60_000));
    }

    /// 23060 declared 13G for a stage that peaks at 9G, and was charged the
    /// 2G default. The declaration is the floor until runs confirm lower.
    #[test]
    fn a_declaration_is_the_floor_until_runs_confirm_lower() {
        let declared = Declared {
            memory_bytes: Some(13 * GIB),
            ..Declared::default()
        };
        let policy = ForecastPolicy::default();
        let f = forecast(&declared, &[], &[], &policy);
        assert_eq!((f.memory_bytes, f.memory_basis), (13 * GIB, Basis::Declared), "cold");
        // A run that did not confirm (it failed before its big stage) says
        // nothing lower: still the declaration.
        let early = Sample {
            succeeded: false,
            confirms: false,
            ..sample(1)
        };
        assert_eq!(forecast(&declared, &[early], &[], &policy).memory_bytes, 13 * GIB);
        // A confirmed 4G peak is charged with margin: 5G.
        assert_eq!(forecast(&declared, &[sample(4)], &[], &policy).memory_bytes, 5 * GIB);
        // A confirmed 1G peak, under a quarter of the declaration, is
        // floored at 40% of it until a second run confirms.
        let floored = forecast(&declared, &[sample(1)], &[], &policy).memory_bytes;
        assert_eq!(floored, scaled(13 * GIB, UNCONFIRMED_FLOOR_PERMILLE));
        let confirmed = forecast(&declared, &[sample(1), sample(1)], &[], &policy).memory_bytes;
        assert_eq!(confirmed, GIB * 5 / 4);
        // Undeclared and cold: the default.
        let f = forecast(&Declared::default(), &[], &[], &policy);
        assert_eq!((f.memory_bytes, f.memory_basis), (2 * GIB, Basis::Default));
    }

    /// 23060 and 23071, CPU-only and undeclared, were charged a 4G VRAM
    /// guess and held off a busy card. A GPU job declares.
    #[test]
    fn an_undeclared_cold_job_is_charged_no_vram_by_default() {
        let f = forecast(&Declared::default(), &[], &[], &ForecastPolicy::default());
        assert_eq!(f.vram_bytes, 0);
        let config = crate::config::Admission {
            vram_probe: Some("nvidia-smi".into()),
            ..crate::config::Admission::default()
        };
        assert_eq!(config.forecast_policy().default_vram, 0);
        // A command whose history measured VRAM is charged that.
        let gpu = Sample {
            vram_peak: Some(10 * GIB),
            ..sample(1)
        };
        assert_eq!(forecast(&Declared::default(), &[gpu], &[], &ForecastPolicy::default()).vram_bytes, 11 * GIB);
    }

    #[test]
    fn similar_commands_share_history_but_not_exact_keys() {
        let cwd = "/repo";
        let argv = |seed: &str| -> Vec<String> {
            ["python", "train.py", "--seed", seed, "--out", &format!("runs/s{seed}")]
                .map(String::from)
                .to_vec()
        };
        let (exact3, similar3) = command_keys(&argv("3"), cwd);
        let (exact41, similar41) = command_keys(&argv("41"), cwd);
        assert_ne!(exact3, exact41);
        assert_eq!(similar3, similar41);
        let (_, elsewhere) = command_keys(&argv("3"), "/other");
        assert_ne!(similar3, elsewhere);
        let other: Vec<String> = ["python", "eval.py", "--seed", "3"].map(String::from).to_vec();
        assert_ne!(command_keys(&other, cwd).1, similar3);
        // Shape-driving numbers stay distinct: batch 8 and batch 512 do not
        // share a forecast.
        let batch = |size: &str| -> Vec<String> {
            ["python", "train.py", "--batch-size", size, "--run-id=4", "--log=logs/r4.txt"]
                .map(String::from)
                .to_vec()
        };
        assert_ne!(command_keys(&batch("8"), cwd).1, command_keys(&batch("512"), cwd).1);
        let rerun: Vec<String> =
            ["python", "train.py", "--batch-size", "8", "--run-id=9", "--log=logs/r9.txt"]
                .map(String::from)
                .to_vec();
        assert_eq!(command_keys(&batch("8"), cwd).1, command_keys(&rerun, cwd).1);
    }

    /// casmi submits from a content-addressed snapshot of the worktree,
    /// `.snap/<12 hex>`, new per submission: no run ever shared a key with
    /// another, and 41 of the last day's 66 attempts ran on the defaults.
    #[test]
    fn snapshots_of_the_same_worktree_share_a_similar_key() {
        let snap = |hash: &str| format!("/r/casmi/.worktrees/omni-scale/.snap/{hash}");
        let argv = |hash: &str| -> Vec<String> {
            ["bash", "-c", "\"$@\"", &format!("{}/logs/run.log", snap(hash)), "python", "train.py"]
                .map(String::from)
                .to_vec()
        };
        let (exact_a, similar_a) = command_keys(&argv("b99e5fd4b86a"), &snap("b99e5fd4b86a"));
        let (exact_b, similar_b) = command_keys(&argv("7b3a14ef98bc"), &snap("7b3a14ef98bc"));
        assert_ne!(exact_a, exact_b);
        assert_eq!(similar_a, similar_b);
        // Another worktree is another job; words of hex letters stay.
        let other = "/r/casmi/.worktrees/gen/.snap/b99e5fd4b86a";
        assert_ne!(command_keys(&argv("b99e5fd4b86a"), other).1, similar_a);
        assert_eq!(mask_digits("decade/feed/abc123"), "decade/feed/abc#");
        assert_eq!(mask_digits("run-4b2ed63"), "run-#");
    }

    #[test]
    fn memory_learned_at_a_smaller_grant_scales_with_the_new_one() {
        // 2 GiB at 4 CPUs, saturated: the grant doubles to 8, and with one
        // grant measured, memory grows by half of proportional
        // (2 x 1.25 x 1.5).
        let mut s = sample(2);
        s.cpu_peak_millis = 4000;
        s.saturated = true;
        let f = forecast(&Declared::default(), &[s], &[], &ForecastPolicy::default());
        assert_eq!(f.cpu_millis, 8000);
        assert_eq!(f.memory_bytes, 15 * GIB / 4);
        // Runs at two grants measure the growth per CPU: 2 GiB more per 4.
        let mut wider = sample(4);
        wider.cpu_granted_millis = 8000;
        wider.cpu_peak_millis = 8000;
        wider.saturated = true;
        let mut narrow = sample(2);
        narrow.cpu_granted_millis = 4000;
        let f = forecast(&Declared::default(), &[wider, narrow], &[], &ForecastPolicy::default());
        assert_eq!(f.cpu_millis, 16_000);
        // 5 GiB at 8 CPUs, 2.5 at 4: 7.5 more at 16.
        assert_eq!(f.memory_bytes, 10 * GIB);
    }

    /// Red team rt6: a saturated CPU-bound 6 GiB job was forecast 15 GiB
    /// after one run and 30 after two, as the doubling grant compounded
    /// into memory.
    #[test]
    fn rt6_a_saturated_job_does_not_compound_its_memory_forecast() {
        let policy = ForecastPolicy::default();
        let run = |granted: u32| Sample {
            resident_peak: 6 * GIB,
            vram_peak: Some(0),
            cpu_peak_millis: granted,
            cpu_granted_millis: granted,
            saturated: true,
            wall_ms: 60_000,
            succeeded: true,
            confirms: true,
            bound: false,
            wait_measured: false,
            ramp_peak: None,
        };
        let one = forecast(&Declared::default(), &[run(4000)], &[], &policy);
        assert_eq!(one.cpu_millis, 8000);
        assert!(one.memory_bytes <= 12 * GIB, "after one run: {}", one.memory_bytes);
        let two = forecast(&Declared::default(), &[run(8000), run(4000)], &[], &policy);
        assert_eq!(two.cpu_millis, 16_000);
        // Flat across 4 and 8 CPUs: no growth per CPU to extrapolate.
        assert_eq!(two.memory_bytes, 6 * GIB * 5 / 4);
    }

    /// Red team rt10 (live, 23032): one run that measured 40 MB and no
    /// VRAM was trusted over the job's own --vram 24G --memory 7G. It was
    /// admitted beside 12 and 9 GiB trainers, and CUDA OOMed. A value below
    /// a quarter of the declaration is floored at 40% of it until two
    /// confirming runs (succeeded, or met their own cap) agree, and VRAM is
    /// charged its whole declaration until one does.
    #[test]
    fn rt10_runs_far_below_the_declaration_are_not_trusted_unconfirmed() {
        let declared = Declared {
            memory_bytes: Some(7 * GIB),
            vram_bytes: Some(24 * GIB),
            ..Declared::default()
        };
        // Failed past the ramp, before its GPU phase.
        let early = Sample {
            resident_peak: 40 * MIB,
            vram_peak: Some(0),
            cpu_peak_millis: 900,
            cpu_granted_millis: 4000,
            saturated: false,
            wall_ms: 600_000,
            succeeded: false,
            confirms: false,
            bound: false,
            wait_measured: false,
            ramp_peak: None,
        };
        let policy = ForecastPolicy::default();
        for history in [vec![early], vec![early, early, early]] {
            let f = forecast(&declared, &history, &[], &policy);
            assert_eq!(f.vram_bytes, 24 * GIB, "{} runs", history.len());
            assert!(f.memory_bytes >= 7 * GIB * 2 / 5, "memory {}", f.memory_bytes);
            // The same from a similar command.
            assert_eq!(forecast(&declared, &[], &history, &policy).vram_bytes, 24 * GIB);
        }
        // One succeeded run confirms VRAM, still floored while alone.
        let done = Sample { succeeded: true, confirms: true, ..early };
        let one = forecast(&declared, &[done], &[], &policy);
        assert_eq!(one.vram_bytes, scaled(24 * GIB, 400));
        assert_eq!(one.memory_bytes, scaled(7 * GIB, 400));
        // Two confirm it outright.
        let two = forecast(&declared, &[done, done], &[], &policy);
        assert_eq!(two.vram_bytes, 0);
        assert_eq!(two.memory_bytes, 64 * MIB);
        // A confirmed run within reach of the declaration is trusted.
        let real = Sample { vram_peak: Some(10 * GIB), resident_peak: 3 * GIB, ..done };
        let f = forecast(&declared, &[real], &[], &policy);
        assert_eq!(f.vram_bytes, 11 * GIB);
        assert_eq!(f.vram_floor, 10 * GIB);
        assert_eq!(f.memory_bytes, 15 * GIB / 4);
        // A declaration standing in for a low peak has no floor to cut to.
        assert_eq!(one.vram_floor, 0);
        // Nor does an unconfirmed peak.
        let failed = Sample { succeeded: false, ..real };
        assert_eq!(forecast(&Declared::default(), &[failed], &[], &policy).vram_floor, 0);
        // No declaration, no floor.
        assert_eq!(forecast(&Declared::default(), &[early], &[], &policy).vram_bytes, 0);
    }

    /// Red team B3: a run CUDA-OOMed beside other jobs after taking 3 GB.
    /// Learned as is, two such runs confirmed 3.3G against a 24G
    /// declaration, and the job OOMed again beside the same jobs until its
    /// requeues ran out. A contention OOM is a lower bound, never a
    /// confirmation; only one at the job's own cap confirms.
    #[test]
    fn contention_ooms_are_lower_bounds_that_never_confirm() {
        let declared = Declared {
            memory_bytes: Some(7 * GIB),
            vram_bytes: Some(24 * GIB),
            ..Declared::default()
        };
        let cut = Sample {
            resident_peak: 2 * GIB,
            vram_peak: Some(3 * GIB),
            cpu_peak_millis: 900,
            cpu_granted_millis: 4000,
            saturated: false,
            wall_ms: 90_000,
            succeeded: false,
            confirms: false,
            bound: true,
            wait_measured: false,
            ramp_peak: None,
        };
        let policy = ForecastPolicy::default();
        let f = forecast(&declared, &[cut, cut], &[], &policy);
        assert_eq!(f.vram_bytes, scaled(24 * GIB, 1100));
        assert_eq!(f.memory_bytes, 7 * GIB);
        // Beside confirmed runs the bound still holds the declaration.
        let done = Sample { succeeded: true, confirms: true, bound: false, ..cut };
        let f = forecast(&declared, &[cut, done, done], &[], &policy);
        assert_eq!(f.vram_bytes, scaled(24 * GIB, 1100));
        // Undeclared: the bound is the sample.
        let f = forecast(&Declared::default(), &[cut], &[], &policy);
        assert_eq!(f.vram_bytes, scaled(3 * GIB, 1100));
    }

    /// Red team rt11 (live, 23031-23035): a grant learned from idle waiters
    /// (one CPU) starved the resubmits at 99.5% of it, and the next grant
    /// stayed at or near one: a starved run sized the grant from below.
    /// B1: rows 18203 and 18206 peaked at 995 of 1000 but averaged 77% and
    /// 52%, waiting on the card, so "saturated" alone missed them.
    #[test]
    fn rt11_a_starved_run_never_sizes_the_grant_below_the_default() {
        let policy = ForecastPolicy::default();
        let pinned = Sample {
            resident_peak: 4 * GIB,
            vram_peak: Some(17 * GIB),
            cpu_peak_millis: 995,
            cpu_granted_millis: 1000,
            saturated: false,
            wall_ms: 84_000,
            succeeded: true,
            confirms: true,
            bound: false,
            wait_measured: false,
            ramp_peak: None,
        };
        let f = forecast(&Declared::default(), &[pinned], &[], &policy);
        assert!(f.cpu_millis >= policy.default_cpu_millis, "grant {}", f.cpu_millis);
        let saturated = Sample { saturated: true, ..pinned };
        let f = forecast(&Declared::default(), &[saturated], &[], &policy);
        assert!(f.cpu_millis >= policy.default_cpu_millis, "grant {}", f.cpu_millis);
        // A newer unconstrained run at a smaller grant does not cancel what
        // a starved run at a larger one showed.
        let wide = Sample { cpu_granted_millis: 8000, cpu_peak_millis: 8000, ..saturated };
        let narrow = Sample { cpu_peak_millis: 700, ..pinned };
        let f = forecast(&Declared::default(), &[narrow, wide], &[], &policy);
        assert_eq!(f.cpu_millis, 16_000);
        // But one at a larger grant does: the job ran unconstrained there.
        // A single-threaded job settles at one CPU instead of oscillating.
        let roomy = Sample { cpu_granted_millis: 4000, cpu_peak_millis: 1000, ..narrow };
        let f = forecast(&Declared::default(), &[pinned, roomy], &[], &policy);
        assert_eq!(f.cpu_millis, 1000);
    }

    /// Red team S4 (live row 18204): starved at one CPU, 3.47G resident.
    /// Lifted to the default four CPUs, its pools grow with the grant, so
    /// memory is forecast at four: half of proportional growth, 2.5x.
    #[test]
    fn memory_follows_the_grant_the_job_runs_at() {
        let policy = ForecastPolicy::default();
        let starved = Sample {
            resident_peak: 3_470 * MIB,
            vram_peak: Some(7 * GIB),
            cpu_peak_millis: 993,
            cpu_granted_millis: 1000,
            saturated: true,
            wall_ms: 131_000,
            succeeded: true,
            confirms: true,
            bound: false,
            wait_measured: true,
            ramp_peak: None,
        };
        let f = forecast(&Declared::default(), &[starved], &[], &policy);
        assert_eq!(f.cpu_millis, 4000);
        let base = scaled(3_470 * MIB, 1250);
        assert_eq!(f.memory_bytes, base + base * 3 / 2);
    }

    /// Second red team (1): a pool sized to its grant peaks at the grant
    /// at any grant. Counted starved on that, it doubled run after run to
    /// the per-job maximum. Measured, it waited for no CPU, so the grant
    /// holds where the job is.
    #[test]
    fn a_pool_sized_to_its_grant_converges_instead_of_climbing() {
        let policy = ForecastPolicy::default();
        let run_at = |granted: u32| Sample {
            resident_peak: 2 * GIB,
            vram_peak: Some(0),
            cpu_peak_millis: granted,
            cpu_granted_millis: granted,
            saturated: false,
            wall_ms: 600_000,
            succeeded: true,
            confirms: true,
            bound: false,
            wait_measured: true,
            ramp_peak: None,
        };
        let mut history: Vec<Sample> = Vec::new();
        let mut grant = policy.default_cpu_millis;
        for _ in 0..6 {
            history.insert(0, run_at(grant));
            history.truncate(5);
            grant = forecast(&Declared::default(), &history, &[], &policy).cpu_millis;
        }
        assert_eq!(grant, policy.default_cpu_millis);
        // An older runner's row (no wait measured) at its grant's peak is
        // still taken as starved: B1's live rows.
        let legacy = Sample { wait_measured: false, ..run_at(1000) };
        assert!(forecast(&Declared::default(), &[legacy], &[], &policy).cpu_millis >= 4000);
    }

    /// Second red team (3): a run killed at its own memory cap may die
    /// before its GPU phase, so it confirms memory but not VRAM.
    #[test]
    fn an_own_cap_oom_confirms_memory_but_not_vram() {
        let declared = Declared {
            memory_bytes: Some(8 * GIB),
            vram_bytes: Some(24 * GIB),
            ..Declared::default()
        };
        let capped = Sample {
            resident_peak: 8 * GIB,
            vram_peak: Some(0),
            cpu_peak_millis: 900,
            cpu_granted_millis: 4000,
            saturated: false,
            wall_ms: 60_000,
            succeeded: false,
            confirms: true,
            bound: false,
            wait_measured: true,
            ramp_peak: None,
        };
        let f = forecast(&declared, &[capped, capped], &[], &ForecastPolicy::default());
        assert_eq!(f.vram_bytes, 24 * GIB);
        assert_eq!(f.memory_bytes, 8 * GIB);
    }

    #[test]
    fn the_cap_bounds_the_forecast() {
        let declared = Declared {
            memory_bytes: Some(3 * GIB),
            ..Declared::default()
        };
        let f = forecast(&declared, &[sample(3)], &[], &ForecastPolicy::default());
        assert_eq!(f.memory_bytes, 3 * GIB);
        assert_eq!(f.memory_basis, Basis::Declared);
    }

    #[test]
    fn exact_history_wins_over_the_name_family() {
        let f = forecast(
            &Declared::default(),
            &[sample(1)],
            &[sample(10)],
            &ForecastPolicy::default(),
        );
        assert_eq!(f.memory_bytes, GIB * 5 / 4);
        let f = forecast(&Declared::default(), &[], &[sample(10)], &ForecastPolicy::default());
        assert_eq!(f.memory_bytes, 10 * GIB * 5 / 4);
        assert_eq!(f.memory_basis, Basis::LearnedFromSimilar);
        // Wall time is only learned from the same argv.
        assert_eq!(f.wall_ms, None);
        // Nor from a run that did not finish (stored without a wall).
        let mut cancelled = sample(1);
        cancelled.wall_ms = 0;
        let f = forecast(&Declared::default(), &[cancelled], &[], &ForecastPolicy::default());
        assert_eq!(f.wall_ms, None);
        assert_eq!(f.memory_floor, GIB);
    }

    #[test]
    fn a_saturated_run_doubles_its_grant() {
        let mut starved = sample(1);
        starved.cpu_peak_millis = 4000;
        starved.saturated = true;
        let f = forecast(&Declared::default(), &[starved], &[], &ForecastPolicy::default());
        assert_eq!(f.cpu_millis, 8000);
        // An unsaturated run keeps its measured peak, rounded up to a CPU.
        let mut calm = sample(1);
        calm.cpu_peak_millis = 1400;
        let f = forecast(&Declared::default(), &[calm], &[], &ForecastPolicy::default());
        assert_eq!(f.cpu_millis, 2000);
        // Bounded by the per-job maximum.
        starved.cpu_granted_millis = 16_000;
        let f = forecast(&Declared::default(), &[starved], &[], &ForecastPolicy::default());
        assert_eq!(f.cpu_millis, 16_000);
    }

    #[test]
    fn declared_cpus_are_the_grant_and_declared_vram_only_bounds_a_guess() {
        let declared = Declared {
            cpu_millis: Some(500),
            vram_bytes: Some(8 * GIB),
            ..Declared::default()
        };
        let mut s = sample(1);
        s.vram_peak = Some(10 * GIB);
        let f = forecast(&declared, &[s], &[], &ForecastPolicy::default());
        assert_eq!(f.cpu_millis, 500);
        assert_eq!(f.cpu_count(), 1);
        // A measured VRAM peak above the declaration wins: the card cannot
        // throttle, so an overrun takes room promised to other jobs.
        assert_eq!(f.vram_bytes, 11 * GIB);
        // Declared 24 GiB, measured 10: charged what it uses, not 24.
        let big = Declared {
            vram_bytes: Some(24 * GIB),
            ..Declared::default()
        };
        assert_eq!(forecast(&big, &[s], &[], &ForecastPolicy::default()).vram_bytes, 11 * GIB);
        // Cold: the declaration, either way, and the default without one.
        let policy = ForecastPolicy {
            default_vram: 4 * GIB,
            ..ForecastPolicy::default()
        };
        assert_eq!(forecast(&big, &[], &[], &policy).vram_bytes, 24 * GIB);
        let small = Declared {
            vram_bytes: Some(GIB),
            ..Declared::default()
        };
        assert_eq!(forecast(&small, &[], &[], &policy).vram_bytes, GIB);
        // Declared none: a CPU-only job opts out of the cold charge.
        let none = Declared {
            vram_bytes: Some(0),
            ..Declared::default()
        };
        assert_eq!(forecast(&none, &[], &[], &policy).vram_bytes, 0);
        assert_eq!(forecast(&Declared::default(), &[], &[], &policy).vram_bytes, 4 * GIB);
    }

    /// Tiny is known small, never guessed small: a declared cap of 1 GiB
    /// or less, or a confirmed learned peak; at most one CPU; VRAM declared
    /// or confirmed none.
    #[test]
    fn tiny_needs_known_small_memory_one_cpu_and_no_vram() {
        let policy = ForecastPolicy::default();
        let tiny = |declared: &Declared, exact: &[Sample]| forecast(declared, exact, &[], &policy).tiny;
        let declared = Declared {
            memory_bytes: Some(GIB),
            cpu_millis: Some(1000),
            vram_bytes: Some(0),
            ..Declared::default()
        };
        assert!(tiny(&declared, &[]), "declared small: tiny even cold");
        assert!(!tiny(&Declared { memory_bytes: Some(GIB + 1), ..declared }, &[]));
        assert!(!tiny(&Declared { cpu_millis: Some(1500), ..declared }, &[]));
        assert!(!tiny(&Declared { vram_bytes: None, ..declared }, &[]), "VRAM unknown");
        assert!(!tiny(&Declared::default(), &[]), "cold and undeclared");
        // Learned: a confirmed small peak at one CPU, with no VRAM measured.
        let run = Sample {
            resident_peak: 300 * MIB,
            cpu_peak_millis: 400,
            cpu_granted_millis: 1000,
            vram_peak: Some(0),
            ..sample(0)
        };
        assert!(tiny(&Declared::default(), &[run]));
        // Not confirmed: a failed run proves nothing.
        let failed = Sample {
            succeeded: false,
            confirms: false,
            ..run
        };
        assert!(!tiny(&Declared::default(), &[failed]));
        // Too big, too many CPUs, or VRAM in use.
        assert!(!tiny(&Declared::default(), &[Sample { resident_peak: GIB, ..run }]));
        assert!(!tiny(&Declared::default(), &[Sample { cpu_peak_millis: 1800, ..run }]));
        assert!(!tiny(&Declared::default(), &[Sample { vram_peak: Some(GIB), ..run }]));
        // VRAM never probed: unknown, so not tiny.
        assert!(!tiny(&Declared::default(), &[Sample { vram_peak: None, ..run }]));
    }

    #[test]
    fn thread_env_caps_pools_and_keeps_smaller_values() {
        let mut env = BTreeMap::from([
            ("OMP_NUM_THREADS".to_string(), "1".to_string()),
            ("MKL_NUM_THREADS".to_string(), "64".to_string()),
        ]);
        apply_thread_env(&mut env, 4);
        assert_eq!(env["OMP_NUM_THREADS"], "1");
        assert_eq!(env["MKL_NUM_THREADS"], "4");
        assert_eq!(env["PYTHON_CPU_COUNT"], "4");
        assert_eq!(env["MLQ_CPUS"], "4");
    }

    #[test]
    fn cpus_fill_whole_idle_cores_before_sharing() {
        let cores = vec![vec![0, 4], vec![1, 5], vec![2, 6], vec![3, 7]];
        let first = allocate_cpus(&cores, &BTreeMap::new(), 4);
        assert_eq!(first, vec![0, 1, 4, 5]);
        let load: BTreeMap<u32, u32> = first.iter().map(|&cpu| (cpu, 1)).collect();
        let second = allocate_cpus(&cores, &load, 4);
        assert_eq!(second, vec![2, 3, 6, 7], "a second job gets the idle cores");
        let mut load = load;
        for cpu in &second {
            load.insert(*cpu, 1);
        }
        // Fully pinned: a third job overlaps, still filling whole cores.
        let third = allocate_cpus(&cores, &load, 2);
        assert_eq!(third, vec![0, 4]);
        // A grant larger than the host gets every CPU once.
        assert_eq!(allocate_cpus(&cores, &BTreeMap::new(), 12).len(), 8);
    }
}
