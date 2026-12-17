//! Agent-first, token-efficient formatting, job-spec parsing, and bounded log
//! readers for the `mlq` CLI.

use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::Path;
use std::str::FromStr;
use std::time::Duration;

use crate::domain::JobId;
use crate::protocol::{AttemptResourcesView, JobView, LiveJobMetrics, StatusView};
use crate::resources::{Declared, Forecast, format_bytes, format_cpus};

pub const STATUS_NAME_WIDTH: usize = 36;
pub const STATUS_QUEUE_DEFAULT_LIMIT: usize = 8;
pub const STATUS_HELD_COLLAPSE_THRESHOLD: usize = 3;
pub const STATUS_FINISHED_DEFAULT_LIMIT: usize = 15;
pub const STATUS_RECENT_DEFAULT_LIMIT: usize = 5;
pub const SHOW_COMMAND_LIMIT: usize = 240;
pub const SEE_STDOUT_TAIL_DEFAULT: usize = 40;
pub const SEE_STDERR_TAIL_DEFAULT: usize = 30;
/// Per stream: `see` is a glance, and agents pay for every byte of it.
pub const SEE_MAX_BYTES: usize = 16 * 1024;
/// Longest line `see` prints; the rest is elided with its size.
pub const SEE_LINE_MAX_BYTES: usize = 1_000;
pub const LOGS_BOUNDED_MAX_BYTES: usize = 256 * 1024;

const MAX_RANGE_EXPANSION: usize = 1_000;

/// One or more job IDs: `42`, `42,43,44`, `42-45`, or combinations like `42,44-46`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobSpec(pub Vec<JobId>);

impl FromStr for JobSpec {
    type Err = String;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("expected a job ID, comma list, or range (e.g. 42, 42,43, 42-45)".into());
        }
        let mut ids = Vec::new();
        for part in trimmed.split(',') {
            let part = part.trim();
            if part.is_empty() {
                return Err(format!("empty job ID in {raw:?}"));
            }
            if let Some((start_s, end_s)) = part.split_once('-') {
                let start: JobId = start_s
                    .trim()
                    .parse()
                    .map_err(|_| format!("invalid range start in {part:?}"))?;
                let end: JobId = end_s
                    .trim()
                    .parse()
                    .map_err(|_| format!("invalid range end in {part:?}"))?;
                if start <= 0 || end <= 0 {
                    return Err(format!("job IDs must be positive in {part:?}"));
                }
                if end < start {
                    return Err(format!("inverted job range {part:?} ({start} > {end})"));
                }
                let span_i128 = i128::from(end) - i128::from(start) + 1;
                if span_i128 > MAX_RANGE_EXPANSION as i128
                    || ids.len() as i128 + span_i128 > MAX_RANGE_EXPANSION as i128
                {
                    return Err(format!(
                        "job spec {raw:?} exceeds maximum of {MAX_RANGE_EXPANSION} IDs"
                    ));
                }
                ids.extend(start..=end);
            } else {
                let id: JobId = part
                    .parse()
                    .map_err(|_| format!("invalid job ID {part:?}"))?;
                if id <= 0 {
                    return Err(format!("job ID must be positive, got {id}"));
                }
                if ids.len() >= MAX_RANGE_EXPANSION {
                    return Err(format!(
                        "job spec {raw:?} exceeds maximum of {MAX_RANGE_EXPANSION} IDs"
                    ));
                }
                ids.push(id);
            }
        }
        Ok(Self(dedup_preserve_order(ids)))
    }
}

/// All IDs across specs, de-duplicated in order. Refuses more than the
/// per-spec bound in total rather than silently dropping the excess.
pub fn expand_job_specs(specs: &[JobSpec]) -> anyhow::Result<Vec<JobId>> {
    let ids = dedup_preserve_order(specs.iter().flat_map(|spec| spec.0.iter().copied()).collect());
    if ids.len() > MAX_RANGE_EXPANSION {
        anyhow::bail!(
            "{} job IDs given; at most {MAX_RANGE_EXPANSION} per command",
            ids.len()
        );
    }
    Ok(ids)
}

fn dedup_preserve_order(ids: Vec<JobId>) -> Vec<JobId> {
    let mut seen = HashSet::with_capacity(ids.len());
    let mut out = Vec::with_capacity(ids.len());
    for id in ids {
        if seen.insert(id) {
            out.push(id);
        }
    }
    out
}

/// Compact, fixed-token-budget duration: `0s`, `<1s`, `42s`, `3m12s`, `14m`, `1h12m`, `2d03h`.
pub fn fmt_duration_ms(ms: u64) -> String {
    if ms == 0 {
        return "0s".into();
    }
    if ms < 1_000 {
        return "<1s".into();
    }
    let secs = ms / 1_000;
    if secs < 60 {
        return format!("{secs}s");
    }
    let mins = secs / 60;
    let rem_s = secs % 60;
    if mins < 10 {
        return if rem_s == 0 {
            format!("{mins}m")
        } else {
            format!("{mins}m{rem_s:02}s")
        };
    }
    if mins < 60 {
        return format!("{mins}m");
    }
    let hours = mins / 60;
    let rem_m = mins % 60;
    if hours < 24 {
        return if rem_m == 0 {
            format!("{hours}h")
        } else {
            format!("{hours}h{rem_m:02}m")
        };
    }
    let days = hours / 24;
    let rem_h = hours % 24;
    if rem_h == 0 {
        format!("{days}d")
    } else {
        format!("{days}d{rem_h:02}h")
    }
}

pub fn fmt_age_short(ts_ms: i64, now_ms: i64) -> String {
    if ts_ms <= 0 || now_ms <= ts_ms {
        "0s".into()
    } else {
        fmt_duration_ms((now_ms - ts_ms) as u64)
    }
}

pub fn fmt_ago(ts_ms: i64, now_ms: i64) -> String {
    if ts_ms <= 0 || now_ms <= ts_ms {
        "just now".into()
    } else {
        format!("{} ago", fmt_duration_ms((now_ms - ts_ms) as u64))
    }
}

/// Free text from jobs on one line, with control characters blanked so it
/// cannot restyle the terminal or forge lines.
pub fn clean(text: &str) -> String {
    text.chars().map(|c| if c.is_control() { ' ' } else { c }).collect()
}

/// A table cell: at most `max` characters, with control characters (escape
/// sequences, newlines) blanked so a job name cannot restyle or split rows.
pub fn truncate(text: &str, max: usize) -> String {
    let clean = |c: char| if c.is_control() { ' ' } else { c };
    if text.chars().count() <= max {
        text.chars().map(clean).collect()
    } else {
        let mut cut: String = text.chars().take(max.saturating_sub(1)).map(clean).collect();
        cut.push('…');
        cut
    }
}

pub fn shell_join(args: &[String]) -> String {
    args.iter()
        .map(|arg| {
            if arg.is_empty()
                || arg.contains(|c: char| c.is_whitespace() || c.is_control() || "'\"$`\\".contains(c))
            {
                format!("{arg:?}")
            } else {
                arg.clone()
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Attempts that count toward `maxAttempts`; yielded attempts do not.
pub fn counted_attempts(job: &JobView) -> i64 {
    job.attempt_count - job.yield_count
}

pub fn is_auto_parallel(job: &JobView) -> bool {
    job.resources.as_ref().is_some_and(|r| r.max_parallel_auto)
}

/// Translate daemon eligibility / state reasons into crisp, low-token tags.
pub fn compact_reason(reason: &str, verbose: bool) -> String {
    if verbose {
        return reason.to_string();
    }
    if reason.contains("; ") {
        return reason
            .split("; ")
            .map(compact_reason_single)
            .collect::<Vec<_>>()
            .join("; ");
    }
    compact_reason_single(reason)
}

fn compact_reason_single(reason: &str) -> String {
    if let Some(rest) = reason.strip_prefix("waiting_for_dependencies: jobs [")
        && let Some(inner) = rest.strip_suffix(']')
    {
        let ids: Vec<&str> = inner
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        return if ids.len() <= 3 {
            format!("after {}", ids.join(","))
        } else {
            format!("after {},{},+{}", ids[0], ids[1], ids.len() - 2)
        };
    }
    if let Some(inner) = reason.strip_prefix("protected_drain: ") {
        return format!("protected ({})", compact_reason_single(inner));
    }
    for (prefix, tag) in [
        ("backfill_beside_higher_priority: job ", "backfill #"),
        ("backfill_window_open: job ", "backfill #"),
        ("backfill_eligible: job ", "backfill #"),
        ("supersedes_lower_priority: job ", "supersedes #"),
    ] {
        if let Some(rest) = reason.strip_prefix(prefix) {
            let id = rest.split_whitespace().next().unwrap_or("");
            if let Some(open) = rest.rfind('(')
                && let Some(close) = rest.rfind(')')
                && close > open + 1
            {
                let inner = &rest[open + 1..close];
                // Don't mistake `(pri 3)` for a resource blocker.
                if !inner.starts_with("pri ") {
                    return format!("{tag}{id} ({})", compact_reason_single(inner));
                }
            }
            return format!("{tag}{id}");
        }
    }
    if let Some(rest) = reason.strip_prefix("waiting_for_higher_priority: job ") {
        let mut parts = rest.split_whitespace();
        let id = parts.next().unwrap_or("");
        if let Some(open) = rest.find("(pri ")
            && let Some(close) = rest[open..].find(')')
        {
            let pri = &rest[open + 5..open + close];
            return format!("behind #{id} (p{pri})");
        }
        return format!("behind #{id}");
    }
    if let Some(id) = reason.strip_prefix("backfill_bypass_consumed: job ") {
        return format!("bypass-used #{id}");
    }
    if let Some(id) = reason.strip_prefix("behind_backfill_cutoff: job ") {
        return format!("behind-cutoff #{id}");
    }
    if let Some(code) = reason.strip_prefix("command exited with code ") {
        return format!("exit {code}");
    }
    if let Some(sig) = reason.strip_prefix("command killed by signal ") {
        return format!("sig {sig}");
    }
    match reason {
        "waiting_for_memory" => "wait:mem".into(),
        "waiting_for_vram" => "wait:vram".into(),
        "waiting_for_cpus" => "wait:cpu".into(),
        "waiting_for_slot" => "wait:slot".into(),
        "waiting_for_retry_delay" => "retry-delay".into(),
        "protected_drain" => "protected".into(),
        "needs_idle_queue" => "needs-idle".into(),
        "exceeds_host" => "exceeds-host".into(),
        "pressure_backoff" => "pressure".into(),
        "ramp_limit" => "ramp-window".into(),
        "legacy_drain" => "legacy-drain".into(),
        "admission_blocked" => "blocked".into(),
        "cancel_requested" => "cancelling".into(),
        "yield_requested" => "yielding".into(),
        "cancelled by request" => "cancelled".into(),
        "cancelled before start" => "pre-start".into(),
        other => other.to_string(),
    }
}

/// Compact terminal outcome cell: `ok`, `failed(1)`, `sig(9)`, `stalled`, `timeout`, etc.
pub fn outcome_label(job: &JobView) -> String {
    match job.state.as_str() {
        "succeeded" => "ok".into(),
        "failed" => {
            if let Some(reason) = job.state_reason.as_deref() {
                let lower = reason.to_ascii_lowercase();
                if lower.contains("stalled") {
                    return "stalled".into();
                }
                if lower.contains("timed out") || lower.contains("time limit") {
                    return "timeout".into();
                }
                if lower.contains("oom") {
                    return "oom".into();
                }
            }
            if let Some(sig) = job.term_signal {
                return format!("sig({sig})");
            }
            if let Some(code) = job.exit_code {
                return format!("failed({code})");
            }
            if let Some(reason) = job.state_reason.as_deref() {
                if let Some(code) = reason.strip_prefix("command exited with code ") {
                    return format!("failed({code})");
                }
                if let Some(sig) = reason.strip_prefix("command killed by signal ") {
                    return format!("sig({sig})");
                }
            }
            "failed".into()
        }
        other => other.to_string(),
    }
}

/// Deduplicate repository/worktree context across displayed jobs so the same
/// repo name is never repeated on every row.
pub struct ContextLayout {
    /// Printed once in the status/list header when all displayed jobs share a repo.
    pub header_repo: Option<String>,
    /// Shared repository path when rows only differ by worktree or subdirectory.
    shared_repo_path: Option<String>,
    /// True when every displayed job has the exact same context (omit row CTX).
    identical: bool,
}

impl ContextLayout {
    pub fn analyze(jobs: &[&JobView]) -> Self {
        if jobs.is_empty() {
            return Self {
                header_repo: None,
                shared_repo_path: None,
                identical: true,
            };
        }
        let labels: Vec<String> = jobs.iter().map(|j| raw_context_label(j)).collect();
        if labels.iter().all(|l| l == &labels[0]) {
            let header = match &jobs[0].context {
                Some(c) => format!("repo: {}", c.label()),
                None => format!("cwd {}", jobs[0].cwd),
            };
            return Self {
                header_repo: Some(header),
                shared_repo_path: None,
                identical: true,
            };
        }
        // Check if every job is inside the same Git repository, differing only
        // by worktree or subdirectory.
        if let Some(first_repo) = jobs[0].context.as_ref().map(|c| &c.repository)
            && jobs
                .iter()
                .all(|j| j.context.as_ref().is_some_and(|c| &c.repository == first_repo))
        {
            let repo_name = Path::new(first_repo)
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or(first_repo);
            return Self {
                header_repo: Some(format!("repo: {repo_name}")),
                shared_repo_path: Some(first_repo.clone()),
                identical: false,
            };
        }
        Self {
            header_repo: None,
            shared_repo_path: None,
            identical: false,
        }
    }

    pub fn row_cell(&self, job: &JobView) -> String {
        if self.identical {
            return String::new();
        }
        if let Some(shared) = &self.shared_repo_path
            && let Some(ctx) = &job.context
            && &ctx.repository == shared
        {
            let mut parts = Vec::new();
            if ctx.worktree != ctx.repository {
                let wt = Path::new(&ctx.worktree)
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or(&ctx.worktree);
                parts.push(format!("worktree {wt}"));
            }
            if !ctx.subdirectory.is_empty() {
                parts.push(ctx.subdirectory.clone());
            }
            return parts.join(" · ");
        }
        raw_context_label(job)
    }
}

fn raw_context_label(job: &JobView) -> String {
    job.context
        .as_ref()
        .map(|ctx| ctx.label())
        .unwrap_or_else(|| format!("cwd {}", job.cwd))
}

#[derive(Debug, Clone)]
pub struct StatusOptions {
    pub finished_only: bool,
    pub show_held: bool,
    pub show_all: bool,
    pub limit: Option<usize>,
    pub recent: usize,
    pub name_match: Option<String>,
    pub repo_match: Option<String>,
    pub verbose: bool,
}

impl Default for StatusOptions {
    fn default() -> Self {
        Self {
            finished_only: false,
            show_held: false,
            show_all: false,
            limit: None,
            recent: STATUS_RECENT_DEFAULT_LIMIT,
            name_match: None,
            repo_match: None,
            verbose: false,
        }
    }
}

pub fn job_matches_filters(
    job: &JobView,
    name_match: Option<&str>,
    repo_match: Option<&str>,
) -> bool {
    if let Some(needle) = name_match.filter(|s| !s.is_empty())
        && !job.name.to_ascii_lowercase().contains(&needle.to_ascii_lowercase())
    {
        return false;
    }
    if let Some(needle) = repo_match.filter(|s| !s.is_empty()) {
        let lower = needle.to_ascii_lowercase();
        let cwd_ok = job.cwd.to_ascii_lowercase().contains(&lower);
        // The same raw fields the daemon's `list` filter matches.
        let ctx_ok = job.context.as_ref().is_some_and(|c| {
            [&c.repository, &c.worktree, &c.subdirectory]
                .iter()
                .any(|field| field.to_ascii_lowercase().contains(&lower))
        });
        if !cwd_ok && !ctx_ok {
            return false;
        }
    }
    true
}

/// Partition status jobs into sorted `(live, queued, held, finished)` slices
/// BEFORE truncation, so totals are always exact.
pub fn partition_status_jobs<'a>(
    jobs: &'a [JobView],
    name_match: Option<&str>,
    repo_match: Option<&str>,
) -> (
    Vec<&'a JobView>,
    Vec<&'a JobView>,
    Vec<&'a JobView>,
    Vec<&'a JobView>,
) {
    let mut live = Vec::new();
    let mut queued = Vec::new();
    let mut held = Vec::new();
    let mut finished = Vec::new();

    for job in jobs {
        if !job_matches_filters(job, name_match, repo_match) {
            continue;
        }
        if job.finished_at.is_some() {
            finished.push(job);
        } else if job.state == "queued" {
            queued.push(job);
        } else if job.state == "held" {
            held.push(job);
        } else {
            live.push(job);
        }
    }

    live.sort_by_key(|job| {
        let rank = match job.state.as_str() {
            "running" => 0,
            "starting" => 1,
            "needs_attention" => 2,
            _ => 3,
        };
        (rank, job.id)
    });
    queued.sort_by_key(|job| {
        (
            job.ready_sequence.is_none(),
            Reverse(job.priority),
            job.ready_sequence.unwrap_or(i64::MAX),
            job.id,
        )
    });
    held.sort_by_key(|job| {
        (
            job.ready_sequence.is_none(),
            Reverse(job.priority),
            job.ready_sequence.unwrap_or(i64::MAX),
            job.id,
        )
    });
    finished.sort_by_key(|job| Reverse((job.finished_at, job.id)));
    (live, queued, held, finished)
}

pub fn render_status(view: &StatusView, opts: &StatusOptions, now_ms: i64) -> String {
    let (live, queued, held, finished) = partition_status_jobs(
        &view.jobs,
        opts.name_match.as_deref(),
        opts.repo_match.as_deref(),
    );

    if opts.finished_only {
        return render_finished_only(&finished, None, opts, now_ms);
    }

    let filtered = opts
        .name_match
        .as_deref()
        .is_some_and(|s| !s.is_empty())
        || opts.repo_match.as_deref().is_some_and(|s| !s.is_empty());

    let queue_limit = if opts.show_all {
        usize::MAX
    } else {
        opts.limit.unwrap_or(STATUS_QUEUE_DEFAULT_LIMIT)
    };
    let held_limit = if opts.show_all {
        usize::MAX
    } else {
        opts.limit.unwrap_or(STATUS_QUEUE_DEFAULT_LIMIT)
    };
    let expand_held =
        opts.show_held || opts.show_all || held.len() <= STATUS_HELD_COLLAPSE_THRESHOLD;

    let shown_queued = &queued[..queued.len().min(queue_limit)];
    let shown_held: &[&JobView] = if expand_held {
        &held[..held.len().min(held_limit)]
    } else {
        &[]
    };
    let shown_recent: &[&JobView] = if opts.recent > 0 {
        &finished[..finished.len().min(opts.recent)]
    } else {
        &[]
    };

    // Analyze context across all rows that will be printed.
    let mut visible: Vec<&JobView> = Vec::new();
    visible.extend_from_slice(&live);
    visible.extend_from_slice(shown_queued);
    visible.extend_from_slice(shown_held);
    visible.extend_from_slice(shown_recent);
    let ctx_layout = ContextLayout::analyze(&visible);

    let mut out = String::new();

    // Line 1: compact queue summary (never mix unfiltered active_leases into filtered counts).
    let mut summary_parts = Vec::new();
    if filtered {
        if live.is_empty() && queued.is_empty() && held.is_empty() && finished.is_empty() {
            summary_parts.push("no matching jobs".to_string());
        } else {
            if !live.is_empty() {
                summary_parts.push(format!("{} run", live.len()));
            }
            if !queued.is_empty() {
                summary_parts.push(format!("{} queued", queued.len()));
            }
            if !held.is_empty() {
                summary_parts.push(format!("{} held", held.len()));
            }
            if summary_parts.is_empty() {
                summary_parts.push("0 active".to_string());
            }
        }
        write!(out, "filtered: {}", summary_parts.join(", ")).unwrap();
    } else {
        if live.is_empty() && queued.is_empty() && held.is_empty() && view.active_leases == 0 {
            summary_parts.push("idle".to_string());
        } else {
            if !live.is_empty() || view.active_leases > 0 {
                let run_count = live.len().max(view.active_leases as usize);
                match view.effective_limit {
                    Some(lim) => summary_parts.push(format!("{run_count} run (limit {lim})")),
                    None => summary_parts.push(format!("{run_count} run")),
                }
            }
            if !queued.is_empty() {
                summary_parts.push(format!("{} queued", queued.len()));
            }
            if !held.is_empty() {
                summary_parts.push(format!("{} held", held.len()));
            }
        }
        write!(out, "queue: {}", summary_parts.join(", ")).unwrap();
    }
    if view.controlled {
        write!(out, " (controlled)").unwrap();
    }
    if let Some(repo) = &ctx_layout.header_repo {
        write!(out, " | {repo}").unwrap();
    }
    if view.paused {
        write!(out, " | PAUSED").unwrap();
    }
    if view.admission_blocked {
        write!(out, " | ADMISSION BLOCKED").unwrap();
    }
    writeln!(out).unwrap();

    // Lines 2-3: host + GPU summary (bounded width, never clips).
    let telemetry = view.telemetry.as_ref();
    if let Some(c) = &view.controller {
        let cpus = if c.cpu_grant_cap_millis == 0 {
            format!(
                "{}/{}",
                format_cpus(c.cpu_granted_millis),
                format_cpus(c.cpu_budget_millis)
            )
        } else {
            format!(
                "{}/{} (g {}/{})",
                format_cpus(c.cpu_charged_millis),
                format_cpus(c.cpu_budget_millis),
                format_cpus(c.cpu_granted_millis),
                format_cpus(c.cpu_grant_cap_millis),
            )
        };
        let win = if opts.verbose || c.ramping > 0 {
            format!(" | win {} ({} ramp)", c.window, c.ramping)
        } else {
            String::new()
        };
        writeln!(
            out,
            "host:  RAM {} head ({} avail, {} rsv) | CPU {cpus}{win}{}",
            format_bytes(c.memory_headroom.max(0) as u64),
            format_bytes(c.mem_available),
            format_bytes(c.memory_reserve),
            stale_note(c.at, now_ms),
        )
        .unwrap();
    } else if let Some(t) = telemetry {
        writeln!(
            out,
            "host:  RAM {} avail of {}{}",
            format_bytes(t.mem_available),
            format_bytes(t.mem_total),
            stale_note(t.at, now_ms),
        )
        .unwrap();
    }
    if let Some(t) = telemetry
        && let Some(free) = t.vram_free
    {
        let vram = match t.vram_total {
            Some(total) if total > 0 => {
                format!("{}/{} free", format_bytes(free), format_bytes(total))
            }
            _ => format!("{} free", format_bytes(free)),
        };
        let mut gpu_parts = vec![format!("VRAM {vram}")];
        if let Some(util) = t.gpu_util_pct {
            gpu_parts.push(format!("util {util}%"));
        }
        if let Some(watts) = t.gpu_power_w {
            gpu_parts.push(format!("{watts}W"));
        }
        writeln!(out, "gpu:   {}{}", gpu_parts.join(" | "), stale_note(t.at, now_ms)).unwrap();
    }
    if let Some(c) = &view.controller {
        if let Some(gate) = &c.gate {
            writeln!(out, "gate:  holding starts: {gate}").unwrap();
        }
        for short in &c.vram_never_fits {
            writeln!(
                out,
                "warn:  job {} never fits VRAM ({} {}, card drains to {})",
                short.job,
                if short.confirmed { "peak" } else { "charged" },
                format_bytes(short.need),
                format_bytes(short.drained),
            )
            .unwrap();
        }
        for (job, full) in &c.at_memory_cap {
            writeln!(
                out,
                "warn:  job {job} thrashing at memory cap ({:.0}% full): raise --memory",
                f64::from(*full) / 100.0
            )
            .unwrap();
        }
    }

    if let Some(res) = &view.reservation {
        let frontier = match res.backfill_cutoff {
            _ if res.backfill_window_open => "backfill open".to_string(),
            Some(cutoff) => format!("cutoff {cutoff}"),
            None => "frontier unavailable".to_string(),
        };
        let detail = if opts.verbose {
            format!(
                "; blockers {:?}; bypassed {:?}",
                res.blocking_attempts, res.consumed_bypasses
            )
        } else {
            String::new()
        };
        writeln!(out, "protected: job {} ({frontier}{detail})", res.protected_job).unwrap();
    }

    let live_map = job_metrics(view);
    let has_vram = telemetry.is_some_and(|t| t.vram_free.is_some());
    let has_live_cpu = live_map
        .values()
        .any(|m| m.cpu_used.is_some() || m.cpu_granted > 0);

    // RUNNING / LIVE section
    if !live.is_empty() {
        writeln!(out).unwrap();
        let all_running = live.iter().all(|j| j.state == "running");
        let label = if all_running { "RUNNING" } else { "LIVE" };
        writeln!(out, "{label} ({})", live.len()).unwrap();
        let show_resources = !live_map.is_empty();
        let show_vram_col = show_resources && has_vram;
        let notes: Vec<String> = live
            .iter()
            .map(|job| running_note(job, live_map.get(&job.id), opts.verbose))
            .collect();
        let show_note = notes.iter().any(|n| !n.is_empty());
        let ctxs: Vec<String> = live.iter().map(|j| ctx_layout.row_cell(j)).collect();
        let show_ctx = ctxs.iter().any(|c| !c.is_empty());

        let mut headers = vec!["JOB", "NAME", "AGE"];
        if show_resources {
            headers.push("RAM");
            if has_live_cpu {
                headers.push("CPU");
            }
            if show_vram_col {
                headers.push("VRAM");
            }
        }
        if show_note {
            headers.push("NOTE");
        }
        if show_ctx {
            headers.push("CTX");
        }

        let mut rows = Vec::with_capacity(live.len());
        for (idx, job) in live.iter().enumerate() {
            let age = job
                .started_at
                .map(|s| fmt_age_short(s, now_ms))
                .unwrap_or_else(|| fmt_age_short(job.updated_at, now_ms));
            let mut row = vec![
                job.id.to_string(),
                truncate(&job.name, STATUS_NAME_WIDTH),
                age,
            ];
            if show_resources {
                if let Some(m) = live_map.get(&job.id) {
                    let ram = if m.memory_charge > m.resident {
                        format!(
                            "{}/{}",
                            format_bytes(m.resident),
                            format_bytes(m.memory_charge)
                        )
                    } else {
                        format_bytes(m.resident)
                    };
                    row.push(ram);
                    if has_live_cpu {
                        // Used now of its grant.
                        let used = m.cpu_used.map_or_else(|| "-".into(), format_cpus);
                        let cpu = if m.cpu_granted > 0 {
                            format!("{used}/{}", format_cpus(m.cpu_granted))
                        } else {
                            used
                        };
                        row.push(cpu);
                    }
                    if show_vram_col {
                        let vram = match m.vram_used {
                            Some(0) => "0".into(),
                            Some(bytes) => format_bytes(bytes),
                            None if m.vram_charge > 0 => format!("~{}", format_bytes(m.vram_charge)),
                            None => "-".into(),
                        };
                        row.push(vram);
                    }
                } else {
                    row.push("-".into());
                    if has_live_cpu {
                        row.push("-".into());
                    }
                    if show_vram_col {
                        row.push("-".into());
                    }
                }
            }
            if show_note {
                row.push(notes[idx].clone());
            }
            if show_ctx {
                row.push(ctxs[idx].clone());
            }
            rows.push(row);
        }
        write_table(&mut out, &headers, &rows);
    }

    // QUEUED section
    if !queued.is_empty() {
        writeln!(out).unwrap();
        if shown_queued.len() < queued.len() {
            writeln!(out, "QUEUED ({}, showing {})", queued.len(), shown_queued.len()).unwrap();
        } else {
            writeln!(out, "QUEUED ({})", queued.len()).unwrap();
        }
        let show_pri = opts.verbose || shown_queued.iter().any(|j| j.priority != 0);
        let ctxs: Vec<String> = shown_queued.iter().map(|j| ctx_layout.row_cell(j)).collect();
        let show_ctx = ctxs.iter().any(|c| !c.is_empty());

        let mut headers = vec!["JOB", "NAME"];
        if show_pri {
            headers.push("PRI");
        }
        headers.push("WAIT");
        headers.push("REASON");
        if show_ctx {
            headers.push("CTX");
        }

        let mut rows = Vec::with_capacity(shown_queued.len());
        for (idx, job) in shown_queued.iter().enumerate() {
            let reason = job
                .eligibility
                .as_deref()
                .or(job.state_reason.as_deref())
                .filter(|r| !r.is_empty() && *r != "-")
                .map(|r| compact_reason(r, opts.verbose))
                .unwrap_or_else(|| "-".into());
            let mut row = vec![job.id.to_string(), truncate(&job.name, STATUS_NAME_WIDTH)];
            if show_pri {
                row.push(job.priority.to_string());
            }
            row.push(fmt_age_short(job.created_at, now_ms));
            row.push(reason);
            if show_ctx {
                row.push(ctxs[idx].clone());
            }
            rows.push(row);
        }
        if !shown_queued.is_empty() {
            write_table(&mut out, &headers, &rows);
        }
        let hidden = queued.len().saturating_sub(shown_queued.len());
        if hidden > 0 {
            writeln!(out, "... +{hidden} more queued (--all or `mlq list --queued`)").unwrap();
        }
    }

    // HELD section
    if !held.is_empty() {
        writeln!(out).unwrap();
        if !expand_held {
            let min_id = held.iter().map(|j| j.id).min().unwrap();
            let max_id = held.iter().map(|j| j.id).max().unwrap();
            let contiguous = i128::from(max_id) - i128::from(min_id) + 1 == held.len() as i128;
            let range = if contiguous {
                format!("{min_id}-{max_id}")
            } else {
                format!("{min_id}..{max_id}, non-contiguous")
            };
            let sample = truncate(&held[0].name, 28);
            writeln!(
                out,
                "HELD: {} jobs ({range}; e.g. {sample}) — `mlq status --held`",
                held.len()
            )
            .unwrap();
        } else {
            if shown_held.len() < held.len() {
                writeln!(out, "HELD ({}, showing {})", held.len(), shown_held.len()).unwrap();
            } else {
                writeln!(out, "HELD ({})", held.len()).unwrap();
            }
            if !shown_held.is_empty() {
                let show_pri = opts.verbose || shown_held.iter().any(|j| j.priority != 0);
                let ctxs: Vec<String> = shown_held.iter().map(|j| ctx_layout.row_cell(j)).collect();
                let show_ctx = ctxs.iter().any(|c| !c.is_empty());

                let mut headers = vec!["JOB", "NAME"];
                if show_pri {
                    headers.push("PRI");
                }
                headers.push("WAIT");
                if show_ctx {
                    headers.push("CTX");
                }

                let mut rows = Vec::with_capacity(shown_held.len());
                for (idx, job) in shown_held.iter().enumerate() {
                    let mut row = vec![job.id.to_string(), truncate(&job.name, STATUS_NAME_WIDTH)];
                    if show_pri {
                        row.push(job.priority.to_string());
                    }
                    row.push(fmt_age_short(job.created_at, now_ms));
                    if show_ctx {
                        row.push(ctxs[idx].clone());
                    }
                    rows.push(row);
                }
                write_table(&mut out, &headers, &rows);
            }
            let hidden = held.len().saturating_sub(shown_held.len());
            if hidden > 0 {
                writeln!(out, "... +{hidden} more held (--all or `mlq list --held`)").unwrap();
            }
        }
    }

    // RECENT section
    if !shown_recent.is_empty() {
        writeln!(out).unwrap();
        if finished.len() > shown_recent.len() || finished.len() >= 25 {
            writeln!(
                out,
                "RECENT (last {} — `mlq status -f` for more)",
                shown_recent.len()
            )
            .unwrap();
        } else {
            writeln!(out, "RECENT (last {})", shown_recent.len()).unwrap();
        }
        write_finished_table(&mut out, shown_recent, &ctx_layout, false, opts.verbose, now_ms);
    }

    out
}

pub fn render_finished_only(
    finished: &[&JobView],
    total: Option<u64>,
    opts: &StatusOptions,
    now_ms: i64,
) -> String {
    if finished.is_empty() {
        return "no finished runs\n".to_string();
    }
    let limit = if opts.show_all {
        usize::MAX
    } else {
        opts.limit.unwrap_or(STATUS_FINISHED_DEFAULT_LIMIT)
    };
    let shown = &finished[..finished.len().min(limit)];
    let ctx_layout = ContextLayout::analyze(shown);

    let mut out = String::new();
    let count_note = match total {
        Some(total) if total as usize > shown.len() => format!("{} of {total}", shown.len()),
        _ if finished.len() > shown.len() => format!("{} of {}", shown.len(), finished.len()),
        _ => shown.len().to_string(),
    };
    write!(out, "FINISHED ({count_note})").unwrap();
    if let Some(repo) = &ctx_layout.header_repo {
        write!(out, " | {repo}").unwrap();
    }
    writeln!(out).unwrap();
    if !shown.is_empty() {
        write_finished_table(&mut out, shown, &ctx_layout, true, opts.verbose, now_ms);
    }
    out
}

fn write_finished_table(
    out: &mut String,
    jobs: &[&JobView],
    ctx_layout: &ContextLayout,
    include_reason: bool,
    verbose: bool,
    now_ms: i64,
) {
    let ctxs: Vec<String> = jobs.iter().map(|j| ctx_layout.row_cell(j)).collect();
    let show_ctx = ctxs.iter().any(|c| !c.is_empty());
    let reasons: Vec<String> = if include_reason {
        jobs.iter()
            .map(|j| {
                j.state_reason
                    .as_deref()
                    .filter(|r| !r.is_empty() && *r != "-")
                    .map(|r| compact_reason(r, verbose))
                    .unwrap_or_default()
            })
            .collect()
    } else {
        Vec::new()
    };
    let show_reason = include_reason && reasons.iter().any(|r| !r.is_empty());

    let durs: Vec<String> = jobs
        .iter()
        .map(|job| match (job.started_at, job.finished_at) {
            (Some(s), Some(f)) if f >= s => fmt_duration_ms((f - s) as u64),
            _ => "-".into(),
        })
        .collect();
    let show_dur = durs.iter().any(|d| d != "-");

    let mut headers = vec!["JOB", "NAME", "OUTCOME"];
    if show_dur {
        headers.push("DUR");
    }
    headers.push("AGO");
    if show_reason {
        headers.push("REASON");
    }
    if show_ctx {
        headers.push("CTX");
    }

    let mut rows = Vec::with_capacity(jobs.len());
    for (idx, job) in jobs.iter().enumerate() {
        let ago = job
            .finished_at
            .map(|f| fmt_age_short(f, now_ms))
            .unwrap_or_else(|| "-".into());
        let mut row = vec![
            job.id.to_string(),
            truncate(&job.name, STATUS_NAME_WIDTH),
            outcome_label(job),
        ];
        if show_dur {
            row.push(durs[idx].clone());
        }
        row.push(ago);
        if show_reason {
            row.push(reasons[idx].clone());
        }
        if show_ctx {
            row.push(ctxs[idx].clone());
        }
        rows.push(row);
    }
    write_table(out, &headers, &rows);
}

/// One running job's readings and, under controlled admission, its charges.
#[derive(Debug, Clone, Copy, Default)]
struct JobMetrics {
    resident: u64,
    memory_charge: u64,
    cpu_used: Option<u32>,
    cpu_granted: u32,
    vram_used: Option<u64>,
    vram_charge: u64,
    ramping: bool,
}

/// Telemetry per running job, with the controller's charges laid over it.
fn job_metrics(view: &StatusView) -> HashMap<JobId, JobMetrics> {
    let mut map: HashMap<JobId, JobMetrics> = view
        .telemetry
        .iter()
        .flat_map(|t| &t.jobs)
        .map(|m: &LiveJobMetrics| {
            (
                m.job,
                JobMetrics {
                    resident: m.resident,
                    cpu_used: m.cpu_used_millis,
                    cpu_granted: m.cpu_granted_millis,
                    vram_used: m.vram_used,
                    ..JobMetrics::default()
                },
            )
        })
        .collect();
    for charge in view.controller.iter().flat_map(|c| &c.charges) {
        let entry = map.entry(charge.job).or_insert_with(|| JobMetrics {
            resident: charge.resident,
            ..JobMetrics::default()
        });
        entry.memory_charge = charge.memory;
        entry.vram_charge = charge.vram;
        entry.ramping = charge.ramping;
    }
    map
}

/// Readings older than this say how old they are: passes stop while the
/// queue is paused or admission is blocked.
const STALE_READING_MS: i64 = 15_000;

fn stale_note(at: i64, now_ms: i64) -> String {
    // 0: a daemon that doesn't stamp its readings.
    if at > 0 && now_ms.saturating_sub(at) > STALE_READING_MS {
        format!(" (as of {})", fmt_ago(at, now_ms))
    } else {
        String::new()
    }
}

fn running_note(job: &JobView, metrics: Option<&JobMetrics>, verbose: bool) -> String {
    let mut parts = Vec::new();
    if job.state != "running" {
        parts.push(job.state.clone());
    }
    if job.cancel_requested == Some(true) {
        parts.push(compact_reason("cancel_requested", verbose));
    }
    if job.yield_request.is_some() {
        parts.push(compact_reason("yield_requested", verbose));
    }
    if metrics.is_some_and(|m| m.ramping) {
        parts.push("ramping".into());
    }
    if job.priority != 0 {
        parts.push(format!("p{}", job.priority));
    }
    if !is_auto_parallel(job) && (verbose || job.max_parallel_runs != 1 || job.resources.is_some()) {
        parts.push(format!("max={}", job.max_parallel_runs));
    }
    if job.max_attempts > 1 || job.yield_count > 0 {
        parts.push(format!("try {}/{}", counted_attempts(job), job.max_attempts));
    }
    if let Some(parent) = job.parent {
        parts.push(format!("parent:{parent}"));
    }
    if let Some(reason) = job
        .eligibility
        .as_deref()
        .or(job.state_reason.as_deref())
        .filter(|r| !r.is_empty() && *r != "-" && *r != "launching")
    {
        parts.push(compact_reason(reason, verbose));
    }
    parts.join(" ")
}

/// Render `mlq list` output compactly across mixed active and finished jobs.
pub fn render_list(jobs: &[JobView], total: u64, now_ms: i64) -> String {
    if jobs.is_empty() {
        return "no matching jobs\n".to_string();
    }
    let refs: Vec<&JobView> = jobs.iter().collect();
    let ctx_layout = ContextLayout::analyze(&refs);
    let ctxs: Vec<String> = refs.iter().map(|j| ctx_layout.row_cell(j)).collect();
    let show_ctx = ctxs.iter().any(|c| !c.is_empty());

    let mut out = String::new();
    write!(out, "JOBS ({} of {total})", jobs.len()).unwrap();
    if let Some(repo) = &ctx_layout.header_repo {
        write!(out, " | {repo}").unwrap();
    }
    writeln!(out).unwrap();

    let reasons: Vec<String> = jobs
        .iter()
        .map(|job| {
            let raw = job
                .eligibility
                .as_deref()
                .or(job.state_reason.as_deref())
                .filter(|r| !r.is_empty() && *r != "-");
            raw.map(|r| compact_reason(r, false)).unwrap_or_default()
        })
        .collect();
    let show_reason = reasons.iter().any(|r| !r.is_empty());

    let mut headers = vec!["JOB", "NAME", "STATE", "DUR/WAIT", "AGO"];
    if show_reason {
        headers.push("NOTE");
    }
    if show_ctx {
        headers.push("CTX");
    }

    let mut rows = Vec::with_capacity(jobs.len());
    for (idx, job) in jobs.iter().enumerate() {
        let state = if job.finished_at.is_some() {
            outcome_label(job)
        } else {
            job.state.clone()
        };
        let dur = match (job.started_at, job.finished_at) {
            (Some(s), Some(f)) if f >= s => fmt_duration_ms((f - s) as u64),
            (Some(s), None) => fmt_age_short(s, now_ms),
            (None, None) => fmt_age_short(job.created_at, now_ms),
            (None, Some(_)) => "-".into(),
            _ => "-".into(),
        };
        let ago = match job.finished_at {
            Some(f) => fmt_age_short(f, now_ms),
            None => "-".into(),
        };
        let mut row = vec![
            job.id.to_string(),
            truncate(&job.name, STATUS_NAME_WIDTH),
            state,
            dur,
            ago,
        ];
        if show_reason {
            row.push(reasons[idx].clone());
        }
        if show_ctx {
            row.push(ctxs[idx].clone());
        }
        rows.push(row);
    }
    write_table(&mut out, &headers, &rows);
    out
}

fn write_table(out: &mut String, headers: &[&str], rows: &[Vec<String>]) {
    let ncols = headers.len();
    let mut widths: Vec<usize> = headers.iter().map(|h| h.chars().count()).collect();
    for row in rows {
        for (i, cell) in row.iter().enumerate().take(ncols) {
            widths[i] = widths[i].max(cell.chars().count());
        }
    }

    // Header row (no trailing whitespace).
    for (i, header) in headers.iter().enumerate() {
        if i > 0 {
            out.push_str("  ");
        }
        if i + 1 < ncols {
            let pad = widths[i].saturating_sub(header.chars().count());
            out.push_str(header);
            for _ in 0..pad {
                out.push(' ');
            }
        } else {
            out.push_str(header);
        }
    }
    out.push('\n');

    for row in rows {
        let mut line = String::new();
        for (i, cell) in row.iter().enumerate().take(ncols) {
            if i > 0 {
                line.push_str("  ");
            }
            if i + 1 < ncols {
                let pad = widths[i].saturating_sub(cell.chars().count());
                line.push_str(cell);
                for _ in 0..pad {
                    line.push(' ');
                }
            } else {
                line.push_str(cell);
            }
        }
        writeln!(out, "{}", line.trim_end()).unwrap();
    }
}

/// High-density, agent-safe `mlq show` detail rendering.
pub fn render_job_detail(job: &JobView, full_command: bool, now_ms: i64) -> String {
    let mut out = String::new();

    // Header line: id, name, state, reason, elapsed/duration.
    let state_detail = match &job.state_reason {
        Some(reason) => format!(" ({})", clean(reason)),
        None => String::new(),
    };
    let runtime_tag = match (job.started_at, job.finished_at) {
        (Some(s), Some(f)) if f >= s => format!(" | {}", fmt_duration_ms((f - s) as u64)),
        (Some(s), None) if job.state == "running" => format!(" | {}", fmt_age_short(s, now_ms)),
        _ => String::new(),
    };
    writeln!(
        out,
        "job {} [{}] — {}{state_detail}{runtime_tag}",
        job.id, truncate(&job.name, 200), job.state
    )
    .unwrap();

    if let Some(eligibility) = &job.eligibility {
        writeln!(out, "  eligibility:  {}", clean(eligibility)).unwrap();
    }
    if job.cancel_requested == Some(true) {
        writeln!(out, "  cancel:       requested").unwrap();
    }
    if let Some(request) = &job.yield_request {
        let delivered = if request.delivered {
            "signal sent"
        } else {
            "not yet signalled"
        };
        let hold = if request.hold { ", then hold" } else { "" };
        writeln!(out, "  yield:        requested ({delivered}{hold})").unwrap();
    }

    // Timing line.
    let mut timing = Vec::new();
    let is_live_run = matches!(job.state.as_str(), "running" | "starting" | "needs_attention");
    match (job.started_at, job.finished_at) {
        (Some(s), Some(f)) => {
            if f >= s {
                timing.push(format!("ran {}", fmt_duration_ms((f - s) as u64)));
            }
            timing.push(format!("finished {}", fmt_ago(f, now_ms)));
            timing.push(format!("created {}", fmt_ago(job.created_at, now_ms)));
        }
        (Some(s), None) if is_live_run => {
            timing.push(format!("started {}", fmt_ago(s, now_ms)));
            if let Some(limit_ms) = job.time_limit_ms {
                let elapsed = now_ms.saturating_sub(s).max(0) as u64;
                let left = limit_ms.saturating_sub(elapsed);
                timing.push(format!(
                    "limit {} ({} left)",
                    fmt_duration_ms(limit_ms),
                    fmt_duration_ms(left)
                ));
            }
            timing.push(format!("created {}", fmt_ago(job.created_at, now_ms)));
        }
        (None, Some(f)) => {
            timing.push(format!("finished {}", fmt_ago(f, now_ms)));
            timing.push(format!("created {}", fmt_ago(job.created_at, now_ms)));
        }
        (_, None) => {
            timing.push(format!("waiting {}", fmt_age_short(job.created_at, now_ms)));
            if let Some(limit_ms) = job.time_limit_ms {
                timing.push(format!("limit {}", fmt_duration_ms(limit_ms)));
            }
        }
    }
    writeln!(out, "  timing:       {}", timing.join(" | ")).unwrap();

    // Config line: priority, maxParallelRuns, attempts, yield policy.
    let max_par = if is_auto_parallel(job) {
        "auto".to_string()
    } else {
        job.max_parallel_runs.to_string()
    };
    let mut cfg = vec![
        format!("pri={}", job.priority),
        format!("max={max_par}"),
        format!(
            "attempts={}/{}{}",
            counted_attempts(job),
            job.max_attempts,
            match job.yield_count {
                0 => String::new(),
                y => format!(" (+{y} yielded)"),
            }
        ),
    ];
    if let Some(limit) = job.time_limit_ms
        && job.finished_at.is_some()
    {
        cfg.push(format!("limit={}", fmt_duration_ms(limit)));
    }
    if let Some(policy) = job.yield_policy {
        cfg.push(format!("yield={}->{}", policy.signal, policy.exit_code));
    }
    writeln!(out, "  config:       {}", cfg.join(" | ")).unwrap();

    if let Some(parent) = job.parent {
        writeln!(out, "  parent:       job {parent} (waits on this one)").unwrap();
    }
    if !job.children.is_empty() {
        let children: Vec<String> = job.children.iter().map(|id| format!("job {id}")).collect();
        writeln!(out, "  children:     {}", children.join(", ")).unwrap();
    }

    if let Some(resources) = &job.resources {
        if !resources.declared.is_empty() {
            writeln!(out, "  declared:     {}", describe_declared(&resources.declared)).unwrap();
        }
        if let Some(forecast) = &resources.forecast {
            writeln!(out, "  forecast:     {}", describe_forecast(forecast)).unwrap();
        }
        if resources.oom_requeues > 0 {
            writeln!(out, "  oom requeues: {}", resources.oom_requeues).unwrap();
        }
    }

    // Deduplicated cwd / repository / worktree line.
    match &job.context {
        Some(ctx) => writeln!(out, "  cwd:          {} ({})", clean(&job.cwd), clean(&ctx.label())).unwrap(),
        None => writeln!(out, "  cwd:          {}", clean(&job.cwd)).unwrap(),
    }

    // Command line (bounded unless --full-command).
    let joined = shell_join(&job.args);
    let char_count = joined.chars().count();
    if !full_command && char_count > SHOW_COMMAND_LIMIT {
        let prefix: String = joined.chars().take(SHOW_COMMAND_LIMIT).collect();
        writeln!(
            out,
            "  command:      {prefix}… ({char_count} chars; --full-command to print)"
        )
        .unwrap();
    } else {
        writeln!(out, "  command:      {joined}").unwrap();
    }

    for dependency in &job.dependencies {
        let outcome = match (&dependency.resolution, &dependency.parent_outcome) {
            (Some(resolution), Some(parent_outcome)) => {
                if dependency.parent_state == *parent_outcome {
                    format!("{resolution}; parent {parent_outcome}")
                } else {
                    format!(
                        "{resolution}; observed {parent_outcome}, now {}",
                        dependency.parent_state
                    )
                }
            }
            _ => format!("waiting; parent {}", dependency.parent_state),
        };
        writeln!(
            out,
            "  depends on:   job {} ({}, {outcome})",
            dependency.parent, dependency.condition
        )
        .unwrap();
    }

    for attempt in &job.attempts {
        let outcome = match (attempt.exit_code, attempt.term_signal) {
            (Some(code), _) => format!(" exit {code}"),
            (None, Some(signal)) => format!(" signal {signal}"),
            _ => String::new(),
        };
        let dur_ms = match (attempt.started_at, attempt.finished_at) {
            (Some(s), Some(f)) if f >= s => Some((f - s) as u64),
            (Some(s), None) => Some(now_ms.saturating_sub(s).max(0) as u64),
            _ => attempt
                .resources
                .as_ref()
                .and_then(|r| r.usage.as_ref())
                .map(|u| u.wall_ms)
                .filter(|&ms| ms > 0)
                .or_else(|| {
                    attempt
                        .finished_at
                        .filter(|&f| f >= attempt.created_at)
                        .map(|f| (f - attempt.created_at) as u64)
                }),
        };
        let dur = dur_ms
            .map(|ms| format!(" ({})", fmt_duration_ms(ms)))
            .unwrap_or_default();
        let is_live = attempt.finished_at.is_none();
        let redundant_msg = attempt.message.as_deref().is_some_and(|msg| {
            attempt
                .exit_code
                .is_some_and(|c| msg == format!("command exited with code {c}"))
                || attempt
                    .term_signal
                    .is_some_and(|s| msg == format!("command killed by signal {s}"))
        });
        writeln!(
            out,
            "  attempt {:<2}    {}{}{}{}",
            attempt.number,
            attempt.state,
            outcome,
            dur,
            match &attempt.message {
                Some(message) if !redundant_msg => format!(" — {}", clean(message)),
                _ => String::new(),
            }
        )
        .unwrap();
        if let Some(reason) = &attempt.yield_reason {
            writeln!(out, "    yield:      {}", clean(reason)).unwrap();
        }
        if let Some(resources) = &attempt.resources {
            for line in describe_usage(resources, is_live) {
                writeln!(out, "    {line}").unwrap();
            }
        }
        writeln!(out, "    logs:       {}", attempt.log_dir).unwrap();
    }

    out
}

pub fn describe_declared(declared: &Declared) -> String {
    let mut parts = Vec::new();
    if let Some(memory) = declared.memory_bytes {
        parts.push(format!("--memory {}", format_bytes(memory)));
    }
    if let Some(vram) = declared.vram_bytes {
        parts.push(format!("--vram {}", format_bytes(vram)));
    }
    if let Some(cpus) = declared.cpu_millis {
        parts.push(format!("--cpus {}", format_cpus(cpus)));
    }
    match declared.stall_timeout_ms {
        Some(crate::resources::STALL_NEVER) => parts.push("--stall-timeout never".to_string()),
        Some(ms) => parts.push(format!(
            "--stall-timeout {}",
            humantime::format_duration(Duration::from_millis(ms))
        )),
        None => {}
    }
    if parts.is_empty() {
        "undeclared".to_string()
    } else {
        parts.join(" ")
    }
}

pub fn describe_forecast(forecast: &Forecast) -> String {
    let basis = |basis: crate::resources::Basis| match basis {
        crate::resources::Basis::Declared => "declared",
        crate::resources::Basis::Learned => "learned",
        crate::resources::Basis::LearnedFromSimilar => "similar",
        crate::resources::Basis::Default => "default",
    };
    let mut text = format!(
        "mem {} ({}), {} CPUs ({})",
        format_bytes(forecast.memory_bytes),
        basis(forecast.memory_basis),
        format_cpus(forecast.cpu_millis),
        basis(forecast.cpu_basis)
    );
    if forecast.vram_bytes > 0 {
        text.push_str(&format!(", vram {}", format_bytes(forecast.vram_bytes)));
    }
    text
}

pub fn describe_usage(resources: &AttemptResourcesView, is_live: bool) -> Vec<String> {
    let mut lines = Vec::new();
    let mut grant = Vec::new();
    if let Some(cpus) = &resources.cpus {
        grant.push(format!("cpus {cpus}"));
    }
    if let Some(scope) = &resources.scope {
        grant.push(scope.clone());
    }
    if !grant.is_empty() {
        lines.push(format!("granted:    {}", grant.join(", ")));
    }
    if let Some(usage) = &resources.usage {
        let mut metrics = Vec::new();
        if is_live {
            metrics.push(format!(
                "ram {} (peak {})",
                format_bytes(usage.resident),
                format_bytes(usage.resident_peak)
            ));
        } else {
            metrics.push(format!(
                "ram {} (anon {})",
                format_bytes(usage.resident_peak),
                format_bytes(usage.anon_peak)
            ));
        }
        metrics.push(format!("cpu peak {}", format_cpus(usage.cpu_peak_millis)));
        if let Some(vram) = resources.vram_peak {
            metrics.push(format!("vram peak {}", format_bytes(vram)));
        }
        if usage.oom_kills > 0 {
            metrics.push(format!("{} OOM kills", usage.oom_kills));
        }
        let label = if is_live { "live:" } else { "peak:" };
        lines.push(format!("{label:<11} {}", metrics.join(", ")));
    } else if let Some(vram) = resources.vram_peak {
        let label = if is_live { "live:" } else { "peak:" };
        lines.push(format!("{label:<11} vram peak {}", format_bytes(vram)));
    }
    lines.extend(resources.warnings.iter().map(|w| format!("warning:    {w}")));
    lines
}

/// Bounded log slice returned by `tail_file_lines` or `head_file_lines`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileSlice {
    pub bytes: Vec<u8>,
    pub truncated: bool,
    pub byte_capped: bool,
    pub shown_lines: usize,
    pub total_lines: Option<usize>,
    pub total_bytes: u64,
    /// File offset at the end of the snapshot (used to resume `--follow`).
    pub end_offset: u64,
    /// Read from the start of the file (`head_file_lines`), not the end.
    pub from_start: bool,
}

impl FileSlice {
    pub fn header(&self, stream_name: &str, full_cmd_hint: Option<&str>) -> String {
        let noun = |n: usize| if n == 1 { "line" } else { "lines" };
        if !self.truncated {
            return format!(
                "--- {stream_name} ({} {}) ---",
                self.shown_lines,
                noun(self.shown_lines)
            );
        }
        let end = if self.from_start { "first" } else { "last" };
        let scope = if self.byte_capped {
            format!(
                "{end} {} of {}",
                fmt_size(self.bytes.len() as u64),
                fmt_size(self.total_bytes)
            )
        } else {
            match self.total_lines {
                Some(total) => format!("{end} {} of {total} lines", self.shown_lines),
                None => format!(
                    "{end} {} {} of {}",
                    self.shown_lines,
                    noun(self.shown_lines),
                    fmt_size(self.total_bytes)
                ),
            }
        };
        match full_cmd_hint {
            Some(hint) => format!("--- {stream_name} ({scope}; `{hint}` for full) ---"),
            None => format!("--- {stream_name} ({scope}) ---"),
        }
    }
}

/// Read the last `max_lines` lines (capped at `max_bytes`) from `path` in
/// O(tail_bytes) without loading the whole file into memory. Protects against
/// OOM and context blowup on huge `\r`-only progress-bar lines.
pub fn tail_file_lines(path: &Path, max_lines: usize, max_bytes: usize) -> io::Result<FileSlice> {
    const CHUNK: u64 = 16 * 1024;
    const LINE_COUNT_SIZE_CAP: u64 = 2 * 1024 * 1024;

    let mut file = File::open(path)?;
    let total_bytes = file.metadata()?.len();
    if total_bytes == 0 || max_lines == 0 || max_bytes == 0 {
        return Ok(FileSlice {
            bytes: Vec::new(),
            truncated: total_bytes > 0,
            byte_capped: false,
            shown_lines: 0,
            total_lines: (total_bytes == 0).then_some(0),
            total_bytes,
            end_offset: total_bytes,
            from_start: false,
        });
    }

    // Check whether the file ends with '\n' so we count lines accurately.
    file.seek(SeekFrom::Start(total_bytes - 1))?;
    let mut last = [0u8; 1];
    file.read_exact(&mut last)?;
    let ends_with_newline = last[0] == b'\n';
    let target_newlines = if ends_with_newline {
        max_lines.saturating_add(1)
    } else {
        max_lines
    };

    let min_offset = total_bytes.saturating_sub(max_bytes as u64);
    let mut pos = total_bytes;
    let mut newlines = 0usize;
    let mut start_offset = min_offset;
    let mut found_line_start = false;
    let mut buf = vec![0u8; CHUNK as usize];

    while pos > min_offset {
        let read_len = (pos - min_offset).min(CHUNK) as usize;
        pos -= read_len as u64;
        file.seek(SeekFrom::Start(pos))?;
        file.read_exact(&mut buf[..read_len])?;
        for i in (0..read_len).rev() {
            if buf[i] == b'\n' {
                newlines += 1;
                if newlines == target_newlines {
                    start_offset = pos + i as u64 + 1;
                    found_line_start = true;
                    pos = min_offset;
                    break;
                }
            }
        }
    }

    let byte_capped = !found_line_start && min_offset > 0;
    let truncated = start_offset > 0;
    let slice_len = (total_bytes - start_offset) as usize;
    let mut bytes = vec![0u8; slice_len];
    file.seek(SeekFrom::Start(start_offset))?;
    file.read_exact(&mut bytes)?;

    if byte_capped {
        // The cap may land inside a UTF-8 sequence; start at a character.
        let partial = bytes.iter().take(3).take_while(|&&b| b & 0xC0 == 0x80).count();
        bytes.drain(..partial);
    }
    let shown_lines = count_lines(&bytes);
    let total_lines = if !truncated {
        Some(shown_lines)
    } else if !byte_capped && total_bytes <= LINE_COUNT_SIZE_CAP {
        file.seek(SeekFrom::Start(0))?;
        Some(count_file_lines(&mut file)?)
    } else {
        None
    };

    Ok(FileSlice {
        bytes,
        truncated,
        byte_capped,
        shown_lines,
        total_lines,
        total_bytes,
        end_offset: total_bytes,
        from_start: false,
    })
}

/// Read the first `max_lines` lines (capped at `max_bytes`) from `path` without
/// loading the full file into memory.
pub fn head_file_lines(path: &Path, max_lines: usize, max_bytes: usize) -> io::Result<FileSlice> {
    let file = File::open(path)?;
    let total_bytes = file.metadata()?.len();
    if total_bytes == 0 || max_lines == 0 || max_bytes == 0 {
        return Ok(FileSlice {
            bytes: Vec::new(),
            truncated: total_bytes > 0,
            byte_capped: false,
            shown_lines: 0,
            total_lines: (total_bytes == 0).then_some(0),
            total_bytes,
            end_offset: 0,
            from_start: true,
        });
    }
    let mut reader = BufReader::new(file.take(max_bytes as u64));
    let mut bytes = Vec::new();
    let mut shown_lines = 0usize;
    let mut line = Vec::new();
    while shown_lines < max_lines {
        line.clear();
        let n = reader.read_until(b'\n', &mut line)?;
        if n == 0 {
            break;
        }
        bytes.extend_from_slice(&line);
        shown_lines += 1;
    }
    let end_offset = bytes.len() as u64;
    let truncated = end_offset < total_bytes;
    let byte_capped = truncated && bytes.len() >= max_bytes;
    Ok(FileSlice {
        bytes,
        truncated,
        byte_capped,
        shown_lines,
        total_lines: (!truncated).then_some(shown_lines),
        total_bytes,
        end_offset,
        from_start: true,
    })
}

/// What a terminal would show: within each line only the text after the last
/// carriage return survives, so a progress bar's thousands of `\r` frames
/// become its final frame. Lines past `max_line` bytes are cut at a UTF-8
/// boundary and their elided size noted.
pub fn terminal_view(bytes: &[u8], max_line: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes.len().min(64 * 1024));
    let mut lines = bytes.split(|&b| b == b'\n').peekable();
    while let Some(line) = lines.next() {
        let last = lines.peek().is_none();
        if last && line.is_empty() {
            break;
        }
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        let visible = match line.iter().rposition(|&b| b == b'\r') {
            Some(cr) => &line[cr + 1..],
            None => line,
        };
        // Escape sequences would restyle or retitle the reader's terminal.
        let push = |out: &mut Vec<u8>, bytes: &[u8]| {
            out.extend(bytes.iter().map(|&b| if (b < 0x20 && b != b'\t') || b == 0x7f { b' ' } else { b }));
        };
        if visible.len() > max_line {
            let mut cut = max_line;
            while cut > 0 && visible[cut] & 0xC0 == 0x80 {
                cut -= 1;
            }
            push(&mut out, &visible[..cut]);
            let _ = write!(
                VecWriter(&mut out),
                "… [+{}]",
                fmt_size((visible.len() - cut) as u64)
            );
        } else {
            push(&mut out, visible);
        }
        if !last {
            out.push(b'\n');
        }
    }
    out
}

/// Log-sized byte counts: `512 B`, `16 KiB`, `3.2 MiB`, `1.5 GiB`.
pub fn fmt_size(bytes: u64) -> String {
    const UNITS: [&str; 3] = ["KiB", "MiB", "GiB"];
    if bytes < 1024 {
        return format!("{bytes} B");
    }
    let mut value = bytes as f64 / 1024.0;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    if value < 10.0 && value.fract() >= 0.05 {
        format!("{value:.1} {}", UNITS[unit])
    } else {
        format!("{value:.0} {}", UNITS[unit])
    }
}

struct VecWriter<'a>(&'a mut Vec<u8>);

impl std::fmt::Write for VecWriter<'_> {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        self.0.extend_from_slice(text.as_bytes());
        Ok(())
    }
}

fn count_lines(bytes: &[u8]) -> usize {
    if bytes.is_empty() {
        return 0;
    }
    let newlines = bytes.iter().filter(|&&b| b == b'\n').count();
    if bytes.last() == Some(&b'\n') {
        newlines
    } else {
        newlines + 1
    }
}

fn count_file_lines(file: &mut File) -> io::Result<usize> {
    let mut buf = [0u8; 32 * 1024];
    let mut newlines = 0usize;
    let mut total = 0usize;
    let mut last_byte = b'\n';
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        total += n;
        newlines += buf[..n].iter().filter(|&&b| b == b'\n').count();
        last_byte = buf[n - 1];
    }
    if total == 0 {
        Ok(0)
    } else if last_byte == b'\n' {
        Ok(newlines)
    } else {
        Ok(newlines + 1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_view_keeps_the_last_progress_frame_and_bounds_lines() {
        let progress = b"start\n 10%\r 50%\r100%\ndone\r\n";
        assert_eq!(terminal_view(progress, 100), b"start\n100%\ndone\n");
        assert_eq!(terminal_view(b"no newline\rtail", 100), b"tail");
        assert_eq!(terminal_view(b"\x1b]0;title\x07ok\tx\n", 100), b" ]0;title ok\tx\n");
        let long = "é".repeat(10);
        let cut = terminal_view(long.as_bytes(), 5);
        let text = String::from_utf8(cut).unwrap();
        assert!(text.starts_with("éé…"), "{text}");
        assert!(text.contains("[+16 B]"), "{text}");
    }

    #[test]
    fn job_spec_parses_single_lists_and_ranges() {
        assert_eq!("42".parse::<JobSpec>().unwrap().0, vec![42]);
        assert_eq!("42,45,42".parse::<JobSpec>().unwrap().0, vec![42, 45]);
        assert_eq!("10-13".parse::<JobSpec>().unwrap().0, vec![10, 11, 12, 13]);
        assert_eq!(
            "1,3-5,4,9".parse::<JobSpec>().unwrap().0,
            vec![1, 3, 4, 5, 9]
        );
        assert!("".parse::<JobSpec>().is_err());
        assert!("0".parse::<JobSpec>().is_err());
        assert!("10-5".parse::<JobSpec>().is_err());
        assert!("1-5000".parse::<JobSpec>().is_err());
        assert!("abc".parse::<JobSpec>().is_err());
    }

    #[test]
    fn duration_formatting_is_compact_and_accurate() {
        assert_eq!(fmt_duration_ms(0), "0s");
        assert_eq!(fmt_duration_ms(400), "<1s");
        assert_eq!(fmt_duration_ms(42_000), "42s");
        assert_eq!(fmt_duration_ms(192_000), "3m12s");
        assert_eq!(fmt_duration_ms(180_000), "3m");
        assert_eq!(fmt_duration_ms(840_000), "14m");
        assert_eq!(fmt_duration_ms(4_320_000), "1h12m");
        assert_eq!(fmt_duration_ms(7_200_000), "2h");
        assert_eq!(fmt_duration_ms(97_200_000), "1d03h");
    }

    #[test]
    fn compact_reason_shortens_known_patterns() {
        assert_eq!(
            compact_reason("waiting_for_dependencies: jobs [42466]", false),
            "after 42466"
        );
        assert_eq!(
            compact_reason("waiting_for_dependencies: jobs [1, 2, 3, 4]", false),
            "after 1,2,+2"
        );
        assert_eq!(
            compact_reason("backfill_beside_higher_priority: job 50 (pri 3) (waiting_for_vram)", false),
            "backfill #50 (wait:vram)"
        );
        assert_eq!(
            compact_reason("protected_drain: waiting_for_memory", false),
            "protected (wait:mem)"
        );
        assert_eq!(
            compact_reason("waiting_for_higher_priority: job 9 (pri 2)", false),
            "behind #9 (p2)"
        );
        assert_eq!(
            compact_reason("cancel_requested; waiting_for_vram", false),
            "cancelling; wait:vram"
        );
    }

    #[test]
    fn tail_and_head_file_lines_handle_exact_boundaries() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log.txt");
        std::fs::write(&path, "l1\nl2\nl3\nl4\nl5\n").unwrap();

        let tail = tail_file_lines(&path, 2, 1024).unwrap();
        assert_eq!(String::from_utf8(tail.bytes).unwrap(), "l4\nl5\n");
        assert!(tail.truncated);
        assert!(!tail.byte_capped);
        assert_eq!(tail.shown_lines, 2);
        assert_eq!(tail.total_lines, Some(5));

        let full = tail_file_lines(&path, 10, 1024).unwrap();
        assert_eq!(String::from_utf8(full.bytes).unwrap(), "l1\nl2\nl3\nl4\nl5\n");
        assert!(!full.truncated);
        assert_eq!(full.shown_lines, 5);

        let head = head_file_lines(&path, 2, 1024).unwrap();
        assert_eq!(String::from_utf8(head.bytes).unwrap(), "l1\nl2\n");
        assert!(head.truncated);
        assert_eq!(head.shown_lines, 2);

        // No trailing newline.
        std::fs::write(&path, "a\nb\nc").unwrap();
        let tail = tail_file_lines(&path, 2, 1024).unwrap();
        assert_eq!(String::from_utf8(tail.bytes).unwrap(), "b\nc");
        assert!(tail.truncated);
        assert_eq!(tail.shown_lines, 2);
        assert_eq!(tail.total_lines, Some(3));

        // Byte cap protects against huge single-line `\r`-only progress bars and usize::MAX.
        std::fs::write(&path, "x".repeat(500)).unwrap();
        let capped = tail_file_lines(&path, usize::MAX, 64).unwrap();
        assert_eq!(capped.bytes.len(), 64);
        assert!(capped.truncated);
        assert!(capped.byte_capped);

        let head_capped = head_file_lines(&path, 10, 64).unwrap();
        assert_eq!(head_capped.bytes.len(), 64);
        assert!(head_capped.truncated);
        assert!(head_capped.byte_capped);
    }
}
