//! Builders for the stable public JSON views. Status must explain the
//! declared limits, the effective limit, protection, and why each queued
//! job is not running.

use std::cmp::Ordering;

use anyhow::Result;
use rusqlite::Connection;

use crate::db::{self, AttemptRow, EventRow, JobRow, ReservationRow};
use crate::domain::{JobState, now_ms};
use crate::paths::Paths;
use crate::process::artifacts::Usage;
use crate::protocol::{
    AttemptResourcesView, AttemptView, DependencyView, EventView, FollowTtsJobView,
    FollowTtsSnapshotView, JobResourcesView, JobView, ReservationView, StatusView,
    YieldRequestView,
};
use crate::resources::{Declared, Forecast, format_bytes, format_cpus};

use super::admission::Admission;

const TTS_NAME_LIMIT: usize = 80;

fn status_job_order(a: &JobView, b: &JobView) -> Ordering {
    fn group(job: &JobView) -> u8 {
        if job.finished_at.is_some() {
            4
        } else {
            match job.state.as_str() {
                "running" => 0,
                "starting" => 1,
                "needs_attention" => 2,
                _ => 3,
            }
        }
    }

    group(a).cmp(&group(b)).then_with(|| a.id.cmp(&b.id))
}

fn tts_name(name: &str) -> String {
    if name.chars().count() <= TTS_NAME_LIMIT {
        name.to_string()
    } else {
        format!(
            "{}…",
            name.chars().take(TTS_NAME_LIMIT - 1).collect::<String>()
        )
    }
}

pub fn event_view(event: &EventRow) -> EventView {
    EventView {
        id: event.id,
        timestamp: event.timestamp,
        job: event.job_id,
        job_name: event.job_name.as_deref().map(tts_name),
        attempt: event.attempt_id,
        attempt_number: event.attempt_number,
        event_type: event.event_type.clone(),
    }
}

pub fn attempt_view(paths: &Paths, attempt: &AttemptRow) -> AttemptView {
    AttemptView {
        id: attempt.id,
        job_id: attempt.job_id,
        number: attempt.number,
        state: attempt.state.as_str().to_string(),
        max_parallel_runs: attempt.max_parallel_runs,
        exit_code: attempt.exit_code,
        term_signal: attempt.term_signal,
        message: attempt.message.clone(),
        created_at: attempt.created_at,
        started_at: attempt.command_started_at.or(attempt.running_at),
        finished_at: attempt.finished_at,
        yield_requested_at: attempt.yield_requested_at,
        yield_reason: attempt.yield_reason.clone(),
        log_dir: paths.attempt_dir(attempt.id).display().to_string(),
        resources: None,
    }
}

fn attempt_resources_view(
    conn: &Connection,
    paths: &Paths,
    attempt: &AttemptRow,
    declared: &Declared,
    live: Option<&Admission>,
) -> Result<Option<AttemptResourcesView>> {
    let Some(row) = db::attempt_resources(conn, attempt.id)? else {
        return Ok(None);
    };
    let warnings = row
        .usage
        .as_ref()
        .map(|usage| usage_warnings(usage, row.forecast.as_ref(), declared))
        .unwrap_or_default()
        .into_iter()
        .chain(vram_warnings(row.vram_peak, declared))
        .collect();
    // For a running attempt, surface the runner's live usage.json and live VRAM
    // peak without running post-hoc under/over-declaration warnings on it.
    let is_live = !attempt.state.is_terminal();
    let usage = match row.usage {
        Some(usage) => Some(usage),
        None if is_live => super::admission::usage(paths, attempt.id),
        None => None,
    };
    let vram_peak = row
        .vram_peak
        .or_else(|| is_live.then(|| live.and_then(|adm| adm.vram_peaks.get(&attempt.id).copied())).flatten());
    Ok(Some(AttemptResourcesView {
        forecast: row.forecast,
        cpus: row.cpus,
        scope: row.scope_unit,
        usage,
        vram_peak,
        warnings,
    }))
}

/// VRAM against its declaration: the card cannot be capped, so an overrun
/// is only ever reported.
fn vram_warnings(peak: Option<u64>, declared: &Declared) -> Option<String> {
    let (peak, cap) = (peak?, declared.vram_bytes?);
    if peak > cap {
        Some(format!(
            "used {} of VRAM, above its --vram {}: charged what it used",
            format_bytes(peak),
            format_bytes(cap)
        ))
    } else if peak > 0 && peak.saturating_mul(3) <= cap {
        Some(format!(
            "declared --vram {} but peaked at {}",
            format_bytes(cap),
            format_bytes(peak)
        ))
    } else {
        None
    }
}

/// What an attempt's measurement says about its declarations and grant.
pub fn usage_warnings(usage: &Usage, forecast: Option<&Forecast>, declared: &Declared) -> Vec<String> {
    let mut warnings = Vec::new();
    if let Some(cap) = declared.memory_bytes
        && usage.resident_peak > 0
        && usage.resident_peak.saturating_mul(3) <= cap
    {
        warnings.push(format!(
            "declared --memory {} but peaked at {}: {}x real use",
            format_bytes(cap),
            format_bytes(usage.resident_peak),
            cap / usage.resident_peak.max(1)
        ));
    }
    if let Some(forecast) = forecast
        && usage.resident_peak > forecast.memory_bytes
    {
        warnings.push(format!(
            "peaked at {}, above its {} forecast",
            format_bytes(usage.resident_peak),
            format_bytes(forecast.memory_bytes)
        ));
    }
    if usage.high_events > 0 {
        warnings.push(format!(
            "reclaimed at MemoryHigh {} times: near its --memory cap",
            usage.high_events
        ));
    }
    if usage.cpu_starved() {
        let how = match usage.cpu_wait_usec {
            Some(wait) if usage.wall_ms > 0 => format!(
                "waited for a CPU {}% of its run",
                u128::from(wait) / 10 / u128::from(usage.wall_ms)
            ),
            _ => "used its whole grant".to_string(),
        };
        warnings.push(format!(
            "{how} at {} CPUs; the next grant doubles",
            format_cpus(usage.cpu_granted_millis)
        ));
    }
    if let Some(cpus) = declared.cpu_millis
        && usage.wall_ms > 0
        && usage.cpu_peak_millis.saturating_mul(2) < cpus
    {
        warnings.push(format!(
            "declared --cpus {} but peaked at {}",
            format_cpus(cpus),
            format_cpus(usage.cpu_peak_millis)
        ));
    }
    for cgroup in &usage.escaped {
        warnings.push(format!(
            "processes escaped the attempt scope into {cgroup}; charged to this attempt"
        ));
    }
    warnings
}

/// Derived (never persisted) explanation for why a non-terminal job is not
/// running right now.
fn eligibility_reason(
    conn: &Connection,
    job: &JobRow,
    scope: &ViewScope,
    live: Option<&Admission>,
) -> Result<Option<String>> {
    let reason = base_eligibility_reason(conn, job, scope)?;
    let Some(live) = live.filter(|_| job.state == JobState::Queued) else {
        return Ok(reason);
    };
    // Measured state holding the job back, from the controller's last pass.
    let measured = live
        .gate
        .as_ref()
        .map(|(gate, _)| *gate)
        .or_else(|| live.waits.get(&job.id).copied());
    Ok(match (reason, measured) {
        (Some(reason), Some(blocker)) if reason == "waiting_for_slot" => {
            Some(blocker.code().to_string())
        }
        (Some(reason), Some(blocker)) if reason == "protected_drain" => {
            Some(format!("protected_drain: {}", blocker.code()))
        }
        // Under controlled admission a lower-priority job backfills in the
        // room the protected job leaves: it waits on the fit, not the rank.
        (Some(reason), Some(blocker))
            if live.view.is_some() && reason.starts_with("waiting_for_higher_priority") =>
        {
            let beside = reason.replacen("waiting_for_higher_priority", "backfill_beside_higher_priority", 1);
            Some(format!("{beside} ({})", blocker.code()))
        }
        // A backfill candidate's own reason: what the fit refused it on. A
        // higher-priority job the fit won't protect says why.
        (Some(reason), Some(blocker))
            if reason.starts_with("backfill_window_open")
                || reason.starts_with("backfill_eligible")
                || reason.starts_with("supersedes_lower_priority") =>
        {
            Some(format!("{reason} ({})", blocker.code()))
        }
        (reason, _) => reason,
    })
}

/// What every job view of one request shares: read once, not per job.
pub struct ViewScope {
    now: i64,
    paused: bool,
    /// The active reservation, its frontier, and the protected job's row.
    reservation: Option<(ReservationRow, db::BackfillFrontier, Option<JobRow>)>,
}

impl ViewScope {
    pub fn load(conn: &Connection) -> Result<Self> {
        let reservation = match db::active_reservation(conn)? {
            Some(res) => {
                let frontier = db::backfill_frontier(conn, &res)?;
                let protected = db::job_row(conn, res.job_id)?;
                Some((res, frontier, protected))
            }
            None => None,
        };
        Ok(Self {
            now: now_ms(),
            paused: db::is_paused(conn)?,
            reservation,
        })
    }
}

fn base_eligibility_reason(
    conn: &Connection,
    job: &JobRow,
    scope: &ViewScope,
) -> Result<Option<String>> {
    let now = scope.now;
    let reason = match job.state {
        JobState::Held => Some("held".to_string()),
        JobState::Starting => Some("launching".to_string()),
        JobState::NeedsAttention => Some("needs_recovery".to_string()),
        JobState::Queued => {
            if job.retry_not_before.is_some_and(|at| at > now) {
                Some("waiting_for_retry_delay".to_string())
            } else if let parents = db::unresolved_dependency_parents(conn, job.id)?
                && !parents.is_empty()
            {
                Some(format!("waiting_for_dependencies: jobs {parents:?}"))
            } else if scope.paused {
                Some("paused".to_string())
            } else if let Some((res, frontier, protected)) = &scope.reservation {
                let frontier = *frontier;
                if matches!(frontier, db::BackfillFrontier::Unsupported(_)) {
                    Some("admission_blocked".to_string())
                } else if res.job_id == job.id {
                    Some("protected_drain".to_string())
                } else if let Some(protected) = &protected
                    && job.priority > protected.priority
                {
                    Some(format!(
                        "supersedes_lower_priority: job {} (pri {})",
                        protected.id, protected.priority
                    ))
                } else if let Some(protected) = &protected
                    && job.priority < protected.priority
                {
                    Some(format!(
                        "waiting_for_higher_priority: job {} (pri {})",
                        protected.id, protected.priority
                    ))
                } else if res.consumed.contains(&job.id) {
                    Some(format!("backfill_bypass_consumed: job {}", res.job_id))
                } else {
                    match frontier {
                        db::BackfillFrontier::OpenWindow => {
                            Some(format!("backfill_window_open: job {}", res.job_id))
                        }
                        db::BackfillFrontier::Frozen(cutoff)
                        | db::BackfillFrontier::FreezePending(cutoff) => {
                            if job.ready_seq.is_none_or(|ready_seq| ready_seq > cutoff) {
                                Some(format!("behind_backfill_cutoff: job {}", res.job_id))
                            } else {
                                Some(format!("backfill_eligible: job {}", res.job_id))
                            }
                        }
                        db::BackfillFrontier::Unsupported(_) => unreachable!(
                            "unsupported reservation handled before priority explanations"
                        ),
                    }
                }
            } else {
                Some("waiting_for_slot".to_string())
            }
        }
        _ => None,
    };
    Ok(reason)
}

pub fn job_view(
    conn: &Connection,
    paths: &Paths,
    job: &JobRow,
    include_attempts: bool,
    live: Option<&Admission>,
) -> Result<JobView> {
    job_view_in(conn, paths, &ViewScope::load(conn)?, job, include_attempts, live)
}

/// [`job_view`] for one of many jobs a request views under one scope.
pub fn job_view_in(
    conn: &Connection,
    paths: &Paths,
    scope: &ViewScope,
    job: &JobRow,
    include_attempts: bool,
    live: Option<&Admission>,
) -> Result<JobView> {
    let attempts = if include_attempts {
        db::attempts_for_job(conn, job.id)?
            .iter()
            .map(|attempt| {
                let mut view = attempt_view(paths, attempt);
                view.resources = attempt_resources_view(conn, paths, attempt, &job.declared, live)?;
                Ok(view)
            })
            .collect::<Result<Vec<_>>>()?
    } else {
        Vec::new()
    };
    let latest_summary = if let Some(last) = attempts.last() {
        Some(db::AttemptSummary {
            state: last.state.clone(),
            started_at: last.started_at,
            exit_code: last.exit_code,
            term_signal: last.term_signal,
            finished_at: last.finished_at,
        })
    } else if job.attempt_count > 0 {
        db::latest_attempt_summary(conn, job.id)?
    } else {
        None
    };
    let (started_at, exit_code, term_signal) = latest_run(job.state, job.finished_at, latest_summary);
    let forecast = live
        .filter(|_| matches!(job.state, JobState::Queued | JobState::Held))
        .and_then(|live| live.cached(job.id));
    let resources = (job.max_parallel_auto
        || !job.declared.is_empty()
        || forecast.is_some()
        || job.oom_requeues > 0)
        .then_some(JobResourcesView {
            max_parallel_auto: job.max_parallel_auto,
            declared: job.declared,
            forecast,
            oom_requeues: job.oom_requeues as u32,
        });
    let live_attempt = db::live_attempt_for_job(conn, job.id)?;
    let cancel_requested = live_attempt
        .as_ref()
        .map(|attempt| attempt.cancel_requested)
        .filter(|&requested| requested);
    let yield_request = live_attempt.as_ref().and_then(|attempt| {
        Some(YieldRequestView {
            reason: attempt.yield_reason.clone().unwrap_or_default(),
            requested_at: attempt.yield_requested_at?,
            hold: attempt.yield_hold,
            delivered: attempt.yield_delivered_at.is_some(),
        })
    });
    let dependencies = if include_attempts {
        db::dependencies_of(conn, job.id)?
            .into_iter()
            .map(|dependency| DependencyView {
                parent: dependency.parent_id,
                condition: dependency.condition,
                parent_state: dependency.parent_state.as_str().to_string(),
                resolution: dependency.resolution,
                parent_outcome: dependency
                    .parent_outcome
                    .map(|outcome| outcome.as_str().to_string()),
                resolved_at: dependency.resolved_at,
            })
            .collect()
    } else {
        Vec::new()
    };
    Ok(JobView {
        id: job.id,
        name: job.name.clone(),
        state: job.state.as_str().to_string(),
        parent: job.env.get(db::PARENT_ENV).and_then(|id| id.parse().ok()),
        children: if include_attempts { db::children_of(conn, job.id)? } else { Vec::new() },
        eligibility: eligibility_reason(conn, job, scope, live)?,
        state_reason: job.state_reason.clone(),
        max_parallel_runs: job.max_parallel_runs,
        priority: job.priority,
        cwd: job.cwd.clone(),
        context: job.context.clone(),
        args: job.args.clone(),
        max_attempts: job.max_attempts as u32,
        retry_delay_ms: job.retry_delay_ms as u64,
        time_limit_ms: job.time_limit_ms.map(|value| value as u64),
        retry_not_before: job.retry_not_before,
        ready_sequence: job.ready_seq,
        attempt_count: job.attempt_count,
        created_at: job.created_at,
        updated_at: job.updated_at,
        started_at,
        finished_at: job.finished_at,
        exit_code,
        term_signal,
        dependencies,
        attempts,
        cancel_requested,
        yield_policy: job.yield_policy,
        yield_count: job.yield_count,
        yield_request,
        resources,
    })
}

/// The start and exit status `job_view` shows: only those of the attempt
/// that is the job's current run or decided its outcome, never a prior
/// failed or yielded attempt's on a queued, held, or pre-retry cancelled
/// job.
fn latest_run(
    state: JobState,
    finished_at: Option<i64>,
    latest: Option<db::AttemptSummary>,
) -> (Option<i64>, Option<i32>, Option<i32>) {
    match latest {
        Some(s) if state.is_terminal() && s.state == state.as_str() => {
            (s.started_at, s.exit_code, s.term_signal)
        }
        // A cancel pending when the attempt yielded ends the job in the
        // same transaction: that run is the job's last, though its exit
        // (the yield code) is not the job's outcome. A yield followed by a
        // cancel while queued ends it later, with no run of its own.
        Some(s)
            if state == JobState::Cancelled
                && s.state == "yielded"
                && s.finished_at.is_some()
                && s.finished_at == finished_at =>
        {
            (s.started_at, None, None)
        }
        Some(s)
            if matches!(state, JobState::Starting | JobState::Running | JobState::NeedsAttention)
                && !s
                    .state
                    .parse::<crate::domain::AttemptState>()
                    .is_ok_and(crate::domain::AttemptState::is_terminal) =>
        {
            (s.started_at, None, None)
        }
        _ => (None, None, None),
    }
}

pub fn status_view(
    conn: &Connection,
    paths: &Paths,
    admission_blocked: bool,
    live: Option<&Admission>,
    controlled: bool,
) -> Result<StatusView> {
    // As admission counts them: under controlled admission a job without
    // `--max-parallel-runs` limits no one.
    let leases = db::active_leases_with(conn, controlled)?;
    let scope = ViewScope::load(conn)?;
    let mut jobs = db::status_jobs(conn, 25)?
        .iter()
        .map(|job| job_view_in(conn, paths, &scope, job, false, live))
        .collect::<Result<Vec<_>>>()?;
    // Keep operational work ahead of recent terminal history. The machine
    // stream includes finished jobs for context, but a consumer inspecting the
    // first entry should not mistake that history for the active run.
    jobs.sort_by(status_job_order);
    Ok(StatusView {
        jobs,
        active_leases: leases.len() as u32,
        effective_limit: leases
            .iter()
            .map(|(_, lease)| lease.limit)
            .filter(|&limit| limit != u32::MAX)
            .min(),
        controlled,
        reservation: match &scope.reservation {
            Some((res, frontier, _)) => {
                let (window_open, cutoff) = match *frontier {
                    db::BackfillFrontier::OpenWindow => (true, None),
                    db::BackfillFrontier::Frozen(cutoff)
                    | db::BackfillFrontier::FreezePending(cutoff) => (false, Some(cutoff)),
                    db::BackfillFrontier::Unsupported(_) => (false, None),
                };
                Some(ReservationView {
                    protected_job: res.job_id,
                    backfill_window_open: window_open,
                    backfill_cutoff: cutoff,
                    created_at: res.created_at,
                    blocking_attempts: leases.iter().map(|(attempt, _)| *attempt).collect(),
                    consumed_bypasses: res.consumed.iter().copied().collect(),
                })
            }
            None => None,
        },
        admission_blocked,
        paused: scope.paused,
        controller: live.and_then(|live| live.view.clone()),
        telemetry: live.and_then(|live| live.telemetry.clone()),
    })
}

pub fn follow_tts_snapshot(conn: &Connection) -> Result<FollowTtsSnapshotView> {
    const MAX_INITIAL_RUNNING: usize = 5;

    let running_count = db::count_jobs_in_state(conn, JobState::Running)?;
    let additional_running_jobs = running_count.saturating_sub(MAX_INITIAL_RUNNING as u32);
    let running_jobs = db::bounded_job_names_in_state(
        conn,
        JobState::Running,
        TTS_NAME_LIMIT as u32,
        MAX_INITIAL_RUNNING as u32,
    )?
    .into_iter()
    .map(|(id, name)| FollowTtsJobView {
        id,
        name: tts_name(&name),
    })
    .collect();
    Ok(FollowTtsSnapshotView {
        running_jobs,
        additional_running_jobs,
        latest_event_id: db::latest_event_id(conn)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn attempt(state: &str, finished_at: Option<i64>) -> Option<db::AttemptSummary> {
        Some(db::AttemptSummary {
            state: state.into(),
            started_at: Some(100),
            exit_code: Some(3),
            term_signal: None,
            finished_at,
        })
    }

    #[test]
    fn a_job_shows_only_the_run_that_is_current_or_decided_it() {
        let ended = (Some(100), Some(3), None);
        let started = (Some(100), None, None);
        let none = (None, None, None);
        assert_eq!(latest_run(JobState::Failed, Some(900), attempt("failed", Some(900))), ended);
        assert_eq!(latest_run(JobState::Running, None, attempt("running", None)), started);
        // A retry is queued: the failed attempt is history.
        assert_eq!(latest_run(JobState::Queued, None, attempt("failed", Some(900))), none);
        // Cancelled while queued for a retry.
        assert_eq!(latest_run(JobState::Cancelled, Some(950), attempt("failed", Some(900))), none);
        // A pending cancel ended the job as the attempt yielded: its last run,
        // but the yield code is not the job's exit.
        assert_eq!(latest_run(JobState::Cancelled, Some(900), attempt("yielded", Some(900))), started);
        // Yielded, requeued, then cancelled while queued.
        assert_eq!(latest_run(JobState::Cancelled, Some(950), attempt("yielded", Some(900))), none);
    }
}
