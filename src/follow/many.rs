//! Following several jobs. A stream per job would spend a quarter-budgeted,
//! machine-wide resource on one observer, and a queue stream makes the
//! daemon rebuild the whole queue snapshot for every change. Instead the
//! follower reads the durable event log after a cursor, an indexed seek that
//! costs the same however large the queue is, so no lifecycle event is lost
//! to coalescing or a restart. Final outcomes come from `show`.

use std::collections::BTreeSet;
use std::io::Write;
use std::time::{Duration, Instant};

use anyhow::Result;
use serde_json::{Value, json};

use crate::cli_view::fmt_duration_ms;
use crate::client;
use crate::domain::JobId;
use crate::paths::Paths;
use crate::protocol::{EventView, JobView, Op, Reply};

use super::reconnect::{self, DaemonGone, Outage};
use super::{EventKind, one_line, output, terminal};

/// Quiet polls back off to this; activity snaps back to `POLL_MIN`.
const POLL_MIN: Duration = Duration::from_millis(250);
const POLL_MAX: Duration = Duration::from_secs(1);
const EVENT_PAGE: u32 = 1_000;

#[derive(Clone, Copy)]
pub(super) struct Many<'a> {
    pub paths: &'a Paths,
    pub jobs: &'a [JobId],
    pub events: &'a [String],
    pub any: bool,
    pub json: bool,
    pub reconnect_timeout: Duration,
}

impl Many<'_> {
    fn selects(&self, kind: EventKind) -> bool {
        self.events.iter().any(|event| event == kind.name())
    }
}

/// Exit status: with `any`, the first job to finish decides; otherwise 0 if
/// every job succeeded, else the first non-zero outcome in completion order.
pub(super) async fn follow(spec: Many<'_>) -> Result<i32> {
    let mut writer = output::EventWriter::stdout()?;
    let daemon = Daemon {
        paths: spec.paths,
        bound: spec.reconnect_timeout,
    };
    let mut state = State {
        pending: spec.jobs.iter().copied().collect(),
        total: spec.jobs.len(),
        completed: 0,
        first_failure: None,
    };

    // The head first: anything after it is read below, so a job that changes
    // between the head and its `show` is not missed. Every job is looked up
    // before anything is printed, so an unknown ID fails cleanly.
    let Reply::FollowTtsSnapshot(head) = daemon.request(Op::FollowTtsSnapshot).await? else {
        return Err(client::unexpected("follow_tts_snapshot"));
    };
    let mut cursor = head.latest_event_id;
    let mut initial = Vec::with_capacity(spec.jobs.len());
    for &id in spec.jobs {
        initial.push(daemon.show(id).await?);
    }
    for job in &initial {
        if terminal(job) {
            if let Some(code) = state.finish(&mut writer, job, spec).await? {
                return Ok(code);
            }
        } else if spec.selects(EventKind::Attention)
            && let Some(attempt) = job.attempts.last()
            && matches!(attempt.state.as_str(), "orphaned" | "quarantined")
        {
            emit(
                &mut writer,
                spec,
                EventKind::Attention,
                job.id,
                Some(attempt.number),
                Some("operator recovery required"),
            )
            .await?;
        }
    }
    if state.pending.is_empty() {
        return Ok(state.exit_code());
    }

    let mut poll = POLL_MIN;
    loop {
        tokio::time::sleep(poll).await;
        // Jobs in the order their events arrived, so outcomes are reported
        // (and `--any` decided) in completion order.
        let mut touched: Vec<JobId> = Vec::new();
        loop {
            let op = Op::Events { after: cursor, limit: EVENT_PAGE };
            let Reply::Events { events } = daemon.request(op).await? else {
                return Err(client::unexpected("events"));
            };
            let full = events.len() as u32 == EVENT_PAGE;
            for event in &events {
                cursor = cursor.max(event.id);
                let Some(job) = event.job.filter(|job| state.pending.contains(job)) else {
                    continue;
                };
                if !touched.contains(&job) {
                    touched.push(job);
                }
                if let Some(kind) = lifecycle(event)
                    && spec.selects(kind)
                {
                    emit(&mut writer, spec, kind, job, event.attempt_number, None).await?;
                }
            }
            if !full {
                break;
            }
        }
        poll = if touched.is_empty() {
            (poll * 2).min(POLL_MAX)
        } else {
            POLL_MIN
        };
        for id in touched {
            let job = daemon.show(id).await?;
            if terminal(&job)
                && let Some(code) = state.finish(&mut writer, &job, spec).await?
            {
                return Ok(code);
            }
        }
        if state.pending.is_empty() {
            return Ok(state.exit_code());
        }
    }
}

fn lifecycle(event: &EventView) -> Option<EventKind> {
    Some(match event.event_type.as_str() {
        "attempt_running" => EventKind::Started,
        "retry_scheduled" => EventKind::Retry,
        "job_yielded" => EventKind::Yielded,
        "attempt_orphaned" | "attempt_quarantined" => EventKind::Attention,
        _ => return None,
    })
}

struct State {
    pending: BTreeSet<JobId>,
    total: usize,
    completed: usize,
    first_failure: Option<i32>,
}

impl State {
    /// Reports a terminal job once; `Some` when following should stop.
    async fn finish(
        &mut self,
        writer: &mut output::EventWriter,
        job: &JobView,
        spec: Many<'_>,
    ) -> Result<Option<i32>> {
        if !self.pending.remove(&job.id) {
            return Ok(None);
        }
        self.completed += 1;
        let code = emit_finish(writer, job, self.completed, self.total, spec.json).await?;
        if code != 0 {
            self.first_failure.get_or_insert(code);
        }
        Ok(if spec.any {
            Some(code)
        } else {
            self.pending.is_empty().then(|| self.exit_code())
        })
    }

    fn exit_code(&self) -> i32 {
        self.first_failure.unwrap_or(0)
    }
}

async fn emit(
    writer: &mut output::EventWriter,
    spec: Many<'_>,
    kind: EventKind,
    job: JobId,
    attempt: Option<i64>,
    message: Option<&str>,
) -> Result<()> {
    let mut line = Vec::new();
    if spec.json {
        let mut payload = json!({"event": kind.name(), "job": job, "attempt": attempt});
        if let Some(message) = message {
            payload["message"] = json!(message);
        }
        serde_json::to_writer(&mut line, &payload)?;
    } else {
        write!(line, "job {job} {}", kind.name())?;
        if let Some(attempt) = attempt {
            write!(line, " attempt {attempt}")?;
        }
        if let Some(message) = message {
            write!(line, ": {message}")?;
        }
    }
    writeln!(line)?;
    writer.write_all(&line).await?;
    Ok(())
}

async fn emit_finish(
    writer: &mut output::EventWriter,
    job: &JobView,
    completed: usize,
    total: usize,
    json_mode: bool,
) -> Result<i32> {
    // As for one job: a cancellation queued for retry must not inherit the
    // previous attempt's failure.
    let attempt = job.attempts.last().filter(|attempt| attempt.state == job.state);
    let code = crate::cli::outcome_exit_code(
        job.state == "succeeded",
        attempt.and_then(|a| a.exit_code).or(job.exit_code),
        attempt.and_then(|a| a.term_signal).or(job.term_signal),
    );
    let reason = job
        .state_reason
        .as_deref()
        .or(attempt.and_then(|a| a.message.as_deref()));
    let duration_ms = match (job.started_at, job.finished_at) {
        (Some(s), Some(f)) if f >= s => Some((f - s) as u64),
        _ => None,
    };
    let name = one_line(&job.name, 80);
    let mut out = Vec::new();
    if json_mode {
        let mut payload = json!({
            "event": "finished",
            "job": job.id,
            "name": name,
            "state": job.state,
            "exitCode": code,
            "completed": completed,
            "total": total,
        });
        if let Some(ms) = duration_ms {
            payload["durationMs"] = json!(ms);
        }
        if let Some(reason) = reason {
            payload["message"] = Value::String(one_line(reason, 240));
        }
        serde_json::to_writer(&mut out, &payload)?;
    } else {
        write!(out, "job {} [{name}] finished {} (exit {code})", job.id, job.state)?;
        if let Some(ms) = duration_ms {
            write!(out, " in {}", fmt_duration_ms(ms))?;
        }
        if let Some(reason) = reason {
            write!(out, ": {}", one_line(reason, 240))?;
        }
        write!(out, " [{completed}/{total}]")?;
    }
    writeln!(out)?;
    writer.write_all(&out).await?;
    Ok(code)
}

/// Requests that ride out a daemon restart for the reconnect bound, like the
/// single-job subscription, and stay cancellable throughout.
struct Daemon<'a> {
    paths: &'a Paths,
    bound: Duration,
}

impl Daemon<'_> {
    async fn show(&self, job: JobId) -> Result<JobView> {
        match self.request(Op::Show { job }).await? {
            Reply::Job { job } => Ok(job),
            _ => Err(client::unexpected("job")),
        }
    }

    async fn request(&self, op: Op) -> Result<Reply> {
        let mut outage: Option<Outage> = None;
        loop {
            let error = match client::request_async(self.paths, op.clone()).await {
                Ok(reply) => {
                    if outage.is_some_and(|outage| outage.announced) {
                        output::diagnostic("[mlq] reconnected to mlqd\n").await;
                    }
                    return Ok(reply);
                }
                Err(error) if reconnect::transient(&error) => error,
                Err(error) => return Err(error.into()),
            };
            let now = Instant::now();
            let outage = outage.get_or_insert_with(|| Outage::new(now, self.bound));
            let Some(delay) = outage.next_delay(now) else {
                return Err(DaemonGone::new(now.duration_since(outage.started), error).into());
            };
            if !outage.announced {
                outage.announced = true;
                output::diagnostic(&format!(
                    "[mlq] {error}; reconnecting for up to {}\n",
                    humantime::format_duration(self.bound)
                ))
                .await;
            }
            tokio::time::sleep(delay).await;
        }
    }
}
