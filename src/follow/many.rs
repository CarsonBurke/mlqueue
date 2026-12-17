//! Following several jobs over one queue subscription. A per-job stream each
//! would spend a quarter-budgeted, machine-wide resource on one observer, so
//! the queue stream only wakes the follower; lifecycle events come from the
//! durable event log, read after a cursor, so none is lost to coalescing or a
//! daemon restart. Final outcomes come from `show`.

use std::collections::BTreeSet;
use std::io::Write;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use serde_json::{Value, json};
use tokio::sync::Notify;

use crate::cli_view::fmt_duration_ms;
use crate::client::{self, ClientError};
use crate::domain::JobId;
use crate::paths::Paths;
use crate::protocol::{self, EventView, JobView, Op, Reply, Request, Response};

use super::reconnect::{self, DaemonGone, Outage};
use super::{EventKind, one_line, output, terminal};

/// Snapshots are only wake-ups; this bounds the cost of a missed one (a
/// change that left the queue snapshot byte-identical).
const SAFETY_POLL: Duration = Duration::from_secs(30);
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

/// Exit status: with `any`, the first job to finish decides; otherwise 0 if
/// every job succeeded, else the first non-zero outcome in completion order.
pub(super) async fn follow(spec: Many<'_>) -> Result<i32> {
    let mut writer = output::EventWriter::stdout()?;
    let mut state = State {
        pending: spec.jobs.iter().copied().collect(),
        total: spec.jobs.len(),
        completed: 0,
        first_failure: None,
    };
    let daemon = Daemon::new(spec.paths, spec.reconnect_timeout);

    // The head first: anything that happens after it is replayed below, so a
    // job that changes between the head and its `show` is not missed.
    let Reply::FollowTtsSnapshot(head) = daemon.request(Op::FollowTtsSnapshot).await? else {
        return Err(client::unexpected("follow_tts_snapshot"));
    };
    let mut cursor = head.latest_event_id;
    for &id in spec.jobs {
        let job = daemon.show(id).await?;
        if terminal(&job) {
            if let Some(code) = state.finish(&mut writer, &job, spec).await? {
                return Ok(code);
            }
        } else if spec.selects(EventKind::Attention)
            && job
                .attempts
                .last()
                .is_some_and(|a| matches!(a.state.as_str(), "orphaned" | "quarantined"))
        {
            let attempt = job.attempts.last().map(|a| a.number);
            emit(&mut writer, spec.json, EventKind::Attention, id, attempt, Some("operator recovery required")).await?;
        }
    }
    if state.pending.is_empty() {
        return Ok(state.exit_code());
    }

    let wake = Arc::new(Notify::new());
    let (gone_tx, mut gone_rx) = tokio::sync::oneshot::channel();
    let watcher = tokio::spawn(watch_queue(
        spec.paths.clone(),
        spec.reconnect_timeout,
        Arc::clone(&wake),
        gone_tx,
    ));
    let _abort = AbortOnDrop(watcher);
    loop {
        tokio::select! {
            biased;
            gone = &mut gone_rx => {
                return Err(gone.unwrap_or_else(|_| anyhow::anyhow!("queue watcher stopped")));
            }
            () = wake.notified() => {}
            () = tokio::time::sleep(SAFETY_POLL) => {}
        }
        let mut touched = BTreeSet::new();
        loop {
            let Reply::Events { events } = daemon.request(Op::Events { after: cursor, limit: EVENT_PAGE }).await? else {
                return Err(client::unexpected("events"));
            };
            let full = events.len() as u32 == EVENT_PAGE;
            for event in &events {
                cursor = cursor.max(event.id);
                let Some(job) = event.job.filter(|job| state.pending.contains(job)) else {
                    continue;
                };
                touched.insert(job);
                if let Some(kind) = lifecycle(event)
                    && spec.selects(kind)
                {
                    emit(&mut writer, spec.json, kind, job, event.attempt_number, None).await?;
                }
            }
            if !full {
                break;
            }
        }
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

impl Many<'_> {
    fn selects(&self, kind: EventKind) -> bool {
        self.events.iter().any(|event| event == kind.name())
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
        Ok((spec.any || self.pending.is_empty()).then(|| if spec.any { code } else { self.exit_code() }))
    }

    fn exit_code(&self) -> i32 {
        self.first_failure.unwrap_or(0)
    }
}

async fn emit(
    writer: &mut output::EventWriter,
    json_mode: bool,
    kind: EventKind,
    job: JobId,
    attempt: Option<i64>,
    message: Option<&str>,
) -> Result<()> {
    let mut line = Vec::new();
    if json_mode {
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

/// Request/response calls that ride out a daemon restart for the reconnect
/// bound, like the single-job subscription.
struct Daemon<'a> {
    paths: &'a Paths,
    bound: Duration,
}

impl<'a> Daemon<'a> {
    fn new(paths: &'a Paths, bound: Duration) -> Self {
        Self { paths, bound }
    }

    async fn show(&self, job: JobId) -> Result<JobView> {
        match self.request(Op::Show { job }).await? {
            Reply::Job { job } => Ok(job),
            _ => Err(client::unexpected("job")),
        }
    }

    async fn request(&self, op: Op) -> Result<Reply> {
        let mut outage: Option<Outage> = None;
        loop {
            let paths = self.paths.clone();
            let attempt = op.clone();
            let result = tokio::task::spawn_blocking(move || client::request(&paths, attempt, None))
                .await
                .map_err(|err| anyhow::anyhow!("request task failed: {err}"))?;
            let error = match result {
                Ok(reply) => return Ok(reply),
                Err(error) if reconnect::transient(&error) => error,
                Err(error) => return Err(error.into()),
            };
            let now = Instant::now();
            let outage = outage.get_or_insert_with(|| Outage::new(now, self.bound));
            match outage.next_delay(now) {
                Some(delay) => tokio::time::sleep(delay).await,
                None => return Err(DaemonGone::new(now.duration_since(outage.started), error).into()),
            }
        }
    }
}

/// Holds one queue subscription open and pings `wake` on every snapshot,
/// reconnecting through restarts. Reports through `gone` once the daemon
/// stays unreachable past `bound`, or on a non-transient error.
async fn watch_queue(
    paths: Paths,
    bound: Duration,
    wake: Arc<Notify>,
    gone: tokio::sync::oneshot::Sender<anyhow::Error>,
) {
    let mut outage: Option<Outage> = None;
    loop {
        let error = match subscribe_once(&paths, &wake, &mut outage).await {
            Ok(never) => match never {},
            Err(error) if reconnect::transient(&error) => error,
            Err(error) => {
                let _ = gone.send(error.into());
                return;
            }
        };
        // A reconnect may have missed changes: have the follower catch up.
        wake.notify_one();
        let now = Instant::now();
        let current = outage.get_or_insert_with(|| Outage::new(now, bound));
        match current.next_delay(now) {
            Some(delay) => tokio::time::sleep(delay).await,
            None => {
                let _ = gone.send(DaemonGone::new(now.duration_since(current.started), error).into());
                return;
            }
        }
    }
}

enum Never {}

async fn subscribe_once(
    paths: &Paths,
    wake: &Notify,
    outage: &mut Option<Outage>,
) -> Result<Never, ClientError> {
    let unavailable = |source| ClientError::Unavailable {
        socket: paths.socket().display().to_string(),
        source,
    };
    let request = Request {
        protocol_version: protocol::PROTOCOL_VERSION,
        request_id: uuid::Uuid::new_v4().to_string(),
        idempotency_key: None,
        op: Op::Subscribe,
    };
    let bytes = serde_json::to_vec(&request).expect("subscribe request serializes");
    let mut stream = tokio::net::UnixStream::connect(paths.socket())
        .await
        .map_err(unavailable)?;
    protocol::write_frame(&mut stream, &bytes, protocol::DEFAULT_MAX_FRAME_BYTES)
        .await
        .map_err(unavailable)?;
    loop {
        let frame = protocol::read_frame(&mut stream, protocol::DEFAULT_MAX_FRAME_BYTES)
            .await
            .and_then(|frame| {
                frame.ok_or_else(|| {
                    std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "daemon closed queue subscription")
                })
            })
            .map_err(unavailable)?;
        let response: Response = serde_json::from_slice(&frame).map_err(|err| {
            ClientError::Other(anyhow::anyhow!("daemon sent invalid JSON: {err}"))
        })?;
        if let Some(error) = response.error {
            return Err(ClientError::Daemon(error));
        }
        if !matches!(response.reply, Some(Reply::Status(_))) {
            return Err(ClientError::Other(client::unexpected("status")));
        }
        *outage = None;
        wake.notify_one();
    }
}

struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}
