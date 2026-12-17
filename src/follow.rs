//! Quiet, job-scoped subscriptions. Local checks and notification hooks are opt-in.

use std::io::Write;
use std::path::PathBuf;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use clap::{Args, ValueEnum};
use serde_json::{Value, json};

use crate::cli_view::{JobSpec, expand_job_specs, fmt_duration_ms};
use crate::domain::{JobId, JobState};
use crate::follow_checks::{self, CheckRunner, FollowConfig, HookConfig};
use crate::paths::Paths;
use crate::protocol::JobView;

mod output;
mod reconnect;

pub(crate) use reconnect::DAEMON_GONE_EXIT_CODE;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(crate) enum EventKind {
    Started,
    Warning,
    Retry,
    /// The command yielded and the job is queued (or held) again.
    Yielded,
    Attention,
    Finished,
}

impl EventKind {
    fn name(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Warning => "warning",
            Self::Retry => "retry",
            Self::Yielded => "yielded",
            Self::Attention => "attention",
            Self::Finished => "finished",
        }
    }
}

#[derive(Args)]
pub(crate) struct FollowArgs {
    /// One or more job IDs, comma lists, or ranges (e.g. 42, 42,43, 42-45).
    #[arg(required = true)]
    pub jobs: Vec<JobSpec>,
    /// With multiple jobs, exit as soon as any one job reaches a terminal state.
    #[arg(long)]
    pub any: bool,
    /// Opt into intermediate events (comma-separated). Final outcome is always included.
    #[arg(long, value_enum, value_delimiter = ',')]
    events: Option<Vec<EventKind>>,
    /// Explicit TOML configuration; no configuration is discovered automatically.
    #[arg(long)]
    config: Option<PathBuf>,
    /// Override configured events: no intermediate output, checks, or intermediate hooks.
    #[arg(long)]
    only_finish: bool,
    /// Disable all configured notification commands, including the finish hook.
    #[arg(long)]
    no_hooks: bool,
    /// Disable all configured checks.
    #[arg(long)]
    no_checks: bool,
    /// Stop following after this long and exit 124; never cancel the job.
    #[arg(long, default_value = "55m", value_parser = humantime::parse_duration)]
    pub timeout: Duration,
    /// Keep reconnecting this long when mlqd is unreachable (e.g. while it
    /// restarts), then exit 200. Jobs keep running without the daemon.
    #[arg(long, default_value = "5m", value_parser = humantime::parse_duration)]
    pub reconnect_timeout: Duration,
    /// Emit compact NDJSON events instead of one-line text.
    #[arg(long)]
    pub json: bool,
}

impl FollowArgs {
    pub(crate) fn for_single(job: JobId, json: bool) -> Self {
        Self {
            jobs: vec![JobSpec(vec![job])],
            any: false,
            events: None,
            config: None,
            only_finish: false,
            no_hooks: false,
            no_checks: false,
            timeout: Duration::from_secs(55 * 60),
            reconnect_timeout: Duration::from_secs(5 * 60),
            json,
        }
    }

    fn configure(&self) -> Result<FollowConfig> {
        let mut config = match &self.config {
            Some(path) => follow_checks::load(path)?,
            None => FollowConfig::default(),
        };
        if self.only_finish {
            config.events = Some(vec!["finished".into()]);
        } else if let Some(events) = &self.events {
            config.events = Some(events.iter().map(|event| event.name().to_owned()).collect());
        }
        let events = config.events.get_or_insert_with(Vec::new);
        if !events.iter().any(|event| event == "finished") {
            events.push("finished".into());
        }
        if self.no_checks || !events.iter().any(|event| event == "warning") {
            config.checks.clear();
        }
        if self.no_hooks {
            config.hooks.clear();
        }
        config.validate()?;
        Ok(config)
    }
}

pub(crate) fn run(paths: &Paths, args: FollowArgs) -> Result<i32> {
    let job_ids = expand_job_specs(&args.jobs);
    if job_ids.is_empty() {
        bail!("at least one job ID is required");
    }
    if job_ids.len() > 1 && args.config.is_some() {
        bail!("--config is only supported when following a single job");
    }
    let config = args.configure()?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        // Default signal termination skips Rust destructors. Handle it here so
        // cancelling the observer also cancels its subprocess groups.
        let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
        let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        // mlq normally restores SIGPIPE's default disposition. A follower owns
        // subprocess groups, so a closed output pipe must run cleanup too.
        let mut pipe = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::pipe())?;
        let following = async {
            // The deadline includes printing the outcome; explicitly selected
            // finish hooks may complete after it has been delivered.
            let deadline = Instant::now()
                .checked_add(args.timeout)
                .ok_or_else(|| anyhow::anyhow!("follow timeout is too large"))?;
            if job_ids.len() == 1 {
                let job_id = job_ids[0];
                let watching = async {
                    let (job, mut output) = follow(paths, job_id, &args, config).await?;
                    let (code, event) = finish(&mut output, job).await?;
                    Ok::<_, anyhow::Error>((code, event, output))
                };
                let (code, event, mut output) = match tokio::time::timeout_at(deadline.into(), watching).await {
                    Ok(Err(error)) if error.is::<reconnect::DaemonGone>() => {
                        output::diagnostic(&format!("[mlq] {error}\n")).await;
                        return Ok(DAEMON_GONE_EXIT_CODE);
                    }
                    Ok(result) => result?,
                    Err(_) => {
                        output::diagnostic(&format!("follow timed out after {} minutes\n", args.timeout.as_secs_f64() / 60.0)).await;
                        return Ok::<i32, anyhow::Error>(124);
                    }
                };
                if let Some(hooks) = &mut output.hooks {
                    hooks.finish(&event).await;
                }
                Ok(code)
            } else {
                let watching = follow_many(paths, &job_ids, &args, config);
                match tokio::time::timeout_at(deadline.into(), watching).await {
                    Ok(Err(error)) if error.is::<reconnect::DaemonGone>() => {
                        output::diagnostic(&format!("[mlq] {error}\n")).await;
                        Ok(DAEMON_GONE_EXIT_CODE)
                    }
                    Ok(result) => result,
                    Err(_) => {
                        output::diagnostic(&format!("follow timed out after {} minutes\n", args.timeout.as_secs_f64() / 60.0)).await;
                        Ok(124)
                    }
                }
            }
        };
        tokio::select! {
            biased;
            _ = interrupt.recv() => Ok(130),
            _ = terminate.recv() => Ok(143),
            _ = pipe.recv() => Ok(141),
            result = following => match result {
                Err(error) if error.chain().any(|cause| cause.downcast_ref::<std::io::Error>()
                    .is_some_and(|error| error.kind() == std::io::ErrorKind::BrokenPipe)) => Ok(141),
                result => result,
            },
        }
    })
}

const DIRECT_MULTI_SUBSCRIPTION_LIMIT: usize = 8;

async fn follow_many(
    paths: &Paths,
    job_ids: &[JobId],
    args: &FollowArgs,
    config: FollowConfig,
) -> Result<i32> {
    if job_ids.len() > DIRECT_MULTI_SUBSCRIPTION_LIMIT {
        return follow_many_multiplexed(paths, job_ids, args).await;
    }

    let mut writer = output::EventWriter::stdout()?;
    let selected_events = config.events.unwrap_or_default();
    let total = job_ids.len();
    let (ev_tx, mut ev_rx) = tokio::sync::mpsc::channel::<Vec<u8>>(32);
    let mut join_set = tokio::task::JoinSet::new();

    for &job_id in job_ids {
        let paths = paths.clone();
        let reconnect_timeout = args.reconnect_timeout;
        let selected = selected_events.clone();
        let json_mode = args.json;
        let ev_tx = ev_tx.clone();
        join_set.spawn(async move {
            let mut subscription = reconnect::Subscription::new(&paths, job_id, reconnect_timeout);
            let mut initial = true;
            loop {
                let update = subscription.next().await?;
                for event in &update.events {
                    let kind = match event.event_type.as_str() {
                        "attempt_running" => EventKind::Started,
                        "retry_scheduled" => EventKind::Retry,
                        "job_yielded" => EventKind::Yielded,
                        "attempt_orphaned" | "attempt_quarantined" => EventKind::Attention,
                        _ => continue,
                    };
                    if selected.iter().any(|e| e == kind.name()) {
                        let mut line = Vec::new();
                        if json_mode {
                            serde_json::to_writer(
                                &mut line,
                                &json!({
                                    "event": kind.name(),
                                    "job": job_id,
                                    "attempt": event.attempt_number,
                                    "eventId": event.id,
                                }),
                            )?;
                            writeln!(line)?;
                        } else {
                            write!(line, "job {job_id} {}", kind.name())?;
                            if let Some(attempt) = event.attempt_number {
                                write!(line, " attempt {attempt}")?;
                            }
                            writeln!(line)?;
                        }
                        let _ = ev_tx.send(line).await;
                    }
                }
                let attempt = update.job.attempts.last();
                if initial
                    && selected.iter().any(|e| e == EventKind::Attention.name())
                    && attempt.is_some_and(|a| matches!(a.state.as_str(), "orphaned" | "quarantined"))
                {
                    let mut line = Vec::new();
                    if json_mode {
                        serde_json::to_writer(
                            &mut line,
                            &json!({
                                "event": "attention",
                                "job": job_id,
                                "attempt": attempt.map(|a| a.number),
                                "message": "operator recovery required",
                            }),
                        )?;
                        writeln!(line)?;
                    } else {
                        writeln!(line, "job {job_id} attention: operator recovery required")?;
                    }
                    let _ = ev_tx.send(line).await;
                }
                initial = false;
                if !update.has_more && terminal(&update.job) {
                    return Ok::<_, anyhow::Error>(update.job);
                }
            }
        });
    }
    drop(ev_tx);

    let mut completed = 0usize;
    let mut first_nonzero: Option<i32> = None;
    loop {
        tokio::select! {
            biased;
            Some(line) = ev_rx.recv() => {
                writer.write_all(&line).await?;
            }
            joined = join_set.join_next() => {
                let Some(joined) = joined else {
                    break;
                };
                let job = joined.map_err(|err| anyhow::anyhow!("follow task panicked: {err}"))??;
                completed += 1;
                let code = emit_many_finish(&mut writer, &job, completed, total, args.json).await?;
                if code != 0 && first_nonzero.is_none() {
                    first_nonzero = Some(code);
                }
                if args.any {
                    join_set.abort_all();
                    return Ok(code);
                }
            }
        }
    }
    Ok(first_nonzero.unwrap_or(0))
}

/// Large multi-job follow (>8 jobs): uses a single `Op::Subscribe` stream so
/// watching a big sweep never exhausts `mlqd`'s subscription slots.
async fn follow_many_multiplexed(
    paths: &Paths,
    job_ids: &[JobId],
    args: &FollowArgs,
) -> Result<i32> {
    use std::collections::{BTreeSet, HashSet};
    use crate::protocol::{self, Op, Reply, Request, Response};

    let mut writer = output::EventWriter::stdout()?;
    let total = job_ids.len();
    let mut pending: BTreeSet<JobId> = job_ids.iter().copied().collect();
    let mut completed = 0usize;
    let mut first_nonzero: Option<i32> = None;

    // Fetch a single job via Show on the blocking pool.
    let fetch_job = |paths: Paths, id: JobId| async move {
        tokio::task::spawn_blocking(move || crate::client::request(&paths, Op::Show { job: id }, None))
            .await
            .map_err(|err| anyhow::anyhow!("show task panicked: {err}"))?
            .map_err(|err| anyhow::anyhow!("{err}"))
    };

    // Initial check: immediately report already-terminal jobs and fail fast on missing IDs.
    for &id in job_ids {
        let Reply::Job { job } = fetch_job(paths.clone(), id).await? else {
            anyhow::bail!("unexpected daemon reply for job {id}");
        };
        if terminal(&job) {
            pending.remove(&id);
            completed += 1;
            let code = emit_many_finish(&mut writer, &job, completed, total, args.json).await?;
            if code != 0 && first_nonzero.is_none() {
                first_nonzero = Some(code);
            }
            if args.any {
                return Ok(code);
            }
        }
    }
    if pending.is_empty() {
        return Ok(first_nonzero.unwrap_or(0));
    }

    let mut disconnected_since: Option<Instant> = None;
    loop {
        let connected = async {
            let mut stream = tokio::net::UnixStream::connect(paths.socket()).await?;
            let req = Request {
                protocol_version: protocol::PROTOCOL_VERSION,
                request_id: uuid::Uuid::new_v4().to_string(),
                idempotency_key: None,
                op: Op::Subscribe,
            };
            let bytes = serde_json::to_vec(&req)?;
            protocol::write_frame(&mut stream, &bytes, protocol::DEFAULT_MAX_FRAME_BYTES).await?;
            Ok::<_, anyhow::Error>(stream)
        }
        .await;

        let mut stream = match connected {
            Ok(stream) => {
                disconnected_since = None;
                stream
            }
            Err(_) => {
                let since = *disconnected_since.get_or_insert_with(Instant::now);
                if since.elapsed() >= args.reconnect_timeout {
                    output::diagnostic("[mlq] daemon unreachable past reconnect timeout\n").await;
                    return Ok(DAEMON_GONE_EXIT_CODE);
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
                continue;
            }
        };

        while let Ok(Some(frame)) =
            protocol::read_frame(&mut stream, protocol::DEFAULT_MAX_FRAME_BYTES).await
        {
            let response: Response = match serde_json::from_slice(&frame) {
                Ok(resp) => resp,
                Err(_) => break,
            };
            let Some(Reply::Status(status)) = response.reply else {
                if let Some(err) = response.error {
                    anyhow::bail!("{}: {}", err.code, err.message);
                }
                break;
            };
            let active_ids: HashSet<JobId> = status
                .jobs
                .iter()
                .filter(|j| j.finished_at.is_none())
                .map(|j| j.id)
                .collect();
            let newly_done: Vec<JobId> = pending
                .iter()
                .copied()
                .filter(|id| !active_ids.contains(id))
                .collect();
            for id in newly_done {
                let Reply::Job { job } = fetch_job(paths.clone(), id).await? else {
                    continue;
                };
                if !terminal(&job) {
                    continue;
                }
                pending.remove(&id);
                completed += 1;
                let code = emit_many_finish(&mut writer, &job, completed, total, args.json).await?;
                if code != 0 && first_nonzero.is_none() {
                    first_nonzero = Some(code);
                }
                if args.any {
                    return Ok(code);
                }
            }
            if pending.is_empty() {
                return Ok(first_nonzero.unwrap_or(0));
            }
        }
        // Stream ended (e.g. daemon restart): loop and reconnect.
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn emit_many_finish(
    writer: &mut output::EventWriter,
    job: &JobView,
    completed: usize,
    total: usize,
    json_mode: bool,
) -> Result<i32> {
    let attempt = job
        .attempts
        .last()
        .filter(|attempt| attempt.state == job.state);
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
    let mut out = Vec::new();
    if json_mode {
        let mut payload = json!({
            "event": "finished",
            "job": job.id,
            "name": job.name,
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
        writeln!(out)?;
    } else {
        write!(
            out,
            "job {} [{}] finished {} (exit {})",
            job.id, job.name, job.state, code
        )?;
        if let Some(ms) = duration_ms {
            write!(out, " in {}", fmt_duration_ms(ms))?;
        }
        if let Some(reason) = reason {
            write!(out, ": {}", one_line(reason, 240))?;
        }
        writeln!(out, " [{completed}/{total}]")?;
    }
    writer.write_all(&out).await?;
    Ok(code)
}

async fn follow(
    paths: &Paths,
    job_id: JobId,
    args: &FollowArgs,
    config: FollowConfig,
) -> Result<(JobView, Output)> {
    let mut subscription = reconnect::Subscription::new(paths, job_id, args.reconnect_timeout);
    let mut checks = CheckRunner::new(config.checks);
    let mut output = Output {
        writer: output::EventWriter::stdout()?,
        json: args.json,
        events: config.events.unwrap_or_default(),
        hooks: HookWorker::new(config.hooks),
        suppressed_hooks: 0,
        warnings: WarningBudget::default(),
    };
    let mut previous_attempt = None;
    let mut initial = true;
    let mut update = subscription.next().await?;
    loop {
        let attempt = update.job.attempts.last();
        let attempt_id = attempt.map(|attempt| attempt.id);
        if attempt_id != previous_attempt {
            checks.reset_attempt();
            previous_attempt = attempt_id;
        }
        for event in &update.events {
            let kind = match event.event_type.as_str() {
                "attempt_running" => EventKind::Started,
                "retry_scheduled" => EventKind::Retry,
                "job_yielded" => EventKind::Yielded,
                "attempt_orphaned" | "attempt_quarantined" => EventKind::Attention,
                // Final output comes from the snapshot, once the event backlog is drained.
                _ => continue,
            };
            if !output.selected(kind) {
                continue;
            }
            output
                .emit(
                    kind,
                    &json!({
                        "event": kind.name(), "job": job_id, "attempt": event.attempt_number,
                        "eventId": event.id,
                    }),
                )
                .await?;
        }
        if initial
            && output.selected(EventKind::Attention)
            && attempt.is_some_and(|a| matches!(a.state.as_str(), "orphaned" | "quarantined"))
        {
            output
                .emit(
                    EventKind::Attention,
                    &json!({
                        "event": "attention", "job": job_id, "attempt": attempt.map(|a| a.number),
                        "message": "operator recovery required",
                    }),
                )
                .await?;
        }
        initial = false;
        if !update.has_more && terminal(&update.job) {
            return Ok((update.job, output));
        }
        // A partially received frame must survive timer ticks. Dropping next() in
        // a select loop would lose read_exact's partially consumed frame bytes.
        let next = subscription.next();
        tokio::pin!(next);
        update = loop {
            let due = if update.job.state == "running" && !update.has_more {
                checks.next_deadline()
            } else {
                None
            };
            tokio::select! {
                biased;
                received = &mut next => break received?,
                _ = sleep_until(due) => {
                    let context = check_context(&update.job);
                    // A transition preempts checks, so a slow checker cannot delay
                    // completion or report findings against an obsolete attempt.
                    let findings = tokio::select! {
                        biased;
                        received = &mut next => break received?,
                        findings = checks.run_due(&context) => findings,
                    };
                    let (accepted, suppressed) = output.warnings.admit(findings.len(), Instant::now());
                    if accepted != 0 {
                        let findings = findings.into_iter().take(accepted).map(|mut finding| {
                            finding.message = one_line(&finding.message, 240);
                            finding
                        }).collect::<Vec<_>>();
                        output.emit(EventKind::Warning, &json!({
                            "event": "warning", "job": job_id,
                            "attempt": update.job.attempts.last().map(|a| a.number),
                            "findings": findings,
                            "suppressed": suppressed,
                        })).await?;
                    }
                }
            }
        };
    }
}

fn terminal(job: &JobView) -> bool {
    job.state
        .parse::<JobState>()
        .is_ok_and(JobState::is_terminal)
}

async fn sleep_until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
        None => std::future::pending().await,
    }
}

fn check_context(job: &JobView) -> Value {
    let attempt = job.attempts.last();
    json!({
        "job": job.id, "state": job.state, "cwd": job.cwd,
        "attempt": attempt.map(|a| a.number), "logDir": attempt.map(|a| &a.log_dir),
    })
}

async fn finish(output: &mut Output, job: JobView) -> Result<(i32, Value)> {
    // Cancellation while queued for a retry must not inherit the previous
    // attempt's failure code or signal.
    let attempt = job
        .attempts
        .last()
        .filter(|attempt| attempt.state == job.state);
    let code = crate::cli::outcome_exit_code(
        job.state == "succeeded",
        attempt.and_then(|a| a.exit_code),
        attempt.and_then(|a| a.term_signal),
    );
    let reason = job
        .state_reason
        .as_deref()
        .or(attempt.and_then(|a| a.message.as_deref()));
    let mut event =
        json!({"event": "finished", "job": job.id, "state": job.state, "exitCode": code});
    if let Some(reason) = reason {
        event["message"] = Value::String(one_line(reason, 240));
    }
    if output.warnings.suppressed != 0 {
        event["suppressedWarnings"] = json!(output.warnings.suppressed);
    }
    if output.suppressed_hooks != 0 {
        event["suppressedHooks"] = json!(output.suppressed_hooks);
    }
    output.emit(EventKind::Finished, &event).await?;
    Ok((code, event))
}

struct Output {
    writer: output::EventWriter,
    json: bool,
    events: Vec<String>,
    hooks: Option<HookWorker>,
    suppressed_hooks: u64,
    warnings: WarningBudget,
}

impl Output {
    fn selected(&self, kind: EventKind) -> bool {
        self.events.iter().any(|event| event == kind.name())
    }

    async fn emit(&mut self, kind: EventKind, payload: &Value) -> Result<()> {
        if !self.selected(kind) {
            return Ok(());
        }
        {
            let mut out = Vec::new();
            if self.json {
                serde_json::to_writer(&mut out, payload)?;
                writeln!(out)?;
            } else {
                write!(out, "job {} {}", payload["job"], kind.name())?;
                if let Some(state) = payload["state"].as_str() {
                    write!(out, " {state} (exit {})", payload["exitCode"])?;
                } else if let Some(attempt) = payload["attempt"].as_i64() {
                    write!(out, " attempt {attempt}")?;
                }
                if let Some(message) = payload["message"].as_str() {
                    write!(out, ": {}", one_line(message, 240))?;
                }
                if let Some(findings) = payload["findings"].as_array() {
                    for finding in findings {
                        write!(
                            out,
                            "; {}: {}",
                            one_line(finding["key"].as_str().unwrap_or("check"), 80),
                            one_line(finding["message"].as_str().unwrap_or(""), 240)
                        )?;
                    }
                }
                if let Some(count) = payload["suppressedWarnings"].as_u64() {
                    write!(out, "; {count} warnings suppressed")?;
                }
                if let Some(count) = payload["suppressedHooks"].as_u64() {
                    write!(out, "; {count} hook deliveries suppressed")?;
                }
                writeln!(out)?;
            }
            self.writer.write_all(&out).await?;
        }
        if kind != EventKind::Finished
            && let Some(hooks) = &self.hooks
            && hooks
                .hooks
                .iter()
                .any(|hook| hook.events.iter().any(|event| event == kind.name()))
            && hooks.sender.try_send((kind, payload.clone())).is_err()
        {
            self.suppressed_hooks = self.suppressed_hooks.saturating_add(1);
        }
        Ok(())
    }
}

/// Notification delivery cannot block observation. A small bounded mailbox
/// absorbs bursts; final delivery preempts obsolete intermediate notifications.
struct HookWorker {
    hooks: Arc<Vec<HookConfig>>,
    sender: tokio::sync::mpsc::Sender<(EventKind, Value)>,
    task: Option<tokio::task::JoinHandle<()>>,
    error_shown: Arc<AtomicBool>,
}

impl HookWorker {
    fn new(hooks: Vec<HookConfig>) -> Option<Self> {
        if hooks.is_empty() {
            return None;
        }
        let hooks = Arc::new(hooks);
        let error_shown = Arc::new(AtomicBool::new(false));
        let (sender, mut receiver) = tokio::sync::mpsc::channel::<(EventKind, Value)>(8);
        let worker_hooks = Arc::clone(&hooks);
        let worker_errors = Arc::clone(&error_shown);
        let task = tokio::spawn(async move {
            while let Some((kind, payload)) = receiver.recv().await {
                let errors = follow_checks::run_hooks(&worker_hooks, kind.name(), &payload).await;
                report_hook_errors(&worker_errors, &errors).await;
            }
        });
        Some(Self {
            hooks,
            sender,
            task: Some(task),
            error_shown,
        })
    }

    async fn finish(&mut self, payload: &Value) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
        let errors = follow_checks::run_hooks(&self.hooks, "finished", payload).await;
        report_hook_errors(&self.error_shown, &errors).await;
    }
}

impl Drop for HookWorker {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

async fn report_hook_errors(shown: &AtomicBool, errors: &[String]) {
    if let Some(error) = errors.first()
        && !shown.swap(true, Ordering::Relaxed)
    {
        output::diagnostic(&format!(
            "[mlq] notification hook failed: {}; further hook errors suppressed\n",
            one_line(error, 240)
        ))
        .await;
    }
}

/// Hard per-follower bound across distinct finding keys/checks. Stable-key
/// suppression and rearming live in CheckRunner; this also limits noisy scripts
/// that manufacture a fresh key on every invocation. No periodic reminders.
#[derive(Default)]
struct WarningBudget {
    last: Option<Instant>,
    suppressed: u64,
}

impl WarningBudget {
    fn admit(&mut self, count: usize, now: Instant) -> (usize, usize) {
        const COOLDOWN: Duration = Duration::from_secs(60);
        const MAX_BATCH: usize = 8;
        let accepted = if self
            .last
            .is_none_or(|last| now.duration_since(last) >= COOLDOWN)
        {
            count.min(MAX_BATCH)
        } else {
            0
        };
        if accepted != 0 {
            self.last = Some(now);
        }
        let suppressed = count - accepted;
        self.suppressed = self.suppressed.saturating_add(suppressed as u64);
        (accepted, suppressed)
    }
}

fn one_line(text: &str, limit: usize) -> String {
    text.chars()
        .take(limit)
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn warnings_are_bounded_across_distinct_keys_without_reminders() {
        let mut budget = WarningBudget::default();
        let start = Instant::now();
        assert_eq!(budget.admit(12, start), (8, 4));
        assert_eq!(budget.admit(3, start + Duration::from_secs(59)), (0, 3));
        assert_eq!(budget.admit(0, start + Duration::from_secs(60)), (0, 0));
        assert_eq!(budget.admit(1, start + Duration::from_secs(61)), (1, 0));
        assert_eq!(budget.suppressed, 7);
    }
}
