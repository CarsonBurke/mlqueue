//! The attempt runner: a small blocking supervisor that outlives the daemon.
//!
//! The daemon spawns one runner per attempt in a fresh session. The runner
//! waits for durable launch authorization, forks the command into its own
//! process group, supervises it, delivers cancellation and yield signals from
//! outside that group, and publishes an atomic terminal result only once the whole
//! command process group is provably empty.

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use crate::domain::{self, now_ms};
use crate::process::artifacts::{
    self, CANCEL_FILE, COMMAND_FILE, CancelFile, CommandFile, ExecFile, IDENTITY_FILE,
    IdentityFile, LIMIT_FILE, LimitFile, RESULT_FILE, RUNNER_LOCK_FILE, ResultFile, ResultOutcome,
    START_FILE, STDERR_LOG_FILE, STDOUT_LOG_FILE, StartFile, TIMEOUT_FILE, TimeoutFile, YIELD_FILE,
    YIELD_SENT_FILE, YieldFile, YieldSentFile,
};
use crate::process::artifacts::OomKind;
use crate::process::cgroup::{self, ScopeSpec};
use crate::process::identity;
use crate::process::meter::{self, Meter};
use crate::process::notify::{self, DirWatch};

/// Entry point for `mlqd __runner --attempt-dir DIR`. Returns the process
/// exit code; failures before `command.json` is readable cannot publish a
/// result and surface only through runner death.
pub fn runner_main(attempt_dir: &Path) -> i32 {
    match run(attempt_dir) {
        Ok(()) => 0,
        Err(err) => {
            log_line(attempt_dir, &format!("runner failed: {err:#}"));
            1
        }
    }
}

fn log_line(dir: &Path, message: &str) {
    if let Ok(mut file) = OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(dir.join(artifacts::RUNNER_LOG_FILE))
    {
        let _ = writeln!(file, "[{}] {message}", now_ms());
    }
}

fn run(dir: &Path) -> anyhow::Result<()> {
    // The daemon ignores SIGCHLD to auto-reap detached runners, and ignored
    // dispositions survive exec: restore the default so waitpid on our own
    // command child works (and so the command inherits a clean disposition).
    unsafe {
        libc::signal(libc::SIGCHLD, libc::SIG_DFL);
    }

    // A per-attempt exclusive lock prevents duplicate runners for one
    // attempt directory; held for the runner's whole life.
    let lock = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .mode(0o600)
        .open(dir.join(RUNNER_LOCK_FILE))?;
    let rc = unsafe {
        libc::flock(
            lock.as_raw_fd(),
            libc::LOCK_EX | libc::LOCK_NB,
        )
    };
    if rc != 0 {
        anyhow::bail!("another runner already owns this attempt directory");
    }

    let command: CommandFile = artifacts::read_artifact(&dir.join(COMMAND_FILE))?
        .ok_or_else(|| anyhow::anyhow!("missing {COMMAND_FILE}"))?;
    let poll = Duration::from_millis(command.poll_ms.max(10));

    // Before anything is awaited: what is published from here on wakes it.
    let mut wake = Wake::new(dir, poll);

    // Publish verified runner identity for the daemon to attach.
    let self_pid = std::process::id() as i32;
    let self_stat = identity::proc_stat(self_pid)
        .ok_or_else(|| anyhow::anyhow!("cannot read own /proc stat"))?;
    let identity_record = IdentityFile {
        token: command.token.clone(),
        runner_pid: self_pid,
        runner_start_time: self_stat.start_time,
        boot_id: identity::boot_id()?.to_string(),
    };
    // Non-exclusive: a recovery runner replacing a dead predecessor (the
    // flock serializes them) must be able to re-announce itself over the
    // predecessor's stale identity.
    artifacts::write_artifact(dir, IDENTITY_FILE, &identity_record, false)?;
    log_line(dir, &format!("runner {self_pid} waiting for authorization"));

    // Wait for durable launch authorization or committed cancellation.
    let deadline = Instant::now() + Duration::from_millis(command.start_wait_ms);
    loop {
        if let Some(cancel) = read_cancel(dir, &command.token) {
            let _ = cancel;
            log_line(dir, "cancelled before launch authorization");
            return publish_result(
                dir,
                &command,
                ResultOutcome::Cancelled,
                None,
                None,
                Some("cancelled before launch".to_string()),
            );
        }
        match artifacts::read_artifact::<StartFile>(&dir.join(START_FILE)) {
            Ok(Some(start)) if start.token == command.token => break,
            Ok(Some(_)) => {
                return publish_result(
                    dir,
                    &command,
                    ResultOutcome::LaunchFailed,
                    None,
                    None,
                    Some("authorization token mismatch".to_string()),
                );
            }
            Ok(None) => {}
            // A partially visible artifact is unexpected (writes are atomic);
            // treat as fatal rather than guessing.
            Err(err) => {
                return publish_result(
                    dir,
                    &command,
                    ResultOutcome::LaunchFailed,
                    None,
                    None,
                    Some(format!("corrupt start artifact: {err}")),
                );
            }
        }
        let now = Instant::now();
        if now >= deadline {
            log_line(dir, "timed out waiting for launch authorization");
            return publish_result(
                dir,
                &command,
                ResultOutcome::AuthorizationTimeout,
                None,
                None,
                Some(format!(
                    "no authorization within {} ms",
                    command.start_wait_ms
                )),
            );
        }
        wake.wait(deadline - now);
    }

    // Launch the command in its own process group. std::process reports
    // execve/chdir failure through its internal pipe, so a spawn error means
    // the command never ran.
    let stdout = log_file(dir, STDOUT_LOG_FILE)?;
    let stderr = log_file(dir, STDERR_LOG_FILE)?;
    let mut cmd = Command::new(&command.argv[0]);
    cmd.args(&command.argv[1..])
        .current_dir(&command.cwd)
        .env_clear()
        .envs(&command.env)
        .stdin(Stdio::null())
        .stdout(stdout)
        .stderr(stderr);
    if command.scope.is_some() {
        // Descendants orphaned by their parent's exit are reparented here
        // rather than to systemd, so the meter still finds them, wherever
        // they moved, and the scope is not declared empty while they live.
        unsafe {
            libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0);
        }
    }
    let child = match &command.scope {
        None => {
            unsafe {
                cmd.pre_exec(|| {
                    if libc::setpgid(0, 0) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
            cmd.spawn().map(|child| (child, None))
        }
        Some(scope) => spawn_in_scope(cmd, scope, dir).map(|(child, cgroup)| (child, Some(cgroup))),
    };
    let (child, attempt_cgroup) = match child {
        Ok(spawned) => spawned,
        Err(err) => {
            log_line(dir, &format!("launch failed: {err}"));
            return publish_result(
                dir,
                &command,
                ResultOutcome::LaunchFailed,
                None,
                None,
                Some(format!("launch failed: {err}")),
            );
        }
    };
    // The limit starts when the command is successfully spawned. This
    // intentionally includes any setup or compilation performed by the
    // submitted argv, while excluding time spent waiting in the queue.
    let command_started_at = now_ms();
    let command_started = Instant::now();
    // Adopt a limit published while this runner was waiting for authorization.
    // Later edits are read each pass until timeout termination begins.
    let mut live_limit = observed_time_limit(dir, &command);
    if live_limit.ms != command.time_limit_ms {
        log_time_limit(dir, live_limit.ms);
    }
    let child_pid = child.id() as i32;
    let pgid = child_pid;
    let child_start_time = identity::proc_stat(child_pid)
        .map(|stat| stat.start_time)
        .unwrap_or_default();
    artifacts::write_artifact(
        dir,
        artifacts::EXEC_FILE,
        &ExecFile {
            token: command.token.clone(),
            pid: child_pid,
            pgid,
            start_time: child_start_time,
            boot_id: identity::boot_id()?.to_string(),
            started_at: Some(command_started_at),
            cgroup: attempt_cgroup.clone(),
        },
        true,
    )?;
    log_line(
        dir,
        &format!(
            "command running: pid {child_pid} pgid {pgid}{}",
            attempt_cgroup
                .as_deref()
                .map(|cgroup| format!(" cgroup {cgroup}"))
                .unwrap_or_default()
        ),
    );
    let mut meter = attempt_cgroup.as_ref().zip(command.scope.as_ref()).map(|(cgroup, scope)| {
        Meter::new(
            cgroup.clone(),
            scope.cpu_millis,
            command.ramp_ms,
            scope.settled_oom_score_adj,
        )
        .with_stall(command.stall.clone(), command.attempt_id)
        .with_live_usage(command.live_usage.clone())
        .with_leader(child_pid)
    });
    wake.watch_exit(child_pid);
    let log = |message: &str| log_line(dir, message);
    // Members that left the process group (setsid, daemonized helpers) are
    // still the attempt's while they sit in its scope.
    let mut leftovers_since: Option<Instant> = None;
    let mut leftovers_term_sent = false;

    // Supervision loop. Linearization of cancellation against natural
    // completion: a signal delivered before the exit was observed makes the
    // terminal result `cancelled`; a cancel that arrives after natural exit
    // is recorded as too late.
    let mut exit_status: Option<std::process::ExitStatus> = None;
    let mut exited_at = Instant::now();
    let mut term_sent = false;
    let mut cancelled_before_exit = false;
    let mut cancel_too_late = false;
    let mut kill_at: Option<Instant> = None;
    let mut kill_sent = false;
    let mut timed_out = false;
    // Set when the attempt is killed for stalling: the reason it failed.
    let mut stalled: Option<String> = None;
    // The stack dump runs beside the loop, which keeps honouring cancels
    // and limits meanwhile; SIGTERM follows once it is done or overdue.
    let mut dumping: Option<(std::thread::JoinHandle<String>, Instant)> = None;
    let dump_progress = std::sync::Arc::new(meter::DumpProgress::default());
    let mut yield_sent = false;
    let mut yield_record_failed = false;
    let mut empty_scans = 0u32;
    // The daemon's requests, as last read.
    let mut cancel = None;
    let mut yield_request = None;
    let mut observed = live_limit;
    let grace = Duration::from_millis(command.cancel_grace_ms);
    loop {
        // Observe a natural exit before processing cancellation, so a command
        // that already finished since the last pass wins the race and a
        // simultaneous cancel is recorded as too late rather than rewriting a
        // genuine completion.
        if exit_status.is_none()
            && let Some(status) = peek_exit(child_pid)?
        {
            // WNOWAIT peek: the leader stays a zombie, pinning its PID so the
            // numeric pgid cannot be recycled by an unrelated new group while
            // we scan for surviving members.
            log_line(dir, &format!("command leader exited: {status}"));
            exit_status = Some(status);
            exited_at = Instant::now();
        }
        // Prove group completion before considering control requests or the
        // deadline. If the first empty scan lands at the deadline, wait for
        // the confirming scan instead of misreporting already-finished work.
        if let Some(meter) = &mut meter {
            reap_adopted(child_pid);
            meter.tick(dir, &log);
            if !term_sent
                && stalled.is_none()
                && exit_status.is_none()
                && let Some(idle) = meter.stalled()
            {
                let idle = humantime::format_duration(Duration::from_secs(idle.as_secs()));
                let reason = format!(
                    "stalled: under 1% of a CPU, no I/O, no GPU use and no output for {idle} \
                     while queued work waited for what it holds"
                );
                log_line(dir, &format!("{reason}; dumping stacks, then SIGTERM to group {pgid}"));
                stalled = Some(reason);
                let plan = meter.dump_plan(dir, child_pid);
                let log_dir = dir.to_path_buf();
                let progress = dump_progress.clone();
                dumping = Some((
                    std::thread::spawn(move || {
                        meter::dump_stacks(plan, &progress, &|message| log_line(&log_dir, message))
                    }),
                    Instant::now() + STALL_DUMP_WAIT,
                ));
            }
            if let Some((handle, deadline)) = &dumping
                && (handle.is_finished() || Instant::now() >= *deadline)
            {
                let (handle, _) = dumping.take().expect("checked above");
                let dumped = if handle.is_finished() {
                    handle.join().unwrap_or_else(|_| "stack dump panicked".to_string())
                } else {
                    format!("stack dump still running after {STALL_DUMP_WAIT:?}")
                };
                if let Some(reason) = &mut stalled {
                    reason.push_str("; ");
                    reason.push_str(&dumped);
                }
                if !term_sent {
                    signal_group(pgid, libc::SIGTERM);
                    meter.signal_all(libc::SIGTERM);
                    term_sent = true;
                }
                // Like a time limit, a stall is a hard bound.
                if kill_at.is_none() && !kill_sent {
                    kill_at = Some(Instant::now() + grace);
                }
            }
        }
        let mut group_empty =
            exit_status.is_some() && identity::group_empty_except(pgid, child_pid);
        if group_empty && let Some(meter) = &meter {
            // The scope is the stronger liveness signal: it also holds what
            // left the group. Leftovers of an exited command get a short
            // grace, then SIGTERM, then cgroup.kill one cancel grace later.
            if meter.populated() {
                group_empty = false;
                let since = *leftovers_since.get_or_insert_with(Instant::now);
                if !leftovers_term_sent && since.elapsed() >= LEFTOVER_GRACE {
                    log_line(
                        dir,
                        &format!(
                            "command exited but {} still holds processes; delivering SIGTERM",
                            meter.cgroup()
                        ),
                    );
                    meter.signal_all(libc::SIGTERM);
                    leftovers_term_sent = true;
                } else if leftovers_term_sent && since.elapsed() >= LEFTOVER_GRACE + grace {
                    log_line(dir, "leftover processes ignored SIGTERM; killing the scope");
                    meter.signal_all(libc::SIGKILL);
                }
            }
        }
        if group_empty {
            empty_scans += 1;
            if empty_scans >= 2 {
                break;
            }
        } else {
            empty_scans = 0;
        }
        if wake.requested() {
            cancel = read_cancel(dir, &command.token);
            yield_request = read_yield(dir, &command.token);
            // A later limit is recorded below, unless timeout termination has
            // begun.
            observed = observed_time_limit(dir, &command);
        }
        // Once SIGTERM has been chosen because the deadline passed, the bound
        // that fired stays in force. A later extension cannot revive a process
        // group that has already been signaled.
        if !timed_out {
            if observed.ms != live_limit.ms {
                log_time_limit(dir, observed.ms);
            }
            live_limit = observed;
        }
        let time_limit = live_limit.ms.map(Duration::from_millis);
        let deadline_expired = time_limit.is_some_and(|limit| command_started.elapsed() >= limit);
        let timeout_deadline = live_limit.ms.and_then(|limit| {
            i64::try_from(limit)
                .ok()
                .and_then(|limit| command_started_at.checked_add(limit))
        });
        let timeout_classifies = deadline_expired
            && cancel.as_ref().is_none_or(|cancel| {
                match (cancel.requested_at, timeout_deadline) {
                    (Some(cancelled_at), Some(deadline)) => {
                        domain::timeout_wins_over_cancel(cancelled_at, deadline, live_limit.set_at)
                    }
                    // Old cancellation artifacts predate time limits and
                    // retain cancellation precedence for compatibility.
                    _ => false,
                }
            });
        if deadline_expired && !group_empty {
            if timeout_classifies && !timed_out {
                timed_out = true;
                if let Some(deadline) = timeout_deadline {
                    // Exclusive: the first commitment is the one the daemon
                    // continues if this runner dies mid-grace.
                    let record = TimeoutFile {
                        token: command.token.clone(),
                        deadline,
                        observed_at: now_ms(),
                    };
                    if let Err(err) = artifacts::write_artifact(dir, TIMEOUT_FILE, &record, true)
                        && err.kind() != std::io::ErrorKind::AlreadyExists
                    {
                        log_line(dir, &format!("recording timeout commitment: {err}"));
                    }
                }
                log_line(
                    dir,
                    &format!(
                        "time limit of {} ms exceeded; delivering SIGTERM to group {pgid}",
                        live_limit.ms.expect("deadline requires a time limit")
                    ),
                );
            }
            if !term_sent {
                signal_group(pgid, libc::SIGTERM);
                if let Some(meter) = &meter {
                    meter.signal_all(libc::SIGTERM);
                }
                term_sent = true;
            }
            // Unlike a normal cancellation, a time limit is a hard bound:
            // always escalate if the process group ignores SIGTERM.
            if kill_at.is_none() && !kill_sent {
                kill_at = Some(Instant::now() + grace);
            }
        }
        if let Some(cancel) = &cancel {
            if !timed_out {
                if exit_status.is_none() {
                    cancelled_before_exit = true;
                } else {
                    cancel_too_late = true;
                }
            }
            if !term_sent {
                log_line(dir, &format!("delivering SIGTERM to group {pgid}"));
                signal_group(pgid, libc::SIGTERM);
                if let Some(meter) = &meter {
                    meter.signal_all(libc::SIGTERM);
                }
                term_sent = true;
            }
            if cancel.force && kill_at.is_none() && !kill_sent {
                kill_at = Some(Instant::now() + grace);
            }
        }
        // A yield is a request the command may honor at its next checkpoint,
        // or never: deliver it once and never escalate. Termination that has
        // already begun (cancel or timeout) makes a yield meaningless.
        //
        // Unlike cancellation, only the leader is signalled. It owns the
        // checkpoint; launchers and forked workers would die of the signal's
        // default action or run the trainer's inherited handler themselves.
        // The unreaped leader keeps its PID pinned, so it cannot name another
        // process while `exit_status` is unset.
        if let Some(policy) = command.yield_policy
            && !yield_sent
            && !term_sent
            && exit_status.is_none()
            && yield_request.is_some()
        {
            // The record must exist before the signal: if this runner dies
            // afterwards, it is what tells the daemon the command may have
            // checkpointed and exited on request, so the job is held rather
            // than lost. Without it, retry on the next pass.
            let record = YieldSentFile {
                token: command.token.clone(),
                sent_at: now_ms(),
            };
            let recorded = match artifacts::write_artifact(dir, YIELD_SENT_FILE, &record, true) {
                Ok(()) => true,
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => true,
                Err(err) => {
                    if !yield_record_failed {
                        log_line(dir, &format!("recording yield delivery: {err}; will retry"));
                        yield_record_failed = true;
                    }
                    false
                }
            };
            // Re-check right before signalling: a leader that exited since
            // the top of this pass must not have its own exit code read as
            // an answer to a signal it never received. The window between
            // this peek and kill() is the only one left.
            if recorded && peek_exit(child_pid)?.is_none() {
                log_line(
                    dir,
                    &format!(
                        "yield requested; delivering {} to command leader {child_pid}",
                        policy.signal
                    ),
                );
                unsafe {
                    libc::kill(child_pid, policy.signal.number());
                }
                yield_sent = true;
            }
        }
        if let Some(at) = kill_at
            && Instant::now() >= at
        {
            log_line(
                dir,
                &format!("grace expired; delivering SIGKILL to group {pgid}"),
            );
            signal_group(pgid, libc::SIGKILL);
            if let Some(meter) = &meter {
                meter.signal_all(libc::SIGKILL);
            }
            kill_sent = true;
            kill_at = None;
        }
        // Sleep until something happens: the leader exits, the daemon
        // publishes a request, or the next deadline or measurement is due.
        // Only what announces nothing is polled for: the rest of the group
        // draining, a dump finishing, a yield record that must be retried.
        let now = Instant::now();
        // Not judged by the clock: one that came due since the pass looked is
        // still ahead.
        let limit_at = time_limit
            .filter(|_| !deadline_expired)
            .and_then(|limit| command_started.checked_add(limit));
        let due = [limit_at, kill_at]
            .into_iter()
            .flatten()
            .min()
            .map_or(WAKE_BACKSTOP, |at| at.saturating_duration_since(now));
        if group_empty {
            // The confirming scan is worth something only a while after.
            std::thread::sleep(poll);
        } else if exit_status.is_some() {
            wake.pause(due.min(if exited_at.elapsed() < DRAIN_PROMPT { poll } else { poll.max(DRAIN_POLL) }));
        } else if dumping.is_some() || (yield_record_failed && !yield_sent && !term_sent) {
            wake.wait(due.min(poll));
        } else {
            let sample = meter.as_ref().map(|meter| meter.next_sample().saturating_duration_since(now));
            wake.wait(due.min(sample.unwrap_or(WAKE_BACKSTOP)));
        }
    }

    // Whether the dump ended the command (SIGABRT), read before telling it
    // that the command has: one that ended by itself was not killed for the
    // stall. The dump's account of a kill belongs in the result, and is only
    // the SIGABRT's settling time away.
    let aborted = dump_progress.aborted.load(std::sync::atomic::Ordering::SeqCst);
    dump_progress.ended.store(true, std::sync::atomic::Ordering::SeqCst);
    if aborted
        && let Some((handle, _)) = dumping.take()
        && let Some(reason) = &mut stalled
    {
        reason.push_str("; ");
        reason.push_str(&handle.join().unwrap_or_else(|_| "stack dump panicked".to_string()));
    }

    // Only now reap the zombie leader; the group is provably empty.
    unsafe {
        let mut status: libc::c_int = 0;
        libc::waitpid(child_pid, &mut status, 0);
    }
    drop(child);
    let status = exit_status.expect("loop exits only after leader exit");
    let (outcome, exit_code, term_signal, message) = if timed_out {
        (
            ResultOutcome::TimedOut,
            status.code(),
            status.signal(),
            Some(format!(
                "time limit of {} ms exceeded",
                live_limit.ms.expect("timed out requires a time limit")
            )),
        )
    } else if cancelled_before_exit {
        (
            ResultOutcome::Cancelled,
            status.code(),
            status.signal(),
            Some("cancelled by request".to_string()),
        )
    } else if let Some(reason) = stalled
        // Exited on its own before any stall signal: not killed for it.
        .filter(|_| term_sent || aborted) {
        // Whatever it exited with: a job that traps SIGTERM to checkpoint
        // and exits 0 did not succeed.
        (ResultOutcome::Stalled, status.code(), status.signal(), Some(reason))
    } else if let Some(policy) = command.yield_policy
        && yield_sent
        && status.code() == Some(i32::from(policy.exit_code.get()))
    {
        // A cancel that arrived after the exit cannot undo the yield here;
        // the daemon still honors it when it finalizes the job.
        let late_cancel = if cancel_too_late {
            " (cancellation_too_late)"
        } else {
            ""
        };
        (
            ResultOutcome::Yielded,
            status.code(),
            None,
            Some(format!(
                "yielded: exited with code {} after {}{late_cancel}",
                policy.exit_code, policy.signal
            )),
        )
    } else {
        let message = cancel_too_late.then(|| "cancellation_too_late".to_string());
        (
            ResultOutcome::Exited,
            status.code(),
            status.signal(),
            message,
        )
    };
    let usage = meter.as_mut().map(Meter::finish);
    let failed = outcome == ResultOutcome::Exited && !status.success();
    let oom = usage
        .as_ref()
        .filter(|_| failed)
        .and_then(|usage| meter::classify_oom(usage, &meter::log_tail(&dir.join(STDERR_LOG_FILE), 64 << 10)));
    let message = match oom {
        Some(OomKind::OwnCap) => Some(
            "out of memory at its own --memory cap (or a nested scope's cap)".to_string(),
        ),
        Some(OomKind::External) => {
            Some("killed by an OOM its own cap did not cause (jobs slice or host)".to_string())
        }
        Some(OomKind::Cuda) => Some("CUDA out of memory".to_string()),
        None => message,
    };
    let result = ResultFile {
        token: command.token.clone(),
        outcome,
        exit_code,
        term_signal,
        message,
        finished_at: now_ms(),
        usage,
        oom,
    };
    write_result(dir, &result)
}

/// The longest a runner sleeps with nothing due: what bounds the harm of a
/// wakeup that never came.
const WAKE_BACKSTOP: Duration = Duration::from_secs(5);
/// Once the leader exits, the rest of its group is usually gone at once and
/// is looked for at the poll interval; members that outlive it by this long
/// may stay for hours, and each look scans `/proc`.
const DRAIN_PROMPT: Duration = Duration::from_secs(5);
const DRAIN_POLL: Duration = Duration::from_secs(1);

/// What wakes the runner before its next deadline: an artifact published in
/// its attempt directory, or its command's leader exiting. Without either
/// notification it polls.
struct Wake {
    poll: Duration,
    requests: Option<DirWatch>,
    exit: Option<OwnedFd>,
    /// Something may have been published since [`Self::requested`] last said
    /// so, or it has been long enough to look regardless.
    pending: bool,
    look_at: Instant,
    /// The leader's pidfd reported its exit, which it would do forever. Until
    /// `waitid` agrees (a debugger attached to it comes first) it is polled.
    exited: bool,
}

impl Wake {
    fn new(dir: &Path, poll: Duration) -> Self {
        let requests = DirWatch::new()
            .and_then(|watch| watch.add(dir).map(|_| watch))
            .inspect_err(|err| log_line(dir, &format!("watching for requests: {err}; polling")))
            .ok();
        Self { poll, requests, exit: None, pending: true, look_at: Instant::now(), exited: false }
    }

    /// Also wake when `leader` exits. Its PID is pinned: only this runner
    /// reaps it, after the supervision loop.
    fn watch_exit(&mut self, leader: i32) {
        self.exit = notify::pidfd(leader).ok();
        if self.exit.is_none() {
            self.requests = None;
        }
    }

    /// Whether the daemon's requests must be read again.
    fn requested(&mut self) -> bool {
        let now = Instant::now();
        let look = std::mem::take(&mut self.pending) || self.requests.is_none() || now >= self.look_at;
        if look {
            self.look_at = now + WAKE_BACKSTOP;
        }
        look
    }

    /// Sleep until woken, `longest` at most.
    fn wait(&mut self, longest: Duration) {
        self.pause(if self.exited { longest.min(self.poll) } else { longest });
    }

    /// [`Self::wait`] once the leader is known to have exited.
    fn pause(&mut self, longest: Duration) {
        let Some(requests) = &self.requests else {
            std::thread::sleep(longest.min(self.poll));
            return;
        };
        let exit = self.exit.as_ref().map(OwnedFd::as_raw_fd);
        let [published, exited] = notify::wait_readable([Some(requests.as_raw_fd()), exit], longest);
        if exited {
            self.exited = true;
            self.exit = None;
        }
        // What was published is read by the next pass, after this drain.
        if published {
            self.pending = true;
            if requests.drain(|_| {}).is_err() {
                self.requests = None;
            }
        }
    }
}

/// How long SIGTERM waits on a stall's stack dump.
const STALL_DUMP_WAIT: Duration = Duration::from_secs(90);

/// Reap descendants this runner adopted as subreaper once they exit: the
/// leader is waited for separately, and helpers this runner spawned (in
/// its own process group) by whoever spawned them.
fn reap_adopted(leader: i32) {
    let own_group = unsafe { libc::getpgrp() };
    let Ok(tasks) = fs::read_dir("/proc/self/task") else {
        return;
    };
    for task in tasks.flatten() {
        let Ok(children) = fs::read_to_string(task.path().join("children")) else {
            continue;
        };
        for pid in children.split_whitespace().filter_map(|pid| pid.parse::<i32>().ok()) {
            if pid == leader {
                continue;
            }
            if identity::proc_stat(pid).is_some_and(|stat| stat.zombie && stat.pgrp != own_group) {
                unsafe {
                    libc::waitpid(pid, std::ptr::null_mut(), libc::WNOHANG);
                }
            }
        }
    }
}

/// After the command exits with an empty process group, how long its scope
/// may still hold processes before they are told to stop.
const LEFTOVER_GRACE: Duration = Duration::from_secs(2);

/// Fork the command, move it into its scope while it waits, then let it
/// exec. The child cannot run a single instruction of the command outside
/// the scope, and if this runner dies before releasing it, the child sees
/// EOF on its gate and exits instead of running unsupervised.
///
/// `Command::spawn` blocks until exec (it reads its own CLOEXEC error
/// pipe), so it runs on a helper thread while this one creates the scope.
fn spawn_in_scope(
    mut cmd: Command,
    scope: &ScopeSpec,
    dir: &Path,
) -> std::io::Result<(std::process::Child, String)> {
    let (pid_read, pid_write) = cloexec_pipe()?;
    let (go_read, go_write) = cloexec_pipe()?;
    let adj = format!("{}\0", scope.oom_score_adj).into_bytes();
    unsafe {
        let runner = libc::getpid();
        cmd.pre_exec(move || {
            // Only async-signal-safe calls between fork and exec.
            if libc::setpgid(0, 0) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            libc::close(pid_read);
            libc::close(go_write);
            let pid = libc::getpid().to_ne_bytes();
            if libc::write(pid_write, pid.as_ptr().cast(), pid.len()) != pid.len() as isize {
                return Err(std::io::Error::last_os_error());
            }
            let mut go = 0u8;
            if libc::read(go_read, (&raw mut go).cast(), 1) != 1 || go != b'1' {
                return Err(std::io::Error::other("the runner did not release the command"));
            }
            // Under Yama ptrace_scope 1 only an ancestor may attach, and the
            // stall dumper is the runner's child, not the command's ancestor.
            // Name the runner as tracer: it and its children may attach to
            // the leader for a stack dump. Best effort; no Yama, no need.
            libc::prctl(libc::PR_SET_PTRACER, runner as libc::c_ulong, 0, 0, 0);
            // Raising oom_score_adj never needs privilege.
            let fd = libc::open(c"/proc/self/oom_score_adj".as_ptr(), libc::O_WRONLY);
            if fd >= 0 {
                libc::write(fd, adj.as_ptr().cast(), adj.len() - 1);
                libc::close(fd);
            }
            Ok(())
        });
    }
    let spawner = std::thread::spawn(move || cmd.spawn());
    let close = |fd: i32| unsafe {
        libc::close(fd);
    };
    let pid = read_child_pid(pid_read, &spawner);
    close(pid_read);
    close(pid_write);
    close(go_read);
    let release = |go: u8| unsafe { libc::write(go_write, (&raw const go).cast(), 1) };
    let outcome = match pid {
        Ok(pid) => match cgroup::start_scope(scope, pid as u32) {
            Ok(path) => {
                release(b'1');
                Ok(path)
            }
            Err(err) => {
                log_line(dir, &format!("creating scope {}: {err}", scope.unit));
                release(b'0');
                cgroup::stop_unit(&scope.unit);
                Err(err)
            }
        },
        Err(err) => Err(err),
    };
    close(go_write);
    let spawned = spawner
        .join()
        .map_err(|_| std::io::Error::other("spawn thread panicked"))?;
    match (spawned, outcome) {
        (Ok(child), Ok(path)) => Ok((child, path)),
        (Ok(mut child), Err(err)) => {
            // Unreachable in practice: a child that was not released fails
            // its pre_exec. Never leave one running unsupervised.
            let _ = child.kill();
            let _ = child.wait();
            Err(err)
        }
        (Err(err), Ok(_)) => Err(err),
        (Err(_), Err(err)) => Err(err),
    }
}

fn cloexec_pipe() -> std::io::Result<(i32, i32)> {
    let mut fds = [0i32; 2];
    if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok((fds[0], fds[1]))
}

/// The forked child's PID, or the spawn error if it failed before writing.
fn read_child_pid(
    fd: i32,
    spawner: &std::thread::JoinHandle<std::io::Result<std::process::Child>>,
) -> std::io::Result<i32> {
    let mut buf = [0u8; 4];
    loop {
        let mut poll = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        let ready = unsafe { libc::poll(&mut poll, 1, 50) };
        if ready > 0 {
            let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast(), buf.len()) };
            if n == 4 {
                return Ok(i32::from_ne_bytes(buf));
            }
            return Err(std::io::Error::other("the forked command died before reporting"));
        }
        if spawner.is_finished() {
            return Err(std::io::Error::other("spawn failed before the command forked"));
        }
    }
}

/// Non-destructive exit-status check: `WNOWAIT` reports the status while
/// leaving the child as a reapable zombie, so its PID (and therefore the
/// command's pgid) stays pinned until we have finished scanning the group.
fn peek_exit(pid: i32) -> std::io::Result<Option<std::process::ExitStatus>> {
    // WNOWAIT is a waitid-only flag (waitpid rejects it with EINVAL).
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    let rc = unsafe {
        libc::waitid(
            libc::P_PID,
            pid as libc::id_t,
            &mut info,
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        )
    };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    // With WNOHANG, "no state change yet" is rc == 0 with si_pid left zero.
    if unsafe { info.si_pid() } == 0 {
        return Ok(None);
    }
    let status = unsafe { info.si_status() };
    let raw = match info.si_code {
        libc::CLD_EXITED => (status & 0xff) << 8,
        libc::CLD_DUMPED => status | 0x80,
        _ => status, // CLD_KILLED: the terminating signal number
    };
    Ok(Some(std::process::ExitStatus::from_raw(raw)))
}

fn log_file(dir: &Path, name: &str) -> std::io::Result<File> {
    OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(dir.join(name))
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct LiveLimit {
    ms: Option<u64>,
    /// When the override was committed. None for the launch snapshot.
    set_at: Option<i64>,
}

/// The limit the runner should enforce right now. `limit.json` wins over the
/// launch snapshot in `command.json`, including an explicit clear. A missing,
/// mismatched, or unreadable override keeps that snapshot.
fn observed_time_limit(dir: &Path, command: &CommandFile) -> LiveLimit {
    match artifacts::read_artifact::<LimitFile>(&dir.join(LIMIT_FILE)) {
        Ok(Some(limit)) if limit.token == command.token => LiveLimit {
            ms: limit.time_limit_ms,
            set_at: limit.updated_at,
        },
        Ok(Some(_)) | Ok(None) | Err(_) => LiveLimit {
            ms: command.time_limit_ms,
            set_at: None,
        },
    }
}

fn log_time_limit(dir: &Path, limit: Option<u64>) {
    match limit {
        Some(ms) => log_line(dir, &format!("time limit is now {ms} ms")),
        None => log_line(dir, "time limit cleared"),
    }
}

fn read_cancel(dir: &Path, token: &str) -> Option<CancelFile> {
    match artifacts::read_artifact::<CancelFile>(&dir.join(CANCEL_FILE)) {
        Ok(Some(cancel)) if cancel.token == token => Some(cancel),
        _ => None,
    }
}

fn read_yield(dir: &Path, token: &str) -> Option<YieldFile> {
    match artifacts::read_artifact::<YieldFile>(&dir.join(YIELD_FILE)) {
        Ok(Some(request)) if request.token == token => Some(request),
        _ => None,
    }
}

fn signal_group(pgid: i32, signal: i32) {
    // ESRCH (already empty) is fine; anything else is unexpected but the
    // /proc scan remains the source of truth for emptiness.
    unsafe {
        libc::killpg(pgid, signal);
    }
}

fn publish_result(
    dir: &Path,
    command: &CommandFile,
    outcome: ResultOutcome,
    exit_code: Option<i32>,
    term_signal: Option<i32>,
    message: Option<String>,
) -> anyhow::Result<()> {
    let result = ResultFile {
        token: command.token.clone(),
        outcome,
        exit_code,
        term_signal,
        message,
        finished_at: now_ms(),
        usage: None,
        oom: None,
    };
    write_result(dir, &result)
}

fn write_result(dir: &Path, result: &ResultFile) -> anyhow::Result<()> {
    artifacts::write_artifact(dir, RESULT_FILE, result, true)?;
    log_line(
        dir,
        &format!(
            "result published: {:?} code={:?} signal={:?}{}",
            result.outcome,
            result.exit_code,
            result.term_signal,
            result.oom.map(|oom| format!(" oom={oom:?}")).unwrap_or_default()
        ),
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn command(limit: Option<u64>) -> CommandFile {
        CommandFile {
            attempt_id: 1,
            job_id: 1,
            token: "token".into(),
            argv: vec!["true".into()],
            cwd: "/tmp".into(),
            env: BTreeMap::new(),
            start_wait_ms: 1,
            cancel_grace_ms: 1,
            poll_ms: 10,
            time_limit_ms: limit,
            yield_policy: None,
            scope: None,
            ramp_ms: 0,
            stall: None,
            live_usage: None,
        }
    }

    #[test]
    fn observed_time_limit_prefers_a_matching_override_including_clear() {
        let dir = tempfile::tempdir().unwrap();
        let command = command(Some(1_000));
        assert_eq!(observed_time_limit(dir.path(), &command).ms, Some(1_000));

        artifacts::write_artifact(
            dir.path(),
            LIMIT_FILE,
            &LimitFile {
                token: "token".into(),
                time_limit_ms: Some(50),
                updated_at: Some(9),
            },
            false,
        )
        .unwrap();
        let observed = observed_time_limit(dir.path(), &command);
        assert_eq!(observed.ms, Some(50));
        assert_eq!(observed.set_at, Some(9));

        artifacts::write_artifact(
            dir.path(),
            LIMIT_FILE,
            &LimitFile {
                token: "token".into(),
                time_limit_ms: None,
                updated_at: Some(10),
            },
            false,
        )
        .unwrap();
        assert_eq!(observed_time_limit(dir.path(), &command).ms, None);

        artifacts::write_artifact(
            dir.path(),
            LIMIT_FILE,
            &LimitFile {
                token: "other".into(),
                time_limit_ms: Some(1),
                updated_at: Some(11),
            },
            false,
        )
        .unwrap();
        assert_eq!(observed_time_limit(dir.path(), &command).ms, Some(1_000));

        std::fs::write(dir.path().join(LIMIT_FILE), b"{ not json").unwrap();
        assert_eq!(observed_time_limit(dir.path(), &command).ms, Some(1_000));
    }
}
