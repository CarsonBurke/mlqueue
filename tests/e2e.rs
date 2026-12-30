//! End-to-end tests: a real daemon, real runners, and the real CLI, all
//! isolated in a per-test state directory.

use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

fn wait_for(what: &str, timeout: Duration, mut check: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    loop {
        if check() {
            return;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

struct TestQueue {
    dir: tempfile::TempDir,
    daemon: Option<Child>,
}

struct KillOnDrop(Option<Child>);

impl KillOnDrop {
    fn stop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        self.stop();
    }
}

impl TestQueue {
    fn new() -> Self {
        Self::with_runner_poll_ms(20)
    }

    fn with_runner_poll_ms(runner_poll_ms: u64) -> Self {
        Self::with_config(runner_poll_ms, "")
    }

    /// `extra` appends config keys for one test; TOML rejects duplicates, so
    /// they must not already be set below.
    fn with_config(runner_poll_ms: u64, extra: &str) -> Self {
        // Keep the tempdir shallow: the Unix socket path must stay under the
        // 108-byte sockaddr_un limit regardless of TMPDIR.
        let dir = tempfile::Builder::new()
            .prefix("mlq-e2e")
            .tempdir_in("/tmp")
            .unwrap();
        std::fs::write(
            dir.path().join("config.toml"),
            format!(
                "version = 1\n\
                 tick_interval_ms = 40\n\
                 runner_poll_ms = {runner_poll_ms}\n\
                 cancel_grace_ms = 800\n\
                 runner_identity_grace_ms = 5000\n\
                 idle_timeout_ms = 200\n\
                 {extra}"
            ),
        )
        .unwrap();
        let mut queue = Self { dir, daemon: None };
        queue.start_daemon();
        queue
    }

    fn socket(&self) -> PathBuf {
        self.dir.path().join("runtime/mlqd.sock")
    }

    fn state_dir(&self) -> PathBuf {
        self.dir.path().join("state")
    }

    fn apply_env(&self, cmd: &mut Command) {
        cmd.env("MLQUEUE_STATE_DIR", self.state_dir())
            .env("MLQUEUE_RUNTIME_DIR", self.dir.path().join("runtime"))
            .env("MLQUEUE_CONFIG_FILE", self.dir.path().join("config.toml"));
    }

    fn spawn_daemon(&self) -> Child {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_mlqd"));
        self.apply_env(&mut cmd);
        cmd.stdout(Stdio::null()).stderr(Stdio::null());
        cmd.spawn().unwrap()
    }

    fn start_daemon(&mut self) {
        assert!(self.daemon.is_none());
        self.daemon = Some(self.spawn_daemon());
        wait_for(
            "daemon to accept connections",
            Duration::from_secs(10),
            || self.try_cli(&["daemon", "status"]).status.success(),
        );
    }

    /// Simulate a crash: SIGKILL, so nothing shuts down cleanly.
    fn kill_daemon(&mut self) {
        let mut child = self.daemon.take().expect("daemon running");
        child.kill().unwrap();
        child.wait().unwrap();
    }

    /// Graceful shutdown: SIGTERM, then wait for the daemon to exit.
    fn stop_daemon(&mut self) {
        let mut child = self.daemon.take().expect("daemon running");
        assert_eq!(unsafe { libc::kill(child.id() as i32, libc::SIGTERM) }, 0);
        child.wait().unwrap();
    }

    fn try_cli(&self, args: &[&str]) -> Output {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_mlq"));
        self.apply_env(&mut cmd);
        cmd.args(args);
        cmd.output().unwrap()
    }

    fn cli(&self, args: &[&str]) -> String {
        let output = self.try_cli(args);
        assert!(
            output.status.success(),
            "mlq {args:?} failed:\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).into_owned()
    }

    fn cli_json(&self, args: &[&str]) -> serde_json::Value {
        serde_json::from_str(&self.cli(args)).expect("CLI produced valid JSON")
    }

    /// Submit a command; extra flags first, command after `--`.
    fn submit(&self, flags: &[&str], command: &[&str]) -> i64 {
        let mut args = vec!["submit", "--json"];
        args.extend_from_slice(flags);
        args.push("--cwd");
        let cwd = self.dir.path().to_str().unwrap();
        args.push(cwd);
        args.push("--");
        args.extend_from_slice(command);
        self.cli_json(&args)["id"]
            .as_i64()
            .expect("submit returns a job id")
    }

    fn job(&self, id: i64) -> serde_json::Value {
        self.cli_json(&["show", &id.to_string(), "--json"])
    }

    fn job_state(&self, id: i64) -> String {
        self.job(id)["state"].as_str().unwrap().to_string()
    }

    fn wait_state(&self, id: i64, state: &str, timeout: Duration) {
        wait_for(&format!("job {id} to be {state}"), timeout, || {
            self.job_state(id) == state
        });
    }

    fn status(&self) -> serde_json::Value {
        self.cli_json(&["status", "--json"])
    }

    /// Start `mlq subscribe` and read its NDJSON stream on a helper thread, so
    /// a test can wait for the next snapshot with a deadline.
    fn subscribe(&self) -> Subscriber {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_mlq"));
        self.apply_env(&mut cmd);
        cmd.arg("subscribe")
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        let mut child = cmd.spawn().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, lines) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            use std::io::BufRead;
            for line in std::io::BufReader::new(stdout).lines() {
                if tx.send(line.unwrap()).is_err() {
                    return;
                }
            }
        });
        Subscriber {
            child: KillOnDrop(Some(child)),
            lines,
        }
    }
}

impl Drop for TestQueue {
    fn drop(&mut self) {
        if let Some(mut child) = self.daemon.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        self.kill_leftover_work();
    }
}

impl TestQueue {
    /// Runners are detached so they survive the daemon, and a command a test
    /// left running would outlive the deleted state directory forever. Kill
    /// whatever any attempt still has, checking start times so a recycled PID
    /// is never signalled.
    fn kill_leftover_work(&self) {
        use mlqueue::process::artifacts::{
            EXEC_FILE, ExecFile, IDENTITY_FILE, IdentityFile, read_artifact,
        };
        use mlqueue::process::identity::proc_stat;
        let Ok(attempts) = std::fs::read_dir(self.state_dir().join("attempts")) else {
            return;
        };
        let started_as = |pid: i32, start_time: i64| {
            proc_stat(pid).is_some_and(|stat| stat.start_time == start_time)
        };
        for dir in attempts.flatten().map(|entry| entry.path()) {
            if let Ok(Some(exec)) = read_artifact::<ExecFile>(&dir.join(EXEC_FILE)) {
                if started_as(exec.pid, exec.start_time) {
                    unsafe { libc::killpg(exec.pgid, libc::SIGKILL) };
                }
                // A scoped attempt's members may have left its group.
                if let Some(cgroup) = exec.cgroup.filter(|path| path.contains("/mlq-")) {
                    mlqueue::process::cgroup::kill(&cgroup);
                }
            }
            if let Ok(Some(runner)) = read_artifact::<IdentityFile>(&dir.join(IDENTITY_FILE))
                && started_as(runner.runner_pid, runner.runner_start_time)
            {
                unsafe { libc::kill(runner.runner_pid, libc::SIGKILL) };
            }
        }
    }
}

#[test]
fn repository_context_is_persisted_independent_of_the_job_name_and_checkout_lifetime() {
    let mut q = TestQueue::new();
    q.cli(&["pause"]);
    let repo = q.dir.path().join("project");
    std::fs::create_dir(&repo).unwrap();
    assert!(
        Command::new("git")
            .args(["init", "--quiet"])
            .arg(&repo)
            .status()
            .unwrap()
            .success()
    );
    let nested = repo.join("experiments");
    std::fs::create_dir(&nested).unwrap();
    let submitted = q.cli_json(&[
        "submit",
        "--json",
        "--name",
        "deep-tests",
        "--cwd",
        nested.to_str().unwrap(),
        "--",
        "true",
    ]);
    assert_eq!(submitted["context"]["repository"], repo.to_str().unwrap());
    assert_eq!(submitted["context"]["subdirectory"], "experiments");
    let id = submitted["id"].as_i64().unwrap();
    std::fs::remove_dir_all(&repo).unwrap();
    q.stop_daemon();
    q.start_daemon();
    let job = q.job(id);
    assert_eq!(job["context"], submitted["context"]);
    assert_eq!(job["name"], "deep-tests");
    let status = q.cli(&["status"]);
    assert!(status.contains("project · experiments"), "{status}");
}

/// A live `mlq subscribe` process plus its decoded snapshot stream.
struct Subscriber {
    child: KillOnDrop,
    lines: std::sync::mpsc::Receiver<String>,
}

impl Subscriber {
    fn next_snapshot(&self, timeout: Duration) -> serde_json::Value {
        let line = self
            .lines
            .recv_timeout(timeout)
            .expect("a snapshot before the deadline");
        serde_json::from_str(&line).expect("every snapshot line is valid JSON")
    }

    /// Read frames until one satisfies `matches`; the frames skipped on the way
    /// are reported if the deadline passes first.
    fn wait_snapshot(
        &self,
        what: &str,
        timeout: Duration,
        mut matches: impl FnMut(&serde_json::Value) -> bool,
    ) -> serde_json::Value {
        let deadline = Instant::now() + timeout;
        let mut skipped = Vec::new();
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let line = self.lines.recv_timeout(remaining).unwrap_or_else(|err| {
                panic!("no snapshot showed {what} ({err}); saw {skipped:#?}")
            });
            let snapshot: serde_json::Value =
                serde_json::from_str(&line).expect("every snapshot line is valid JSON");
            if matches(&snapshot) {
                return snapshot;
            }
            skipped.push(snapshot);
        }
    }

    /// An unchanged queue must produce no frames while keeping the stream open.
    fn expect_silence(&self, within: Duration) {
        use std::sync::mpsc::RecvTimeoutError;
        match self.lines.recv_timeout(within) {
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => panic!("the subscription was closed while idle"),
            Ok(line) => panic!("unexpected snapshot on an unchanged queue: {line}"),
        }
    }

    /// The daemon shutting down must end the stream and exit `mlq` cleanly.
    fn expect_clean_end(&mut self, timeout: Duration) {
        use std::sync::mpsc::RecvTimeoutError;
        let deadline = Instant::now() + timeout;
        // Drain any final snapshot still in flight; `Disconnected` is EOF.
        while let Ok(_) | Err(RecvTimeoutError::Timeout) =
            self.lines.recv_timeout(Duration::from_millis(50))
        {
            assert!(Instant::now() < deadline, "the subscription did not end");
        }
        let child = self.child.0.as_mut().expect("subscriber running");
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            assert!(Instant::now() < deadline, "mlq subscribe did not exit");
            std::thread::sleep(Duration::from_millis(20));
        };
        assert_eq!(
            status.code(),
            Some(0),
            "a clean daemon shutdown is not a client error"
        );
    }
}

#[test]
fn subscribe_streams_snapshots_outlives_idle_and_ends_on_shutdown() {
    let mut q = TestQueue::new();
    let mut subscriber = q.subscribe();

    // One complete snapshot arrives immediately, before anything changes.
    let initial = subscriber.next_snapshot(Duration::from_secs(10));
    assert!(initial["jobs"].as_array().unwrap().is_empty(), "{initial}");
    assert_eq!(initial["activeLeases"], 0);
    assert_eq!(initial["admissionBlocked"], false);

    // Idle for longer than the configured idle timeout (200ms, floored to 1s by
    // the daemon): an unchanged queue must stay silent and stay connected.
    subscriber.expect_silence(Duration::from_millis(1_500));

    // Work submitted on another connection is pushed to this one, and a
    // runner-driven transition arrives without any polling.
    let blocker = q.submit(&["--name", "blocker"], &["sleep", "30"]);
    let running =
        subscriber.wait_snapshot("the blocker running", Duration::from_secs(10), |snapshot| {
            job_in(snapshot, blocker)["state"] == "running"
        });
    assert_eq!(running["activeLeases"], 1, "{running}");
    assert_eq!(running["effectiveLimit"], 1, "{running}");

    // Client-driven transitions arrive in order, each as a whole snapshot.
    let waiting = q.submit(&["--name", "waiting"], &["sh", "-c", "true"]);
    subscriber.wait_snapshot(
        "the second job queued",
        Duration::from_secs(10),
        |snapshot| job_in(snapshot, waiting)["state"] == "queued",
    );
    q.cli(&["hold", &waiting.to_string()]);
    subscriber.wait_snapshot("the job held", Duration::from_secs(10), |snapshot| {
        job_in(snapshot, waiting)["state"] == "held"
    });
    q.cli(&["release", &waiting.to_string()]);
    subscriber.wait_snapshot("the job released", Duration::from_secs(10), |snapshot| {
        job_in(snapshot, waiting)["state"] == "queued"
    });

    // Freeing the lease lets the queued job run through to its outcome.
    q.cli(&["cancel", &blocker.to_string()]);
    let done =
        subscriber.wait_snapshot("the job succeeding", Duration::from_secs(20), |snapshot| {
            job_in(snapshot, waiting)["state"] == "succeeded"
        });
    assert_eq!(job_in(&done, blocker)["state"], "cancelled", "{done}");

    // Shutting the daemon down closes the stream instead of hanging.
    q.stop_daemon();
    subscriber.expect_clean_end(Duration::from_secs(10));
}

#[test]
fn subscribe_puts_running_jobs_before_finished_history() {
    let q = TestQueue::new();
    let finished = q.submit(&["--name", "finished"], &["sh", "-c", "true"]);
    q.wait_state(finished, "succeeded", Duration::from_secs(10));

    let subscriber = q.subscribe();
    let initial = subscriber.next_snapshot(Duration::from_secs(10));
    assert_eq!(
        job_in(&initial, finished)["state"],
        "succeeded",
        "{initial}"
    );

    let running = q.submit(&["--name", "active"], &["sleep", "30"]);
    let snapshot =
        subscriber.wait_snapshot("the active job", Duration::from_secs(10), |snapshot| {
            job_in(snapshot, running)["state"] == "running"
        });
    assert_eq!(snapshot["jobs"][0]["id"], running, "{snapshot}");
    assert_eq!(snapshot["jobs"][0]["state"], "running", "{snapshot}");

    q.cli(&["cancel", &running.to_string()]);
    q.wait_state(running, "cancelled", Duration::from_secs(10));
}

/// The job with `id` in a status snapshot, or `null` when it is absent.
fn job_in(snapshot: &serde_json::Value, id: i64) -> &serde_json::Value {
    snapshot["jobs"]
        .as_array()
        .expect("snapshots carry a jobs array")
        .iter()
        .find(|job| job["id"] == id)
        .unwrap_or(&serde_json::Value::Null)
}

/// The exact bytes a non-Rust consumer sends to open a subscription.
const RAW_SUBSCRIBE: &[u8] =
    br#"{"protocol_version":8,"request_id":"raw-1","op":{"type":"subscribe"}}"#;

fn raw_subscribe(socket: &std::path::Path) -> (std::os::unix::net::UnixStream, serde_json::Value) {
    try_raw_subscribe(socket).expect("the daemon answered the subscribe request")
}

/// `None` when the daemon closed the connection without answering, which is what
/// being over the *connection* budget looks like.
fn try_raw_subscribe(
    socket: &std::path::Path,
) -> Option<(std::os::unix::net::UnixStream, serde_json::Value)> {
    use mlqueue::protocol::{DEFAULT_MAX_FRAME_BYTES, read_frame_sync, write_frame_sync};

    let mut stream = std::os::unix::net::UnixStream::connect(socket).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    write_frame_sync(&mut stream, RAW_SUBSCRIBE, DEFAULT_MAX_FRAME_BYTES).ok()?;
    let frame = read_frame_sync(&mut stream, DEFAULT_MAX_FRAME_BYTES).ok()??;
    let response = serde_json::from_slice(&frame).expect("frames carry JSON responses");
    Some((stream, response))
}

fn read_response(stream: &mut std::os::unix::net::UnixStream) -> serde_json::Value {
    use mlqueue::protocol::{DEFAULT_MAX_FRAME_BYTES, read_frame_sync};

    let frame = read_frame_sync(stream, DEFAULT_MAX_FRAME_BYTES)
        .expect("a readable frame")
        .expect("the daemon kept the stream open");
    serde_json::from_slice(&frame).expect("frames carry JSON responses")
}

#[test]
fn raw_subscribe_echoes_the_request_id_and_budgets_its_slot() {
    // One stream slot (a quarter of the connection budget, at least one), so the
    // refusal and the release of a slot are both deterministic.
    let q = TestQueue::with_config(20, "max_connections = 4\n");

    let (mut first_stream, initial) = raw_subscribe(&q.socket());
    assert_eq!(
        initial["request_id"], "raw-1",
        "the subscribe request id is echoed"
    );
    assert_eq!(initial["reply"]["type"], "status", "{initial}");
    assert!(initial["error"].is_null(), "{initial}");

    let job = q.submit(&["--name", "raw"], &["sh", "-c", "true"]);
    let pushed = read_response(&mut first_stream);
    assert_eq!(
        pushed["request_id"], "raw-1",
        "every frame echoes the same id"
    );
    assert_eq!(job_in(&pushed["reply"], job)["id"], job, "{pushed}");

    // A second stream does not fit, and is told so instead of being dropped.
    let (_refused_stream, refused) = raw_subscribe(&q.socket());
    assert_eq!(
        refused["error"]["code"], "too_many_subscriptions",
        "{refused}"
    );
    assert!(refused["reply"].is_null(), "{refused}");
    // Ordinary request/response clients still have headroom.
    assert!(q.try_cli(&["daemon", "status"]).status.success());

    // Disconnecting frees the slot again.
    drop(first_stream);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some((_stream, response)) = try_raw_subscribe(&q.socket())
            && response["error"].is_null()
        {
            assert_eq!(response["reply"]["type"], "status", "{response}");
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the subscription slot was never released"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn submit_runs_captures_logs_and_reports() {
    let q = TestQueue::new();
    let job = q.submit(
        &["--name", "hello"],
        &["sh", "-c", "echo out-marker; echo err-marker >&2"],
    );
    q.wait_state(job, "succeeded", Duration::from_secs(10));

    let detail = q.job(job);
    assert_eq!(
        detail["maxParallelRuns"], 1,
        "default limit is the conservative 1"
    );
    assert_eq!(detail["name"], "hello");
    let attempt = &detail["attempts"][0];
    assert_eq!(attempt["state"], "succeeded");
    assert_eq!(attempt["exitCode"], 0);

    let stdout = q.cli(&["logs", &job.to_string()]);
    assert!(stdout.contains("out-marker"), "stdout log: {stdout:?}");
    let stderr = q.cli(&["logs", &job.to_string(), "--stderr"]);
    assert!(stderr.contains("err-marker"), "stderr log: {stderr:?}");
}

#[test]
fn time_limit_excludes_queue_wait_but_bounds_the_whole_attempt() {
    let q = TestQueue::new();

    // This job waits behind the blocker longer than its own time limit, but
    // should still succeed because the clock begins only when its command is
    // spawned.
    let blocker = q.submit(&["--name", "blocker"], &["sleep", "0.6"]);
    let queued = q.submit(
        &["--name", "queued-limit", "--time-limit", "250ms"],
        &["sleep", "0.05"],
    );
    q.wait_state(blocker, "succeeded", Duration::from_secs(10));
    q.wait_state(queued, "succeeded", Duration::from_secs(10));
    assert_eq!(q.job(queued)["timeLimitMs"], 250);

    // The limit covers the complete submitted command and is hard: a group
    // that ignores SIGTERM is escalated after the configured grace period.
    let bounded = q.submit(
        &["--name", "bounded", "--time-limit", "200ms"],
        &["sh", "-c", "trap '' TERM; exec sleep 30"],
    );
    q.wait_state(bounded, "failed", Duration::from_secs(10));
    let detail = q.job(bounded);
    let attempt = &detail["attempts"][0];
    assert_eq!(attempt["state"], "failed");
    assert_eq!(attempt["termSignal"], libc::SIGKILL);
    assert!(
        attempt["message"]
            .as_str()
            .is_some_and(|message| message.contains("time limit of 200 ms exceeded")),
        "attempt detail: {attempt}"
    );
}

#[test]
fn detached_runner_keeps_the_time_limit_across_daemon_restart() {
    let mut q = TestQueue::new();
    let job = q.submit(
        &["--name", "restart-limit", "--time-limit", "300ms"],
        &["sleep", "30"],
    );
    q.wait_state(job, "running", Duration::from_secs(10));

    q.kill_daemon();
    std::thread::sleep(Duration::from_millis(600));
    q.start_daemon();

    q.wait_state(job, "failed", Duration::from_secs(10));
    let detail = q.job(job);
    assert!(
        detail["attempts"][0]["message"]
            .as_str()
            .is_some_and(|message| message.contains("time limit of 300 ms exceeded")),
        "job detail: {detail}"
    );
}

/// Context switches of a process's main thread, voluntary or not.
fn context_switches(pid: i64) -> u64 {
    std::fs::read_to_string(format!("/proc/{pid}/status"))
        .unwrap()
        .lines()
        .filter(|line| line.contains("ctxt_switches"))
        .map(|line| line.split_whitespace().last().unwrap().parse::<u64>().unwrap())
        .sum()
}

/// Supervising an attempt that does nothing must cost next to nothing: 0.4.2
/// ran 75 passes and 150 runner polls in this window at these intervals.
#[test]
fn nothing_wakes_while_a_running_job_and_the_queue_stay_the_same() {
    let q = TestQueue::new();
    let job = q.submit(&["--max-parallel-runs", "1"], &["sleep", "60"]);
    let waiting = q.submit(&["--max-parallel-runs", "1"], &["true"]);
    q.wait_state(job, "running", Duration::from_secs(10));
    let passes = || {
        let status: serde_json::Value =
            serde_json::from_str(&q.cli(&["daemon", "status", "--json"])).unwrap();
        status["passes"].as_u64().unwrap()
    };
    let runner = {
        let dir = q.job(job)["attempts"][0]["logDir"].as_str().unwrap().to_string();
        let identity: serde_json::Value =
            serde_json::from_slice(&std::fs::read(PathBuf::from(dir).join("identity.json")).unwrap())
                .unwrap();
        identity["runner_pid"].as_i64().unwrap()
    };
    // Let the passes that follow the start run out.
    std::thread::sleep(Duration::from_millis(500));
    let (passes_before, switches_before) = (passes(), context_switches(runner));
    for _ in 0..30 {
        q.job(waiting);
        std::thread::sleep(Duration::from_millis(100));
    }
    // The 5 s backstop falls into the window once at most.
    let (passes, switches) = (passes() - passes_before, context_switches(runner) - switches_before);
    assert!(passes <= 1, "{passes} passes while nothing changed");
    assert!(switches <= 5, "{switches} runner wakeups while nothing changed");

    // The backstop is not what notices a change.
    let asked = std::time::Instant::now();
    q.cli(&["cancel", &job.to_string()]);
    q.wait_state(waiting, "succeeded", Duration::from_secs(10));
    assert!(asked.elapsed() < Duration::from_millis(2_500), "took {:?}", asked.elapsed());
}

/// With nothing to run, every thread of the daemon sleeps, before the first
/// job and after the last; what can still make work wakes it.
#[test]
fn an_idle_daemon_does_nothing_until_there_is_work() {
    let q = TestQueue::new();
    let pid = q.daemon.as_ref().unwrap().id();
    let switches = || -> u64 {
        std::fs::read_dir(format!("/proc/{pid}/task"))
            .unwrap()
            .map(|task| context_switches(task.unwrap().file_name().to_str().unwrap().parse().unwrap()))
            .sum()
    };
    // Each half is longer than the 5 s backstop: a write is followed up once,
    // that much later.
    let sleeps = || {
        std::thread::sleep(Duration::from_secs(6));
        let before = switches();
        std::thread::sleep(Duration::from_secs(6));
        assert_eq!(switches() - before, 0, "wakeups while idle");
    };
    sleeps();
    let job = q.submit(&[], &["true"]);
    let held = q.submit(&["--hold"], &["true"]);
    q.wait_state(job, "succeeded", Duration::from_secs(10));
    sleeps();

    // Released behind the daemon's back.
    let db = rusqlite::Connection::open(q.state_dir().join("mlqueue.db")).unwrap();
    db.busy_timeout(Duration::from_secs(5)).unwrap();
    db.execute("UPDATE jobs SET state = 'queued' WHERE id = ?1", [held]).unwrap();
    q.wait_state(held, "succeeded", Duration::from_secs(10));
}

#[test]
fn an_expired_time_limit_wins_over_a_later_cancellation() {
    // Ignoring SIGTERM keeps the command alive past its deadline, so the
    // cancellation arrives within the timeout's kill grace.
    let q = TestQueue::new();
    let job = q.submit(
        &["--name", "timeout-race", "--time-limit", "200ms"],
        &["sh", "-c", "trap '' TERM; while :; do sleep 0.1; done"],
    );
    q.wait_state(job, "running", Duration::from_secs(10));
    std::thread::sleep(Duration::from_millis(300));
    q.cli(&["cancel", &job.to_string()]);

    q.wait_state(job, "failed", Duration::from_secs(10));
    let detail = q.job(job);
    assert!(
        detail["attempts"][0]["message"]
            .as_str()
            .is_some_and(|message| message.contains("time limit of 200 ms exceeded")),
        "job detail: {detail}"
    );
}

#[test]
fn daemon_enforces_the_time_limit_after_the_runner_dies() {
    let q = TestQueue::new();
    let job = q.submit(
        &["--name", "orphan-limit", "--time-limit", "300ms"],
        &["sh", "-c", "trap '' TERM; exec sleep 30"],
    );
    q.wait_state(job, "running", Duration::from_secs(10));

    let detail = q.job(job);
    let attempt_dir = detail["attempts"][0]["logDir"].as_str().unwrap();
    let identity: serde_json::Value = serde_json::from_slice(
        &std::fs::read(PathBuf::from(attempt_dir).join("identity.json")).unwrap(),
    )
    .unwrap();
    let runner_pid = identity["runner_pid"].as_i64().unwrap() as i32;
    assert_eq!(unsafe { libc::kill(runner_pid, libc::SIGKILL) }, 0);

    q.wait_state(job, "failed", Duration::from_secs(10));
    let detail = q.job(job);
    assert!(
        detail["attempts"][0]["message"]
            .as_str()
            .is_some_and(|message| message.contains("time limit exceeded")),
        "job detail: {detail}"
    );
}

#[test]
fn an_early_cancel_does_not_disable_runner_timeout_escalation() {
    let q = TestQueue::new();
    let job = q.submit(
        &["--name", "early-cancel", "--time-limit", "300ms"],
        &["sh", "-c", "trap '' TERM; exec sleep 30"],
    );
    q.wait_state(job, "running", Duration::from_secs(10));
    q.cli(&["cancel", &job.to_string()]);

    // Cancellation remains the terminal classification, but the later hard
    // deadline must still escalate the TERM-ignoring process group.
    q.wait_state(job, "cancelled", Duration::from_secs(10));
    assert_eq!(q.job(job)["attempts"][0]["termSignal"], libc::SIGKILL);
}

#[test]
fn an_early_cancel_does_not_disable_orphan_timeout_escalation() {
    let q = TestQueue::new();
    let job = q.submit(
        &["--name", "orphan-early-cancel", "--time-limit", "300ms"],
        &["sh", "-c", "trap '' TERM; exec sleep 30"],
    );
    q.wait_state(job, "running", Duration::from_secs(10));
    q.cli(&["cancel", &job.to_string()]);

    let detail = q.job(job);
    let attempt_dir = detail["attempts"][0]["logDir"].as_str().unwrap();
    let identity: serde_json::Value = serde_json::from_slice(
        &std::fs::read(PathBuf::from(attempt_dir).join("identity.json")).unwrap(),
    )
    .unwrap();
    let runner_pid = identity["runner_pid"].as_i64().unwrap() as i32;
    assert_eq!(unsafe { libc::kill(runner_pid, libc::SIGKILL) }, 0);

    q.wait_state(job, "cancelled", Duration::from_secs(10));
}

#[test]
fn repeated_cancel_preserves_the_first_request_timestamp() {
    let q = TestQueue::with_runner_poll_ms(500);
    let job = q.submit(
        &["--name", "repeat-cancel", "--time-limit", "300ms"],
        &["sh", "-c", "trap '' TERM; exec sleep 30"],
    );
    q.wait_state(job, "running", Duration::from_secs(10));
    q.cli(&["cancel", &job.to_string()]);

    let attempt_dir = q.job(job)["attempts"][0]["logDir"]
        .as_str()
        .unwrap()
        .to_string();
    let cancel_path = PathBuf::from(&attempt_dir).join("cancel.json");
    let first: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&cancel_path).unwrap()).unwrap();
    std::thread::sleep(Duration::from_millis(350));
    q.cli(&["cancel", &job.to_string(), "--force"]);
    let second: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&cancel_path).unwrap()).unwrap();
    assert_eq!(first["requested_at"], second["requested_at"]);
    assert_eq!(second["force"], true);

    q.wait_state(job, "cancelled", Duration::from_secs(10));
}

#[test]
fn set_time_limit_updates_queued_held_and_live_attempts() {
    let q = TestQueue::new();

    let blocker = q.submit(&["--name", "blocker"], &["sleep", "0.4"]);
    let queued = q.submit(&["--name", "queued-retune"], &["sleep", "30"]);
    let message = q.cli(&["set-time-limit", &queued.to_string(), "200ms"]);
    assert!(message.contains("time limit is now"), "message: {message}");
    assert_eq!(q.job(queued)["timeLimitMs"], 200);
    // Reapplying the same value is a no-op and must not disturb the job.
    q.cli(&["set-time-limit", &queued.to_string(), "200ms"]);
    assert_eq!(q.job(queued)["timeLimitMs"], 200);
    q.wait_state(blocker, "succeeded", Duration::from_secs(10));
    q.wait_state(queued, "failed", Duration::from_secs(10));
    assert!(
        q.job(queued)["attempts"][0]["message"]
            .as_str()
            .is_some_and(|message| message.contains("time limit of 200 ms exceeded")),
        "queued detail: {}",
        q.job(queued)
    );

    let held_blocker = q.submit(&["--name", "held-blocker"], &["sleep", "30"]);
    q.wait_state(held_blocker, "running", Duration::from_secs(10));
    let held = q.submit(&["--name", "held-retune"], &["sleep", "30"]);
    q.cli(&["hold", &held.to_string()]);
    q.cli(&["set-time-limit", &held.to_string(), "200ms"]);
    assert_eq!(q.job(held)["timeLimitMs"], 200);
    assert_eq!(q.job_state(held), "held");
    q.cli(&["release", &held.to_string()]);
    q.cli(&["cancel", &held_blocker.to_string()]);
    q.wait_state(held_blocker, "cancelled", Duration::from_secs(10));
    q.wait_state(held, "failed", Duration::from_secs(10));
    assert!(
        q.job(held)["attempts"][0]["message"]
            .as_str()
            .is_some_and(|message| message.contains("time limit of 200 ms exceeded")),
        "held detail: {}",
        q.job(held)
    );

    // An unlimited live attempt adopts a bound shorter than its elapsed time.
    let shorten = q.submit(&["--name", "live-shorten"], &["sleep", "30"]);
    q.wait_state(shorten, "running", Duration::from_secs(10));
    std::thread::sleep(Duration::from_millis(300));
    let message = q.cli(&["set-time-limit", &shorten.to_string(), "200ms"]);
    assert!(
        message.contains("time limit is now 200ms"),
        "message: {message}"
    );
    q.wait_state(shorten, "failed", Duration::from_secs(10));
    assert!(
        q.job(shorten)["attempts"][0]["message"]
            .as_str()
            .is_some_and(|message| message.contains("time limit of 200 ms exceeded")),
        "shorten detail: {}",
        q.job(shorten)
    );

    // Extending before the original deadline lets the command finish.
    let extend = q.submit(
        &["--name", "live-extend", "--time-limit", "2s"],
        &["sleep", "3"],
    );
    q.wait_state(extend, "running", Duration::from_secs(10));
    q.cli(&["set-time-limit", &extend.to_string(), "30s"]);
    q.wait_state(extend, "succeeded", Duration::from_secs(15));

    // Clearing does too. The original bound would have fired during the sleep.
    let cleared = q.submit(
        &["--name", "live-clear", "--time-limit", "2s"],
        &["sleep", "3"],
    );
    q.wait_state(cleared, "running", Duration::from_secs(10));
    let message = q.cli(&["set-time-limit", &cleared.to_string(), "--clear"]);
    assert!(message.contains("time limit cleared"), "message: {message}");
    assert!(q.job(cleared)["timeLimitMs"].is_null());
    q.wait_state(cleared, "succeeded", Duration::from_secs(15));

    let finished = q.try_cli(&["set-time-limit", &cleared.to_string(), "1s"]);
    assert!(!finished.status.success());
    let stderr = String::from_utf8_lossy(&finished.stderr);
    assert!(stderr.contains("cannot be changed"), "stderr: {stderr}");

    let zero = q.try_cli(&["set-time-limit", "1", "0s"]);
    assert!(!zero.status.success());
    let stderr = String::from_utf8_lossy(&zero.stderr);
    assert!(stderr.contains("at least 1ms"), "stderr: {stderr}");
}

#[test]
fn updated_time_limit_survives_daemon_restart() {
    let mut q = TestQueue::new();
    let job = q.submit(
        &["--name", "restart-retune", "--time-limit", "2s"],
        &["sleep", "30"],
    );
    q.wait_state(job, "running", Duration::from_secs(10));
    q.cli(&["set-time-limit", &job.to_string(), "30s"]);

    q.kill_daemon();
    // Past the launch snapshot. The detached runner has to be enforcing the
    // updated limit, which no longer depends on the daemon staying up.
    std::thread::sleep(Duration::from_millis(2_500));
    q.start_daemon();
    assert_eq!(q.job_state(job), "running", "detail: {}", q.job(job));
    q.cli(&["cancel", &job.to_string()]);
    q.wait_state(job, "cancelled", Duration::from_secs(10));
}

#[test]
fn startup_reconciliation_publishes_a_time_limit_committed_while_down() {
    let mut q = TestQueue::new();
    let job = q.submit(
        &["--name", "republish-limit", "--time-limit", "30s"],
        &["sleep", "30"],
    );
    q.wait_state(job, "running", Duration::from_secs(10));
    let attempt_dir = q.job(job)["attempts"][0]["logDir"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(!PathBuf::from(&attempt_dir).join("limit.json").exists());

    q.kill_daemon();
    // The commit lands with nobody awake to publish limit.json. The launch
    // snapshot is still 30s, so the runner must not time out until reconciliation
    // publishes the shorter bound.
    let conn = mlqueue::db::open(&q.state_dir().join("mlqueue.db")).unwrap();
    mlqueue::db::set_job_time_limit(&conn, job, Some(200), mlqueue::domain::now_ms()).unwrap();
    drop(conn);

    q.start_daemon();
    q.wait_state(job, "failed", Duration::from_secs(10));
    let limit: serde_json::Value = serde_json::from_slice(
        &std::fs::read(PathBuf::from(&attempt_dir).join("limit.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(limit["time_limit_ms"], 200, "republished limit: {limit}");
    assert!(
        q.job(job)["attempts"][0]["message"]
            .as_str()
            .is_some_and(|message| message.contains("time limit of 200 ms exceeded")),
        "detail: {}",
        q.job(job)
    );
}

#[test]
fn set_time_limit_bounds_an_orphaned_attempt() {
    let q = TestQueue::new();
    let job = q.submit(
        &["--name", "orphan-retune", "--time-limit", "30s"],
        &["sh", "-c", "trap '' TERM; exec sleep 30"],
    );
    q.wait_state(job, "running", Duration::from_secs(10));
    let attempt_dir = q.job(job)["attempts"][0]["logDir"]
        .as_str()
        .unwrap()
        .to_string();
    let identity: serde_json::Value = serde_json::from_slice(
        &std::fs::read(PathBuf::from(&attempt_dir).join("identity.json")).unwrap(),
    )
    .unwrap();
    let runner_pid = identity["runner_pid"].as_i64().unwrap() as i32;
    assert_eq!(unsafe { libc::kill(runner_pid, libc::SIGKILL) }, 0);
    q.wait_state(job, "needs_attention", Duration::from_secs(10));
    q.cli(&["set-time-limit", &job.to_string(), "200ms"]);
    q.wait_state(job, "failed", Duration::from_secs(10));
    assert!(
        q.job(job)["attempts"][0]["message"]
            .as_str()
            .is_some_and(|message| message.contains("time limit exceeded")),
        "orphan detail: {}",
        q.job(job)
    );
}

#[test]
fn shortening_a_limit_does_not_reclassify_an_earlier_cancel() {
    let q = TestQueue::new();
    let job = q.submit(
        &["--name", "cancel-then-shorten", "--time-limit", "30s"],
        &["sh", "-c", "trap '' TERM; exec sleep 30"],
    );
    q.wait_state(job, "running", Duration::from_secs(10));
    q.cli(&["cancel", &job.to_string()]);
    q.cli(&["set-time-limit", &job.to_string(), "200ms"]);
    q.wait_state(job, "cancelled", Duration::from_secs(10));
    assert_eq!(q.job(job)["attempts"][0]["state"], "cancelled");
}

#[test]
fn a_backdated_orphan_limit_waits_out_the_grace_period() {
    let q = TestQueue::new();
    let job = q.submit(
        &["--name", "orphan-grace", "--time-limit", "30s"],
        &["sh", "-c", "trap '' TERM; exec sleep 30"],
    );
    q.wait_state(job, "running", Duration::from_secs(10));
    let attempt_dir = q.job(job)["attempts"][0]["logDir"]
        .as_str()
        .unwrap()
        .to_string();
    let identity: serde_json::Value = serde_json::from_slice(
        &std::fs::read(PathBuf::from(&attempt_dir).join("identity.json")).unwrap(),
    )
    .unwrap();
    let runner_pid = identity["runner_pid"].as_i64().unwrap() as i32;
    assert_eq!(unsafe { libc::kill(runner_pid, libc::SIGKILL) }, 0);
    q.wait_state(job, "needs_attention", Duration::from_secs(10));

    let exec: serde_json::Value = serde_json::from_slice(
        &std::fs::read(PathBuf::from(&attempt_dir).join("exec.json")).unwrap(),
    )
    .unwrap();
    let cmd_pid = exec["pid"].as_i64().unwrap() as i32;
    q.cli(&["set-time-limit", &job.to_string(), "1ms"]);
    std::thread::sleep(Duration::from_millis(250));
    assert_eq!(
        unsafe { libc::kill(cmd_pid, 0) },
        0,
        "SIGKILL must wait out the grace period"
    );
    q.wait_state(job, "failed", Duration::from_secs(10));
}

#[test]
fn a_started_timeout_continues_after_the_runner_dies_and_the_limit_is_cleared() {
    let q = TestQueue::new();
    let job = q.submit(
        &["--name", "committed-timeout", "--time-limit", "200ms"],
        &["sh", "-c", "trap '' TERM; exec sleep 30"],
    );
    q.wait_state(job, "running", Duration::from_secs(10));
    let attempt_dir = q.job(job)["attempts"][0]["logDir"]
        .as_str()
        .unwrap()
        .to_string();
    let timeout_path = PathBuf::from(&attempt_dir).join("timeout.json");
    wait_for(
        "the runner to commit the timeout",
        Duration::from_secs(10),
        || timeout_path.exists(),
    );
    let identity: serde_json::Value = serde_json::from_slice(
        &std::fs::read(PathBuf::from(&attempt_dir).join("identity.json")).unwrap(),
    )
    .unwrap();
    let runner_pid = identity["runner_pid"].as_i64().unwrap() as i32;
    assert_eq!(unsafe { libc::kill(runner_pid, libc::SIGKILL) }, 0);
    q.cli(&["set-time-limit", &job.to_string(), "--clear"]);
    q.wait_state(job, "failed", Duration::from_secs(10));
    assert!(
        q.job(job)["attempts"][0]["message"]
            .as_str()
            .is_some_and(|message| message.contains("time limit exceeded")),
        "detail: {}",
        q.job(job)
    );
}

#[test]
fn late_observation_of_a_drained_orphan_is_lost_not_timed_out() {
    let mut q = TestQueue::new();
    let marker = q.dir.path().join("orphan-drained-marker");
    let marker_arg = format!("echo run >> {}; sleep 0.1", marker.display());
    let job = q.submit(
        &[
            "--name",
            "drained-orphan",
            "--time-limit",
            "1s",
            "--max-attempts",
            "2",
        ],
        &["sh", "-c", &marker_arg],
    );
    q.wait_state(job, "running", Duration::from_secs(10));

    let detail = q.job(job);
    let attempt_dir = detail["attempts"][0]["logDir"].as_str().unwrap();
    let identity: serde_json::Value = serde_json::from_slice(
        &std::fs::read(PathBuf::from(attempt_dir).join("identity.json")).unwrap(),
    )
    .unwrap();
    let runner_pid = identity["runner_pid"].as_i64().unwrap() as i32;
    q.kill_daemon();
    assert_eq!(unsafe { libc::kill(runner_pid, libc::SIGKILL) }, 0);

    // The command drains before its limit, but recovery does not observe the
    // empty group until after the nominal deadline.
    std::thread::sleep(Duration::from_millis(1_200));
    q.start_daemon();
    q.wait_state(job, "lost", Duration::from_secs(10));
    assert_eq!(
        q.job(job)["attemptCount"],
        1,
        "lost work must not auto-retry"
    );
    assert_eq!(
        std::fs::read_to_string(&marker).unwrap().lines().count(),
        1,
        "the unknown command must not be duplicated"
    );
}

#[test]
fn submit_resolves_relative_executables_against_the_job_cwd() {
    let q = TestQueue::new();
    // Only the job's --cwd contains the script; the daemon's own working
    // directory (the crate root under `cargo test`) does not. A relative
    // command launches from the job cwd, so validation must look there.
    let bin = q.dir.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    let script = bin.join("hello.sh");
    std::fs::write(&script, "#!/bin/sh\necho cwd-relative-marker\n").unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

    let job = q.submit(&["--name", "relative-exe"], &["bin/hello.sh"]);
    q.wait_state(job, "succeeded", Duration::from_secs(10));
    let stdout = q.cli(&["logs", &job.to_string()]);
    assert!(
        stdout.contains("cwd-relative-marker"),
        "stdout log: {stdout:?}"
    );

    // A genuinely missing relative executable is still rejected, and the
    // message names the resolved path so the mistake is visible.
    let cwd = q.dir.path().to_str().unwrap();
    let rejected = q.try_cli(&[
        "submit",
        "--name",
        "missing-exe",
        "--cwd",
        cwd,
        "--",
        "bin/nope.sh",
    ]);
    assert!(
        !rejected.status.success(),
        "missing executable must be rejected"
    );
    let stderr = String::from_utf8_lossy(&rejected.stderr);
    assert!(
        stderr.contains("bin/nope.sh") && stderr.contains(cwd),
        "rejection should name the resolved path: {stderr}"
    );
}

#[test]
fn submit_resolves_relative_and_empty_path_entries_against_the_job_cwd() {
    let q = TestQueue::new();
    let bin = q.dir.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    for script in [
        bin.join("mlq-path-command"),
        q.dir.path().join("mlq-path-command"),
    ] {
        std::fs::write(&script, "#!/bin/sh\necho path-command-marker\n").unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    for path in ["PATH=bin", "PATH=", "PATH=/does/not/exist:"] {
        let job = q.submit(&["--env", path], &["mlq-path-command"]);
        q.wait_state(job, "succeeded", Duration::from_secs(10));
        assert!(
            q.cli(&["logs", &job.to_string()])
                .contains("path-command-marker")
        );
    }
}

#[test]
fn status_displays_long_job_names() {
    let q = TestQueue::new();
    let name = "long-job-name-now-fits-in-status";
    q.submit(&["--name", name], &["sleep", "1"]);

    let status = q.cli(&["status"]);
    assert!(
        status.contains(name),
        "long job name was truncated: {status}"
    );
    let header = status
        .lines()
        .find(|line| line.starts_with("JOB "))
        .unwrap();
    assert!(
        header.chars().count() <= 80,
        "status header is wider than 80 columns: {header}"
    );
}

#[test]
fn follow_tts_announces_completion_and_the_next_running_job() {
    let mut q = TestQueue::new();
    let fake_bin = q.dir.path().join("fake-bin");
    std::fs::create_dir(&fake_bin).unwrap();
    let fake_tts = fake_bin.join("tts");
    std::fs::write(
        &fake_tts,
        "#!/bin/sh\nprintf 'ARGS: %s\\n' \"$*\" >> \"$MLQ_TTS_LOG\"\ncat >> \"$MLQ_TTS_LOG\"\nprintf '\\n' >> \"$MLQ_TTS_LOG\"\n",
    )
    .unwrap();
    std::fs::set_permissions(&fake_tts, std::fs::Permissions::from_mode(0o755)).unwrap();
    let tts_log = q.dir.path().join("tts.log");

    let mut command = Command::new(env!("CARGO_BIN_EXE_mlq"));
    q.apply_env(&mut command);
    command
        .arg("follow-tts")
        .env("MLQ_TTS_LOG", &tts_log)
        .env(
            "PATH",
            format!(
                "{}:{}",
                fake_bin.display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        )
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut follower = KillOnDrop(Some(command.spawn().unwrap()));
    wait_for("initial TTS announcement", Duration::from_secs(5), || {
        std::fs::read_to_string(&tts_log).is_ok_and(|text| text.contains("Queue monitor started"))
    });
    let duplicate = q.try_cli(&["follow-tts"]);
    assert!(!duplicate.status.success());
    assert!(
        String::from_utf8_lossy(&duplicate.stderr).contains("already running"),
        "{}",
        String::from_utf8_lossy(&duplicate.stderr)
    );

    let first = q.submit(&["--name", "tts-first"], &["sleep", "0.4"]);
    let next = q.submit(&["--name", "tts-next"], &["sleep", "2"]);
    q.wait_state(next, "running", Duration::from_secs(10));
    let expected_finished = format!("job {first}, tts first finished successfully");
    let expected_running = format!("Now running: job {next}, tts next");
    let deadline = Instant::now() + Duration::from_secs(10);
    let spoken = loop {
        let spoken = std::fs::read_to_string(&tts_log).unwrap_or_default();
        if spoken.contains(&expected_finished) && spoken.contains(&expected_running) {
            break spoken;
        }
        if Instant::now() >= deadline {
            break spoken;
        }
        std::thread::sleep(Duration::from_millis(50));
    };

    // The durable event cursor survives a daemon restart while the follower
    // and managed command remain alive.
    q.kill_daemon();
    q.start_daemon();
    q.wait_state(next, "succeeded", Duration::from_secs(10));
    let expected_next_finished = format!("job {next}, tts next finished successfully");
    wait_for(
        "post-restart TTS announcement",
        Duration::from_secs(10),
        || {
            std::fs::read_to_string(&tts_log)
                .is_ok_and(|text| text.contains(&expected_next_finished))
        },
    );

    follower.stop();
    assert!(
        spoken.contains(&expected_finished),
        "missing finish announcement:\n{spoken}"
    );
    assert!(
        spoken.contains(&expected_running),
        "missing running announcement:\n{spoken}"
    );
    assert!(
        spoken.contains("ARGS: speak --daemon --level status --text-stdin"),
        "{spoken}"
    );
    assert!(
        !spoken.contains("--backend"),
        "default TTS backend was overridden: {spoken}"
    );
}

#[test]
fn default_limit_serializes_jobs() {
    let q = TestQueue::new();
    let slow = q.submit(&["--name", "slow"], &["sleep", "1.5"]);
    let fast = q.submit(&["--name", "fast"], &["sh", "-c", "true"]);
    q.wait_state(slow, "running", Duration::from_secs(10));

    // While the exclusive job runs, the second must wait. As the blocked
    // queue head it immediately becomes the protected job.
    let fast_view = q.job(fast);
    assert_eq!(
        fast_view["state"], "queued",
        "second maxParallelRuns=1 job must wait"
    );
    assert!(
        fast_view["eligibility"]
            .as_str()
            .unwrap()
            .starts_with("protected_drain"),
        "unexpected eligibility: {fast_view}"
    );

    q.wait_state(slow, "succeeded", Duration::from_secs(10));
    q.wait_state(fast, "succeeded", Duration::from_secs(10));
}

#[test]
fn three_wide_jobs_share_and_a_fourth_waits() {
    let q = TestQueue::new();
    let jobs: Vec<i64> = (0..4)
        .map(|i| {
            q.submit(
                &[
                    "--max-parallel-runs",
                    "3",
                    "--name",
                    &format!("cleanrl-{i}"),
                ],
                &["sleep", "1.2"],
            )
        })
        .collect();

    // Exactly three run together; the fourth queues behind the formula.
    wait_for("three concurrent leases", Duration::from_secs(10), || {
        q.status()["activeLeases"].as_u64() == Some(3)
    });
    let running: Vec<String> = jobs.iter().map(|&j| q.job_state(j)).collect();
    assert_eq!(
        running
            .iter()
            .filter(|s| *s == "running" || *s == "starting")
            .count(),
        3
    );
    assert_eq!(running.iter().filter(|s| *s == "queued").count(), 1);

    // The invariant holds throughout: never more than three leases.
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let leases = q.status()["activeLeases"].as_u64().unwrap();
        assert!(leases <= 3, "over-admission: {leases} active leases");
        if jobs.iter().all(|&j| q.job_state(j) == "succeeded") {
            break;
        }
        assert!(Instant::now() < deadline, "jobs did not finish");
        std::thread::sleep(Duration::from_millis(60));
    }
}

#[test]
fn restrictive_job_is_protected_and_the_backfill_window_stays_open() {
    let q = TestQueue::new();
    // Three permissive jobs fill the 3-wide set; `gate` finishes first.
    let a = q.submit(
        &["--max-parallel-runs", "3", "--name", "a"],
        &["sleep", "4"],
    );
    let b = q.submit(
        &["--max-parallel-runs", "3", "--name", "b"],
        &["sleep", "4"],
    );
    let gate = q.submit(
        &["--max-parallel-runs", "3", "--name", "gate"],
        &["sleep", "1"],
    );
    for job in [a, b, gate] {
        q.wait_state(job, "running", Duration::from_secs(10));
    }

    // The exclusive job is the eligible head and cannot start beside the
    // 3-wide set: it becomes the protected job.
    let exclusive = q.submit(
        &["--max-parallel-runs", "1", "--name", "exclusive"],
        &["sh", "-c", "true"],
    );
    wait_for("reservation to exist", Duration::from_secs(5), || {
        q.status()["reservation"]["protectedJob"].as_i64() == Some(exclusive)
    });

    // Submitted after protection, but the original blockers are still
    // running: the open window lets these permissive jobs use slots in FIFO
    // order rather than idling them.
    let backfill = q.submit(
        &["--max-parallel-runs", "3", "--name", "backfill"],
        &["sleep", "1"],
    );
    let late = q.submit(
        &["--max-parallel-runs", "3", "--name", "late"],
        &["sleep", "1"],
    );
    let status = q.status();
    assert_eq!(
        status["reservation"]["backfillWindowOpen"], true,
        "window must be open: {status}"
    );
    assert!(
        status["reservation"]["backfillCutoff"].is_null(),
        "no cutoff while open: {status}"
    );
    let late_view = q.job(late);
    assert!(
        late_view["eligibility"]
            .as_str()
            .unwrap()
            .starts_with("backfill_window_open"),
        "late job must be bypass-eligible in the open window: {late_view}"
    );

    // The earlier backfill job takes the first open slot; the late job follows
    // when another slot opens, all while the protected job keeps waiting.
    q.wait_state(backfill, "running", Duration::from_secs(10));
    assert_eq!(q.job_state(exclusive), "queued");
    q.wait_state(late, "running", Duration::from_secs(10));
    assert_eq!(q.job_state(exclusive), "queued");
    let status = q.status();
    for consumed in [backfill, late] {
        assert!(
            status["reservation"]["consumedBypasses"]
                .as_array()
                .unwrap()
                .contains(&serde_json::json!(consumed)),
            "bypass of job {consumed} must be recorded: {status}"
        );
    }

    // Full drain: the protected job starts alone and succeeds.
    q.wait_state(exclusive, "succeeded", Duration::from_secs(20));
    assert!(q.job(exclusive)["finishedAt"].as_i64() >= q.job(late)["finishedAt"].as_i64());
}

#[test]
fn frontier_freezes_once_the_original_blockers_drain() {
    let q = TestQueue::new();
    // Long enough that both blockers are still running through the submits
    // below even on a loaded machine; the freeze is then deterministic.
    let a = q.submit(
        &["--max-parallel-runs", "3", "--name", "a"],
        &["sleep", "4"],
    );
    let b = q.submit(
        &["--max-parallel-runs", "3", "--name", "b"],
        &["sleep", "4"],
    );
    for job in [a, b] {
        q.wait_state(job, "running", Duration::from_secs(10));
    }
    let exclusive = q.submit(
        &["--max-parallel-runs", "1", "--name", "exclusive"],
        &["sh", "-c", "true"],
    );
    wait_for("reservation to exist", Duration::from_secs(5), || {
        q.status()["reservation"]["protectedJob"].as_i64() == Some(exclusive)
    });

    // Open window: the post-protection job takes the third slot immediately.
    let occupant = q.submit(
        &["--max-parallel-runs", "3", "--name", "occupant"],
        &["sleep", "20"],
    );
    q.wait_state(occupant, "running", Duration::from_secs(10));

    // The original blockers drain; the occupant (a mere backfill) does not
    // hold the window open, so the frontier freezes.
    q.wait_state(a, "succeeded", Duration::from_secs(10));
    q.wait_state(b, "succeeded", Duration::from_secs(10));
    wait_for("frontier to freeze", Duration::from_secs(5), || {
        q.status()["reservation"]["backfillWindowOpen"] == serde_json::json!(false)
    });
    let cutoff = q.status()["reservation"]["backfillCutoff"]
        .as_i64()
        .unwrap();
    assert!(
        cutoff >= occupant,
        "cutoff must cover everything submitted before the freeze"
    );

    // Submitted after the freeze: may no longer pass the protected job, even
    // though two slots are open beside the occupant.
    let frozen_out = q.submit(
        &["--max-parallel-runs", "3", "--name", "frozen-out"],
        &["sh", "-c", "true"],
    );
    let frozen_view = q.job(frozen_out);
    assert!(
        frozen_view["eligibility"]
            .as_str()
            .unwrap()
            .starts_with("behind_backfill_cutoff"),
        "post-freeze submission must wait: {frozen_view}"
    );
    assert_eq!(q.job_state(exclusive), "queued");

    // Drain the occupant: the protected job runs alone, then the frozen-out
    // job follows.
    q.cli(&["cancel", &occupant.to_string()]);
    q.wait_state(exclusive, "succeeded", Duration::from_secs(20));
    q.wait_state(frozen_out, "succeeded", Duration::from_secs(20));
    assert!(q.job(frozen_out)["finishedAt"].as_i64() >= q.job(exclusive)["finishedAt"].as_i64());
}

#[test]
fn reservation_and_consumed_bypasses_survive_daemon_restart() {
    let mut q = TestQueue::new();
    // Same shape as the open-window test, but long enough to straddle a
    // daemon crash while the reservation and one consumed bypass exist.
    let a = q.submit(
        &["--max-parallel-runs", "3", "--name", "a"],
        &["sleep", "8"],
    );
    let b = q.submit(
        &["--max-parallel-runs", "3", "--name", "b"],
        &["sleep", "8"],
    );
    let gate = q.submit(
        &["--max-parallel-runs", "3", "--name", "gate"],
        &["sleep", "1"],
    );
    for job in [a, b, gate] {
        q.wait_state(job, "running", Duration::from_secs(10));
    }
    let exclusive = q.submit(
        &["--max-parallel-runs", "1", "--name", "exclusive"],
        &["sh", "-c", "true"],
    );
    wait_for("reservation to exist", Duration::from_secs(5), || {
        q.status()["reservation"]["protectedJob"].as_i64() == Some(exclusive)
    });
    let backfill = q.submit(
        &["--max-parallel-runs", "3", "--name", "backfill"],
        &["sleep", "2"],
    );
    let late = q.submit(
        &["--max-parallel-runs", "3", "--name", "late"],
        &["sh", "-c", "true"],
    );

    // The bypass is consumed, then the daemon crashes.
    q.wait_state(backfill, "running", Duration::from_secs(10));
    q.kill_daemon();
    q.start_daemon();

    // The restarted daemon restores the reservation and the consumed set
    // from the database, and re-derives the open window from the still-live
    // initial blockers rather than recomputing fairness from events.
    let status = q.status();
    assert_eq!(
        status["reservation"]["protectedJob"].as_i64(),
        Some(exclusive)
    );
    assert_eq!(
        status["reservation"]["backfillWindowOpen"], true,
        "blockers still run: {status}"
    );
    assert!(
        status["reservation"]["consumedBypasses"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!(backfill)),
        "consumed bypass must survive the restart: {status}"
    );
    assert_eq!(q.job_state(exclusive), "queued");
    assert!(
        q.job(late)["eligibility"]
            .as_str()
            .unwrap()
            .starts_with("backfill_window_open"),
        "the window stays open across the restart"
    );

    // The late job takes a slot once the backfill finishes, while the
    // original blockers still run and the protected job keeps waiting.
    q.wait_state(late, "succeeded", Duration::from_secs(30));
    assert_eq!(q.job_state(a), "running");
    assert_eq!(q.job_state(exclusive), "queued");

    // Drain everything: the protected job still starts.
    q.cli(&["cancel", &a.to_string()]);
    q.cli(&["cancel", &b.to_string()]);
    q.wait_state(exclusive, "succeeded", Duration::from_secs(30));
}

#[test]
fn cancelling_the_protected_job_invalidates_the_reservation() {
    let q = TestQueue::new();
    let a = q.submit(
        &["--max-parallel-runs", "3", "--name", "a"],
        &["sleep", "6"],
    );
    let b = q.submit(
        &["--max-parallel-runs", "3", "--name", "b"],
        &["sleep", "6"],
    );
    for job in [a, b] {
        q.wait_state(job, "running", Duration::from_secs(10));
    }
    let exclusive = q.submit(
        &["--max-parallel-runs", "1", "--name", "exclusive"],
        &["sleep", "5"],
    );
    wait_for("reservation to exist", Duration::from_secs(5), || {
        q.status()["reservation"]["protectedJob"].as_i64() == Some(exclusive)
    });

    // The open window admits the late job into the third slot; its bypass is
    // consumed under the standing reservation.
    let late = q.submit(
        &["--max-parallel-runs", "3", "--name", "late"],
        &["sleep", "6"],
    );
    q.wait_state(late, "running", Duration::from_secs(10));
    assert_eq!(q.job_state(exclusive), "queued");

    // Cancelling the protected job invalidates the reservation entirely:
    // later submissions no longer answer to any frontier.
    q.cli(&["cancel", &exclusive.to_string()]);
    wait_for(
        "reservation to be invalidated",
        Duration::from_secs(5),
        || q.status()["reservation"].is_null(),
    );
    let free = q.submit(
        &["--max-parallel-runs", "4", "--name", "free"],
        &["sh", "-c", "true"],
    );
    let free_view = q.job(free);
    assert!(
        free_view["eligibility"]
            .as_str()
            .is_none_or(|reason| !reason.contains("backfill")),
        "no reservation may constrain the queue after invalidation: {free_view}"
    );
    assert_eq!(q.job_state(a), "running");
    assert_eq!(q.job_state(b), "running");
}

#[test]
fn unsupported_reservation_blocks_admission_until_resolved() {
    let mut q = TestQueue::new();
    let a = q.submit(
        &["--max-parallel-runs", "3", "--name", "a"],
        &["sleep", "10"],
    );
    let b = q.submit(
        &["--max-parallel-runs", "3", "--name", "b"],
        &["sleep", "10"],
    );
    for job in [a, b] {
        q.wait_state(job, "running", Duration::from_secs(10));
    }
    let exclusive = q.submit(
        &["--max-parallel-runs", "1", "--name", "exclusive"],
        &["sh", "-c", "true"],
    );
    wait_for("reservation to exist", Duration::from_secs(5), || {
        q.status()["reservation"]["protectedJob"].as_i64() == Some(exclusive)
    });

    // Rewrite the active reservation to a semantics version this daemon does
    // not implement, as a bad upgrade or downgrade would leave behind.
    q.kill_daemon();
    {
        let conn = mlqueue::db::open(&q.state_dir().join("mlqueue.db")).unwrap();
        conn.execute(
            "UPDATE scheduler_reservation SET semantics_version = 99 WHERE status = 'active'",
            [],
        )
        .unwrap();
    }
    q.start_daemon();

    // The daemon must refuse ordinary admission rather than guess: a new
    // compatible job queues even though a slot is open beside a and b.
    wait_for("admission to block", Duration::from_secs(5), || {
        q.status()["admissionBlocked"] == serde_json::json!(true)
    });
    let stuck = q.submit(
        &["--max-parallel-runs", "3", "--name", "stuck"],
        &["sh", "-c", "true"],
    );
    std::thread::sleep(Duration::from_millis(400));
    assert_eq!(q.job_state(stuck), "queued");

    // Cancelling the protected job resolves the uninterpretable reservation;
    // admission must heal without a daemon restart.
    q.cli(&["cancel", &exclusive.to_string()]);
    q.wait_state(stuck, "succeeded", Duration::from_secs(10));
    assert_eq!(q.status()["admissionBlocked"], serde_json::json!(false));
}

#[test]
fn cancel_terminates_and_frees_the_lease() {
    let q = TestQueue::new();
    let job = q.submit(&["--name", "long"], &["sleep", "60"]);
    q.wait_state(job, "running", Duration::from_secs(10));

    // Cancel of live work is async: report intent, not a false "is now running".
    let out = q.cli(&["cancel", &job.to_string()]);
    assert!(
        out.contains("cancel requested") && !out.contains("is now running"),
        "cancel of a live job should report async cancel intent, got: {out:?}"
    );
    q.wait_state(job, "cancelled", Duration::from_secs(10));

    // The lease is gone: an exclusive job starts immediately.
    let next = q.submit(&["--name", "next"], &["sh", "-c", "true"]);
    q.wait_state(next, "succeeded", Duration::from_secs(10));
}

#[test]
fn force_cancel_escalates_to_sigkill_after_grace() {
    let q = TestQueue::new();
    // Ignores SIGTERM; only SIGKILL can end the shell loop.
    let job = q.submit(
        &["--name", "stubborn"],
        &["sh", "-c", "trap '' TERM; while true; do sleep 0.2; done"],
    );
    q.wait_state(job, "running", Duration::from_secs(10));

    q.cli(&["cancel", &job.to_string(), "--force"]);
    q.wait_state(job, "cancelled", Duration::from_secs(15));
}

#[test]
fn restart_republishes_a_force_upgrade_over_an_older_cancel_artifact() {
    let mut q = TestQueue::new();
    let job = q.submit(
        &["--name", "force-upgrade-recovery"],
        &[
            "sh",
            "-c",
            "trap '' TERM; touch force-cancel-ready; exec sleep 30",
        ],
    );
    q.wait_state(job, "running", Duration::from_secs(10));
    wait_for("command to ignore TERM", Duration::from_secs(10), || {
        q.dir.path().join("force-cancel-ready").exists()
    });
    q.cli(&["cancel", &job.to_string()]);
    let detail = q.job(job);
    let cancel_path =
        PathBuf::from(detail["attempts"][0]["logDir"].as_str().unwrap()).join("cancel.json");
    let original: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&cancel_path).unwrap()).unwrap();
    assert_eq!(original["force"], false);

    // Model a crash after the force upgrade commits but before publication.
    // The detached runner keeps supervising the TERM-ignoring command.
    q.kill_daemon();
    {
        let conn = mlqueue::db::open(&q.state_dir().join("mlqueue.db")).unwrap();
        assert_eq!(
            conn.execute(
                "UPDATE attempts SET cancel_force = 1 WHERE job_id = ?1",
                [job],
            )
            .unwrap(),
            1
        );
    }
    q.start_daemon();

    q.wait_state(job, "cancelled", Duration::from_secs(10));
    let recovered: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&cancel_path).unwrap()).unwrap();
    assert_eq!(recovered["force"], true);
    assert_eq!(recovered["requested_at"], original["requested_at"]);
    assert_eq!(q.job(job)["attempts"][0]["termSignal"], libc::SIGKILL);
}

#[test]
fn idempotency_key_replays_and_conflicts() {
    let q = TestQueue::new();
    let args = |name: &str| {
        vec![
            "--idempotency-key".to_string(),
            "test-key-1".to_string(),
            "submit".to_string(),
            "--json".to_string(),
            "--name".to_string(),
            name.to_string(),
            "--cwd".to_string(),
            q.dir.path().to_str().unwrap().to_string(),
            "--".to_string(),
            "sh".to_string(),
            "-c".to_string(),
            "true".to_string(),
        ]
    };
    let run = |name: &str| -> Output {
        let owned = args(name);
        let refs: Vec<&str> = owned.iter().map(String::as_str).collect();
        q.try_cli(&refs)
    };
    let parse = |output: &Output| -> serde_json::Value {
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).unwrap()
    };
    let first = parse(&run("same"));
    let second = parse(&run("same"));
    assert_eq!(
        first["id"], second["id"],
        "identical retry must not duplicate the job"
    );

    // Same key, different payload: stable conflict, no third job.
    let output = run("different");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("idempotency_conflict"), "stderr: {stderr}");
}

#[test]
fn retry_policy_reattempts_then_fails() {
    let q = TestQueue::new();
    let job = q.submit(
        &[
            "--name",
            "flaky",
            "--max-attempts",
            "2",
            "--retry-delay",
            "100ms",
        ],
        &["sh", "-c", "exit 1"],
    );
    q.wait_state(job, "failed", Duration::from_secs(15));
    let detail = q.job(job);
    assert_eq!(
        detail["attemptCount"], 2,
        "retry policy must run a second attempt"
    );
    assert_eq!(detail["attempts"][1]["state"], "failed");

    // Manual retry grants one more attempt.
    q.cli(&["retry", &job.to_string()]);
    q.wait_state(job, "failed", Duration::from_secs(15));
    assert_eq!(q.job(job)["attemptCount"], 3);
}

#[test]
fn failed_dependencies_cascade_skips_and_run_terminal_cleanup() {
    let q = TestQueue::new();
    let parent = q.submit(
        &[
            "--name",
            "parent",
            "--max-attempts",
            "2",
            "--retry-delay",
            "800ms",
        ],
        &["sh", "-c", "exit 3"],
    );
    let child = q.submit(
        &["--name", "child", "--after-success", &parent.to_string()],
        &["sh", "-c", "true"],
    );
    let grandchild = q.submit(
        &[
            "--name",
            "grandchild",
            "--after-success",
            &child.to_string(),
        ],
        &["sh", "-c", "true"],
    );
    let cleanup = q.submit(
        &["--name", "cleanup", "--after-terminal", &parent.to_string()],
        &["sh", "-c", "true"],
    );

    // The parent is not terminal between automatic attempts, so neither
    // dependency condition resolves during the retry window.
    wait_for(
        "parent retry to be scheduled",
        Duration::from_secs(10),
        || {
            let view = q.job(parent);
            view["state"] == "queued" && view["attemptCount"] == 1
        },
    );
    assert_eq!(q.job_state(child), "queued");
    assert!(
        q.job(child)["eligibility"]
            .as_str()
            .unwrap()
            .starts_with("waiting_for_dependencies")
    );
    assert_eq!(q.job_state(cleanup), "queued");

    q.wait_state(parent, "failed", Duration::from_secs(15));
    q.wait_state(child, "skipped", Duration::from_secs(10));
    q.wait_state(grandchild, "skipped", Duration::from_secs(10));
    q.wait_state(cleanup, "succeeded", Duration::from_secs(10));
    assert_eq!(
        q.try_cli(&["follow", &child.to_string()]).status.code(),
        Some(1),
        "waiting on a skipped job returns a stable generic failure"
    );

    let child_view = q.job(child);
    assert_eq!(child_view["dependencies"][0]["condition"], "succeeded");
    assert_eq!(child_view["dependencies"][0]["resolution"], "violated");
    assert_eq!(child_view["dependencies"][0]["parentOutcome"], "failed");
    let cleanup_view = q.job(cleanup);
    assert_eq!(cleanup_view["dependencies"][0]["condition"], "terminal");
    assert_eq!(cleanup_view["dependencies"][0]["resolution"], "satisfied");

    // Retrying the parent cannot change latched descendant outcomes.
    q.cli(&["retry", &parent.to_string()]);
    q.wait_state(parent, "failed", Duration::from_secs(15));
    assert_eq!(q.job_state(child), "skipped");
    assert_eq!(q.job_state(cleanup), "succeeded");
}

#[test]
fn successful_dependencies_persist_across_daemon_restart() {
    let mut q = TestQueue::new();
    let parent = q.submit(&["--name", "parent"], &["sh", "-c", "sleep 1; true"]);
    let child = q.submit(
        &["--name", "child", "--after-success", &parent.to_string()],
        &["sh", "-c", "true"],
    );
    assert!(
        q.job(child)["eligibility"]
            .as_str()
            .unwrap()
            .starts_with("waiting_for_dependencies")
    );

    q.kill_daemon();
    q.start_daemon();
    q.wait_state(parent, "succeeded", Duration::from_secs(15));
    q.wait_state(child, "succeeded", Duration::from_secs(10));
}

#[test]
fn dependency_submission_rejects_a_missing_parent_atomically() {
    let q = TestQueue::new();
    let before = q.status()["jobs"].as_array().unwrap().len();
    let output = q.try_cli(&[
        "submit",
        "--after-success",
        "999999",
        "--cwd",
        q.dir.path().to_str().unwrap(),
        "--",
        "sh",
        "-c",
        "true",
    ]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("not_found"));
    assert_eq!(q.status()["jobs"].as_array().unwrap().len(), before);
}

#[test]
fn daemon_crash_neither_kills_nor_duplicates_running_work() {
    let q = TestQueue::new();
    let marker = q.dir.path().join("ran-count");
    let script = format!("sleep 1.5; echo done >> {}", marker.display());
    let job = q.submit(&["--name", "survivor"], &["sh", "-c", &script]);
    q.wait_state(job, "running", Duration::from_secs(10));

    let mut q = q;
    q.kill_daemon();
    std::thread::sleep(Duration::from_millis(300));
    q.start_daemon();

    // The worker kept running through the crash; the restarted daemon adopts
    // it and finalizes the durable result exactly once.
    q.wait_state(job, "succeeded", Duration::from_secs(15));
    wait_for("marker file", Duration::from_secs(5), || marker.exists());
    let content = std::fs::read_to_string(&marker).unwrap();
    assert_eq!(content, "done\n", "command must have run exactly once");

    // Queue still fully operational after recovery.
    let next = q.submit(&["--name", "post-restart"], &["sh", "-c", "true"]);
    q.wait_state(next, "succeeded", Duration::from_secs(10));
}

#[test]
fn hold_excludes_from_scheduling_until_release() {
    let q = TestQueue::new();
    let blocker = q.submit(&["--name", "blocker"], &["sleep", "1"]);
    let held = q.submit(&["--name", "held"], &["sh", "-c", "true"]);
    q.cli(&["hold", &held.to_string()]);
    q.wait_state(blocker, "succeeded", Duration::from_secs(10));

    // Slot is free but the held job must not start.
    std::thread::sleep(Duration::from_millis(400));
    let view = q.job(held);
    assert_eq!(view["state"], "held");
    assert_eq!(view["eligibility"], "held");

    q.cli(&["release", &held.to_string()]);
    q.wait_state(held, "succeeded", Duration::from_secs(10));
}

#[test]
fn pause_blocks_new_starts_until_unpause() {
    let mut q = TestQueue::new();

    let running = q.submit(&["--name", "running"], &["sleep", "2"]);
    q.wait_state(running, "running", Duration::from_secs(5));

    assert_eq!(q.cli(&["pause"]).trim(), "queue paused");
    assert_eq!(q.status()["paused"], serde_json::json!(true));
    assert_eq!(q.cli_json(&["daemon", "status", "--json"])["paused"], true);
    assert_eq!(q.cli_json(&["pause", "--json"])["paused"], true);

    let queued = q.submit(&["--name", "queued"], &["sh", "-c", "true"]);
    q.wait_state(running, "succeeded", Duration::from_secs(10));
    std::thread::sleep(Duration::from_millis(400));
    let view = q.job(queued);
    assert_eq!(view["state"], "queued");
    assert_eq!(view["eligibility"], "paused");

    q.kill_daemon();
    q.start_daemon();
    std::thread::sleep(Duration::from_millis(400));
    assert_eq!(q.job_state(queued), "queued");
    assert_eq!(q.status()["paused"], serde_json::json!(true));

    assert_eq!(q.cli(&["unpause"]).trim(), "queue unpaused");
    q.wait_state(queued, "succeeded", Duration::from_secs(10));
    assert_eq!(q.status()["paused"], serde_json::json!(false));
}

#[test]
fn second_daemon_instance_is_refused() {
    let q = TestQueue::new();
    let mut second = q.spawn_daemon();
    let status = second.wait().unwrap();
    assert!(
        !status.success(),
        "second daemon must refuse to start while the lock is held"
    );
}

#[test]
fn set_max_parallel_runs_updates_queued_and_live_jobs_safely() {
    let q = TestQueue::new();
    let first = q.submit(
        &["--max-parallel-runs", "2", "--name", "first"],
        &["sleep", "30"],
    );
    let second = q.submit(
        &["--max-parallel-runs", "2", "--name", "second"],
        &["sleep", "30"],
    );
    for job in [first, second] {
        q.wait_state(job, "running", Duration::from_secs(10));
    }

    let queued = q.submit(
        &["--max-parallel-runs", "2", "--name", "tune-me"],
        &["sleep", "30"],
    );

    // Reapplying the same value is a true no-op, including for this protected
    // queue head; it must not perturb the active reservation.
    q.cli(&["set-max-parallel-runs", &queued.to_string(), "2"]);
    assert_eq!(q.status()["reservation"]["protectedJob"], queued);

    q.cli(&["set-max-parallel-runs", &queued.to_string(), "3"]);
    assert_eq!(q.job(queued)["maxParallelRuns"], 3);
    // Both active declarations still cap the machine at two, so changing only
    // the queued candidate cannot admit it.
    assert_eq!(q.job_state(queued), "queued");

    // Raising one live declaration is not enough; raising both opens the third
    // slot and the queued job starts on the mutation-triggered scheduler pass.
    let message = q.cli(&["set-max-parallel-runs", &first.to_string(), "3"]);
    assert!(
        message.contains("maxParallelRuns is now 3"),
        "message: {message}"
    );
    assert_eq!(q.job_state(queued), "queued");
    q.cli(&["set-max-parallel-runs", &second.to_string(), "3"]);
    q.wait_state(queued, "running", Duration::from_secs(10));

    // Job, attempt, and lease views all reflect the live change.
    for job in [first, second] {
        let detail = q.job(job);
        assert_eq!(detail["maxParallelRuns"], 3);
        assert_eq!(detail["attempts"][0]["maxParallelRuns"], 3);
    }
    assert_eq!(q.status()["effectiveLimit"], 3);

    // Three leases are active. Lowering one declaration to 2 makes the set
    // temporarily oversubscribed (no preemption); the limit still applies to
    // future admissions, and the job/attempt/lease copies all update now.
    q.cli(&["set-max-parallel-runs", &first.to_string(), "2"]);
    let detail = q.job(first);
    assert_eq!(detail["maxParallelRuns"], 2);
    assert_eq!(detail["attempts"][0]["maxParallelRuns"], 2);
    assert_eq!(q.status()["effectiveLimit"], 2);
    assert_eq!(q.status()["activeLeases"], 3);

    // A fourth job must stay queued while three leases remain and the
    // effective declaration is only 2.
    let fourth = q.submit(
        &["--max-parallel-runs", "3", "--name", "must-wait"],
        &["sleep", "30"],
    );
    std::thread::sleep(Duration::from_millis(400));
    assert_eq!(q.job_state(fourth), "queued");

    // After the third lease drains, two remain at effective limit 2; still no
    // room for a third start until someone else finishes or limits rise.
    q.cli(&["cancel", &queued.to_string()]);
    q.wait_state(queued, "cancelled", Duration::from_secs(10));
    assert_eq!(q.status()["activeLeases"], 2);
    assert_eq!(q.status()["effectiveLimit"], 2);
    std::thread::sleep(Duration::from_millis(400));
    assert_eq!(q.job_state(fourth), "queued");

    // Raise the tight declaration so three can coexist again; the waiter
    // admits on the mutation-triggered scheduler pass.
    q.cli(&["set-max-parallel-runs", &first.to_string(), "3"]);
    q.wait_state(fourth, "running", Duration::from_secs(10));
    assert_eq!(q.status()["activeLeases"], 3);
    assert_eq!(q.status()["effectiveLimit"], 3);

    for job in [first, second, fourth] {
        q.cli(&["cancel", &job.to_string()]);
        q.wait_state(job, "cancelled", Duration::from_secs(10));
    }
}

#[test]
fn set_priority_updates_queued_jobs_and_rejects_running() {
    let q = TestQueue::new();
    let blocker = q.submit(&["--name", "blocker"], &["sleep", "30"]);
    q.wait_state(blocker, "running", Duration::from_secs(10));

    let first = q.submit(&["--name", "first", "--priority", "0"], &["sleep", "30"]);
    let second = q.submit(&["--name", "second", "--priority", "0"], &["sleep", "30"]);
    assert_eq!(
        q.status()["reservation"]["protectedJob"].as_i64(),
        Some(first),
        "FIFO protection while priorities are equal"
    );

    // Same value is a no-op that leaves the protected reservation alone.
    let message = q.cli(&["set-priority", &first.to_string(), "0"]);
    assert!(message.contains("priority is now 0"), "message: {message}");
    assert_eq!(
        q.status()["reservation"]["protectedJob"].as_i64(),
        Some(first)
    );

    // Raising a later job above the protected head supersedes the reservation.
    let message = q.cli(&["set-priority", &second.to_string(), "2"]);
    assert!(message.contains("priority is now 2"), "message: {message}");
    assert_eq!(q.job(second)["priority"], 2);
    assert_eq!(
        q.status()["reservation"]["protectedJob"].as_i64(),
        Some(second)
    );

    // Held jobs may also be retuned before release.
    q.cli(&["hold", &first.to_string()]);
    q.cli(&["set-priority", &first.to_string(), "-1"]);
    assert_eq!(q.job(first)["priority"], -1);
    assert_eq!(q.job_state(first), "held");

    // Running work cannot change priority (no preemption).
    let output = q.try_cli(&["set-priority", &blocker.to_string(), "9"]);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("queued or held"), "stderr: {stderr}");
    assert_eq!(q.job(blocker)["priority"], 0);

    // Negative priorities parse as a positional value.
    q.cli(&["release", &first.to_string()]);
    q.cli(&["set-priority", &first.to_string(), "-4"]);
    assert_eq!(q.job(first)["priority"], -4);

    q.cli(&["cancel", &blocker.to_string()]);
    q.wait_state(blocker, "cancelled", Duration::from_secs(10));
    q.wait_state(second, "running", Duration::from_secs(10));
    assert_eq!(q.job_state(first), "queued");

    q.cli(&["cancel", &second.to_string()]);
    q.wait_state(second, "cancelled", Duration::from_secs(10));
    q.wait_state(first, "running", Duration::from_secs(10));
    q.cli(&["cancel", &first.to_string()]);
    q.wait_state(first, "cancelled", Duration::from_secs(10));
}

#[test]
fn signed_priorities_strictly_order_queued_jobs_without_preempting_running_work() {
    let q = TestQueue::new();
    let blocker = q.submit(
        &["--priority", "-5", "--name", "running-low-priority"],
        &["sleep", "30"],
    );
    q.wait_state(blocker, "running", Duration::from_secs(10));

    let low = q.submit(&["--priority", "-1", "--name", "low"], &["sleep", "30"]);
    let default = q.submit(&["--name", "default"], &["sleep", "30"]);
    let high = q.submit(&["--priority", "1", "--name", "high"], &["sleep", "30"]);

    // Higher-priority arrivals supersede queued reservations, not active
    // leases. The already-running negative-priority job remains untouched.
    assert_eq!(q.job_state(blocker), "running");
    assert_eq!(q.job(high)["priority"], 1);
    assert_eq!(q.job(default)["priority"], 0);
    assert_eq!(q.job(low)["priority"], -1);
    assert_eq!(
        q.status()["reservation"]["protectedJob"].as_i64(),
        Some(high)
    );
    assert!(
        q.job(default)["eligibility"]
            .as_str()
            .unwrap()
            .starts_with("waiting_for_higher_priority"),
        "default-priority work should wait behind priority 1"
    );
    let status = q.cli(&["status"]);
    assert!(status.contains("PRI"), "status header: {status}");

    q.cli(&["cancel", &blocker.to_string()]);
    q.wait_state(blocker, "cancelled", Duration::from_secs(10));
    q.wait_state(high, "running", Duration::from_secs(10));
    assert_eq!(q.job_state(default), "queued");
    assert_eq!(q.job_state(low), "queued");

    q.cli(&["cancel", &high.to_string()]);
    q.wait_state(high, "cancelled", Duration::from_secs(10));
    q.wait_state(default, "running", Duration::from_secs(10));
    assert_eq!(q.job_state(low), "queued");

    q.cli(&["cancel", &default.to_string()]);
    q.wait_state(default, "cancelled", Duration::from_secs(10));
    q.wait_state(low, "running", Duration::from_secs(10));
    q.cli(&["cancel", &low.to_string()]);
    q.wait_state(low, "cancelled", Duration::from_secs(10));
}

#[test]
fn follow_blocks_until_terminal_and_exits_with_the_outcome() {
    let q = TestQueue::new();

    let ok = q.submit(&["--name", "ok"], &["sh", "-c", "sleep 0.3; true"]);
    let output = q.try_cli(&["follow", &ok.to_string()]);
    assert!(
        output.status.success(),
        "follow on a succeeding job must exit 0"
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("succeeded"));

    let bad = q.submit(&["--name", "bad"], &["sh", "-c", "exit 3"]);
    let output = q.try_cli(&["follow", &bad.to_string()]);
    assert_eq!(
        output.status.code(),
        Some(3),
        "follow must propagate the command's exit code"
    );

    let hurt = q.submit(&["--name", "hurt"], &["sh", "-c", "kill -SEGV $$"]);
    let output = q.try_cli(&["follow", &hurt.to_string()]);
    assert_eq!(
        output.status.code(),
        Some(128 + 11),
        "signal deaths map to 128+N"
    );

    let slow = q.submit(&["--name", "slow"], &["sleep", "5"]);
    let output = q.try_cli(&["follow", &slow.to_string(), "--timeout", "300ms"]);
    assert_eq!(
        output.status.code(),
        Some(124),
        "follow --timeout expiry must exit 124"
    );
    // Cancelling before launch would finalize without a signal; the 128+15
    // mapping is only defined for a delivered SIGTERM.
    q.wait_state(slow, "running", Duration::from_secs(10));
    q.cli(&["cancel", &slow.to_string()]);
    let output = q.try_cli(&["follow", &slow.to_string()]);
    assert_eq!(
        output.status.code(),
        Some(128 + 15),
        "cancellation by SIGTERM maps to 128+15"
    );
}

#[test]
fn logs_follow_reports_the_terminal_outcome() {
    let q = TestQueue::new();
    // Tail a live job so the follow loop crosses the running→terminal edge.
    let job = q.submit(
        &["--name", "tail-me"],
        &["sh", "-c", "echo body-marker; sleep 0.8; exit 7"],
    );
    q.wait_state(job, "running", Duration::from_secs(10));

    let output = q.try_cli(&["logs", &job.to_string(), "--follow"]);
    assert_eq!(
        output.status.code(),
        Some(7),
        "follow must reflect the attempt outcome"
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("body-marker"));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("attempt 1 failed"),
        "missing terminal report: {stderr}"
    );

    // Without --follow the command only prints current logs; a failed job
    // must not turn that read into a failure.
    let output = q.try_cli(&["logs", &job.to_string()]);
    assert!(output.status.success());

    // Following a succeeding job drains, reports, and exits 0.
    let fine = q.submit(
        &["--name", "tail-fine"],
        &["sh", "-c", "echo fine-marker; sleep 0.5"],
    );
    q.wait_state(fine, "running", Duration::from_secs(10));
    let output = q.try_cli(&["logs", &fine.to_string(), "--follow"]);
    assert!(output.status.success(), "follow on success must exit 0");
    assert!(String::from_utf8_lossy(&output.stdout).contains("fine-marker"));
    assert!(String::from_utf8_lossy(&output.stderr).contains("attempt 1 succeeded"));
}

#[test]
fn see_prints_detail_and_latest_stdout() {
    let q = TestQueue::new();
    let empty = q.try_cli(&["see"]);
    assert!(!empty.status.success());
    assert!(
        String::from_utf8_lossy(&empty.stderr).contains("no jobs"),
        "empty queue: {}",
        String::from_utf8_lossy(&empty.stderr)
    );

    let older = q.submit(
        &["--name", "older", "--env", "MLQ_SEE_MARK=older-stdout-only"],
        &["sh", "-c", "echo \"$MLQ_SEE_MARK\""],
    );
    q.wait_state(older, "succeeded", Duration::from_secs(10));
    let job = q.submit(
        &["--name", "see-me", "--env", "MLQ_SEE_MARK=see-stdout-only"],
        &["sh", "-c", "echo \"$MLQ_SEE_MARK\""],
    );
    q.wait_state(job, "succeeded", Duration::from_secs(10));

    let shown = q.cli(&["see", &job.to_string()]);
    assert!(shown.contains(&format!("job {job} [see-me]")), "{shown}");
    assert!(shown.contains("see-stdout-only"), "{shown}");
    assert!(!shown.contains("older-stdout-only"), "{shown}");

    let latest = q.cli(&["see"]);
    assert!(latest.contains(&format!("job {job} [see-me]")), "{latest}");
    assert!(latest.contains("see-stdout-only"), "{latest}");
    assert!(!latest.contains("older-stdout-only"), "{latest}");

    let json = q.cli_json(&["see", "--json"]);
    assert_eq!(json["id"], job);
    assert_eq!(json["name"], "see-me");

    let missing = q.try_cli(&["see", "999"]);
    assert!(!missing.status.success());
    assert!(
        String::from_utf8_lossy(&missing.stderr).contains("not found"),
        "missing job: {}",
        String::from_utf8_lossy(&missing.stderr)
    );
}

fn spawn_follower(q: &TestQueue, args: &[&str]) -> KillOnDrop {
    let mut command = Command::new(env!("CARGO_BIN_EXE_mlq"));
    q.apply_env(&mut command);
    KillOnDrop(Some(
        command
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    ))
}

fn follower_output(mut follower: KillOnDrop) -> Output {
    follower.0.take().unwrap().wait_with_output().unwrap()
}

fn follow_events(output: &Output) -> Vec<serde_json::Value> {
    assert!(
        output.stderr.is_empty(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout.clone())
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).expect("compact NDJSON event"))
        .collect()
}

// An explicitly enabled healthy check proves the CLI consumed a running
// snapshot. Probing subscription quotas races the follower for its own slot.
fn follow_barrier(q: &TestQueue, name: &str) -> (PathBuf, PathBuf) {
    let marker = q.dir.path().join(format!("{name}-ready"));
    let config = q.dir.path().join(format!("{name}.toml"));
    std::fs::write(
        &config,
        format!(
            r#"
events = ["warning"]
[[checks]]
id = "ready"
command = ["sh", "-c", "touch '{}'; echo '{{\"findings\":[]}}'"]
"#,
            marker.display()
        ),
    )
    .unwrap();
    (config, marker)
}

#[test]
fn follow_is_final_only_unless_selected_and_subscribes_through_retries() {
    let q = TestQueue::new();
    let job = q.submit(&["--max-attempts", "2", "--retry-delay", "100ms"],
        &["sh", "-c", "while ! test -e proceed; do sleep 0.05; done; if test -e retried; then exit 7; else touch retried; exit 8; fi"]);
    q.wait_state(job, "running", Duration::from_secs(5));
    let marker = q.dir.path().join("must-not-execute");
    let config = q.dir.path().join("follow.toml");
    std::fs::write(
        &config,
        format!(
            r#"
events = ["started", "warning", "retry", "attention"]
[[checks]]
id = "forbidden"
command = ["touch", "{}"]
every = "1s"
[[hooks]]
events = ["started", "warning", "retry", "attention"]
command = ["touch", "{}"]
"#,
            marker.display(),
            marker.display()
        ),
    )
    .unwrap();
    let id = job.to_string();
    let (selected_config, selected_ready) = follow_barrier(&q, "selected");
    let quiet = spawn_follower(&q, &["follow", &id, "--json", "--timeout", "10s"]);
    let selected = spawn_follower(
        &q,
        &[
            "follow",
            &id,
            "--config",
            selected_config.to_str().unwrap(),
            "--events",
            "started,retry,warning",
            "--json",
            "--timeout",
            "10s",
        ],
    );
    let overridden = spawn_follower(
        &q,
        &[
            "follow",
            &id,
            "--config",
            config.to_str().unwrap(),
            "--only-finish",
            "--json",
            "--timeout",
            "10s",
        ],
    );
    wait_for("selected follower attached", Duration::from_secs(5), || {
        selected_ready.exists()
    });
    std::fs::write(q.dir.path().join("proceed"), "").unwrap();
    let quiet = follower_output(quiet);
    let selected = follower_output(selected);
    let overridden = follower_output(overridden);
    for result in [&quiet, &selected, &overridden] {
        assert_eq!(result.status.code(), Some(7), "{result:?}");
    }
    for result in [&quiet, &overridden] {
        let events = follow_events(result);
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0]["event"], "finished");
        assert_eq!(events[0]["state"], "failed");
        assert_eq!(events[0]["exitCode"], 7);
    }
    let events = follow_events(&selected);
    let kinds: Vec<_> = events
        .iter()
        .map(|event| event["event"].as_str().unwrap())
        .collect();
    // Attachment does not invent/replay attempt 1's start; attempt 2 is live.
    assert_eq!(kinds, ["retry", "started", "finished"]);
    assert_eq!(events[0]["attempt"], 1);
    assert_eq!(events[1]["attempt"], 2);
    assert!(
        !marker.exists(),
        "only-finish must prevent intermediate script execution"
    );
}

#[test]
fn follow_checks_deduplicate_before_invoking_notification_hooks() {
    let q = TestQueue::new();
    let job = q.submit(
        &[],
        &["sh", "-c", "while ! test -e finished; do sleep 0.1; done"],
    );
    let marker = q.dir.path().join("checked");
    let notified = q.dir.path().join("notified");
    let checker = q.dir.path().join("check");
    std::fs::write(
        &checker,
        format!(
            r#"#!/bin/sh
cat >/dev/null
echo checked >> '{}'
echo '{{"findings":[{{"key":"ema-declining","message":"EMA declined"}}]}}'
"#,
            marker.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&checker, std::fs::Permissions::from_mode(0o700)).unwrap();
    let hook = q.dir.path().join("notify");
    std::fs::write(
        &hook,
        format!(
            r#"#!/bin/sh
cat >> '{}'
echo >> '{}'
echo never-forward-hook-output
"#,
            notified.display(),
            notified.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o700)).unwrap();
    let config = q.dir.path().join("follow.toml");
    std::fs::write(
        &config,
        r#"
events = ["warning"]
[[checks]]
id = "training"
command = ["./check"]
every = "1s"
[[hooks]]
events = ["warning"]
command = ["./notify"]
"#,
    )
    .unwrap();
    let follower = spawn_follower(
        &q,
        &[
            "follow",
            &job.to_string(),
            "--config",
            config.to_str().unwrap(),
            "--json",
            "--timeout",
            "15s",
        ],
    );
    wait_for("three local checks", Duration::from_secs(10), || {
        std::fs::read_to_string(&marker).is_ok_and(|value| value.lines().count() >= 3)
    });
    std::fs::write(q.dir.path().join("finished"), "").unwrap();
    let result = follower_output(follower);
    assert!(result.status.success(), "{result:?}");
    let events = follow_events(&result);
    assert_eq!(events.len(), 2, "{events:?}");
    assert_eq!(events[0]["event"], "warning");
    assert_eq!(events[0]["findings"][0]["key"], "ema-declining");
    assert_eq!(events[1]["event"], "finished");
    let notifications: Vec<serde_json::Value> = std::fs::read_to_string(notified)
        .unwrap()
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(notifications.len(), 1, "{notifications:?}");
    assert_eq!(notifications[0]["event"], "warning");
}

#[test]
fn quiet_follow_timeout_and_disconnect_never_claim_completion_or_cancel_job() {
    let mut q = TestQueue::new();
    q.cli(&["pause"]);
    let job = q.submit(&[], &["sleep", "30"]);
    let result = q.try_cli(&["follow", &job.to_string(), "--timeout", "50ms", "--json"]);
    assert_eq!(result.status.code(), Some(124), "{result:?}");
    assert!(result.stdout.is_empty());
    assert_eq!(q.job_state(job), "queued");
    q.cli(&["unpause"]);
    let (config, ready) = follow_barrier(&q, "disconnect");
    let follower = spawn_follower(
        &q,
        &[
            "follow",
            &job.to_string(),
            "--config",
            config.to_str().unwrap(),
            "--timeout",
            "10s",
            "--reconnect-timeout",
            "300ms",
            "--json",
        ],
    );
    wait_for("attached quiet follower", Duration::from_secs(5), || {
        ready.exists()
    });
    q.stop_daemon();
    let result = follower_output(follower);
    q.start_daemon();
    q.cli(&["cancel", &job.to_string()]);
    q.wait_state(job, "cancelled", Duration::from_secs(5));
    // A daemon gone past the reconnect bound is neither the job's outcome nor
    // a generic error.
    assert_eq!(result.status.code(), Some(200), "{result:?}");
    assert!(result.stdout.is_empty(), "{result:?}");
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert!(stderr.contains("stayed unreachable"), "{stderr}");
}

#[test]
fn follow_reconnects_across_daemon_restarts_without_losing_or_repeating_events() {
    let mut q = TestQueue::new();
    let job = q.submit(
        &["--max-attempts", "2", "--retry-delay", "100ms"],
        &["sh", "-c", "while ! test -e proceed; do sleep 0.05; done; if test -e retried; then exit 7; else touch retried; exit 8; fi"],
    );
    q.wait_state(job, "running", Duration::from_secs(5));
    let (config, ready) = follow_barrier(&q, "restart");
    let mut follower = spawn_follower(
        &q,
        &[
            "follow",
            &job.to_string(),
            "--config",
            config.to_str().unwrap(),
            "--events",
            "started,retry,warning",
            "--json",
            "--timeout",
            "60s",
            "--reconnect-timeout",
            "30s",
        ],
    );
    wait_for("attached follower", Duration::from_secs(5), || {
        ready.exists()
    });
    let mut alive = || follower.0.as_mut().unwrap().try_wait().unwrap().is_none();

    // A graceful restart while the attempt runs on.
    q.stop_daemon();
    std::thread::sleep(Duration::from_millis(300));
    assert!(alive(), "the follower must outlive a stopped daemon");
    q.start_daemon();
    assert_eq!(q.job_state(job), "running");

    // A crash, during which attempt 1 exits: its outcome and the retry are
    // committed only after the restart and must still reach the follower once.
    q.kill_daemon();
    std::fs::write(q.dir.path().join("proceed"), "").unwrap();
    std::thread::sleep(Duration::from_millis(500));
    assert!(alive(), "the follower must outlive a crashed daemon");
    q.start_daemon();

    let result = follower_output(follower);
    assert_eq!(result.status.code(), Some(7), "{result:?}");
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert!(stderr.contains("reconnecting for up to 30s"), "{stderr}");
    assert!(stderr.contains("reconnected to mlqd"), "{stderr}");
    let events: Vec<serde_json::Value> = String::from_utf8(result.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).expect("compact NDJSON event"))
        .collect();
    let kinds: Vec<_> = events
        .iter()
        .map(|event| event["event"].as_str().unwrap())
        .collect();
    assert_eq!(kinds, ["retry", "started", "finished"], "{events:?}");
    assert_eq!(events[0]["attempt"], 1);
    assert_eq!(events[1]["attempt"], 2);
    assert!(events[0]["eventId"].as_i64() < events[1]["eventId"].as_i64());
    assert_eq!(events[2]["state"], "failed");
    assert_eq!(events[2]["exitCode"], 7);
}

#[test]
fn follower_hook_cannot_replace_an_observed_terminal_outcome_with_timeout() {
    let q = TestQueue::new();
    let job = q.submit(&[], &["true"]);
    q.wait_state(job, "succeeded", Duration::from_secs(5));
    let config = q.dir.path().join("follow.toml");
    std::fs::write(
        &config,
        r#"
[[hooks]]
events = ["finished"]
command = ["sleep", "0.3"]
timeout = "1s"
"#,
    )
    .unwrap();
    let result = q.try_cli(&[
        "follow",
        &job.to_string(),
        "--config",
        config.to_str().unwrap(),
        "--json",
        "--timeout",
        "100ms",
    ]);
    assert_eq!(result.status.code(), Some(0), "{result:?}");
    let events = follow_events(&result);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["exitCode"], 0);
}

#[test]
fn follower_signals_clean_up_checker_and_hook_process_groups() {
    let q = TestQueue::new();
    for (kind, signal) in [("check", libc::SIGINT), ("hook", libc::SIGTERM)] {
        let job = if kind == "check" {
            q.submit(&[], &["sleep", "30"])
        } else {
            let job = q.submit(&[], &["true"]);
            q.wait_state(job, "succeeded", Duration::from_secs(5));
            job
        };
        let parent_path = q.dir.path().join(format!("{kind}-parent"));
        let child_path = q.dir.path().join(format!("{kind}-child"));
        let config = q.dir.path().join(format!("{kind}.toml"));
        let section = if kind == "check" {
            "events = [\"warning\"]\n[[checks]]\nid = \"long\""
        } else {
            "[[hooks]]\nevents = [\"finished\"]"
        };
        std::fs::write(
            &config,
            format!(
                r#"{section}
command = ["sh", "-c", "echo $$ > \"$1\"; sleep 30 & echo $! > \"$2\"; wait", "sh", "{}", "{}"]
timeout = "30s"
"#,
                parent_path.display(),
                child_path.display()
            ),
        )
        .unwrap();
        let follower = spawn_follower(
            &q,
            &[
                "follow",
                &job.to_string(),
                "--config",
                config.to_str().unwrap(),
                "--json",
                "--timeout",
                "10s",
            ],
        );
        wait_for(
            "monitor subprocess and descendant",
            Duration::from_secs(5),
            || {
                std::fs::read_to_string(&child_path)
                    .is_ok_and(|text| text.trim().parse::<i32>().is_ok())
            },
        );
        let parent: i32 = std::fs::read_to_string(parent_path)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let child: i32 = std::fs::read_to_string(child_path)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_eq!(
            unsafe { libc::kill(follower.0.as_ref().unwrap().id() as i32, signal) },
            0
        );
        let result = follower_output(follower);
        // Clean up the actual queued workload independently of the monitor.
        if kind == "check" {
            assert_eq!(
                q.job_state(job),
                "running",
                "stopping a follower must not cancel its job"
            );
            q.cli(&["cancel", &job.to_string()]);
            q.wait_state(job, "cancelled", Duration::from_secs(5));
        }
        let alive = |pid| {
            std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
                !matches!(
                    stat.rsplit_once(')').unwrap().1.split_whitespace().next(),
                    Some("Z" | "X")
                )
            })
        };
        // Avoid leaking the reproduction processes if this regression returns.
        let deadline = Instant::now() + Duration::from_secs(3);
        while (alive(parent) || alive(child)) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        let leaked = alive(parent) || alive(child);
        if leaked {
            unsafe {
                libc::killpg(parent, libc::SIGKILL);
            }
        }
        assert!(
            !leaked,
            "{kind} subprocess group survived follower termination"
        );
        assert_eq!(result.status.code(), Some(128 + signal), "{result:?}");
    }
}

#[test]
fn follower_preempts_slow_intermediate_hooks_and_cleans_up_on_broken_pipe() {
    use std::io::{BufRead, Read};
    let q = TestQueue::new();
    for close_pipe in [false, true] {
        let marker = q.dir.path().join(format!("hook-{close_pipe}"));
        let finished = q.dir.path().join(format!("finish-{close_pipe}"));
        let job = q.submit(
            &[],
            &[
                "sh",
                "-c",
                &format!(
                    "while ! test -e '{}'; do sleep 0.05; done",
                    finished.display()
                ),
            ],
        );
        let config = q.dir.path().join(format!("pipe-{close_pipe}.toml"));
        std::fs::write(&config, format!(r#"
events = ["warning"]
[[checks]]
id = "check"
command = ["sh", "-c", "echo '{{\"findings\":[{{\"key\":\"warning\",\"message\":\"attention\"}}]}}'"]
[[hooks]]
events = ["warning"]
command = ["sh", "-c", "echo $$ > '{}'; sleep 30 & wait"]
timeout = "30s"
"#, marker.display())).unwrap();
        let mut follower = spawn_follower(
            &q,
            &[
                "follow",
                &job.to_string(),
                "--config",
                config.to_str().unwrap(),
                "--json",
                "--timeout",
                "5s",
            ],
        );
        let mut reader =
            std::io::BufReader::new(follower.0.as_mut().unwrap().stdout.take().unwrap());
        let mut first = String::new();
        reader.read_line(&mut first).unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&first).unwrap()["event"],
            "warning"
        );
        wait_for(
            "slow intermediate hook started",
            Duration::from_secs(3),
            || {
                std::fs::read_to_string(&marker)
                    .is_ok_and(|text| text.trim().parse::<i32>().is_ok())
            },
        );
        let pid: i32 = std::fs::read_to_string(&marker)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let mut remaining = if close_pipe {
            drop(reader);
            None
        } else {
            Some(reader)
        };
        std::fs::write(&finished, "").unwrap();
        let result = follower_output(follower);
        let alive = || {
            std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
                !matches!(
                    stat.rsplit_once(')').unwrap().1.split_whitespace().next(),
                    Some("Z" | "X")
                )
            })
        };
        let deadline = Instant::now() + Duration::from_secs(3);
        while alive() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        let leaked = alive();
        if leaked {
            unsafe {
                libc::killpg(pid, libc::SIGKILL);
            }
        }
        assert!(
            !leaked,
            "intermediate hook survived completion/pipe closure"
        );
        assert_eq!(
            result.status.code(),
            Some(if close_pipe { 141 } else { 0 }),
            "{result:?}"
        );
        assert!(result.stderr.is_empty(), "{result:?}");
        if let Some(reader) = &mut remaining {
            let mut final_output = String::new();
            reader.read_to_string(&mut final_output).unwrap();
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(final_output.trim()).unwrap()["event"],
                "finished"
            );
        }
    }
}

/// A checkpointing workload: attempt 1 runs until it is asked to yield,
/// then exits with the yield code; later attempts run `then`.
const YIELDING_WORKLOAD: &str = r#"echo "job=$MLQ_JOB_ID attempt=$MLQ_ATTEMPT signal=$MLQ_YIELD_SIGNAL code=$MLQ_YIELD_EXIT_CODE"
if [ "$MLQ_ATTEMPT" != 1 ]; then exec sh -c "$1"; fi
trap 'echo checkpointed; exit 75' USR1
while :; do sleep 0.05; done"#;

fn yield_queue() -> TestQueue {
    TestQueue::with_config(20, "allow_noninteractive_yield = true\n")
}

fn attempt_states(q: &TestQueue, job: i64) -> Vec<String> {
    q.job(job)["attempts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|attempt| attempt["state"].as_str().unwrap().to_string())
        .collect()
}

#[test]
fn a_yielded_job_keeps_its_id_and_dependents_and_runs_after_waiting_work() {
    let q = yield_queue();
    let job = q.submit(
        &["--name", "trainer", "--yield-signal", "USR1"],
        &["sh", "-c", YIELDING_WORKLOAD, "workload", "exit 0"],
    );
    q.wait_state(job, "running", Duration::from_secs(10));
    let waiting = q.submit(&["--name", "waiting"], &["sh", "-c", "sleep 0.3"]);
    let probe = q.submit(
        &["--name", "probe", "--after-success", &job.to_string()],
        &["true"],
    );

    let out = q.cli(&["yield", &job.to_string(), "--reason", "let the queue drain"]);
    assert!(out.contains("yield requested"), "{out}");
    // Asking again is not an error, and the first reason stands.
    q.cli(&["yield", &job.to_string(), "--reason", "second ask"]);

    q.wait_state(probe, "succeeded", Duration::from_secs(20));
    assert_eq!(q.job_state(job), "succeeded");
    assert_eq!(q.job_state(waiting), "succeeded");
    assert_eq!(attempt_states(&q, job), ["yielded", "succeeded"]);

    let detail = q.job(job);
    assert_eq!(detail["yieldCount"], 1);
    assert_eq!(detail["yieldPolicy"]["signal"], "SIGUSR1");
    assert_eq!(detail["attempts"][0]["exitCode"], 75);
    assert_eq!(detail["attempts"][0]["yieldReason"], "let the queue drain");
    // The waiting job ran in the gap, before the second attempt was admitted.
    let waiting_finished = q.job(waiting)["finishedAt"].as_i64().unwrap();
    assert!(detail["attempts"][1]["createdAt"].as_i64().unwrap() >= waiting_finished);

    let first = q.cli(&["logs", &job.to_string(), "--attempt", "1"]);
    assert!(
        first.contains(&format!("job={job} attempt=1 signal=SIGUSR1 code=75"))
            && first.contains("checkpointed"),
        "{first}"
    );
    let second = q.cli(&["logs", &job.to_string(), "--attempt", "2"]);
    assert!(second.contains(&format!("job={job} attempt=2")), "{second}");
}

#[test]
fn yielded_attempts_do_not_consume_the_retry_budget() {
    let q = yield_queue();
    // Attempt 2 fails once; attempt 3 succeeds. With max-attempts 2, that
    // retry only happens if the yielded attempt was not counted.
    let job = q.submit(
        &[
            "--name",
            "budget",
            "--yield-signal",
            "usr2",
            "--max-attempts",
            "2",
        ],
        &[
            "sh",
            "-c",
            &YIELDING_WORKLOAD.replace("USR1", "USR2"),
            "workload",
            r#"[ "$MLQ_ATTEMPT" = 3 ]"#,
        ],
    );
    q.wait_state(job, "running", Duration::from_secs(10));
    q.cli(&["yield", &job.to_string(), "--reason", "test", "--hold"]);
    q.wait_state(job, "held", Duration::from_secs(10));
    assert!(
        q.job(job)["stateReason"]
            .as_str()
            .is_some_and(|reason| reason.contains("yielded: test")),
        "{}",
        q.job(job)
    );
    q.cli(&["release", &job.to_string()]);
    q.wait_state(job, "succeeded", Duration::from_secs(20));
    assert_eq!(attempt_states(&q, job), ["yielded", "failed", "succeeded"]);
}

#[test]
fn yield_is_refused_unless_the_job_opted_in_and_someone_is_waiting() {
    let q = yield_queue();
    let plain = q.submit(&["--name", "plain"], &["sleep", "30"]);
    q.wait_state(plain, "running", Duration::from_secs(10));
    let refused = q.try_cli(&["yield", &plain.to_string(), "--reason", "mine now"]);
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("did not opt into"));
    q.cli(&["cancel", &plain.to_string(), "--force"]);
    q.wait_state(plain, "cancelled", Duration::from_secs(10));

    let job = q.submit(
        &["--name", "alone", "--yield-signal", "USR1"],
        &["sh", "-c", YIELDING_WORKLOAD, "workload", "exit 0"],
    );
    q.wait_state(job, "running", Duration::from_secs(10));
    // Nothing would run ahead of it, so yielding would only cost work.
    let pointless = q.try_cli(&["yield", &job.to_string(), "--reason", "idle"]);
    assert!(!pointless.status.success());
    assert!(String::from_utf8_lossy(&pointless.stderr).contains("--hold"));
    // A higher-priority job also keeps its place over lower-priority waiters.
    q.submit(&["--name", "lower", "--priority", "-1"], &["true"]);
    assert!(
        !q.try_cli(&["yield", &job.to_string(), "--reason", "idle"])
            .status
            .success()
    );
    assert_eq!(attempt_states(&q, job), ["running"]);
    assert_eq!(q.job(job)["yieldRequest"], serde_json::Value::Null);
    q.cli(&["cancel", &job.to_string()]);
    q.wait_state(job, "cancelled", Duration::from_secs(10));
}

#[test]
fn yield_requires_a_terminal_unless_the_daemon_allows_otherwise() {
    let q = TestQueue::new();
    let job = q.submit(
        &["--name", "trainer", "--yield-signal", "USR1"],
        &["sh", "-c", YIELDING_WORKLOAD, "workload", "exit 0"],
    );
    q.wait_state(job, "running", Duration::from_secs(10));
    q.submit(&["--name", "waiting"], &["true"]);
    let refused = q.try_cli(&["yield", &job.to_string(), "--reason", "agent"]);
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("interactive terminal"));
    assert_eq!(attempt_states(&q, job), ["running"]);
    q.cli(&["cancel", &job.to_string()]);
    q.wait_state(job, "cancelled", Duration::from_secs(10));
}

#[test]
fn a_declined_yield_leaves_the_outcome_to_the_command_and_cancel_still_wins() {
    let q = yield_queue();
    // Handles the signal (no checkpoint yet) and keeps running.
    let job = q.submit(
        &["--name", "no-checkpoint", "--yield-signal", "USR1"],
        &[
            "sh",
            "-c",
            "trap 'echo not yet' USR1; while :; do sleep 0.05; done",
        ],
    );
    q.wait_state(job, "running", Duration::from_secs(10));
    q.submit(&["--name", "waiting"], &["true"]);
    q.cli(&["yield", &job.to_string(), "--reason", "try"]);
    wait_for("the yield to be delivered", Duration::from_secs(10), || {
        q.cli(&["logs", &job.to_string()]).contains("not yet")
    });
    assert_eq!(q.job_state(job), "running");
    wait_for(
        "the delivery to be recorded",
        Duration::from_secs(10),
        || q.job(job)["yieldRequest"]["delivered"] == true,
    );
    assert_eq!(q.job(job)["yieldRequest"]["hold"], false);
    // A repeat neither re-signals nor changes the standing request.
    let repeat = q.cli(&["yield", &job.to_string(), "--reason", "again", "--hold"]);
    assert!(repeat.contains("not sent again"), "{repeat}");
    assert!(repeat.contains("returns queued"), "{repeat}");
    assert_eq!(q.job(job)["yieldRequest"]["reason"], "try");

    q.cli(&["cancel", &job.to_string()]);
    q.wait_state(job, "cancelled", Duration::from_secs(10));
    assert_eq!(attempt_states(&q, job), ["cancelled"]);
}

#[test]
fn a_runner_that_dies_after_delivering_a_yield_holds_the_job_for_the_operator() {
    let q = yield_queue();
    let job = q.submit(
        &["--name", "trainer", "--yield-signal", "USR1"],
        &[
            "sh",
            "-c",
            "trap 'sleep 0.5; exit 75' USR1; while :; do sleep 0.05; done",
        ],
    );
    q.wait_state(job, "running", Duration::from_secs(10));
    let probe = q.submit(
        &["--name", "probe", "--after-success", &job.to_string()],
        &["true"],
    );
    q.cli(&["yield", &job.to_string(), "--reason", "drain", "--hold"]);

    let attempt_dir = PathBuf::from(q.job(job)["attempts"][0]["logDir"].as_str().unwrap());
    wait_for("the yield delivery record", Duration::from_secs(10), || {
        attempt_dir.join("yield_sent.json").exists()
    });
    let identity: serde_json::Value =
        serde_json::from_slice(&std::fs::read(attempt_dir.join("identity.json")).unwrap()).unwrap();
    let runner_pid = identity["runner_pid"].as_i64().unwrap() as i32;
    assert_eq!(unsafe { libc::kill(runner_pid, libc::SIGKILL) }, 0);

    // Without the runner the exit code is unknown, but the job is not lost:
    // its dependent keeps waiting instead of being skipped.
    q.wait_state(job, "held", Duration::from_secs(10));
    assert_eq!(attempt_states(&q, job), ["lost"]);
    assert!(
        q.job(job)["stateReason"]
            .as_str()
            .is_some_and(|reason| reason.contains("outcome is unknown"))
    );
    assert_eq!(q.job_state(probe), "queued");
}

// ---------------------------------------------------------------------------
// Resources: declarations, scopes, measurement, nested scopes and stalls.
// ---------------------------------------------------------------------------

/// Whether a systemd user manager answers on the session bus; scoped tests
/// skip without one (CI containers).
fn user_bus() -> bool {
    Command::new("systemctl")
        .args(["--user", "is-system-running"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.code().is_some_and(|code| code <= 1))
        && std::env::var_os("DBUS_SESSION_BUS_ADDRESS").is_some()
}

/// A throwaway slice for one test's scopes, stopped (killing anything left)
/// when the test ends. No dashes: systemd reads those as nesting.
struct TestSlice(String);

impl TestSlice {
    fn new(tag: &str) -> Self {
        Self(format!("mlqtest{}{tag}.slice", std::process::id()))
    }
}

impl Drop for TestSlice {
    fn drop(&mut self) {
        let _ = Command::new("systemctl")
            .args(["--user", "stop", &self.0])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

fn scoped_queue(slice: &TestSlice, extra: &str) -> TestQueue {
    TestQueue::with_config(
        20,
        &format!(
            "[isolation]\nscopes = true\nslice = \"{}\"\n{extra}",
            slice.0
        ),
    )
}

fn usage_of(detail: &serde_json::Value) -> &serde_json::Value {
    &detail["attempts"][0]["resources"]["usage"]
}

#[test]
fn declarations_round_trip_through_submit_set_resources_and_show() {
    let q = TestQueue::new();
    q.cli(&["pause"]);
    let job = q.submit(
        &["--memory", "1G", "--vram", "3G", "--cpus", "2", "--stall-timeout", "30m"],
        &["true"],
    );
    let detail = q.job(job);
    let declared = &detail["resources"]["declared"];
    assert_eq!(declared["memoryBytes"], 1u64 << 30);
    assert_eq!(declared["vramBytes"], 3u64 << 30);
    assert_eq!(declared["cpuMillis"], 2000);
    assert_eq!(declared["stallTimeoutMs"], 30 * 60_000);
    assert_eq!(detail["resources"]["maxParallelAuto"], true);
    let human = q.cli(&["show", &job.to_string()]);
    assert!(human.contains("--stall-timeout 30m"), "{human}");

    q.cli(&["set-resources", &job.to_string(), "--memory", "none", "--stall-timeout", "never"]);
    let declared = q.job(job)["resources"]["declared"].clone();
    assert!(declared.get("memoryBytes").is_none(), "{declared}");
    assert_eq!(declared["vramBytes"], 3u64 << 30, "untouched fields keep their value");
    assert_eq!(declared["stallTimeoutMs"], i64::MAX);
    // 0 declares a CPU-only job; `none` clears the declaration.
    q.cli(&["set-resources", &job.to_string(), "--vram", "0"]);
    assert_eq!(q.job(job)["resources"]["declared"]["vramBytes"], 0);
    q.cli(&["set-resources", &job.to_string(), "--vram", "none"]);
    let declared = q.job(job)["resources"]["declared"].clone();
    assert!(declared.get("vramBytes").is_none(), "{declared}");
    let cpu_only = q.submit(&["--vram", "0"], &["true"]);
    assert_eq!(q.job(cpu_only)["resources"]["declared"]["vramBytes"], 0);

    // An explicit 1 is exclusive, not auto.
    let exclusive = q.submit(&["--max-parallel-runs", "1"], &["true"]);
    assert!(q.job(exclusive)["resources"].is_null() || q.job(exclusive)["resources"]["maxParallelAuto"] == false);
    q.cli(&["set-max-parallel-runs", &exclusive.to_string(), "auto"]);
    assert_eq!(q.job(exclusive)["resources"]["maxParallelAuto"], true);

    let bad = q.try_cli(&["submit", "--stall-timeout", "5s", "--", "true"]);
    assert!(!bad.status.success(), "a stall window under a minute is refused");
}

#[test]
fn a_scoped_attempt_sees_its_cpuset_thread_env_and_is_measured() {
    if !user_bus() {
        eprintln!("skipped: no systemd user bus");
        return;
    }
    let slice = TestSlice::new("grant");
    let q = scoped_queue(
        &slice,
        // No desktop cgroups: the real desktop's PSI must not gate a test.
        "stall_timeout_ms = 0\n[admission]\nmode = \"controlled\"\nmemory_reserve = \"1G\"\n\
         [admission.pressure]\ndesktop_cgroups = []\n",
    );
    let job = q.submit(
        &["--cpus", "2", "--memory", "512M"],
        &[
            "sh",
            "-c",
            "grep Cpus_allowed_list /proc/self/status; echo OMP=$OMP_NUM_THREADS; \
             echo ADMISSION=$MLQ_ADMISSION; cat /proc/self/cgroup; python3 -c \"b=b'x'*(96<<20); import time; time.sleep(2.5)\"",
        ],
    );
    q.wait_state(job, "succeeded", Duration::from_secs(60));
    let stdout = q.cli(&["logs", &job.to_string()]);
    assert!(stdout.contains("OMP=2"), "{stdout}");
    assert!(stdout.contains("ADMISSION=controlled"), "{stdout}");
    assert!(stdout.contains(&format!("/{}/mlq-", slice.0)), "{stdout}");
    let cpus = stdout
        .lines()
        .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))
        .expect("cpuset line")
        .trim()
        .to_string();
    let count: usize = cpus
        .split(',')
        .map(|range| match range.split_once('-') {
            Some((a, b)) => b.parse::<usize>().unwrap() - a.parse::<usize>().unwrap() + 1,
            None => 1,
        })
        .sum();
    assert_eq!(count, 2, "granted exactly two CPUs: {cpus}");
    let detail = q.job(job);
    let usage = usage_of(&detail);
    assert!(
        usage["residentPeak"].as_u64().unwrap() >= 64 << 20,
        "the 96 MiB allocation was measured: {usage}"
    );
    // CPU wait comes from the scope's cpu.pressure: what says a grant
    // starved the job, where a cpuset leaves no quota to throttle.
    assert!(usage["cpuWaitUsec"].is_u64(), "CPU wait was measured: {usage}");
    assert_eq!(detail["attempts"][0]["resources"]["cpus"], cpus);
    let status = q.cli(&["status"]);
    assert!(status.contains("host:  RAM "), "{status}");
}

/// The probe runs only while a job is there to use it, and the first job
/// after an idle spell is judged by a reading taken for it.
#[test]
fn the_card_is_read_only_while_it_matters_and_afresh_after_idling() {
    if !user_bus() {
        eprintln!("skipped: no systemd user bus");
        return;
    }
    let slice = TestSlice::new("vram");
    let dir = tempfile::tempdir().unwrap();
    let probe = dir.path().join("probe");
    let at = |name: &str| dir.path().join(name).display().to_string();
    // Slower than a pass: a pass that did not wait for it would show.
    std::fs::write(
        &probe,
        format!(
            "#!/bin/sh\ncase \"$1\" in\n--query-gpu=*) echo x >> {}; sleep 0.2; echo \"$(cat {}), 32000\";;\nesac\n",
            at("calls"),
            at("free")
        ),
    )
    .unwrap();
    std::fs::set_permissions(&probe, std::os::unix::fs::PermissionsExt::from_mode(0o700)).unwrap();
    std::fs::write(at("free"), "30000").unwrap();
    let q = scoped_queue(
        &slice,
        &format!(
            "stall_timeout_ms = 0\n[admission]\nmode = \"controlled\"\nmemory_reserve = \"1G\"\n\
             vram_probe = \"{}\"\n[admission.pressure]\ndesktop_cgroups = []\n",
            probe.display()
        ),
    );
    let calls = || std::fs::read_to_string(at("calls")).unwrap_or_default().lines().count();
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(calls(), 0, "read with nothing queued");

    let gpu = ["--memory", "256M", "--vram", "8G"];
    // Long enough for the telemetry to have shown a reading.
    let first = q.submit(&gpu, &["sleep", "3"]);
    q.wait_state(first, "succeeded", Duration::from_secs(20));
    assert!(calls() > 0);
    // With room for it, it was not planned for as waiting on a full card.
    let db = rusqlite::Connection::open(q.state_dir().join("mlqueue.db")).unwrap();
    let reservations: i64 = db.query_row("SELECT COUNT(*) FROM scheduler_reservation", [], |row| row.get(0)).unwrap();
    assert_eq!(reservations, 0, "protected before the card was read");
    let status: serde_json::Value = serde_json::from_str(&q.cli(&["status", "--json"])).unwrap();
    assert!(status["telemetry"]["memTotal"].is_u64(), "{status}");
    assert!(status["telemetry"]["vramFree"].is_null(), "an old reading: {status}");
    // One may be under way as the job ends.
    std::thread::sleep(Duration::from_secs(1));
    let before = calls();
    std::thread::sleep(Duration::from_secs(5));
    assert_eq!(calls(), before, "read with nothing left to run");

    // Something else took the card meanwhile.
    std::fs::write(at("free"), "2000").unwrap();
    let second = q.submit(&gpu, &["true"]);
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(q.job_state(second), "queued", "started on what the card held before");
    std::fs::write(at("free"), "30000").unwrap();
    q.wait_state(second, "succeeded", Duration::from_secs(20));
}

/// Pressure holds starts back only while there are any to hold: nothing would
/// notice it end once the queue is empty.
#[test]
fn an_empty_queue_is_not_held_back_by_pressure() {
    if !user_bus() {
        eprintln!("skipped: no systemd user bus");
        return;
    }
    let slice = TestSlice::new("gate");
    let q = scoped_queue(
        &slice,
        "[admission]\nmode = \"controlled\"\nmemory_reserve = \"1G\"\n\
         [admission.pressure]\ndesktop_cgroups = []\njobs_memory_full = 0.0\n",
    );
    let gate = || {
        let status: serde_json::Value = serde_json::from_str(&q.cli(&["status", "--json"])).unwrap();
        assert!(status["controller"].is_object(), "{status}");
        status["controller"]["gate"].clone()
    };
    let job = q.submit(&["--memory", "256M"], &["true"]);
    assert!(gate().is_string());
    assert_eq!(q.job_state(job), "queued");
    q.cli(&["cancel", &job.to_string()]);
    assert!(gate().is_null());
}

/// A tiny job, known small and GPU-free, starts while the ramp window is
/// full; a job the window would otherwise admit waits.
#[test]
fn a_tiny_job_starts_outside_a_full_ramp_window() {
    if !user_bus() {
        eprintln!("skipped: no systemd user bus");
        return;
    }
    let slice = TestSlice::new("tiny");
    let q = scoped_queue(
        &slice,
        "stall_timeout_ms = 0\n[admission]\nmode = \"controlled\"\nmemory_reserve = \"1G\"\n\
         initial_window = 1\nmax_window = 1\nramp_ms = 120000\n\
         [admission.pressure]\ndesktop_cgroups = []\n",
    );
    let tiny_args = ["--cpus", "1", "--memory", "256M", "--vram", "0"];
    // A running tiny job holds no slot in the window of one.
    let tiny_long = q.submit(&tiny_args, &["sleep", "120"]);
    q.wait_state(tiny_long, "running", Duration::from_secs(30));
    let ramping = q.submit(&["--cpus", "2", "--memory", "512M"], &["sleep", "120"]);
    q.wait_state(ramping, "running", Duration::from_secs(30));
    // Now the window is full: the next job waits, a tiny one at its
    // priority does not, and one below it waits too.
    let held = q.submit(&["--cpus", "2", "--memory", "512M", "--priority", "1"], &["true"]);
    let low = q.submit(&[&tiny_args[..], &["--priority", "0"]].concat(), &["true"]);
    let tiny = q.submit(&[&tiny_args[..], &["--priority", "1"]].concat(), &["true"]);
    q.wait_state(tiny, "succeeded", Duration::from_secs(30));
    assert_eq!(q.job_state(held), "queued", "the window holds the non-tiny job");
    assert_eq!(q.job_state(low), "queued", "below the head's priority");
    q.cli(&["cancel", &ramping.to_string()]);
    q.cli(&["cancel", &tiny_long.to_string()]);
}

/// 23060: `set-resources --cpus 6 --vram 0` on a queued job left its
/// forecast at the old 8 CPUs and 4G of VRAM, and admission used it.
/// A running job's charge can be lowered (23022: 13G of VRAM declared,
/// 1.3G used, held ten GPU jobs for its run).
#[test]
fn set_resources_recharges_queued_and_running_jobs() {
    if !user_bus() {
        eprintln!("skipped: no systemd user bus");
        return;
    }
    let slice = TestSlice::new("recharge");
    let q = scoped_queue(
        &slice,
        "stall_timeout_ms = 0\n[admission]\nmode = \"controlled\"\nmemory_reserve = \"1G\"\n\
         initial_window = 1\nmax_window = 1\nramp_ms = 120000\n\
         [admission.pressure]\ndesktop_cgroups = []\n",
    );
    let running = q.submit(&["--cpus", "2", "--memory", "512M", "--vram", "8G"], &["sleep", "120"]);
    q.wait_state(running, "running", Duration::from_secs(30));
    // Held by the window of one: forecast, not started.
    let queued = q.submit(&["--cpus", "2", "--memory", "512M"], &["true"]);
    let forecast = |job: i64| q.job(job)["resources"]["forecast"].clone();
    wait_for("the queued job's forecast", Duration::from_secs(15), || {
        forecast(queued)["cpuMillis"] == 2000
    });
    q.cli(&["set-resources", &queued.to_string(), "--cpus", "3"]);
    wait_for("the new declaration's forecast", Duration::from_secs(15), || {
        forecast(queued)["cpuMillis"] == 3000
    });

    let charge = || q.job(running)["attempts"][0]["resources"]["forecast"].clone();
    assert_eq!(charge()["vramBytes"], 8u64 << 30);
    let id = running.to_string();
    // Only down, only memory and VRAM.
    assert!(!q.try_cli(&["set-resources", &id, "--vram", "9G"]).status.success());
    assert!(!q.try_cli(&["set-resources", &id, "--cpus", "1"]).status.success());
    assert!(!q.try_cli(&["set-resources", &id, "--vram", "none"]).status.success());
    q.cli(&["set-resources", &id, "--vram", "1G", "--memory", "256M"]);
    let lowered = charge();
    assert_eq!(lowered["vramBytes"], 1u64 << 30, "{lowered}");
    assert_eq!(lowered["memoryBytes"], 256u64 << 20, "{lowered}");
    assert_eq!(lowered["cpuMillis"], 2000, "the grant is unchanged");
    assert_eq!(q.job(running)["resources"]["declared"]["vramBytes"], 1u64 << 30);
    q.cli(&["cancel", &id]);
}

/// A driver job that submits a child and waits on it: the child records
/// its parent, ranks at least as high, and both show the link.
#[test]
fn a_job_submitted_from_inside_a_job_is_its_child() {
    let q = TestQueue::new();
    let dir = q.dir.path();
    let script = format!(
        "\"$MLQ\" submit --name child --priority 0 --json -- true > {out}/child.json; \
         \"$MLQ\" submit --name loose --no-parent --json -- true > {out}/loose.json; sleep 1",
        out = dir.display()
    );
    let mlq = format!("MLQ={}", env!("CARGO_BIN_EXE_mlq"));
    let state = format!("MLQUEUE_STATE_DIR={}", q.state_dir().display());
    let runtime = format!("MLQUEUE_RUNTIME_DIR={}", dir.join("runtime").display());
    let config = format!("MLQUEUE_CONFIG_FILE={}", dir.join("config.toml").display());
    let parent = q.submit(
        &["--priority", "5", "--max-parallel-runs", "4", "--env", &mlq, "--env", &state, "--env", &runtime, "--env", &config],
        &["sh", "-c", &script],
    );
    q.wait_state(parent, "succeeded", Duration::from_secs(30));
    let id = |file: &str| -> i64 {
        let text = std::fs::read_to_string(dir.join(file)).unwrap();
        serde_json::from_str::<serde_json::Value>(&text).unwrap()["id"].as_i64().unwrap()
    };
    let (child, loose) = (id("child.json"), id("loose.json"));
    let child_view = q.job(child);
    assert_eq!(child_view["parent"], parent, "{child_view}");
    assert_eq!(child_view["priority"], 5, "inherits the parent's priority");
    assert!(q.job(loose).get("parent").is_none());
    assert_eq!(q.job(parent)["children"], serde_json::json!([child]));
    let human = q.cli(&["show", &child.to_string()]);
    assert!(human.contains(&format!("parent:       job {parent}")), "{human}");
    // Submitted from outside a running job, the variable names nothing.
    let orphan = q.submit(&["--env", &format!("MLQ_PARENT_JOB={parent}")], &["true"]);
    assert!(q.job(orphan).get("parent").is_none(), "the parent is no longer running");
}

#[test]
fn a_nested_systemd_run_scope_is_charged_to_the_attempt() {
    if !user_bus() {
        eprintln!("skipped: no systemd user bus");
        return;
    }
    let slice = TestSlice::new("nested");
    let q = scoped_queue(&slice, "stall_timeout_ms = 0\n");
    let bus = std::env::var("DBUS_SESSION_BUS_ADDRESS").unwrap();
    let runtime = std::env::var("XDG_RUNTIME_DIR").unwrap_or_else(|_| format!("/run/user/{}", unsafe { libc::getuid() }));
    let job = q.submit(
        &[
            "--env",
            &format!("DBUS_SESSION_BUS_ADDRESS={bus}"),
            "--env",
            &format!("XDG_RUNTIME_DIR={runtime}"),
        ],
        &[
            "systemd-run",
            "--user",
            "--scope",
            "--quiet",
            "python3",
            "-c",
            "b=b'x'*(300<<20); import time; time.sleep(8)",
        ],
    );
    q.wait_state(job, "succeeded", Duration::from_secs(60));
    let detail = q.job(job);
    let usage = usage_of(&detail);
    let escaped = usage["escaped"]
        .as_array()
        .unwrap_or_else(|| panic!("escaped cgroups listed: {detail:#}"));
    assert!(
        escaped.iter().any(|path| path.as_str().unwrap().ends_with(".scope")),
        "the nested scope was found: {usage}"
    );
    assert!(
        usage["residentPeak"].as_u64().unwrap() >= 250 << 20,
        "its 300 MiB was charged to the attempt: {usage}"
    );
    let warnings = detail["attempts"][0]["resources"]["warnings"].to_string();
    assert!(warnings.contains("escaped"), "{warnings}");
}

#[test]
fn a_stalled_attempt_is_killed_with_its_stack_and_an_active_one_is_not() {
    if !user_bus() {
        eprintln!("skipped: no systemd user bus");
        return;
    }
    let slice = TestSlice::new("stall");
    let q = scoped_queue(&slice, "stall_timeout_ms = 3000\nstall_contention_ms = 2000\n");
    // py-spy lags new Pythons: dump through one it supports when installed,
    // else the SIGABRT fallback is what gets tested.
    let pyspy = std::env::var_os("HOME")
        .map(|home| PathBuf::from(home).join(".local/bin/py-spy"))
        .filter(|path| path.exists());
    let supported = pyspy.as_ref().and_then(|_| {
        let uv = PathBuf::from(std::env::var_os("HOME")?).join(".local/share/uv/python");
        let mut found: Vec<PathBuf> = std::fs::read_dir(uv)
            .ok()?
            .flatten()
            .map(|entry| entry.path().join("bin/python3"))
            .filter(|path| {
                let name = path.display().to_string();
                path.exists() && ["3.11", "3.12", "3.13"].iter().any(|v| name.contains(v))
            })
            .collect();
        found.sort();
        found.pop()
    });
    let python = supported
        .as_ref()
        .map_or("python3".to_string(), |path| path.display().to_string());
    // Count mode: without a limit a job runs alone, and the rest would
    // genuinely wait on it.
    let parallel: &[&str] = &["--max-parallel-runs", "8"];
    let hung = q.submit(
        parallel,
        &[
            &python,
            "-c",
            "import faulthandler, time; faulthandler.enable(); print('ready', flush=True); \
             time.sleep(120)",
        ],
    );
    let busy = q.submit(
        parallel,
        &["sh", "-c", "for i in $(seq 40); do echo $i; sleep 0.5; done"],
    );
    // Quiet on stdout and near zero CPU, but reading: not hung.
    let reader = q.submit(
        parallel,
        &[
            &python,
            "-c",
            "import time\nf = open('/dev/zero', 'rb')\nfor _ in range(40):\n    f.read(1 << 20)\n    time.sleep(0.5)",
        ],
    );
    let opted_out = q.submit(&["--stall-timeout", "never", "--max-parallel-runs", "8"], &["sleep", "25"]);
    // Idle past its window, but nothing waits for what it holds: kept.
    q.wait_state(hung, "running", Duration::from_secs(30));
    std::thread::sleep(Duration::from_secs(7));
    let early = q.job(hung);
    assert_eq!(
        early["state"], "running",
        "an uncontended idle job is not killed: {}",
        early["attempts"][0]["message"]
    );
    // A job that cannot start beside them makes every lease contended.
    let waiter = q.submit(&["--max-parallel-runs", "1"], &["true"]);
    q.wait_state(hung, "failed", Duration::from_secs(60));
    assert_eq!(q.job(waiter)["state"], "queued");
    let detail = q.job(hung);
    let message = detail["attempts"][0]["message"].as_str().unwrap_or_default().to_string();
    assert!(message.contains("stalled: under 1% of a CPU"), "{message}");
    if supported.is_some() {
        assert!(message.contains("dumped to stderr.log"), "py-spy attached: {message}");
    } else {
        assert!(message.contains("SIGABRT"), "{message}");
    }
    let stderr = q.cli(&["logs", &hung.to_string(), "--stderr"]);
    assert!(
        stderr.contains("[mlq] stalled") || stderr.contains("Fatal Python error"),
        "the stack landed in the log: {stderr}"
    );
    assert!(stderr.contains("sleep") || stderr.contains("Current thread"), "{stderr}");
    q.wait_state(busy, "succeeded", Duration::from_secs(60));
    q.wait_state(reader, "succeeded", Duration::from_secs(60));
    q.wait_state(opted_out, "succeeded", Duration::from_secs(60));
    q.wait_state(waiter, "succeeded", Duration::from_secs(60));
}

#[test]
fn list_queries_history_filters_and_ids() {
    let q = TestQueue::new();
    let ok1 = q.submit(&["--name", "alpha-train"], &["true"]);
    let bad = q.submit(&["--name", "alpha-eval"], &["sh", "-c", "exit 3"]);
    let ok2 = q.submit(&["--name", "beta-eval"], &["true"]);
    q.wait_state(ok1, "succeeded", Duration::from_secs(10));
    q.wait_state(bad, "failed", Duration::from_secs(10));
    q.wait_state(ok2, "succeeded", Duration::from_secs(10));

    let failed = q.cli(&["list", "--failed"]);
    assert!(failed.contains("alpha-eval"), "{failed}");
    assert!(!failed.contains("alpha-train"), "{failed}");
    assert!(failed.contains("failed(3)"), "{failed}");

    let alpha_ids = q.cli(&["list", "--match", "alpha", "--ids"]);
    let parsed: Vec<i64> = alpha_ids
        .lines()
        .map(|line| line.trim().parse().unwrap())
        .collect();
    assert!(parsed.contains(&ok1) && parsed.contains(&bad), "{parsed:?}");
    assert!(!parsed.contains(&ok2), "{parsed:?}");

    let json = q.cli_json(&["list", "--finished", "--limit", "2", "--json"]);
    assert_eq!(json["total"], 3);
    assert_eq!(json["jobs"].as_array().unwrap().len(), 2);

    // Status default includes recent outcomes and duration.
    let status = q.cli(&["status"]);
    assert!(status.contains("RECENT"), "{status}");
    assert!(status.contains("alpha-eval"), "{status}");
    assert!(status.contains("failed(3)"), "{status}");
}

#[test]
fn submit_hold_quiet_and_follow() {
    let q = TestQueue::new();

    // --hold submits atomically into held state so the job does not start.
    let held_out = q.cli(&["submit", "--hold", "-q", "--name", "held-submit", "--", "true"]);
    let held_id: i64 = held_out.trim().parse().expect("quiet submit prints numeric ID");
    assert_eq!(q.job(held_id)["state"], "held");

    // --follow runs to completion and returns the job's exit code.
    let ok = q.try_cli(&["submit", "--follow", "--name", "sub-follow-ok", "--", "true"]);
    assert!(ok.status.success(), "{}", String::from_utf8_lossy(&ok.stderr));
    assert!(
        String::from_utf8_lossy(&ok.stdout).contains("finished succeeded"),
        "{}",
        String::from_utf8_lossy(&ok.stdout)
    );

    let fail = q.try_cli(&[
        "submit",
        "--follow",
        "--name",
        "sub-follow-fail",
        "--",
        "sh",
        "-c",
        "exit 5",
    ]);
    assert_eq!(fail.status.code(), Some(5));

    // Held job is still held until released.
    assert_eq!(q.job(held_id)["state"], "held");
    q.cli(&["release", &held_id.to_string()]);
    q.wait_state(held_id, "succeeded", Duration::from_secs(10));
}

#[test]
fn batch_job_specs_mutate_and_show_multiple_jobs() {
    let q = TestQueue::new();
    q.cli(&["pause"]);
    let a = q.submit(&["--name", "batch-a"], &["true"]);
    let b = q.submit(&["--name", "batch-b"], &["true"]);
    let c = q.submit(&["--name", "batch-c"], &["true"]);

    // Hold a range and verify all three are held.
    q.cli(&["hold", &format!("{a}-{c}")]);
    for id in [a, b, c] {
        assert_eq!(q.job(id)["state"], "held");
    }

    // Set priority on comma list.
    q.cli(&["set-priority", &format!("{a},{b}"), "4"]);
    assert_eq!(q.job(a)["priority"], 4);
    assert_eq!(q.job(b)["priority"], 4);
    assert_eq!(q.job(c)["priority"], 0);

    // Show multiple jobs in text and JSON array.
    let shown = q.cli(&["show", &format!("{a}-{b}")]);
    assert!(shown.contains("batch-a") && shown.contains("batch-b"), "{shown}");
    let shown_json = q.cli_json(&["show", &format!("{a},{b}"), "--json"]);
    assert_eq!(shown_json.as_array().unwrap().len(), 2);

    // Partial failure in batch: valid + missing job ID exits non-zero while still
    // mutating the valid jobs.
    let partial = q.try_cli(&["release", &a.to_string(), "999999", &b.to_string()]);
    assert!(!partial.status.success());
    assert_eq!(q.job(a)["state"], "queued");
    assert_eq!(q.job(b)["state"], "queued");
    assert_eq!(q.job(c)["state"], "held");

    // Cancel all three in one invocation.
    q.cli(&["cancel", &a.to_string(), &b.to_string(), &c.to_string()]);
    for id in [a, b, c] {
        assert_eq!(q.job(id)["state"], "cancelled");
    }
}

#[test]
fn logs_tail_head_both_path_and_see_surfaces_stderr_without_stdout_flood() {
    let q = TestQueue::new();
    let job = q.submit(
        &["--name", "noisy-fail"],
        &[
            "sh",
            "-c",
            "i=1; while [ $i -le 120 ]; do echo \"out-line-$i\"; i=$((i+1)); done; \
             echo 'Traceback: boom' >&2; exit 2",
        ],
    );
    q.wait_state(job, "failed", Duration::from_secs(10));
    let id = job.to_string();

    let tail = q.cli(&["logs", &id, "-n", "3"]);
    assert_eq!(tail, "out-line-118\nout-line-119\nout-line-120\n");

    let head = q.cli(&["logs", &id, "--head", "2"]);
    assert_eq!(head, "out-line-1\nout-line-2\n");

    let both = q.cli(&["logs", &id, "--both", "-n", "2"]);
    assert!(both.contains("out-line-119") && both.contains("out-line-120"), "{both}");
    assert!(!both.contains("out-line-1\n"), "{both}");
    assert!(both.contains("Traceback: boom"), "{both}");

    let log_path = q.cli(&["logs", &id, "--path"]);
    assert!(log_path.trim().ends_with("stdout.log"), "{log_path}");

    // `mlq see` bounds stdout to 40 lines AND surfaces stderr!
    let seen = q.cli(&["see", &id]);
    assert!(seen.contains("last 40 of 120 lines"), "{seen}");
    assert!(seen.contains("out-line-120"), "{seen}");
    assert!(!seen.contains("out-line-1\n"), "{seen}");
    assert!(seen.contains("--- stderr (1 line) ---"), "{seen}");
    assert!(seen.contains("Traceback: boom"), "{seen}");
}

#[test]
fn follow_multiple_jobs_all_and_any() {
    let mut q = TestQueue::new();
    let fast = q.submit(
        &["--name", "multi-fast", "--max-parallel-runs", "2"],
        &["sh", "-c", "sleep 0.1"],
    );
    let fail = q.submit(
        &["--name", "multi-fail", "--max-parallel-runs", "2"],
        &["sh", "-c", "sleep 0.3; exit 4"],
    );

    let out = q.try_cli(&["follow", &format!("{fast},{fail}")]);
    assert_eq!(out.status.code(), Some(4));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains(&format!("job {fast} [multi-fast] finished succeeded")), "{stdout}");
    assert!(stdout.contains(&format!("job {fail} [multi-fail] finished failed (exit 4)")), "{stdout}");
    assert!(stdout.contains("[2/2]"), "{stdout}");

    // --any exits as soon as the faster job completes without waiting for the slower one.
    let quick = q.submit(
        &["--name", "any-quick", "--max-parallel-runs", "2"],
        &["true"],
    );
    let slow = q.submit(
        &["--name", "any-slow", "--max-parallel-runs", "2"],
        &["sleep", "20"],
    );
    let started = Instant::now();
    let any = q.try_cli(&["follow", "--any", &quick.to_string(), &slow.to_string()]);
    assert!(any.status.success(), "{}", String::from_utf8_lossy(&any.stderr));
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "--any waited for the slow job"
    );
    q.cli(&["cancel", &slow.to_string()]);

    // A batch follows over one queue subscription, reports lifecycle events
    // from the durable log, and rides out a daemon restart.
    // Paused so that every start happens after the follower has attached.
    q.cli(&["pause"]);
    let mut batch = Vec::new();
    for i in 0..10 {
        batch.push(q.submit(
            &["--name", &format!("sweep-{i}"), "--max-parallel-runs", "10"],
            &["sleep", "1.5"],
        ));
    }
    let range = format!("{}-{}", batch.first().unwrap(), batch.last().unwrap());
    let mut command = Command::new(env!("CARGO_BIN_EXE_mlq"));
    q.apply_env(&mut command);
    command
        .args(["follow", "--json", "--events", "started", &range])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let follower = command.spawn().unwrap();
    std::thread::sleep(Duration::from_secs(1));
    q.cli(&["unpause"]);
    q.wait_state(batch[0], "running", Duration::from_secs(10));
    q.kill_daemon();
    q.start_daemon();
    let multi = follower.wait_with_output().unwrap();
    assert!(
        multi.status.success(),
        "batch follow failed: {}",
        String::from_utf8_lossy(&multi.stderr)
    );
    let lines: Vec<serde_json::Value> = String::from_utf8_lossy(&multi.stdout)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let finished: Vec<_> = lines.iter().filter(|l| l["event"] == "finished").collect();
    assert_eq!(finished.len(), 10, "{lines:?}");
    assert_eq!(finished.last().unwrap()["completed"], 10);
    for job in &batch {
        assert!(
            lines.iter().any(|l| l["event"] == "started" && l["job"] == *job),
            "no started event for {job}: {lines:?}"
        );
    }
}
