//! The single coordinator task. All scheduling decisions and database writes
//! are serialized here; socket handlers validate input and send commands, and
//! never launch work independently. No transaction or lock is held across
//! socket I/O, filesystem waits, or process spawning.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::os::unix::fs::DirBuilderExt;
use std::os::unix::process::CommandExt;
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use rusqlite::{Connection, Transaction};
use serde_json::json;
use tokio::sync::{mpsc, oneshot, watch};

use crate::config::Config;
use crate::db::{self, AttemptRow};
use crate::domain::{
    self, AttemptId, AttemptState, JobId, JobState, SCHEDULER_SEMANTICS_VERSION, now_ms,
};
use crate::paths::Paths;
use crate::process::artifacts::{
    self, CANCEL_FILE, COMMAND_FILE, CancelFile, CommandFile, EXEC_FILE, ExecFile, IDENTITY_FILE,
    IdentityFile, LIMIT_FILE, LimitFile, RESULT_FILE, RUNNER_LOG_FILE, ResultFile, ResultOutcome,
    OomKind, START_FILE, StallSpec, StartFile, TIMEOUT_FILE, TimeoutFile, YIELD_FILE, YIELD_SENT_FILE,
    YieldFile, YieldSentFile,
};
use crate::process::identity;
use crate::protocol::{
    self, DaemonStatusView, ErrorBody, JobUpdateView, LogPathsView, Op, Reply, Request, ResolveAs,
    Response, SubmitParams, error_codes,
};
use crate::scheduler::{self, Fit, ReservationSnapshot};

use super::admission::{self, Admission};
use super::probe::Use;
use super::queue::Queue;
use super::views;
use super::watcher::{Changed, Coverage, Watcher};
use crate::controller::{self, Blocker, ResourceFit};
use crate::process::cgroup;

pub enum Msg {
    Request {
        request: Box<Request>,
        reply: oneshot::Sender<Response>,
    },
    Shutdown,
}

/// Longest sleep between passes, and between looks at every supervised
/// attempt, while there is an attempt or a retry delay. Retry delays are
/// wall-clock deadlines that a monotonic sleep can overshoot across suspend or
/// clock steps, and a wakeup that never came must not strand an attempt; this
/// bounds both. With neither, only a request or a write to the database can
/// make work, and both wake the thread.
const IDLE_TICK_BACKSTOP: Duration = Duration::from_secs(5);

/// How often a pass re-reads the host while measured state decides something:
/// it holds work back, or sets what running attempts may use. PSI avg10 and
/// MemAvailable move on this scale, and nothing announces a change.
const CONTROLLER_POLL: Duration = Duration::from_secs(1);
/// Passes refresh telemetry at most this often; the runners' usage files
/// change once a second.
const TELEMETRY_PASS_EVERY_MS: i64 = 1_000;
/// A `status` refreshes telemetry older than this: a quiet queue may not
/// have run a pass for [`IDLE_TICK_BACKSTOP`].
const TELEMETRY_STATUS_MAX_AGE_MS: i64 = 2_000;
/// How often the contention file is rewritten while it lists the same
/// attempts; runners treat one older than two minutes as stale, which means
/// the same as an empty one.
const CONTENTION_REFRESH: Duration = Duration::from_secs(10);

#[derive(Debug)]
pub struct ApiError {
    pub code: &'static str,
    pub message: String,
}

impl ApiError {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(err: anyhow::Error) -> Self {
        Self::new(error_codes::INTERNAL, format!("{err:#}"))
    }
}

impl From<rusqlite::Error> for ApiError {
    fn from(err: rusqlite::Error) -> Self {
        Self::new(error_codes::INTERNAL, err.to_string())
    }
}

/// The runners' latest measurements, as one pass read them.
type UsageByAttempt = HashMap<AttemptId, artifacts::Usage>;

type ApiResult<T> = Result<T, ApiError>;

/// What the runner measured of a finished attempt.
struct Measured {
    usage: Option<artifacts::Usage>,
    oom: Option<OomKind>,
    /// The runner killed it for making no progress.
    stalled: bool,
}

/// Side effects that must happen after (never inside) the mutation
/// transaction. They are idempotently re-derived from committed state by
/// reconcile, so a crash between commit and action loses nothing.
enum Publish {
    Cancel {
        attempt_id: AttemptId,
        token: String,
        force: bool,
        requested_at: i64,
    },
    TimeLimit {
        attempt_id: AttemptId,
        token: String,
        time_limit_ms: Option<u64>,
        updated_at: i64,
    },
    Yield {
        attempt_id: AttemptId,
        token: String,
        requested_at: i64,
    },
}

/// What ended the coordinator's wait.
enum Next {
    /// A request, or `None` once every sender is gone.
    Message(Option<Msg>),
    /// A supervised attempt or the database may have changed.
    Changed(std::io::Result<Changed>),
    /// The first VRAM reading of a busy period, or one nothing else will
    /// look at.
    VramRead,
    Deadline,
}

pub struct Coordinator {
    conn: Connection,
    config: Config,
    paths: Paths,
    started_at: i64,
    /// Set when persisted scheduler semantics cannot be interpreted; blocks
    /// all ordinary admission until an operator intervenes.
    admission_blocked: Option<String>,
    /// Attempts whose runner this daemon process has spawned, with the spawn
    /// instant (for the identity grace period).
    spawned: HashMap<AttemptId, Instant>,
    /// Orphaned attempts that already received a daemon-delivered SIGTERM.
    orphan_term_sent: HashSet<AttemptId>,
    /// Orphaned attempts whose group drained with members left in the scope,
    /// and when that was first seen.
    orphan_leftovers: HashMap<AttemptId, i64>,
    /// Running attempts holding what the last pass left queued work
    /// waiting for, and when they were last published to runners.
    contended: Vec<AttemptId>,
    /// Since when each attempt has been contended without a break.
    contended_since: HashMap<AttemptId, i64>,
    contention_published: Option<(Instant, Vec<AttemptId>)>,
    /// Per attempt, the (limit, installed-at) pair last verified as published.
    /// Only this process writes `limit.json`, so a pair that matches the job's
    /// committed limit needs no artifact reads on later passes.
    time_limits_published: HashMap<AttemptId, (Option<u64>, Option<i64>)>,
    /// When the next pass is due, unless something wakes the thread first.
    next_tick: Option<Instant>,
    /// When supervised attempts are looked at even if nothing changed.
    reconcile_at: Option<Instant>,
    /// When to look at the database once more: a write announces itself
    /// before the commit it belongs to can be read.
    recheck_at: Option<Instant>,
    /// The database as of the last pass, and at the start of the last
    /// reconcile.
    version: db::Version,
    reconciled: Option<db::Version>,
    /// Wakes the thread when a supervised attempt may have changed. `None`
    /// polls them (tests, or no kernel support).
    watch: Option<Watcher>,
    /// The pass could not settle an attempt, or publish to its runner what is
    /// committed: tried again at the poll interval.
    unsettled: bool,
    /// A watched attempt changed since the last pass.
    woken: bool,
    /// Passes run, for `daemon status`: how busy the daemon keeps itself.
    passes: u64,
    /// Committed state as of the last pass.
    queue: Option<Arc<Queue>>,
    /// Latest committed event id, republished after every handled message so
    /// streaming subscribers can refetch a snapshot instead of polling.
    revisions: watch::Sender<i64>,
    published_revision: i64,
    /// The database when `published_revision` was read.
    published_version: Option<db::Version>,
    /// Mirrors `admission_blocked` at the last publication: the flag is
    /// derived in memory, so it is the one snapshot field the event log does
    /// not already cover.
    published_admission_blocked: bool,
    /// Resource admission state, present when attempts run in scopes.
    admission: Option<Admission>,
    /// The controller's gate and per-job waits at the last publication,
    /// also derived in memory.
    published_waits: Option<(Option<Blocker>, BTreeMap<JobId, Blocker>)>,
}

impl Coordinator {
    pub fn new(conn: Connection, config: Config, paths: Paths) -> Result<Self> {
        // Fail fast if /proc identity primitives are unavailable; every
        // recovery decision depends on them.
        identity::boot_id().context("reading boot id")?;
        db::backfill_job_context(&conn)?;
        sweep_live_usage(&conn, &paths)?;
        let published_revision = db::latest_event_id(&conn)?;
        let version = db::Version::now(&conn)?;
        // Receivers are handed out by `revisions()`; the initial one is
        // dropped because a daemon with no subscribers is the normal case.
        let (revisions, _) = watch::channel(published_revision);
        let admission = config.isolation.scopes.then(|| {
            admission::configure_slice(&config);
            Admission::new(&config)
        });
        Ok(Self {
            conn,
            config,
            paths,
            started_at: now_ms(),
            admission_blocked: None,
            spawned: HashMap::new(),
            orphan_term_sent: HashSet::new(),
            orphan_leftovers: HashMap::new(),
            contended: Vec::new(),
            contended_since: HashMap::new(),
            contention_published: None,
            time_limits_published: HashMap::new(),
            next_tick: Some(Instant::now()),
            reconcile_at: Some(Instant::now()),
            recheck_at: None,
            version,
            reconciled: None,
            published_version: None,
            watch: None,
            unsettled: false,
            woken: false,
            passes: 0,
            queue: None,
            revisions,
            published_revision,
            published_admission_blocked: false,
            admission,
            published_waits: None,
        })
    }

    /// A receiver that wakes whenever committed queue state changes. Handed
    /// to streaming connections before the coordinator moves to its thread.
    pub fn revisions(&self) -> watch::Receiver<i64> {
        self.revisions.subscribe()
    }

    /// Serve requests until shutdown, running a pass whenever one is due.
    /// `runtime` drives the timed wait; this thread is outside it.
    pub fn run(mut self, mut rx: mpsc::Receiver<Msg>, runtime: tokio::runtime::Handle) {
        // Startup recovery is the same reconcile/schedule cycle as a tick:
        // adopt live runners, finalize durable results, respawn unlaunched
        // prepared attempts, orphan/quarantine the rest, restore the
        // reservation before ordinary admission.
        {
            let _context = runtime.enter();
            self.watch = Watcher::new(&self.paths.db())
                .inspect_err(|err| tracing::warn!("watching attempts: {err}; polling them instead"))
                .ok();
        }
        let probe = self.admission.as_ref().and_then(|adm| adm.vram.clone());
        self.tick();
        self.publish_revision();
        loop {
            // The deadline is checked before every message, so a steady
            // stream of requests cannot postpone supervision.
            let msg = if self.next_tick.is_none_or(|at| Instant::now() < at) {
                let deadline = self.next_tick.map(tokio::time::Instant::from_std);
                let watch = &mut self.watch;
                // The timer must be created inside the runtime's context.
                let next = runtime.block_on(async {
                    let changed = async {
                        match watch {
                            Some(watch) => watch.changed().await,
                            None => std::future::pending().await,
                        }
                    };
                    let vram_read = async {
                        match &probe {
                            Some(probe) => probe.landed().await,
                            None => std::future::pending().await,
                        }
                    };
                    let due = async {
                        match deadline {
                            Some(at) => tokio::time::sleep_until(at).await,
                            None => std::future::pending().await,
                        }
                    };
                    tokio::select! {
                        msg = rx.recv() => Next::Message(msg),
                        changed = changed => Next::Changed(changed),
                        () = vram_read => Next::VramRead,
                        () = due => Next::Deadline,
                    }
                });
                match next {
                    Next::Message(Some(msg)) => Some(msg),
                    Next::Message(None) => break,
                    Next::Changed(Ok(Changed::Database)) => {
                        // A write is announced before its commit can be read,
                        // so the last one may not show yet. Any later pass
                        // sees it: supervision's, if one is due.
                        if self.reconcile_at.is_none() {
                            let recheck = Instant::now() + IDLE_TICK_BACKSTOP;
                            self.recheck_at = Some(recheck);
                            self.next_tick = Some(self.next_tick.map_or(recheck, |at| at.min(recheck)));
                        }
                        // The daemon's own commit is planned for already.
                        if db::Version::now(&self.conn).is_ok_and(|now| now == self.version()) {
                            continue;
                        }
                        self.woken = true;
                        None
                    }
                    Next::Changed(changed) => {
                        if let Err(err) = changed {
                            tracing::error!("watching attempts: {err}; polling them instead");
                            self.watch = None;
                        }
                        self.woken = true;
                        None
                    }
                    Next::VramRead | Next::Deadline => None,
                }
            } else {
                None
            };
            // Every committed change appends an event, so publishing the event
            // cursor once per handled message — after the transaction closed,
            // before the reply leaves for the socket — is the single choke
            // point that covers mutations, ticks and scheduling passes alike.
            let pending = match msg {
                Some(Msg::Request { request, reply }) => {
                    Some((self.handle_request(*request), reply))
                }
                None => {
                    self.tick();
                    None
                }
                Some(Msg::Shutdown) => break,
            };
            self.publish_revision();
            if let Some((response, reply)) = pending {
                let _ = reply.send(response);
            }
        }
        // Dropping `self` drops the watch sender, which ends every stream.
    }

    /// Notify streaming subscribers that the snapshot they hold may be stale.
    /// Runs on the coordinator thread with nothing locked and never blocks on
    /// a subscriber: `watch` keeps only the newest revision, so a slow reader
    /// coalesces instead of queueing.
    fn publish_revision(&mut self) {
        // `admission_blocked` is derived in memory and appends no event, so it
        // is compared as well as the cursor; every other snapshot field moves
        // only through a committed event.
        let blocked = self.admission_blocked.is_some();
        let waits = self
            .admission
            .as_ref()
            .map(|a| (a.gate.as_ref().map(|(gate, _)| *gate), a.waits.clone()));
        let version = self.version();
        let latest = match self.published_version == Some(version) {
            true => Ok(self.published_revision),
            false => db::latest_event_id(&self.conn),
        };
        match latest {
            Ok(revision) => {
                self.published_version = Some(version);
                if revision != self.published_revision
                    || blocked != self.published_admission_blocked
                    || waits != self.published_waits
                {
                    self.published_revision = revision;
                    self.published_admission_blocked = blocked;
                    self.published_waits = waits;
                    let _ = self.revisions.send(revision);
                }
            }
            Err(err) => tracing::warn!("reading the event cursor for subscribers: {err:#}"),
        }
    }

    /// Look at the supervised attempts, resolve dependencies, schedule. Each
    /// step is skipped while nothing it reads can have changed.
    fn tick(&mut self) {
        self.passes += 1;
        let started_at = now_ms();
        let mut failed = false;
        match db::Version::now(&self.conn) {
            Ok(version) => self.version = version,
            Err(err) => {
                tracing::error!("reading the database version: {err:#}");
                (self.reconciled, self.queue) = (None, None);
                failed = true;
            }
        }
        let version = self.version;
        let woken = std::mem::take(&mut self.woken);
        let look = woken || self.reconciled != Some(version) || self.reconcile_at.is_some_and(|at| Instant::now() >= at);
        if look {
            self.unsettled = false;
            match self.reconcile_all() {
                Ok(()) => self.reconciled = Some(version),
                Err(err) => {
                    tracing::error!("reconcile failed: {err:#}");
                    self.reconciled = None;
                    failed = true;
                }
            }
        }
        if self.unsettled {
            self.reconciled = None;
            failed = true;
        }
        // Dependencies move only with committed state or a retry delay.
        let mut resolved = true;
        if self.current_queue(started_at).is_none()
            && let Err(err) = self.advance_dependency_graph(started_at)
        {
            tracing::error!("dependency reconciliation failed: {err:#}");
            resolved = false;
        }
        if let Err(err) = self.schedule(started_at) {
            tracing::error!("scheduling pass failed: {err:#}");
            failed = true;
        }
        if !resolved {
            self.queue = None;
            failed = true;
        }
        self.publish_contention();
        // A pass that changed the queue may have enabled more work (a failed
        // launch requeues its job and releases dependents), so only one that
        // changed nothing proves the queue quiet.
        let changed = self.version() != version;
        if look || changed {
            self.plan_supervision();
        }
        self.next_tick = self.plan_next_tick(failed || changed, started_at);
    }

    /// The database now, provided no other process writes to it during a
    /// pass: this thread is its only writer.
    fn version(&self) -> db::Version {
        self.version.with_own_writes(&self.conn)
    }

    /// The next pass is due at the poll interval when `poll_again` says this
    /// one failed or changed state, or while an attempt can change without
    /// waking the thread. Otherwise it is due when something time alone
    /// moves needs a look: the measured host, a retry delay, a launch's grace
    /// period, and at the latest [`IDLE_TICK_BACKSTOP`]; with none of these,
    /// not before something wakes the thread. Deadlines are counted from
    /// `pass_started_at`, so one that came due while the pass ran is still
    /// awaited.
    fn plan_next_tick(&self, poll_again: bool, pass_started_at: i64) -> Option<Instant> {
        let now = Instant::now();
        let poll = now + self.poll_interval();
        if poll_again {
            return Some(poll);
        }
        let recheck_at = self.recheck_at.filter(|&at| at > now);
        let mut due: Vec<Instant> = self.reconcile_at.into_iter().chain(recheck_at).collect();
        // Contention is published to the stall detectors once it has lasted.
        let settle = i64::try_from(self.config.isolation.stall_contention_ms).unwrap_or(i64::MAX);
        let wall = now_ms();
        for since in self.contended_since.values() {
            let left = since.saturating_add(settle).saturating_sub(wall);
            if left > 0 {
                due.push(now + Duration::from_millis(left as u64).min(IDLE_TICK_BACKSTOP));
            }
        }
        if self.sampling() {
            due.push(now + CONTROLLER_POLL);
        }
        let retry_at = match self.current_queue(pass_started_at) {
            Some(queue) => Ok(queue.until),
            None => db::next_retry_at(&self.conn, pass_started_at),
        };
        match retry_at {
            Ok(Some(at)) => {
                let wait = Duration::from_millis(at.saturating_sub(now_ms()).max(0) as u64);
                due.push(now + wait.min(IDLE_TICK_BACKSTOP));
            }
            Ok(None) => {}
            Err(err) => {
                tracing::error!("planning the next pass: {err:#}");
                return Some(poll);
            }
        }
        due.into_iter().min().map(|at| at.max(poll))
    }

    /// Whether measurements that nothing announces decide something now: they
    /// hold queued work back, or running attempts are charged, limited and
    /// learned from by them. A pass that may start nothing does none of this.
    fn sampling(&self) -> bool {
        admission::controlled(&self.config)
            && self.admission.is_some()
            && self.admission_blocked.is_none()
            && self
                .queue
                .as_ref()
                .is_none_or(|queue| !queue.paused && !(queue.leases.is_empty() && queue.eligible.is_empty()))
    }

    fn poll_interval(&self) -> Duration {
        Duration::from_millis(self.config.tick_interval_ms.max(20))
    }

    /// Watch the live attempts, and decide when to look at them regardless.
    fn plan_supervision(&mut self) {
        let now = Instant::now();
        let poll = now + self.poll_interval();
        let attempts = match db::non_terminal_attempts(&self.conn) {
            Ok(attempts) => attempts,
            Err(err) => {
                tracing::error!("planning supervision: {err:#}");
                self.reconcile_at = Some(poll);
                return;
            }
        };
        let coverage = match &mut self.watch {
            Some(watch) => watch.sync(&self.paths, &attempts),
            None if attempts.is_empty() => Coverage::Complete,
            None => Coverage::Partial,
        };
        if coverage != Coverage::Complete {
            self.reconcile_at = Some(poll);
            return;
        }
        if attempts.is_empty() && self.watch.is_some() {
            self.reconcile_at = None;
            return;
        }
        // A runner that dies before it is known is noticed by its absence.
        let grace = Duration::from_millis(self.config.runner_identity_grace_ms + 1);
        let next = attempts
            .iter()
            .filter(|attempt| attempt.state == AttemptState::Prepared)
            .map(|attempt| self.spawned.get(&attempt.id).map_or(poll, |&at| (at + grace).max(poll)))
            .fold(now + IDLE_TICK_BACKSTOP, Instant::min);
        self.reconcile_at = Some(next);
    }

    /// The last read of committed state, if it still holds at `now`.
    fn current_queue(&self, now: i64) -> Option<Arc<Queue>> {
        let queue = self.queue.as_ref()?;
        queue.holds(self.version(), now).then(|| Arc::clone(queue))
    }

    fn load_queue(&self, now: i64) -> Result<Queue> {
        Queue::load(&self.conn, self.version(), now, admission::controlled(&self.config))
    }

    /// Committed state for a pass that has resolved dependencies.
    fn queue(&mut self, now: i64) -> Result<Arc<Queue>> {
        if let Some(queue) = self.current_queue(now) {
            return Ok(queue);
        }
        let queue = Arc::new(self.load_queue(now)?);
        self.queue = Some(Arc::clone(&queue));
        Ok(queue)
    }

    fn advance_dependency_graph(&mut self, now: i64) -> Result<()> {
        let tx = self.conn.transaction()?;
        db::advance_dependency_graph(&tx, now)?;
        tx.commit()?;
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Request handling
    // -----------------------------------------------------------------------

    fn handle_request(&mut self, request: Request) -> Response {
        let request_id = request.request_id.clone();
        let result = if request.protocol_version != protocol::PROTOCOL_VERSION {
            Err(ApiError::new(
                error_codes::UNSUPPORTED_PROTOCOL,
                format!(
                    "protocol version {} is not supported (daemon speaks {})",
                    request.protocol_version,
                    protocol::PROTOCOL_VERSION
                ),
            ))
        } else if request.op.is_mutation() {
            match &request.idempotency_key {
                Some(key) if !key.is_empty() => self.handle_mutation(&request.op, key),
                _ => Err(ApiError::new(
                    error_codes::MISSING_IDEMPOTENCY_KEY,
                    "mutating operations require a durable idempotency key",
                )),
            }
        } else {
            self.handle_read(&request.op)
        };
        match result {
            Ok(reply) => Response {
                request_id,
                reply: Some(reply),
                error: None,
            },
            Err(err) => Response {
                request_id,
                reply: None,
                error: Some(ErrorBody {
                    code: err.code.to_string(),
                    message: err.message,
                }),
            },
        }
    }

    fn handle_read(&mut self, op: &Op) -> ApiResult<Reply> {
        match op {
            // A subscription's every frame — the initial one and each refresh
            // the connection requests after a revision bump — is a `Status`
            // reply built here, so streaming never queries the database from a
            // connection task.
            Op::Status | Op::Subscribe => {
                // No pass has kept an idle queue's view of the host current.
                if self.next_tick.is_none()
                    && let Some(view) = self.admission.as_ref().and_then(|adm| adm.view.as_ref())
                    && !(0..TELEMETRY_STATUS_MAX_AGE_MS).contains(&now_ms().saturating_sub(view.at))
                {
                    self.tick();
                }
                self.refresh_telemetry(TELEMETRY_STATUS_MAX_AGE_MS, None)?;
                Ok(Reply::Status(views::status_view(
                &self.conn,
                &self.paths,
                self.admission_blocked.is_some(),
                self.admission.as_ref(),
                admission::controlled(&self.config),
            )?))
            }
            Op::List(params) => {
                let mut states = Vec::new();
                for token in &params.states {
                    match token.to_ascii_lowercase().as_str() {
                        "active" => states.extend([
                            JobState::Queued,
                            JobState::Starting,
                            JobState::Running,
                            JobState::Held,
                            JobState::NeedsAttention,
                        ]),
                        "finished" | "terminal" => states.extend([
                            JobState::Succeeded,
                            JobState::Failed,
                            JobState::Cancelled,
                            JobState::Lost,
                            JobState::Skipped,
                        ]),
                        other => match other.parse::<JobState>() {
                            Ok(state) => states.push(state),
                            Err(_) => {
                                return Err(ApiError::new(
                                    error_codes::INVALID_ARGUMENT,
                                    format!("unknown job state filter {token:?}"),
                                ));
                            }
                        },
                    }
                }
                states.sort_by_key(|s| s.as_str());
                states.dedup();
                let (rows, total) = db::list_jobs(&self.conn, params, &states, now_ms())?;
                let scope = views::ViewScope::load(&self.conn)?;
                let mut jobs = rows
                    .iter()
                    .map(|row| {
                        views::job_view_in(&self.conn, &self.paths, &scope, row, false, self.admission.as_ref())
                    })
                    .collect::<Result<Vec<_>>>()?;
                if params.compact {
                    for job in &mut jobs {
                        job.args.clear();
                    }
                }
                fit_jobs_in_frame(&mut jobs, self.config.max_frame_bytes as usize);
                Ok(Reply::Jobs { jobs, total })
            }
            Op::SubscribeJob { job, after } => {
                if after.is_some_and(|cursor| cursor < 0) {
                    return Err(ApiError::new(
                        error_codes::INVALID_ARGUMENT,
                        "subscribe_job requires after >= 0",
                    ));
                }
                // The snapshot and cursor/page share a read transaction.
                // No connection can insert a lifecycle event between them.
                let tx = self.conn.transaction()?;
                let row = db::job_row(&tx, *job)?.ok_or_else(|| api_not_found(*job))?;
                let mut snapshot = views::job_view(&tx, &self.paths, &row, false, self.admission.as_ref())?;
                if let Some(attempt) = db::attempt_by_number(&tx, *job, row.attempt_count)? {
                    snapshot
                        .attempts
                        .push(views::attempt_view(&self.paths, &attempt));
                }
                const PAGE_SIZE: u32 = 256;
                let (cursor, events, has_more) = match after {
                    None => (db::latest_event_id(&tx)?, Vec::new(), false),
                    Some(after) => {
                        let mut rows = db::job_events_after(&tx, *job, *after, PAGE_SIZE + 1)?;
                        let has_more = rows.len() > PAGE_SIZE as usize;
                        if has_more {
                            rows.pop();
                        }
                        let cursor = rows.last().map_or(*after, |event| event.id);
                        let events = rows.iter().map(views::event_view).collect();
                        (cursor, events, has_more)
                    }
                };
                tx.commit()?;
                Ok(Reply::JobUpdate(JobUpdateView {
                    job: snapshot,
                    cursor,
                    events,
                    has_more,
                }))
            }
            Op::FollowTtsSnapshot => Ok(Reply::FollowTtsSnapshot(views::follow_tts_snapshot(
                &self.conn,
            )?)),
            Op::Events { after, limit } => {
                if *after < 0 || !(1..=1_000).contains(limit) {
                    return Err(ApiError::new(
                        error_codes::INVALID_ARGUMENT,
                        "events requires after >= 0 and limit between 1 and 1000",
                    ));
                }
                let events = db::events_after(&self.conn, *after, *limit)?
                    .iter()
                    .map(views::event_view)
                    .collect();
                Ok(Reply::Events { events })
            }
            Op::Show { job } => {
                let row = db::job_row(&self.conn, *job)?.ok_or_else(|| {
                    ApiError::new(error_codes::NOT_FOUND, format!("job {job} not found"))
                })?;
                Ok(Reply::Job {
                    job: views::job_view(&self.conn, &self.paths, &row, true, self.admission.as_ref())?,
                })
            }
            Op::See { job } => {
                let job = match *job {
                    Some(job) => job,
                    None => db::latest_job_id(&self.conn)?
                        .ok_or_else(|| ApiError::new(error_codes::NOT_FOUND, "no jobs"))?,
                };
                let row = db::job_row(&self.conn, job)?.ok_or_else(|| api_not_found(job))?;
                Ok(Reply::Job {
                    job: views::job_view(&self.conn, &self.paths, &row, true, self.admission.as_ref())?,
                })
            }
            Op::Logs { job, attempt } => {
                let attempt_row = match attempt {
                    Some(number) => db::attempt_by_number(&self.conn, *job, *number)?,
                    None => db::attempts_for_job(&self.conn, *job)?
                        .into_iter()
                        .next_back(),
                }
                .ok_or_else(|| {
                    ApiError::new(
                        error_codes::NOT_FOUND,
                        format!("job {job} has no matching attempt (has it started?)"),
                    )
                })?;
                let dir = self.paths.attempt_dir(attempt_row.id);
                Ok(Reply::LogPaths(LogPathsView {
                    job: *job,
                    attempt: attempt_row.id,
                    attempt_number: attempt_row.number,
                    attempt_state: attempt_row.state.as_str().to_string(),
                    exit_code: attempt_row.exit_code,
                    term_signal: attempt_row.term_signal,
                    message: attempt_row.message.clone(),
                    stdout: dir.join(artifacts::STDOUT_LOG_FILE).display().to_string(),
                    stderr: dir.join(artifacts::STDERR_LOG_FILE).display().to_string(),
                }))
            }
            Op::DaemonStatus => Ok(Reply::DaemonStatus(DaemonStatusView {
                pid: std::process::id(),
                version: env!("CARGO_PKG_VERSION").to_string(),
                protocol_version: protocol::PROTOCOL_VERSION,
                scheduler_semantics_version: SCHEDULER_SEMANTICS_VERSION,
                started_at: self.started_at,
                db_path: self.paths.db().display().to_string(),
                socket_path: self.paths.socket().display().to_string(),
                active_leases: db::active_leases(&self.conn)?.len() as u32,
                queued_jobs: db::count_jobs_in_state(&self.conn, JobState::Queued)?,
                admission_blocked: self.admission_blocked.is_some(),
                paused: db::is_paused(&self.conn)?,
                passes: self.passes,
            })),
            Op::RecoverList => {
                let attempts = db::non_terminal_attempts(&self.conn)?
                    .into_iter()
                    .filter(|a| {
                        matches!(a.state, AttemptState::Orphaned | AttemptState::Quarantined)
                    })
                    .map(|a| views::attempt_view(&self.paths, &a))
                    .collect();
                Ok(Reply::RecoverList { attempts })
            }
            _ => Err(ApiError::new(
                error_codes::INTERNAL,
                "mutation routed to read handler",
            )),
        }
    }

    /// Insert the operation record and the mutation in one transaction. An
    /// identical retry returns the original result; a reused key with a
    /// different payload conflicts.
    fn handle_mutation(&mut self, op: &Op, key: &str) -> ApiResult<Reply> {
        let hash = op.request_hash();
        if let Some((stored_hash, stored_response)) = db::lookup_operation(&self.conn, key)? {
            let matches_legacy_v5_submit =
                op.legacy_v5_request_hash().as_deref() == Some(stored_hash.as_str());
            if stored_hash != hash && !matches_legacy_v5_submit {
                return Err(ApiError::new(
                    error_codes::IDEMPOTENCY_CONFLICT,
                    format!("idempotency key {key:?} was already used with a different request"),
                ));
            }
            let reply = serde_json::from_str(&stored_response).map_err(|err| {
                ApiError::new(
                    error_codes::INTERNAL,
                    format!("stored response corrupt: {err}"),
                )
            })?;
            return Ok(reply);
        }

        // Argument and filesystem validation runs before the write
        // transaction opens: a slow or hung cwd (NFS, FUSE) must never stall
        // the transaction and every mutation queued behind it.
        if let Op::Submit(params) = op {
            validate_submission_fs(params)?;
        }
        // Agents share this UID with the operator, so nothing here can prove
        // who is asking. Requiring a terminal keeps yield an operator action
        // by default; bypassing it takes a deliberate choice.
        if let Op::Yield {
            interactive: false, ..
        } = op
            && !self.config.allow_noninteractive_yield
        {
            return Err(ApiError::new(
                error_codes::INVALID_ARGUMENT,
                "yield is an operator action and requires an interactive terminal; \
                 ask the operator to run `mlq yield`, or set \
                 allow_noninteractive_yield = true in the daemon config",
            ));
        }

        let context = match op {
            Op::Submit(params) => crate::job_context::discover(std::path::Path::new(&params.cwd)),
            _ => None,
        };
        let now = now_ms();
        let (reply, actions) = {
            let tx = self.conn.transaction().map_err(ApiError::from)?;
            let (reply, actions) = apply_mutation(&tx, &self.paths, op, now, context.as_ref())?;
            let encoded = serde_json::to_string(&reply)
                .map_err(|err| ApiError::new(error_codes::INTERNAL, err.to_string()))?;
            db::insert_operation(&tx, key, op.kind(), &hash, &encoded, now)?;
            tx.commit().map_err(ApiError::from)?;
            (reply, actions)
        };
        // A forecast is made from the declaration: a changed one is
        // forecast again (23060, 23071: declared `--vram 0` after submit,
        // still charged the 4G cold default, and waited for VRAM).
        if let Op::SetResources { job, .. } = op
            && let Some(adm) = &mut self.admission
        {
            adm.forget(*job);
        }
        for action in actions {
            self.perform(action);
        }
        // Mutations change eligibility; run the same cycle as a tick.
        self.tick();
        Ok(reply)
    }

    fn perform(&mut self, action: Publish) {
        match action {
            Publish::Cancel {
                attempt_id,
                token,
                force,
                requested_at,
            } => {
                let dir = self.paths.attempt_dir(attempt_id);
                if let Err(err) = fs::DirBuilder::new()
                    .recursive(true)
                    .mode(0o700)
                    .create(&dir)
                {
                    tracing::warn!("creating {} for cancel intent: {err}", dir.display());
                }
                if let Err(err) = artifacts::write_artifact(
                    &dir,
                    CANCEL_FILE,
                    &CancelFile {
                        token,
                        force,
                        requested_at: Some(requested_at),
                    },
                    false,
                ) {
                    // Reconcile republishes committed cancellation intent.
                    tracing::warn!("publishing cancel for attempt {attempt_id}: {err}");
                }
            }
            Publish::TimeLimit {
                attempt_id,
                token,
                time_limit_ms,
                updated_at,
            } => {
                self.unsettled |=
                    !publish_time_limit(&self.paths, attempt_id, &token, time_limit_ms, updated_at);
            }
            Publish::Yield {
                attempt_id,
                token,
                requested_at,
            } => {
                self.unsettled |= !publish_yield(&self.paths, attempt_id, &token, requested_at);
            }
        }
    }

    // -----------------------------------------------------------------------
    // Reconciliation: artifacts + /proc -> database state
    // -----------------------------------------------------------------------

    fn reconcile_all(&mut self) -> Result<()> {
        let attempts = db::non_terminal_attempts(&self.conn)?;
        // Attempts finalized by mutation paths (free functions that cannot
        // reach these maps) are pruned here instead.
        let live: std::collections::HashSet<AttemptId> =
            attempts.iter().map(|attempt| attempt.id).collect();
        self.spawned.retain(|id, _| live.contains(id));
        self.orphan_term_sent.retain(|id| live.contains(id));
        self.orphan_leftovers.retain(|id, _| live.contains(id));
        self.time_limits_published.retain(|id, _| live.contains(id));
        for mut attempt in attempts {
            if let Err(err) = self.observe_yield_delivery(&mut attempt) {
                tracing::warn!("reading yield delivery of attempt {}: {err:#}", attempt.id);
            }
            if let Err(err) = self.reconcile_attempt(&attempt) {
                tracing::error!("reconciling attempt {}: {err:#}", attempt.id);
                self.unsettled = true;
            }
        }
        Ok(())
    }

    /// Persist the runner's record that it delivered a yield signal, so
    /// finalization knows the command may have yielded even if the runner
    /// died before publishing a result.
    fn observe_yield_delivery(&mut self, attempt: &mut AttemptRow) -> Result<()> {
        if attempt.yield_requested_at.is_none() || attempt.yield_delivered_at.is_some() {
            return Ok(());
        }
        let path = self.paths.attempt_dir(attempt.id).join(YIELD_SENT_FILE);
        if let Some(sent) = artifacts::read_artifact::<YieldSentFile>(&path)?
            && sent.token == attempt.launch_token
        {
            db::set_attempt_yield_delivered(&self.conn, attempt.id, sent.sent_at)?;
            attempt.yield_delivered_at = Some(sent.sent_at);
        }
        Ok(())
    }

    fn reconcile_attempt(&mut self, attempt: &AttemptRow) -> Result<()> {
        let dir = self.paths.attempt_dir(attempt.id);

        // A valid terminal result always wins, whatever the current state:
        // the runner only publishes it after the command group is provably
        // gone (or was never created).
        match artifacts::read_artifact::<ResultFile>(&dir.join(RESULT_FILE)) {
            Ok(Some(result)) if result.token == attempt.launch_token => {
                return self.finalize_from_result(attempt, &result);
            }
            Ok(Some(_)) => return self.quarantine(attempt, "result artifact token mismatch"),
            Err(err) => {
                return self.quarantine(attempt, &format!("corrupt result artifact: {err}"));
            }
            Ok(None) => {}
        }

        // Republish the current committed intent, including force upgrades.
        // An older valid artifact may survive a crash between the upgrade's
        // database commit and its publication.
        if attempt.cancel_requested
            && !attempt.state.is_terminal()
            && !matches!(
                artifacts::read_artifact::<CancelFile>(&dir.join(CANCEL_FILE)),
                Ok(Some(cancel))
                    if cancel.token == attempt.launch_token
                        && cancel.force == attempt.cancel_force
                        && cancel.requested_at == attempt.cancel_requested_at
            )
        {
            let published = artifacts::write_artifact(
                &dir,
                CANCEL_FILE,
                &CancelFile {
                    token: attempt.launch_token.clone(),
                    force: attempt.cancel_force,
                    requested_at: attempt.cancel_requested_at,
                },
                false,
            );
            self.unsettled |= published.is_err();
        }

        // Likewise for a committed yield request. Only a supervising runner
        // delivers yields, so there is nothing to publish for an orphan.
        if let Some(requested_at) = attempt.yield_requested_at
            && attempt.state == AttemptState::Running
            && !matches!(
                artifacts::read_artifact::<YieldFile>(&dir.join(YIELD_FILE)),
                Ok(Some(request))
                    if request.token == attempt.launch_token
                        && request.requested_at == requested_at
            )
        {
            self.unsettled |= !publish_yield(&self.paths, attempt.id, &attempt.launch_token, requested_at);
        }

        // A crash between the limit commit and its publication, or a daemon
        // restart, leaves the runner holding the launch snapshot. Republish
        // the job's current limit so the surviving runner adopts it.
        if matches!(
            attempt.state,
            AttemptState::Prepared | AttemptState::Authorized | AttemptState::Running
        ) {
            self.republish_time_limit(attempt, &dir);
        }

        match attempt.state {
            AttemptState::Prepared => self.reconcile_prepared(attempt, &dir),
            AttemptState::Authorized => self.reconcile_authorized(attempt, &dir),
            AttemptState::Running => self.reconcile_running(attempt),
            AttemptState::Orphaned => self.reconcile_orphaned(attempt, &dir),
            // Quarantine holds its lease until an operator resolves it (or a
            // valid result appears above).
            AttemptState::Quarantined => Ok(()),
            _ => Ok(()),
        }
    }

    fn republish_time_limit(&mut self, attempt: &AttemptRow, dir: &std::path::Path) {
        let (desired, set_at) = match db::job_time_limit(&self.conn, attempt.job_id) {
            Ok(Some((limit, set_at))) => (limit.map(|value| value as u64), set_at),
            Ok(None) => return,
            Err(err) => {
                tracing::warn!(
                    "reading job {} to republish its time limit: {err:#}",
                    attempt.job_id
                );
                return;
            }
        };
        if self.time_limits_published.get(&attempt.id) == Some(&(desired, set_at)) {
            return;
        }
        if published_time_limit_is_current(dir, &attempt.launch_token, desired, set_at) {
            self.time_limits_published
                .insert(attempt.id, (desired, set_at));
            return;
        }
        let Some(set_at) = set_at else {
            return;
        };
        self.unsettled |= !publish_time_limit(
            &self.paths,
            attempt.id,
            &attempt.launch_token,
            desired,
            set_at,
        );
    }

    fn reconcile_prepared(&mut self, attempt: &AttemptRow, dir: &std::path::Path) -> Result<()> {
        // Not spawned by this daemon process: crash-recovery. The per-attempt
        // runner flock makes a duplicate spawn race safe.
        let Some(spawned_at) = self.spawned.get(&attempt.id).copied() else {
            self.launch(attempt.id);
            return Ok(());
        };

        match artifacts::read_artifact::<IdentityFile>(&dir.join(IDENTITY_FILE)) {
            Ok(Some(identity_file)) => {
                if identity_file.token != attempt.launch_token {
                    return self.quarantine(attempt, "identity artifact token mismatch");
                }
                if attempt.cancel_requested {
                    // Cancellation of a prepared attempt finalizes it in the
                    // cancel mutation; reaching here means only the flag
                    // raced, and the runner will exit on cancel.json.
                    return Ok(());
                }
                // A stale identity left by a runner that died before this
                // daemon spawned its replacement must not be authorized: the
                // replacement republishes its own identity (the write is
                // non-exclusive under the per-attempt flock). Since the
                // attempt is still `prepared`, no `start` was ever published
                // and failing after the grace period is safe.
                if !identity::identity_alive(
                    identity_file.runner_pid,
                    identity_file.runner_start_time,
                    &identity_file.boot_id,
                ) {
                    if spawned_at.elapsed().as_millis() as u64
                        > self.config.runner_identity_grace_ms
                    {
                        self.finalize_attempt_and_job(
                            attempt,
                            AttemptState::Failed,
                            None,
                            None,
                            Some("runner died before launch authorization"),
                            "daemon",
                        )?;
                    }
                    return Ok(());
                }
                self.authorize(attempt, &identity_file)
            }
            Ok(None) => {
                // Never authorized and no runner identity: if the runner does
                // not appear within the grace period it is dead, and without
                // `start` no command can ever have run — safe to fail.
                if spawned_at.elapsed().as_millis() as u64 > self.config.runner_identity_grace_ms {
                    self.finalize_attempt_and_job(
                        attempt,
                        AttemptState::Failed,
                        None,
                        None,
                        Some("runner never published its identity"),
                        "daemon",
                    )?;
                }
                Ok(())
            }
            Err(err) => self.quarantine(attempt, &format!("corrupt identity artifact: {err}")),
        }
    }

    /// Commit the launch authorization, then publish the durable `start`
    /// marker. Cancellation is serialized against this because both run on
    /// the coordinator.
    fn authorize(&mut self, attempt: &AttemptRow, identity_file: &IdentityFile) -> Result<()> {
        let now = now_ms();
        let job = db::job_row(&self.conn, attempt.job_id)?.context("job of live attempt")?;
        if job.state != JobState::Starting {
            // Revalidation failed (e.g. cancel raced); leave the runner
            // waiting — cancellation paths stop it.
            return Ok(());
        }
        {
            let tx = self.conn.transaction()?;
            db::set_attempt_runner_identity(
                &tx,
                attempt.id,
                identity_file.runner_pid,
                identity_file.runner_start_time,
                &identity_file.boot_id,
            )?;
            db::set_attempt_authorized(&tx, attempt.id, now)?;
            db::append_event(
                &tx,
                Some(attempt.job_id),
                Some(attempt.id),
                "attempt_authorized",
                "daemon",
                Some(&json!({ "runnerPid": identity_file.runner_pid }).to_string()),
            )?;
            tx.commit()?;
        }
        let dir = self.paths.attempt_dir(attempt.id);
        match artifacts::write_artifact(
            &dir,
            START_FILE,
            &StartFile {
                token: attempt.launch_token.clone(),
            },
            true,
        ) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
            // Committed but unsettled: the authorized reconcile branch
            // republishes on the next tick.
            Err(err) => {
                tracing::warn!("publishing start for attempt {}: {err}", attempt.id);
                self.unsettled = true;
                Ok(())
            }
        }
    }

    fn reconcile_authorized(&mut self, attempt: &AttemptRow, dir: &std::path::Path) -> Result<()> {
        let runner_dead = match (
            attempt.runner_pid,
            attempt.runner_start_time,
            &attempt.runner_boot_id,
        ) {
            (Some(pid), Some(start_time), Some(boot)) => {
                !identity::identity_alive(pid, start_time, boot)
            }
            _ => false,
        };
        let start_exists = dir.join(START_FILE).exists();

        // Dead runner that never saw a published authorization: the command
        // provably never ran, so the lease is safe to release.
        if runner_dead && !start_exists {
            return self.finalize_attempt_and_job(
                attempt,
                AttemptState::Failed,
                None,
                None,
                Some("runner died before launch authorization was published"),
                "daemon",
            );
        }

        // Republish a missing authorization marker; the committed state
        // still allows it.
        if !start_exists {
            match artifacts::write_artifact(
                dir,
                START_FILE,
                &StartFile {
                    token: attempt.launch_token.clone(),
                },
                true,
            ) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(err) => {
                    tracing::warn!("republishing start for attempt {}: {err}", attempt.id);
                    self.unsettled = true;
                }
            }
        }

        match artifacts::read_artifact::<ExecFile>(&dir.join(EXEC_FILE)) {
            Ok(Some(exec)) if exec.token == attempt.launch_token => {
                let now = now_ms();
                let tx = self.conn.transaction()?;
                db::set_attempt_running(
                    &tx,
                    attempt.id,
                    exec.pid,
                    exec.pgid,
                    exec.start_time,
                    exec.started_at.unwrap_or(now),
                    now,
                )?;
                db::update_job_state(&tx, attempt.job_id, JobState::Running, None, now)?;
                db::append_event(
                    &tx,
                    Some(attempt.job_id),
                    Some(attempt.id),
                    "attempt_running",
                    "runner",
                    Some(&json!({ "pid": exec.pid, "pgid": exec.pgid }).to_string()),
                )?;
                tx.commit()?;
                Ok(())
            }
            Ok(Some(_)) => self.quarantine(attempt, "exec artifact token mismatch"),
            Err(err) => self.quarantine(attempt, &format!("corrupt exec artifact: {err}")),
            Ok(None) if runner_dead => {
                // Authorization was visible but the runner died before the
                // exec handshake: a command process group may or may not
                // exist, and its pgid is unknown. Never guess.
                self.quarantine(
                    attempt,
                    "runner died between authorization and exec handshake; command state unknown",
                )
            }
            Ok(None) => Ok(()),
        }
    }

    fn reconcile_running(&mut self, attempt: &AttemptRow) -> Result<()> {
        let runner_alive = match (
            attempt.runner_pid,
            attempt.runner_start_time,
            &attempt.runner_boot_id,
        ) {
            (Some(pid), Some(start_time), Some(boot)) => {
                identity::identity_alive(pid, start_time, boot)
            }
            _ => false,
        };
        if runner_alive {
            return Ok(());
        }
        // Runner died mid-supervision. The command group may still be live;
        // the lease is retained until it is proven empty.
        let now = now_ms();
        let tx = self.conn.transaction()?;
        db::set_attempt_state(&tx, attempt.id, AttemptState::Orphaned, Some("runner died"))?;
        db::update_job_state(
            &tx,
            attempt.job_id,
            JobState::NeedsAttention,
            Some("attempt orphaned: runner died while the command may still run"),
            now,
        )?;
        db::append_event(
            &tx,
            Some(attempt.job_id),
            Some(attempt.id),
            "attempt_orphaned",
            "daemon",
            None,
        )?;
        tx.commit()?;
        Ok(())
    }

    fn reconcile_orphaned(&mut self, attempt: &AttemptRow, dir: &std::path::Path) -> Result<()> {
        let scope = attempt_scope(dir, &attempt.launch_token);
        let (Some(pgid), Some(boot)) = (attempt.cmd_pgid, attempt.runner_boot_id.as_deref()) else {
            // Orphaned is only entered from running, which has exec identity.
            return self.quarantine(attempt, "orphaned attempt lacks command identity");
        };
        let job = db::job_row(&self.conn, attempt.job_id)?.context("job of orphaned attempt")?;
        let policy_deadline = match (attempt.command_started_at, job.time_limit_ms) {
            (Some(started_at), Some(limit)) => started_at.checked_add(limit),
            _ => None,
        };
        // The runner records a timeout it has already started. That commitment
        // outlives both the runner and a later edit of the job's limit.
        let committed = match artifacts::read_artifact::<TimeoutFile>(&dir.join(TIMEOUT_FILE)) {
            Ok(Some(file)) if file.token == attempt.launch_token => Some(file),
            Ok(Some(_)) => {
                return self.quarantine(attempt, "timeout artifact token mismatch");
            }
            Err(err) => {
                return self.quarantine(attempt, &format!("corrupt timeout artifact: {err}"));
            }
            Ok(None) => None,
        };
        let now = now_ms();
        let deadline = committed
            .as_ref()
            .map(|file| file.deadline)
            .or(attempt.timed_out_at)
            .or(policy_deadline);
        let deadline_expired =
            committed.is_some() || deadline.is_some_and(|deadline| now >= deadline);
        let timeout_classifies = if committed.is_some() || attempt.timed_out_at.is_some() {
            true
        } else if let Some(deadline) = deadline.filter(|_| deadline_expired) {
            if attempt.cancel_requested {
                attempt.cancel_requested_at.is_some_and(|cancelled_at| {
                    domain::timeout_wins_over_cancel(cancelled_at, deadline, job.time_limit_set_at)
                })
            } else {
                true
            }
        } else {
            false
        };
        // A deadline noticed only after the group has already drained is not a
        // timeout: nobody committed to termination while the command was alive.
        // `timeout.json` and `timed_out_at` are that commitment.
        let timed_out = committed.is_some() || attempt.timed_out_at.is_some();
        let group_alive = identity::group_possibly_alive(pgid, boot, attempt.cmd_start_time);
        let live = if group_alive {
            Vec::new()
        } else {
            live_containment(&self.paths, attempt.id, &attempt.launch_token)
        };
        if !live.is_empty() {
            // The group drained but members that left it remain in the
            // attempt's scope, or in scopes its descendants escaped into
            // and had to themselves. With no runner to clean up, the daemon
            // does: SIGTERM now, `cgroup.kill` one grace period later. The
            // lease is held until they are empty.
            let now = now_ms();
            if let Some(&first) = self.orphan_leftovers.get(&attempt.id) {
                if now - first >= self.config.cancel_grace_ms as i64 {
                    for cgroup in &live {
                        cgroup::kill(cgroup);
                    }
                }
            } else {
                self.orphan_leftovers.insert(attempt.id, now);
                for cgroup in &live {
                    tracing::warn!(
                        "attempt {}: process group drained, {cgroup} still has {:?}",
                        attempt.id,
                        cgroup::procs(cgroup)
                    );
                    signal_scope(cgroup, libc::SIGTERM);
                }
            }
            return Ok(());
        }
        if !group_alive {
            let (state, message) = if timed_out {
                (
                    AttemptState::Failed,
                    "time limit exceeded; orphaned process group drained",
                )
            } else if attempt.cancel_requested {
                (
                    AttemptState::Cancelled,
                    "cancelled; orphaned process group drained",
                )
            } else {
                (
                    AttemptState::Lost,
                    "runner died; command exit status unknown",
                )
            };
            return self.finalize_attempt_and_job(
                attempt,
                state,
                None,
                None,
                Some(message),
                "daemon",
            );
        }
        // The group is still live and there is no runner: the daemon itself
        // delivers committed cancellation signals from outside the group.
        if deadline_expired && timeout_classifies {
            let deadline = deadline.expect("timeout precedence requires a deadline");
            if attempt.timed_out_at.is_none() {
                db::set_attempt_timed_out(&self.conn, attempt.id, deadline)?;
            }
            // Freeze the grace anchor in timeout.json. A later edit of the job
            // limit must not move a kill that has already been armed.
            let anchor = if let Some(file) = &committed {
                file.observed_at
            } else {
                let anchor = domain::timeout_kill_anchor(deadline, job.time_limit_set_at, None);
                let record = TimeoutFile {
                    token: attempt.launch_token.clone(),
                    deadline,
                    observed_at: anchor,
                };
                if let Err(err) = artifacts::write_artifact(dir, TIMEOUT_FILE, &record, true)
                    && err.kind() != std::io::ErrorKind::AlreadyExists
                {
                    tracing::warn!("recording timeout for attempt {}: {err}", attempt.id);
                }
                anchor
            };
            if self.orphan_term_sent.insert(attempt.id) {
                signal_orphan(pgid, scope.as_deref(), libc::SIGTERM);
            }
            if now.saturating_sub(anchor) >= self.config.cancel_grace_ms as i64 {
                signal_orphan(pgid, scope.as_deref(), libc::SIGKILL);
            }
        } else if deadline_expired {
            // The deadline fired, but an earlier cancel keeps the classification.
            // Escalation still uses the deadline that was already in force, or
            // the installation time of a limit moved into the past.
            let deadline = deadline.expect("expired deadline");
            let anchor = domain::timeout_kill_anchor(deadline, job.time_limit_set_at, None);
            if self.orphan_term_sent.insert(attempt.id) {
                signal_orphan(pgid, scope.as_deref(), libc::SIGTERM);
            }
            if now.saturating_sub(anchor) >= self.config.cancel_grace_ms as i64 {
                signal_orphan(pgid, scope.as_deref(), libc::SIGKILL);
            }
        } else if attempt.cancel_requested {
            if self.orphan_term_sent.insert(attempt.id) {
                signal_orphan(pgid, scope.as_deref(), libc::SIGTERM);
            }
            let grace_elapsed = attempt
                .cancel_requested_at
                .is_some_and(|at| now_ms() - at >= self.config.cancel_grace_ms as i64);
            if attempt.cancel_force && grace_elapsed {
                signal_orphan(pgid, scope.as_deref(), libc::SIGKILL);
            }
        }
        Ok(())
    }

    fn quarantine(&mut self, attempt: &AttemptRow, reason: &str) -> Result<()> {
        if attempt.state == AttemptState::Quarantined {
            return Ok(());
        }
        tracing::error!("quarantining attempt {}: {reason}", attempt.id);
        let now = now_ms();
        let tx = self.conn.transaction()?;
        db::set_attempt_state(&tx, attempt.id, AttemptState::Quarantined, Some(reason))?;
        db::update_job_state(
            &tx,
            attempt.job_id,
            JobState::NeedsAttention,
            Some(&format!("attempt quarantined: {reason}")),
            now,
        )?;
        db::append_event(
            &tx,
            Some(attempt.job_id),
            Some(attempt.id),
            "attempt_quarantined",
            "daemon",
            Some(&json!({ "reason": reason }).to_string()),
        )?;
        tx.commit()?;
        Ok(())
    }

    fn finalize_from_result(&mut self, attempt: &AttemptRow, result: &ResultFile) -> Result<()> {
        let (state, message) = match result.outcome {
            ResultOutcome::Exited => {
                if result.exit_code == Some(0) {
                    (AttemptState::Succeeded, result.message.clone())
                } else {
                    let describe = match (result.exit_code, result.term_signal) {
                        (Some(code), _) => format!("command exited with code {code}"),
                        (None, Some(signal)) => format!("command terminated by signal {signal}"),
                        (None, None) => "command exited abnormally".to_string(),
                    };
                    (
                        AttemptState::Failed,
                        Some(match &result.message {
                            Some(extra) => format!("{describe} ({extra})"),
                            None => describe,
                        }),
                    )
                }
            }
            ResultOutcome::LaunchFailed | ResultOutcome::AuthorizationTimeout => {
                (AttemptState::Failed, result.message.clone())
            }
            ResultOutcome::TimedOut | ResultOutcome::Stalled => {
                (AttemptState::Failed, result.message.clone())
            }
            ResultOutcome::Cancelled => (AttemptState::Cancelled, result.message.clone()),
            ResultOutcome::Yielded => (AttemptState::Yielded, result.message.clone()),
        };
        self.finalize_with(
            attempt,
            state,
            result.exit_code,
            result.term_signal,
            message.as_deref(),
            "runner",
            Measured {
                usage: result.usage.clone(),
                oom: result.oom,
                stalled: result.outcome == ResultOutcome::Stalled,
            },
        )
    }

    /// One transaction: terminal attempt state, lease release, job
    /// transition (including automatic retry policy), and events.
    fn finalize_attempt_and_job(
        &mut self,
        attempt: &AttemptRow,
        state: AttemptState,
        exit_code: Option<i32>,
        term_signal: Option<i32>,
        message: Option<&str>,
        actor: &str,
    ) -> Result<()> {
        // Without a result, the runner's last telemetry is the best record.
        let usage = self
            .admission
            .as_ref()
            .and_then(|_| admission::usage(&self.paths, attempt.id));
        self.finalize_with(
            attempt,
            state,
            exit_code,
            term_signal,
            message,
            actor,
            Measured { usage, oom: None, stalled: false },
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn finalize_with(
        &mut self,
        attempt: &AttemptRow,
        state: AttemptState,
        exit_code: Option<i32>,
        term_signal: Option<i32>,
        message: Option<&str>,
        actor: &str,
        measured: Measured,
    ) -> Result<()> {
        let now = now_ms();
        let ramp_ms = self.config.admission.ramp_ms;
        let oom_requeue_limit = i64::from(self.config.admission.oom_requeues);
        let oom_requeue_delay = self.config.admission.oom_requeue_delay_ms;
        let escaped = measured.usage.as_ref().is_some_and(|u| !u.escaped.is_empty());
        let vram_peak = self
            .admission
            .as_mut()
            .and_then(|adm| adm.finish_vram(attempt.id, escaped));
        let co_runners = db::active_leases(&self.conn)?
            .iter()
            .any(|(id, _)| *id != attempt.id);
        // Requeue on an OOM the job did not cause, without spending one of
        // its attempts: another job's growth killed it.
        // Only with other jobs running: alone, the same allocation would
        // fail the same way, and a requeue replays side effects for nothing.
        let contention_oom = state == AttemptState::Failed
            && co_runners
            && matches!(measured.oom, Some(OomKind::External | OomKind::Cuda));
        {
            let tx = self.conn.transaction()?;
            db::finalize_attempt(&tx, attempt.id, state, exit_code, term_signal, message, now)?;
            let usage = measured.usage.clone().map(|mut usage| {
                if usage.ramp_peak.is_none() {
                    usage.ramp_peak = self.admission.as_mut().and_then(|adm| adm.take_ramp_peak(attempt.id));
                }
                usage
            });
            if let Some(usage) = &usage {
                // A peak teaches the next forecast only when it means
                // something: the run finished, ran out of memory, or got
                // past the ramp where most jobs reach their peak.
                let learnable = admission::learnable(
                    usage,
                    admission::Ending {
                        state,
                        stalled: measured.stalled,
                        oom: measured.oom.is_some(),
                        used_gpu: vram_peak.is_some_and(|peak| peak > 0),
                    },
                    ramp_ms,
                );
                db::set_attempt_usage(
                    &tx,
                    attempt.id,
                    attempt.job_id,
                    usage,
                    vram_peak,
                    measured.oom,
                    learnable,
                    state == AttemptState::Succeeded,
                    now,
                )?;
            }
            db::release_lease(&tx, attempt.id, now)?;
            db::append_event(
                &tx,
                Some(attempt.job_id),
                Some(attempt.id),
                &format!("attempt_{}", state.as_str()),
                actor,
                message
                    .map(|m| json!({ "message": m }).to_string())
                    .as_deref(),
            )?;
            if attempt.yield_requested_at.is_some() && state != AttemptState::Yielded {
                db::append_event(
                    &tx,
                    Some(attempt.job_id),
                    Some(attempt.id),
                    "yield_unfulfilled",
                    actor,
                    Some(&json!({ "delivered": attempt.yield_delivered_at.is_some() }).to_string()),
                )?;
            }
            let job = db::job_row(&tx, attempt.job_id)?.context("job of finalized attempt")?;
            if !job.state.is_terminal() {
                match state {
                    AttemptState::Succeeded => {
                        db::update_job_state(&tx, job.id, JobState::Succeeded, None, now)?;
                        db::append_event(&tx, Some(job.id), None, "job_succeeded", actor, None)?;
                    }
                    AttemptState::Cancelled => {
                        db::update_job_state(&tx, job.id, JobState::Cancelled, message, now)?;
                        db::append_event(&tx, Some(job.id), None, "job_cancelled", actor, None)?;
                    }
                    // The runner died after delivering a yield, so the command
                    // may well have checkpointed and yielded. Reporting the job
                    // lost would permanently skip its dependents; hold it for
                    // the operator to release or cancel instead.
                    AttemptState::Lost
                        if attempt.yield_delivered_at.is_some() && !attempt.cancel_requested =>
                    {
                        db::update_job_state(
                            &tx,
                            job.id,
                            JobState::Held,
                            Some(
                                "runner died after delivering a yield request; the command's \
                                 outcome is unknown (release to resume, or cancel)",
                            ),
                            now,
                        )?;
                        db::set_job_retry_not_before(&tx, job.id, None, now)?;
                        db::clear_job_readiness(&tx, job.id, now)?;
                        db::append_event(&tx, Some(job.id), None, "job_held", actor, None)?;
                    }
                    AttemptState::Lost => {
                        db::update_job_state(&tx, job.id, JobState::Lost, message, now)?;
                        db::append_event(&tx, Some(job.id), None, "job_lost", actor, None)?;
                    }
                    // A cancel committed before the runner saw it still ends
                    // the job: it is the operator's latest intent.
                    AttemptState::Yielded if attempt.cancel_requested => {
                        db::update_job_state(&tx, job.id, JobState::Cancelled, message, now)?;
                        db::append_event(&tx, Some(job.id), None, "job_cancelled", actor, None)?;
                    }
                    AttemptState::Yielded => {
                        // Back of the line: a fresh readiness sequence puts the
                        // job behind work that was already waiting at its
                        // priority, and behind any frozen backfill frontier.
                        let state = if attempt.yield_hold {
                            JobState::Held
                        } else {
                            JobState::Queued
                        };
                        let reason = match &attempt.yield_reason {
                            Some(reason) => format!("yielded: {reason}"),
                            None => "yielded".to_string(),
                        };
                        db::update_job_state(&tx, job.id, state, Some(&reason), now)?;
                        db::set_job_retry_not_before(&tx, job.id, None, now)?;
                        db::clear_job_readiness(&tx, job.id, now)?;
                        db::append_event(
                            &tx,
                            Some(job.id),
                            Some(attempt.id),
                            "job_yielded",
                            actor,
                            Some(
                                &json!({
                                    "reason": attempt.yield_reason,
                                    "hold": attempt.yield_hold,
                                })
                                .to_string(),
                            ),
                        )?;
                    }
                    AttemptState::Failed
                        if contention_oom
                            && !attempt.cancel_requested
                            && job.oom_requeues < oom_requeue_limit =>
                    {
                        let requeues = db::increment_oom_requeues(&tx, job.id, now)?;
                        let shift = u32::try_from(requeues - 1).unwrap_or(0).min(16);
                        let delay = oom_requeue_delay.saturating_mul(1 << shift);
                        let not_before = now.saturating_add(i64::try_from(delay).unwrap_or(i64::MAX));
                        db::update_job_state(&tx, job.id, JobState::Queued, message, now)?;
                        db::set_job_retry_not_before(&tx, job.id, Some(not_before), now)?;
                        db::clear_job_readiness(&tx, job.id, now)?;
                        db::append_event(
                            &tx,
                            Some(job.id),
                            Some(attempt.id),
                            "oom_requeued",
                            "daemon",
                            Some(
                                &json!({
                                    "kind": measured.oom,
                                    "requeues": requeues,
                                    "notBefore": not_before,
                                })
                                .to_string(),
                            ),
                        )?;
                    }
                    AttemptState::Failed => {
                        // Yielded attempts and OOM requeues do not consume
                        // the retry budget.
                        let attempts_used = job.attempt_count - job.yield_count - job.oom_requeues;
                        if attempts_used < job.max_attempts && !attempt.cancel_requested {
                            let not_before = (job.retry_delay_ms > 0)
                                .then(|| now.saturating_add(job.retry_delay_ms));
                            db::update_job_state(&tx, job.id, JobState::Queued, message, now)?;
                            db::set_job_retry_not_before(&tx, job.id, not_before, now)?;
                            db::clear_job_readiness(&tx, job.id, now)?;
                            db::append_event(
                                &tx,
                                Some(job.id),
                                Some(attempt.id),
                                "retry_scheduled",
                                "daemon",
                                Some(
                                    &json!({
                                        "attemptsUsed": attempts_used,
                                        "maxAttempts": job.max_attempts,
                                        "notBefore": not_before,
                                    })
                                    .to_string(),
                                ),
                            )?;
                        } else {
                            db::update_job_state(&tx, job.id, JobState::Failed, message, now)?;
                            db::append_event(&tx, Some(job.id), None, "job_failed", actor, None)?;
                        }
                    }
                    _ => unreachable!("finalize called with non-terminal state"),
                }
            }
            db::advance_dependency_graph(&tx, now)?;
            tx.commit()?;
        }
        self.spawned.remove(&attempt.id);
        self.orphan_term_sent.remove(&attempt.id);
        self.orphan_leftovers.remove(&attempt.id);
        self.time_limits_published.remove(&attempt.id);
        let _ = fs::remove_file(self.paths.live_usage(attempt.id));
        if let Some(adm) = &mut self.admission {
            adm.history_changed();
            // Failed inside its ramp: proves nothing about safe concurrency.
            // A clean finish is evidence like a clean ramp, so short jobs
            // still grow the window.
            if state != AttemptState::Succeeded {
                adm.window.forget(attempt.id);
            }
            if contention_oom {
                adm.oom_backoff = true;
            }
        }
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Scheduling
    // -----------------------------------------------------------------------

    /// Refresh the admission's telemetry if it is older than `max_age_ms`,
    /// from `usage` if this pass has read it.
    fn refresh_telemetry(&mut self, max_age_ms: i64, read: Option<(&Queue, &UsageByAttempt)>) -> Result<()> {
        let now = now_ms();
        let Some(adm) = self.admission.as_ref() else {
            return Ok(());
        };
        if adm.telemetry.as_ref().is_some_and(|t| (0..max_age_ms).contains(&now.saturating_sub(t.at))) {
            return Ok(());
        }
        let own;
        let (queue, usage) = match read {
            Some(read) => read,
            None => {
                // Not kept if it had to be read: a pass takes the one it finds
                // for proof that dependencies were resolved against it.
                let queue = match self.current_queue(now) {
                    Some(queue) => queue,
                    None => Arc::new(self.load_queue(now)?),
                };
                let usage = self.read_usage(&queue);
                own = (queue, usage);
                (&*own.0, &own.1)
            }
        };
        if let Some(adm) = self.admission.as_mut() {
            adm.refresh_telemetry(queue.leased().map(|l| (l.row.id, l.row.job_id, l.row.command_started_at)), usage, now);
        }
        Ok(())
    }

    /// The runners' latest measurements of every leased attempt.
    fn read_usage(&self, queue: &Queue) -> UsageByAttempt {
        queue
            .leases
            .iter()
            .filter_map(|(attempt, _)| Some((*attempt, admission::usage(&self.paths, *attempt)?)))
            .collect()
    }

    /// Tell runners which attempts queued work waits on, so a stall kill
    /// only frees something someone needs. Rewritten on change, and every
    /// few seconds so runners can tell a live daemon's list from a stale one.
    fn publish_contention(&mut self) {
        if !self.config.isolation.scopes {
            return;
        }
        let now = now_ms();
        let current: HashSet<AttemptId> = self.contended.iter().copied().collect();
        self.contended_since.retain(|attempt, _| current.contains(attempt));
        for attempt in &current {
            self.contended_since.entry(*attempt).or_insert(now);
        }
        let settle = i64::try_from(self.config.isolation.stall_contention_ms).unwrap_or(i64::MAX);
        let mut settled: Vec<AttemptId> = self
            .contended_since
            .iter()
            .filter(|&(_, &since)| now.saturating_sub(since) >= settle)
            .map(|(attempt, _)| *attempt)
            .collect();
        settled.sort_unstable();
        self.contended = settled;
        let fresh = self.contention_published.as_ref().is_some_and(|(at, attempts)| {
            *attempts == self.contended && (attempts.is_empty() || at.elapsed() < CONTENTION_REFRESH)
        });
        if fresh {
            return;
        }
        let contention = artifacts::Contention {
            at_ms: now,
            attempts: self.contended.clone(),
        };
        match artifacts::write_telemetry(&self.paths.runtime_dir, artifacts::CONTENTION_FILE, &contention) {
            Ok(()) => self.contention_published = Some((Instant::now(), self.contended.clone())),
            Err(err) => tracing::warn!("writing {}: {err}", artifacts::CONTENTION_FILE),
        }
    }

    /// The running attempts a pass's leftover queue waits on. Count mode:
    /// every lease, since any finishing frees a slot. Controlled: every
    /// attempt while something waits for memory, CPUs or an idle queue;
    /// only attempts on the card while VRAM alone is short. Nothing while a
    /// gate holds the queue: no kill would open it.
    fn contended_attempts(
        &self,
        queue: &Queue,
        outcome: &scheduler::PassOutcome,
        controlled: bool,
    ) -> Vec<AttemptId> {
        let Queue { leases, eligible, .. } = queue;
        let started: HashSet<JobId> = outcome.starts.iter().map(|start| start.job_id).collect();
        if eligible.iter().all(|candidate| started.contains(&candidate.job_id)) {
            return Vec::new();
        }
        // A job waiting on its own child is idle because of the queue, not
        // stalled: killing it wastes the child's purpose (np-rank, 13G and
        // 6 CPUs, killed after 17 min while its GPU child queued).
        let parents = self.waiting_parents(queue, controlled);
        let leases: Vec<_> = leases
            .iter()
            .filter(|(_, lease)| !parents.contains(&lease.job_id))
            .cloned()
            .collect();
        let leases = leases.as_slice();
        let all = || leases.iter().map(|(attempt, _)| *attempt).collect();
        if !controlled {
            return all();
        }
        let Some(adm) = &self.admission else {
            return Vec::new();
        };
        if adm.waits.values().any(|blocker| {
            matches!(
                blocker,
                Blocker::WaitingForMemory | Blocker::WaitingForCpus | Blocker::NeedsIdleQueue
            )
        }) {
            return all();
        }
        if adm.waits.values().any(|blocker| *blocker == Blocker::WaitingForVram) {
            let (_, used) = adm.vram_by_attempt();
            return leases
                .iter()
                .map(|(attempt, _)| *attempt)
                .filter(|attempt| used.get(attempt).is_some_and(|&bytes| bytes > 0))
                .collect();
        }
        Vec::new()
    }

    /// The parents the stall detector must leave alone: they wait on a
    /// child that is making progress or can. A parent whose running child
    /// is a leaf (no live child of its own) waits on work that runs. Of the
    /// parents whose urgent child could start beside them and their waiting
    /// ancestors, only the highest ranked (priority, then age): exempting
    /// two would let each child need the room the other parent holds, and
    /// neither ever start. Every exempt parent's ancestors wait on it, and
    /// are exempt too. A child that can never fit beside its lineage
    /// leaves the lineage to the detector, which breaks the cycle.
    fn waiting_parents(
        &self,
        queue: &Queue,
        controlled: bool,
    ) -> HashSet<JobId> {
        let Queue { leases, eligible, children, .. } = queue;
        let parent_of: HashMap<JobId, JobId> = children.iter().map(|child| (child.job, child.parent)).collect();
        let limit_of: HashMap<JobId, u32> = leases.iter().map(|(_, lease)| (lease.job_id, lease.limit)).collect();
        let mut waiting: Vec<JobId> = children
            .iter()
            .filter(|child| !child.queued && !children.iter().any(|other| other.parent == child.job))
            .map(|child| child.parent)
            .collect();
        let beside = |candidate: &scheduler::Candidate| -> Option<JobId> {
            let parent = *parent_of.get(&candidate.job_id)?;
            let held: Vec<u32> = lineage(parent, &parent_of)
                .iter()
                .filter_map(|job| limit_of.get(job).copied())
                .collect();
            let fits = !held.is_empty()
                && scheduler::can_admit(&held, candidate.limit)
                && (!controlled
                    || self
                        .admission
                        .as_ref()
                        .is_some_and(|adm| adm.fits_beside_parent.contains(&candidate.job_id)));
            fits.then_some(parent)
        };
        let chosen = eligible
            .iter()
            .filter(|candidate| candidate.urgent)
            .filter_map(beside)
            .filter_map(|parent| match db::job_row(&self.conn, parent) {
                Ok(row) => row.map(|row| (row.priority, parent)),
                Err(err) => {
                    tracing::warn!("reading parent {parent}: {err:#}");
                    None
                }
            })
            .min_by_key(|&(priority, parent)| (std::cmp::Reverse(priority), parent));
        waiting.extend(chosen.map(|(_, parent)| parent));
        waiting.into_iter().flat_map(|parent| lineage(parent, &parent_of)).collect()
    }

    fn schedule(&mut self, started_at: i64) -> Result<()> {
        self.contended.clear();
        let queue = self.queue(started_at)?;
        let usage = match self.admission {
            Some(_) => self.read_usage(&queue),
            None => HashMap::new(),
        };
        let controlled = admission::controlled(&self.config);
        let unsupported = matches!(queue.reservation, Some((_, db::BackfillFrontier::Unsupported(_))));
        // Before any early return: history is learned while paused or blocked
        // too, and that is when readings matter.
        let mut telemetry_max_age = TELEMETRY_PASS_EVERY_MS;
        if let Some(adm) = &mut self.admission {
            if let Some(probe) = &adm.vram {
                let plans = controlled && !queue.paused && !unsupported;
                let used_for = match (plans, queue.leases.is_empty()) {
                    (true, idle) if !idle || !queue.eligible.is_empty() => Use::Passes,
                    (false, false) => Use::EachReading,
                    _ => Use::Nothing,
                };
                probe.use_for(used_for);
                // Nothing would replace the last reading there.
                if used_for == Use::Nothing && adm.telemetry.as_ref().is_some_and(|t| t.vram_free.is_some()) {
                    telemetry_max_age = 0;
                }
            }
            adm.observe_vram(queue.leased().map(|l| (l.row.id, l.row.command_started_at)), &usage);
        }
        self.refresh_telemetry(telemetry_max_age, Some((&queue, &usage)))?;
        if self.admission_blocked.is_some() {
            // Blocked admission heals once the offending reservation is gone
            // or interpretable again (the operator cancelled or held the
            // protected job — an explicit, audited resolution); requiring a
            // daemon restart on top of that would strand the queue.
            if unsupported {
                return Ok(());
            }
            tracing::info!("admission unblocked: the unsupported reservation was resolved");
            self.admission_blocked = None;
        }
        if queue.paused {
            return Ok(());
        }
        let now = now_ms();
        let Queue { leases, eligible, .. } = &*queue;
        let reservation = queue.reservation.as_ref().map(|(row, _)| row);

        // Interpret the persisted reservation under its recorded semantics
        // version. `pending_freeze` carries the cutoff to pin if the backfill
        // window closed this pass and the reservation survives it.
        let mut pending_freeze: Option<i64> = None;
        let snapshot = match &queue.reservation {
            None => None,
            Some((res, frontier)) => {
                let cutoff_seq = match *frontier {
                    db::BackfillFrontier::OpenWindow => None,
                    db::BackfillFrontier::Frozen(cutoff) => Some(cutoff),
                    // The window just closed: this pass already plans against
                    // the frontier it is about to pin.
                    db::BackfillFrontier::FreezePending(cutoff) => {
                        pending_freeze = Some(cutoff);
                        Some(cutoff)
                    }
                    db::BackfillFrontier::Unsupported(version) => {
                        let reason = format!(
                            "active reservation {} uses scheduler semantics version {version} \
                             (daemon implements {}); admission blocked until an operator \
                             migrates or resolves it",
                            res.id, SCHEDULER_SEMANTICS_VERSION
                        );
                        tracing::error!("{reason}");
                        self.admission_blocked = Some(reason);
                        return Ok(());
                    }
                };
                Some(ReservationSnapshot {
                    job_id: res.job_id,
                    cutoff_seq,
                    consumed: res.consumed.clone(),
                })
            }
        };

        let active: Vec<_> = leases.iter().map(|(_, lease)| lease.clone()).collect();
        let outcome = if controlled {
            match self.controlled_pass(&queue, &usage, &active, snapshot.as_ref(), now)? {
                Some(outcome) => outcome,
                // A closed gate starts nothing and changes no reservation.
                None => return Ok(()),
            }
        } else {
            scheduler::plan_pass(&active, eligible, snapshot.as_ref())
        };
        self.contended = self.contended_attempts(&queue, &outcome, controlled);
        // A freeze is only persisted when the reservation outlives the pass;
        // a satisfied or invalidated reservation is resolved instead.
        let commit_freeze = pending_freeze.is_some()
            && !outcome.satisfy_reservation
            && outcome.invalidate_reservation.is_none();
        if outcome.starts.is_empty()
            && !outcome.satisfy_reservation
            && outcome.invalidate_reservation.is_none()
            && outcome.create_reservation.is_none()
            && !commit_freeze
        {
            return Ok(());
        }

        let lease_attempt_by_job: BTreeMap<JobId, AttemptId> = leases
            .iter()
            .map(|(attempt, lease)| (lease.job_id, *attempt))
            .collect();
        let mut launched: Vec<AttemptId> = Vec::new();
        {
            let tx = self.conn.transaction()?;
            // Revalidate and create every attempt + lease first so backfill
            // and seeding rows can reference attempt IDs.
            let mut batch: BTreeMap<JobId, AttemptId> = BTreeMap::new();
            for start in &outcome.starts {
                let job = db::job_row(&tx, start.job_id)?.context("scheduled job exists")?;
                anyhow::ensure!(
                    job.state == JobState::Queued,
                    "revalidation failed: job {} is {}",
                    job.id,
                    job.state
                );
                let token = uuid::Uuid::new_v4().to_string();
                let attempt = db::create_attempt_with_lease(&tx, &job, &token, now)?;
                if let Some(adm) = &mut self.admission {
                    let forecast = adm.forecast(&tx, &self.config, &job)?;
                    let mut pinned = db::active_cpusets(&tx)?;
                    let cpus = adm.allocate(&pinned, forecast.cpu_count());
                    let list = cgroup::format_cpu_list(&cpus);
                    pinned.push(list.clone());
                    let unit = admission::scope_unit(job.id, attempt.id, &token);
                    db::insert_attempt_resources(
                        &tx,
                        attempt.id,
                        job.id,
                        &forecast,
                        (!list.is_empty()).then_some(list.as_str()),
                        Some(&unit),
                    )?;
                    adm.forget(job.id);
                }
                db::append_event(
                    &tx,
                    Some(job.id),
                    Some(attempt.id),
                    "attempt_prepared",
                    "daemon",
                    Some(
                        &json!({
                            "number": attempt.number,
                            "maxParallelRuns": job.max_parallel_runs,
                            "backfill": start.consumes_bypass(),
                        })
                        .to_string(),
                    ),
                )?;
                batch.insert(job.id, attempt.id);
                launched.push(attempt.id);
            }

            if commit_freeze {
                let (id, job, cutoff) = reservation
                    .as_ref()
                    .zip(pending_freeze)
                    .map(|(res, cutoff)| (res.id, res.job_id, cutoff))
                    .context("freeze without reservation")?;
                db::freeze_reservation_cutoff(&tx, id, cutoff)?;
                db::append_event(
                    &tx,
                    Some(job),
                    None,
                    "backfill_cutoff_frozen",
                    "daemon",
                    Some(&json!({ "backfillCutoff": cutoff }).to_string()),
                )?;
            }

            let mut current_reservation = reservation.as_ref().map(|res| (res.id, res.job_id));
            if outcome.satisfy_reservation {
                let (id, job) = current_reservation
                    .take()
                    .context("satisfy without reservation")?;
                db::resolve_reservation(&tx, id, "satisfied", "protected job started", now)?;
                db::append_event(
                    &tx,
                    Some(job),
                    None,
                    "reservation_satisfied",
                    "daemon",
                    None,
                )?;
            }
            if let Some(reason) = outcome.invalidate_reservation {
                let (id, job) = current_reservation
                    .take()
                    .context("invalidate without reservation")?;
                db::resolve_reservation(&tx, id, "invalidated", reason, now)?;
                db::append_event(
                    &tx,
                    Some(job),
                    None,
                    "reservation_invalidated",
                    "daemon",
                    Some(&json!({ "reason": reason }).to_string()),
                )?;
            }
            if let Some(new_res) = &outcome.create_reservation {
                // Blockers: the shadow set when protection was created —
                // active leases plus this batch's pre-protection admissions.
                let blockers: Vec<AttemptId> = leases
                    .iter()
                    .map(|(attempt, _)| *attempt)
                    .chain(outcome.starts.iter().filter_map(|start| {
                        (start.bypasses != Some(new_res.job_id))
                            .then(|| batch.get(&start.job_id).copied())
                            .flatten()
                    }))
                    .collect();
                let rid = db::create_reservation(
                    &tx,
                    new_res.job_id,
                    SCHEDULER_SEMANTICS_VERSION,
                    &blockers,
                    now,
                )?;
                for job in &new_res.initial_consumed {
                    let attempt = lease_attempt_by_job
                        .get(job)
                        .or_else(|| batch.get(job))
                        .copied();
                    db::record_backfill(&tx, rid, *job, "initial_active", attempt, now)?;
                }
                db::append_event(
                    &tx,
                    Some(new_res.job_id),
                    None,
                    "reservation_created",
                    "daemon",
                    Some(
                        &json!({
                            "initialBlockers": blockers,
                            "initialConsumed": new_res.initial_consumed,
                        })
                        .to_string(),
                    ),
                )?;
                current_reservation = Some((rid, new_res.job_id));
            }
            for start in &outcome.starts {
                let Some(bypassed) = start.bypasses else {
                    continue;
                };
                // A pass can consume bypasses of the old reservation (before
                // it was satisfied) and of a newly created one; attribute by
                // protected job.
                let old_reservation = reservation.as_ref().map(|res| (res.id, res.job_id));
                let (rid, _) = [current_reservation, old_reservation]
                    .into_iter()
                    .flatten()
                    .find(|(_, job)| *job == bypassed)
                    .context("backfill without matching reservation")?;
                db::record_backfill(
                    &tx,
                    rid,
                    start.job_id,
                    "admitted",
                    batch.get(&start.job_id).copied(),
                    now,
                )?;
                db::append_event(
                    &tx,
                    Some(start.job_id),
                    batch.get(&start.job_id).copied(),
                    "backfill_admitted",
                    "daemon",
                    Some(&json!({ "bypassedProtectedJob": bypassed }).to_string()),
                )?;
            }
            tx.commit()?;
        }

        // Spawning happens strictly after the commit; a crash in between is
        // recovered by the prepared-attempt respawn path.
        for attempt in launched {
            self.launch(attempt);
        }
        Ok(())
    }

    /// One controlled pass: read the host, fold the reading into the
    /// window, and either close a gate (`None`: start nothing, protect no
    /// one) or plan under the resource fit.
    fn controlled_pass(
        &mut self,
        queue: &Queue,
        usage: &UsageByAttempt,
        active: &[scheduler::ActiveLease],
        snapshot: Option<&ReservationSnapshot>,
        now: i64,
    ) -> Result<Option<scheduler::PassOutcome>> {
        let Queue { leases, eligible, .. } = queue;
        let Self {
            admission,
            conn,
            config,
            ..
        } = self;
        let adm = admission
            .as_mut()
            .context("controlled admission requires scopes")?;
        let limits = config.admission.limits();
        // Asked before the host is read, or a reading that lands in between is
        // neither waited for nor used.
        let awaits_vram = adm.awaits_vram();
        let mut host = adm.host();
        let (probe_at, vram_used) = adm.vram_by_attempt();
        let mut running = Vec::with_capacity(leases.len());
        let mut elastic = Vec::with_capacity(leases.len());
        let mut legacy = Vec::new();
        for leased in queue.leased() {
            let row = &leased.row;
            let attempt_id = &row.id;
            let Some(resources) = &leased.resources else {
                // Started before scopes: unmeasured, and possibly a wrapper
                // that allocates later against its own ledger. Its current
                // use is no stand-in for what it may claim.
                legacy.push(*attempt_id);
                continue;
            };
            let usage = usage.get(attempt_id);
            let cpu_rate = usage
                .and_then(|usage| adm.cpu_rate(*attempt_id, usage, row.command_started_at, now));
            if let Some(usage) = usage {
                adm.note_ramp_peak(*attempt_id, row.command_started_at, usage, config.admission.ramp_ms, now);
            }
            // An attempt the probe could not have seen yet holds its whole
            // VRAM forecast.
            let vram = row
                .command_started_at
                .filter(|started| *started < probe_at)
                .map(|_| vram_used.get(attempt_id).copied().unwrap_or(0));
            // A quarantined attempt has no runner to enforce its limit.
            let time_limit = match row.state {
                AttemptState::Quarantined => None,
                _ => queue.time_limit(row.job_id),
            };
            running.push(admission::running(
                *attempt_id,
                resources.forecast,
                row.command_started_at,
                usage,
                vram,
                admission::bounded_wall(time_limit, config.cancel_grace_ms),
                cpu_rate,
                config.admission.ramp_ms,
                now,
            ));
            let attempt = running.last().expect("just pushed");
            if let Some(unit) = &resources.scope_unit {
                elastic.push(admission::ElasticScope {
                    unit: unit.clone(),
                    started_at: row.command_started_at.unwrap_or(now),
                    charge: attempt.memory_charge,
                    forecast: attempt.forecast.memory.max(attempt.resident),
                });
            }
        }
        let leased: HashSet<AttemptId> = leases.iter().map(|(attempt, _)| *attempt).collect();
        host.vram_ending = vram_used
            .iter()
            .filter(|(attempt, _)| !leased.contains(attempt))
            .map(|(_, bytes)| bytes)
            .sum();
        adm.retain_cpu_samples(&leased);
        if legacy.is_empty() {
            // Before any gate: under pressure is when it matters most.
            let growth: i128 = running
                .iter()
                .map(|a| i128::from(a.memory_charge.saturating_sub(a.resident)))
                .sum();
            let mut room = i128::from(host.mem_available) - i128::from(limits.memory_reserve);
            if let Some(slice) = host.slice_room {
                room = room.min(i128::from(slice));
            }
            adm.apply_elastic(&elastic, room - growth, &config.isolation);
        }
        let ramping: Vec<AttemptId> = running
            .iter()
            .filter(|attempt| attempt.ramping)
            .map(|attempt| attempt.attempt_id)
            .collect();
        if !legacy.is_empty() {
            let reason = format!(
                "attempts {legacy:?} started before controlled admission; new starts wait \
                 for them to finish"
            );
            adm.waits.clear();
            adm.gate = Some((Blocker::LegacyDrain, reason));
            return Ok(None);
        }
        // With nothing running or waiting there is nothing to hold back, and no
        // later pass to say when the pressure is gone.
        let trip = controller::pressure_trip(&host, &limits)
            .filter(|_| !(leases.is_empty() && eligible.is_empty()));
        let backoff = trip.is_some() || std::mem::take(&mut adm.oom_backoff);
        adm.window.observe(&ramping, !running.is_empty(), backoff, Instant::now());

        let growth: i128 = running
            .iter()
            .map(|a| i128::from(a.memory_charge.saturating_sub(a.resident)))
            .sum();
        adm.view = Some(protocol::ControllerView {
            mem_available: host.mem_available,
            memory_reserve: limits.memory_reserve,
            memory_headroom: (i128::from(host.mem_available)
                - i128::from(limits.memory_reserve)
                - growth)
                .clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64,
            cpu_budget_millis: limits.cpu_budget_millis,
            cpu_granted_millis: running.iter().map(|a| a.forecast.cpu_millis).sum(),
            cpu_charged_millis: running.iter().map(|a| a.cpu_charge).sum(),
            cpu_grant_cap_millis: limits.cpu_grant_cap_millis,
            vram_free: host.vram_free,
            window: adm.window.size,
            ramping: ramping.len() as u32,
            gate: None,
            at_memory_cap: adm
                .scopes
                .iter()
                .filter(|scope| scope.at_own_limit && scope.memory_full >= limits.jobs_memory_full)
                .filter_map(|scope| Some((scope.job?, scope.memory_full)))
                .collect(),
            charges: running
                .iter()
                .filter_map(|a| {
                    let (_, lease) = leases.iter().find(|(attempt, _)| *attempt == a.attempt_id)?;
                    Some(protocol::JobCharge {
                        job: lease.job_id,
                        memory: a.memory_charge.max(a.resident),
                        resident: a.resident,
                        cpu_millis: a.cpu_charge,
                        vram: a.forecast.vram.max(a.vram.unwrap_or(0)),
                        ramping: a.ramping,
                    })
                })
                .collect(),
            vram_never_fits: Vec::new(),
            at: now,
        });
        if let Some(reason) = trip {
            if adm.gate.as_ref().is_none_or(|(gate, _)| *gate != Blocker::PressureBackoff) {
                tracing::info!("admission paused: {reason}");
            }
            adm.waits.clear();
            if let Some(view) = &mut adm.view {
                view.gate = Some(reason.clone());
            }
            adm.gate = Some((Blocker::PressureBackoff, reason));
            return Ok(None);
        }
        let mut demands = BTreeMap::new();
        for candidate in eligible {
            let forecast = match adm.cached(candidate.job_id) {
                Some(forecast) => forecast,
                None => {
                    let job = db::job_row(conn, candidate.job_id)?.context("eligible job exists")?;
                    adm.forecast(conn, config, &job)?
                }
            };
            let mut demand = admission::demand(forecast);
            // A time limit bounds the wall the forecast only estimates, so a
            // job limited to end before the protected job's start backfills
            // even with no history.
            let limit = queue.time_limit(candidate.job_id);
            if let Some(bound) = admission::bounded_wall(limit, config.cancel_grace_ms) {
                demand.wall_ms = Some(demand.wall_ms.map_or(bound, |wall| wall.min(bound)));
                demand.wall_bounded = true;
            }
            demands.insert(candidate.job_id, demand);
        }
        // The first job after an idle spell. Its reading lands in a moment;
        // planned without one it would wait as if the card were full, and be
        // protected from the jobs behind it.
        let needs_vram = |job: &JobId| demands.get(job).is_some_and(|demand| demand.vram > 0);
        if awaits_vram && host.vram_free.is_none() && demands.keys().any(needs_vram) {
            adm.gate = None;
            adm.waits =
                demands.keys().copied().filter(needs_vram).map(|job| (job, Blocker::WaitingForVram)).collect();
            return Ok(None);
        }
        let parent_of: HashMap<JobId, JobId> = queue
            .children
            .iter()
            .map(|child| (child.job, child.parent))
            .collect();
        let attempt_of: HashMap<JobId, AttemptId> = leases.iter().map(|(attempt, lease)| (lease.job_id, *attempt)).collect();
        let probe = ResourceFit::new(&host, &limits, &running, &demands, 0);
        let reserved = snapshot.map(|reservation| reservation.job_id);
        let unconfirmed = admission::unconfirmed_exceeds(
            &mut adm.exceeds_since,
            reserved,
            reserved.is_some_and(|job| probe.exceeds_host(job)),
            host.vram_free.map(|_| probe_at),
            now,
        );
        if let Some(view) = &mut adm.view {
            view.vram_never_fits =
                eligible.iter().filter_map(|candidate| probe.vram_never_fits(candidate.job_id)).collect();
        }
        adm.fits_beside_parent = eligible
            .iter()
            .filter(|candidate| candidate.urgent)
            .filter(|candidate| {
                let Some(&parent) = parent_of.get(&candidate.job_id) else {
                    return false;
                };
                let held: Vec<AttemptId> = lineage(parent, &parent_of)
                    .iter()
                    .filter_map(|job| attempt_of.get(job).copied())
                    .collect();
                !held.is_empty() && probe.fits_beside(candidate.job_id, &held)
            })
            .map(|candidate| candidate.job_id)
            .collect();
        let budget = adm.window.budget(ramping.len());
        if budget == 0 {
            let reason = format!(
                "{} attempts ramping; window is {}",
                ramping.len(),
                adm.window.size
            );
            adm.waits.clear();
            if eligible.is_empty() {
                adm.gate = None;
                return Ok(None);
            }
            if let Some(view) = &mut adm.view {
                view.gate = Some(reason.clone());
            }
            adm.gate = Some((Blocker::RampLimit, reason));
            // Tiny jobs start outside the window, in queue order, each if it
            // fits: the window holds the others, not resources. None is
            // protected or bypasses anyone, so this makes no reservation
            // (one in force keeps its shadow: beside it they wait), and
            // only those at the head's priority start, so a stream of
            // lower-priority tiny jobs cannot eat what the head will need.
            if snapshot.is_some() {
                return Ok(None);
            }
            let head_priority = eligible[0].priority;
            let mut fit = ResourceFit::new(&host, &limits, &running, &demands, u32::MAX).at(now);
            let mut limits_held: Vec<u32> = active.iter().map(|lease| lease.limit).collect();
            let mut outcome = scheduler::PassOutcome::default();
            for candidate in eligible.iter().filter(|candidate| {
                candidate.priority >= head_priority
                    && demands.get(&candidate.job_id).is_some_and(|d| d.tiny)
            }) {
                if fit.fits(&limits_held, candidate) {
                    fit.admit(candidate);
                    limits_held.push(candidate.limit);
                    outcome.starts.push(scheduler::Start {
                        job_id: candidate.job_id,
                        bypasses: None,
                    });
                }
            }
            return Ok((!outcome.starts.is_empty()).then_some(outcome));
        }
        adm.gate = None;
        let mut fit = ResourceFit::new(&host, &limits, &running, &demands, budget)
            .at(now)
            .unconfirmed(unconfirmed);
        let outcome = scheduler::plan_pass_with(active, eligible, snapshot, &mut fit);
        let started: HashSet<JobId> = outcome.starts.iter().map(|s| s.job_id).collect();
        adm.waits = fit
            .waits
            .into_iter()
            .filter(|(job, _)| !started.contains(job))
            .collect();
        Ok(Some(outcome))
    }

    // -----------------------------------------------------------------------
    // Runner launch
    // -----------------------------------------------------------------------

    fn launch(&mut self, attempt_id: AttemptId) {
        self.spawned.insert(attempt_id, Instant::now());
        let result = self.try_launch(attempt_id);
        if let Err(err) = result {
            tracing::error!("launching attempt {attempt_id}: {err:#}");
            if let Ok(Some(attempt)) = db::attempt_row(&self.conn, attempt_id)
                && !attempt.state.is_terminal()
                && let Err(finalize_err) = self.finalize_attempt_and_job(
                    &attempt,
                    AttemptState::Failed,
                    None,
                    None,
                    Some(&format!("runner spawn failed: {err:#}")),
                    "daemon",
                )
            {
                tracing::error!("finalizing failed launch {attempt_id}: {finalize_err:#}");
            }
        }
    }

    /// The job's stall window, or none: disabled by config or the job.
    fn stall_spec(&self, job: &db::JobRow) -> Option<StallSpec> {
        let after_ms = job
            .declared
            .stall_timeout_ms
            .unwrap_or(self.config.isolation.stall_timeout_ms);
        if after_ms == 0 || after_ms >= crate::resources::STALL_NEVER {
            return None;
        }
        Some(StallSpec {
            after_ms,
            dump: self.config.isolation.stall_dump.as_deref().and_then(find_executable),
            gpu_probe: self
                .config
                .admission
                .vram_probe
                .as_deref()
                .and_then(find_executable),
            contention: Some(
                self.paths
                    .runtime_dir
                    .join(artifacts::CONTENTION_FILE)
                    .display()
                    .to_string(),
            ),
        })
    }

    fn try_launch(&mut self, attempt_id: AttemptId) -> Result<()> {
        let attempt =
            db::attempt_row(&self.conn, attempt_id)?.context("attempt to launch exists")?;
        let job = db::job_row(&self.conn, attempt.job_id)?.context("job of attempt exists")?;
        let dir = self.paths.attempt_dir(attempt.id);
        if !dir.exists() {
            fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(&dir)?;
        }

        // Attempt context lets an unchanged command resume idempotently from
        // its own run directory. These names are reserved: they override any
        // submitted value.
        let mut env = job.env.clone();
        env.insert("MLQ_JOB_ID".into(), job.id.to_string());
        env.insert("MLQ_ATTEMPT".into(), attempt.number.to_string());
        if let Some(policy) = job.yield_policy {
            env.insert("MLQ_YIELD_SIGNAL".into(), policy.signal.to_string());
            env.insert("MLQ_YIELD_EXIT_CODE".into(), policy.exit_code.to_string());
        }
        // In a scope, the grant is the cpuset; size every thread pool to it,
        // since many pools read the machine's CPU count, not the affinity.
        let scope = match (&self.admission, db::attempt_resources(&self.conn, attempt.id)?) {
            (Some(_), Some(resources)) => resources.forecast.map(|forecast| {
                let spec = admission::scope_spec(
                    &self.config,
                    resources
                        .scope_unit
                        .clone()
                        .unwrap_or_else(|| admission::scope_unit(job.id, attempt.id, &attempt.launch_token)),
                    &forecast,
                    job.declared
                        .memory_bytes
                        .or(self.config.isolation.default_memory_max.map(|size| size.0)),
                    resources.cpus.as_deref().unwrap_or(""),
                );
                let threads = if spec.cpus.is_empty() {
                    forecast.cpu_count()
                } else {
                    forecast.cpu_count().min(spec.cpus.len() as u32)
                };
                crate::resources::apply_thread_env(&mut env, threads);
                // A stall's SIGABRT then prints every Python thread's stack
                // instead of dumping core.
                env.entry("PYTHONFAULTHANDLER".to_string())
                    .or_insert_with(|| "1".to_string());
                // Wrappers that admit by their own ledger (casmi's gpuscope
                // and cpujob) step aside when mlq already admitted the job
                // on its measured resources.
                if admission::controlled(&self.config) {
                    env.insert("MLQ_ADMISSION".to_string(), "controlled".to_string());
                }
                spec
            }),
            _ => None,
        };
        match artifacts::read_artifact::<CommandFile>(&dir.join(COMMAND_FILE)) {
            // Crash-recovery respawn of the same attempt: reuse the identical
            // command record.
            Ok(Some(existing)) if existing.token == attempt.launch_token => {}
            Ok(Some(_)) => anyhow::bail!("attempt directory reused with a different token"),
            Err(err) => anyhow::bail!("corrupt command artifact: {err}"),
            Ok(None) => {
                // A fresh attempt directory must not contain protocol
                // artifacts from a previous life.
                for stale in [IDENTITY_FILE, START_FILE, EXEC_FILE, RESULT_FILE] {
                    anyhow::ensure!(
                        !dir.join(stale).exists(),
                        "attempt directory contains stale {stale} without a command record"
                    );
                }
                artifacts::write_artifact(
                    &dir,
                    COMMAND_FILE,
                    &CommandFile {
                        attempt_id: attempt.id,
                        job_id: job.id,
                        token: attempt.launch_token.clone(),
                        argv: job.args.clone(),
                        cwd: job.cwd.clone(),
                        env,
                        start_wait_ms: self.config.runner_start_wait_ms,
                        cancel_grace_ms: self.config.cancel_grace_ms,
                        poll_ms: self.config.runner_poll_ms,
                        time_limit_ms: job.time_limit_ms.map(|value| value as u64),
                        yield_policy: job.yield_policy,
                        stall: scope.as_ref().and_then(|_| self.stall_spec(&job)),
                        live_usage: scope.as_ref().map(|_| self.paths.live_usage(attempt.id)),
                        scope,
                        ramp_ms: self.config.admission.ramp_ms,
                    },
                    true,
                )?;
            }
        }

        let runner_log = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join(RUNNER_LOG_FILE))?;
        let runner_log_err = runner_log.try_clone()?;
        let exe = std::env::current_exe().context("resolving mlqd executable")?;
        let mut cmd = std::process::Command::new(exe);
        cmd.arg("__runner")
            .arg("--attempt-dir")
            .arg(&dir)
            .stdin(Stdio::null())
            .stdout(runner_log)
            .stderr(runner_log_err);
        unsafe {
            // A fresh session detaches the runner from the daemon's lifetime
            // so daemon restart/upgrade never kills workers.
            cmd.pre_exec(|| {
                if libc::setsid() == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        // SIGCHLD is SIG_IGN in the daemon, so the runner is auto-reaped;
        // dropping the child handle does not kill it.
        cmd.spawn().context("spawning attempt runner")?;
        db::append_event(
            &self.conn,
            Some(job.id),
            Some(attempt.id),
            "runner_spawned",
            "daemon",
            None,
        )?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Mutations (free functions so they can run inside the coordinator's
// transaction without borrowing the whole coordinator)
// ---------------------------------------------------------------------------

/// Whether the runner can now see the limit.
fn publish_time_limit(
    paths: &Paths,
    attempt_id: AttemptId,
    token: &str,
    time_limit_ms: Option<u64>,
    updated_at: i64,
) -> bool {
    let dir = paths.attempt_dir(attempt_id);
    if let Err(err) = fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&dir)
    {
        tracing::warn!("creating {} for time limit: {err}", dir.display());
    }
    let published = artifacts::write_artifact(
        &dir,
        LIMIT_FILE,
        &LimitFile {
            token: token.to_string(),
            time_limit_ms,
            updated_at: Some(updated_at),
        },
        false,
    );
    // Reconcile republishes the committed job limit on a later tick.
    published
        .inspect_err(|err| tracing::warn!("publishing time limit for attempt {attempt_id}: {err}"))
        .is_ok()
}

/// True when a live runner will already observe `desired`, either from an
/// up-to-date `limit.json` or from the launch snapshot when no override exists.
fn published_time_limit_is_current(
    dir: &std::path::Path,
    token: &str,
    desired: Option<u64>,
    set_at: Option<i64>,
) -> bool {
    match artifacts::read_artifact::<LimitFile>(&dir.join(LIMIT_FILE)) {
        Ok(Some(limit)) => {
            limit.token == token && limit.time_limit_ms == desired && limit.updated_at == set_at
        }
        Ok(None) => match artifacts::read_artifact::<CommandFile>(&dir.join(COMMAND_FILE)) {
            // No override is current only while the launch snapshot is still the policy.
            Ok(Some(command)) if command.token == token => {
                command.time_limit_ms == desired && set_at.is_none()
            }
            // Nothing launched yet, or the command record is not ours to repair.
            _ => true,
        },
        Err(_) => false,
    }
}

/// Whether the runner can now see the request.
fn publish_yield(paths: &Paths, attempt_id: AttemptId, token: &str, requested_at: i64) -> bool {
    let dir = paths.attempt_dir(attempt_id);
    let published = artifacts::write_artifact(
        &dir,
        YIELD_FILE,
        &YieldFile {
            token: token.to_string(),
            requested_at,
        },
        false,
    );
    // Reconcile republishes the committed request on a later tick.
    published
        .inspect_err(|err| tracing::warn!("publishing yield for attempt {attempt_id}: {err}"))
        .is_ok()
}

fn api_not_found(job: JobId) -> ApiError {
    ApiError::new(error_codes::NOT_FOUND, format!("job {job} not found"))
}

fn invalidate_reservation_if_protected(
    tx: &Transaction<'_>,
    job: JobId,
    reason: &str,
    now: i64,
) -> ApiResult<()> {
    if let Some(res) = db::active_reservation(tx)?
        && res.job_id == job
    {
        db::resolve_reservation(tx, res.id, "invalidated", reason, now)?;
        db::append_event(
            tx,
            Some(job),
            None,
            "reservation_invalidated",
            "client",
            Some(&json!({ "reason": reason }).to_string()),
        )?;
    }
    Ok(())
}

/// An operator's lower charge for a running job: admission holds the new
/// value for its live attempt from the next pass, and later attempts are
/// declared it. Only memory and VRAM, and only down: the cpuset and the
/// scope's memory limit stay as the attempt started with them, and the fit
/// still charges at least what the attempt is measured holding. 23022
/// declared 13G of VRAM, used 1.3G, and held ten GPU jobs for its run.
fn lower_running_charge(
    tx: &Transaction<'_>,
    row: &db::JobRow,
    change: &crate::resources::Declared,
) -> ApiResult<()> {
    let invalid = |message: String| Err(ApiError::new(error_codes::INVALID_ARGUMENT, message));
    if change.cpu_millis.is_some() || change.stall_timeout_ms.is_some() {
        return invalid(format!(
            "job {} is {}: only --memory and --vram can change while it runs \
             (its attempt keeps the CPUs and stall window it started with)",
            row.id, row.state
        ));
    }
    // `none` (memory 0, VRAM the clear sentinel) names no charge to hold.
    if change.memory_bytes == Some(0) || change.vram_bytes == Some(crate::resources::VRAM_CLEAR) {
        return invalid(format!("job {} is {}: a running charge needs a size, not none", row.id, row.state));
    }
    let Some(attempt) = db::live_attempt_for_job(tx, row.id)? else {
        return Ok(());
    };
    let Some(mut forecast) = db::attempt_resources(tx, attempt.id)?.and_then(|r| r.forecast) else {
        // Count admission: nothing is charged, so only the declaration changes.
        return Ok(());
    };
    let before = forecast;
    let lower = |current: &mut u64, new: Option<u64>, flag: &str| -> ApiResult<()> {
        match new {
            Some(new) if new > *current => invalid(format!(
                "job {} runs charged {flag} {}; a running charge can only be lowered",
                row.id,
                crate::resources::format_bytes(*current)
            )),
            Some(new) => {
                *current = new;
                Ok(())
            }
            None => Ok(()),
        }
    };
    lower(&mut forecast.memory_bytes, change.memory_bytes, "--memory")?;
    lower(&mut forecast.vram_bytes, change.vram_bytes, "--vram")?;
    forecast.memory_floor = forecast.memory_floor.min(forecast.memory_bytes);
    forecast.vram_floor = forecast.vram_floor.min(forecast.vram_bytes);
    db::set_attempt_forecast(tx, attempt.id, &forecast)?;
    db::append_event(
        tx,
        Some(row.id),
        Some(attempt.id),
        "charge_lowered",
        "client",
        Some(
            &json!({
                "memoryBytes": { "from": before.memory_bytes, "to": forecast.memory_bytes },
                "vramBytes": { "from": before.vram_bytes, "to": forecast.vram_bytes },
            })
            .to_string(),
        ),
    )?;
    Ok(())
}

/// A submission naming a parent (`MLQ_PARENT_JOB`, set by `mlq submit`
/// inside a job) keeps it only while that job runs: the parent waits on it.
/// It then ranks at least as high as the parent, so it is never behind work
/// the parent itself outranks. A parent that is gone or not running is
/// dropped: there is nothing to wait on it.
/// `job` and its live ancestors, nearest first.
fn lineage(job: JobId, parent_of: &HashMap<JobId, JobId>) -> Vec<JobId> {
    let mut line = vec![job];
    while let Some(&parent) = parent_of.get(line.last().expect("never empty")) {
        if line.contains(&parent) {
            break;
        }
        line.push(parent);
    }
    line
}

fn adopt_parent(tx: &Transaction<'_>, params: &SubmitParams) -> ApiResult<SubmitParams> {
    let mut params = params.clone();
    let Some(parent) = params.env.get(db::PARENT_ENV) else {
        return Ok(params);
    };
    let parent = parent
        .parse::<JobId>()
        .ok()
        .and_then(|id| db::job_row(tx, id).transpose())
        .transpose()?
        .filter(|row| matches!(row.state, JobState::Starting | JobState::Running));
    match parent {
        Some(parent) => {
            params.priority = params.priority.max(parent.priority);
            // Siblings are matched on this text: `05` and `5` must agree.
            params.env.insert(db::PARENT_ENV.into(), parent.id.to_string());
        }
        None => {
            params.env.remove(db::PARENT_ENV);
        }
    }
    Ok(params)
}

fn job_reply(tx: &Transaction<'_>, paths: &Paths, job: JobId) -> ApiResult<Reply> {
    let row = db::job_row(tx, job)?.ok_or_else(|| api_not_found(job))?;
    Ok(Reply::Job {
        job: views::job_view(tx, paths, &row, true, None)?,
    })
}

fn apply_mutation(
    tx: &Transaction<'_>,
    paths: &Paths,
    op: &Op,
    now: i64,
    context: Option<&crate::job_context::JobContext>,
) -> ApiResult<(Reply, Vec<Publish>)> {
    match op {
        Op::SetResources { job, resources } => {
            let row = db::job_row(tx, *job)?.ok_or_else(|| api_not_found(*job))?;
            if resources.is_empty() {
                return Err(ApiError::new(
                    error_codes::INVALID_ARGUMENT,
                    "set-resources needs --memory, --vram or --cpus",
                ));
            }
            validate_resources(resources, true)?;
            if matches!(row.state, JobState::Starting | JobState::Running) {
                lower_running_charge(tx, &row, resources)?;
            } else if !matches!(row.state, JobState::Queued | JobState::Held) {
                return Err(ApiError::new(
                    error_codes::INVALID_STATE,
                    format!("resources can only change while a job waits or runs; job {} is {}", row.id, row.state),
                ));
            }
            invalidate_reservation_if_protected(
                tx,
                row.id,
                "protected job resources were changed",
                now,
            )?;
            db::set_job_resources(tx, row.id, resources, now)?;
            db::append_event(
                tx,
                Some(row.id),
                None,
                "resources_changed",
                "client",
                Some(&serde_json::to_string(resources).map_err(anyhow::Error::from)?),
            )?;
            Ok((job_reply(tx, paths, *job)?, Vec::new()))
        }
        Op::Submit(params) => {
            validate_resources(&params.resources, false)?;
            validate_submission_parents(tx, params)?;
            let params = &adopt_parent(tx, params)?;
            let job = db::insert_job(tx, params, now)?;
            db::set_job_context(tx, job, context)?;
            db::append_event(
                tx,
                Some(job),
                None,
                "job_submitted",
                "client",
                Some(
                    &json!({
                        "name": params.name,
                        "maxParallelRuns": params.max_parallel_runs,
                        "priority": params.priority,
                        "timeLimitMs": params.time_limit_ms,
                    })
                    .to_string(),
                ),
            )?;
            db::advance_dependency_graph(tx, now)?;
            if params.hold
                && let Some(row) = db::job_row(tx, job)?
                && row.state == JobState::Queued
            {
                db::update_job_state(tx, job, JobState::Held, None, now)?;
                db::append_event(tx, Some(job), None, "job_held", "client", None)?;
            }
            let row = db::job_row(tx, job)?.ok_or_else(|| api_not_found(job))?;
            Ok((
                Reply::Submitted {
                    job: views::job_view(tx, paths, &row, true, None)?,
                },
                Vec::new(),
            ))
        }
        Op::Cancel { job, force } => {
            let actions = cancel_job(tx, *job, *force, now)?;
            Ok((job_reply(tx, paths, *job)?, actions))
        }
        Op::Yield {
            job,
            reason,
            hold,
            interactive,
        } => {
            let action = yield_job(tx, *job, reason, *hold, *interactive, now)?;
            Ok((job_reply(tx, paths, *job)?, vec![action]))
        }
        Op::Hold { job } => {
            let row = db::job_row(tx, *job)?.ok_or_else(|| api_not_found(*job))?;
            if row.state != JobState::Queued {
                return Err(ApiError::new(
                    error_codes::INVALID_STATE,
                    format!(
                        "only queued jobs can be held; job {} is {}",
                        row.id, row.state
                    ),
                ));
            }
            invalidate_reservation_if_protected(tx, row.id, "protected job was held", now)?;
            db::update_job_state(tx, row.id, JobState::Held, None, now)?;
            db::append_event(tx, Some(row.id), None, "job_held", "client", None)?;
            Ok((job_reply(tx, paths, *job)?, Vec::new()))
        }
        Op::Release { job } => {
            let row = db::job_row(tx, *job)?.ok_or_else(|| api_not_found(*job))?;
            if row.state != JobState::Held {
                return Err(ApiError::new(
                    error_codes::INVALID_STATE,
                    format!(
                        "only held jobs can be released; job {} is {}",
                        row.id, row.state
                    ),
                ));
            }
            db::update_job_state(tx, row.id, JobState::Queued, None, now)?;
            db::append_event(tx, Some(row.id), None, "job_released", "client", None)?;
            Ok((job_reply(tx, paths, *job)?, Vec::new()))
        }
        Op::Retry { job } => {
            let row = db::job_row(tx, *job)?.ok_or_else(|| api_not_found(*job))?;
            if !row.state.is_retryable() {
                return Err(ApiError::new(
                    error_codes::INVALID_STATE,
                    format!(
                        "only failed or lost jobs can be retried; job {} is {}",
                        row.id, row.state
                    ),
                ));
            }
            db::update_job_state(tx, row.id, JobState::Queued, None, now)?;
            db::set_job_retry_not_before(tx, row.id, None, now)?;
            db::clear_job_readiness(tx, row.id, now)?;
            db::advance_dependency_graph(tx, now)?;
            db::append_event(tx, Some(row.id), None, "job_retried", "client", None)?;
            Ok((job_reply(tx, paths, *job)?, Vec::new()))
        }
        Op::SetMaxParallelRuns {
            job,
            max_parallel_runs,
            exclusive,
        } => {
            let auto = *max_parallel_runs == 1 && !exclusive;
            if *max_parallel_runs == 0 {
                return Err(ApiError::new(
                    error_codes::INVALID_ARGUMENT,
                    "maxParallelRuns must be a positive integer",
                ));
            }
            let row = db::job_row(tx, *job)?.ok_or_else(|| api_not_found(*job))?;
            if !matches!(
                row.state,
                JobState::Queued
                    | JobState::Held
                    | JobState::Starting
                    | JobState::Running
                    | JobState::NeedsAttention
            ) {
                return Err(ApiError::new(
                    error_codes::INVALID_STATE,
                    format!(
                        "maxParallelRuns cannot be changed after a job finishes; job {} is {}",
                        row.id, row.state
                    ),
                ));
            }
            // In particular, do not invalidate and recreate a protected
            // job's reservation for an exact-value no-op.
            if row.max_parallel_runs == *max_parallel_runs && row.max_parallel_auto == auto {
                return Ok((job_reply(tx, paths, *job)?, Vec::new()));
            }
            let active_attempt = match row.state {
                JobState::Queued | JobState::Held => {
                    invalidate_reservation_if_protected(
                        tx,
                        row.id,
                        "protected job concurrency limit was changed",
                        now,
                    )?;
                    None
                }
                JobState::Starting | JobState::Running | JobState::NeedsAttention => {
                    let attempt = db::live_attempt_for_job(tx, row.id)?.ok_or_else(|| {
                        ApiError::new(
                            error_codes::INVALID_STATE,
                            format!("job {} has no live attempt to update", row.id),
                        )
                    })?;
                    let active_leases = db::active_leases(tx)?;
                    let active_count = active_leases.len() as u64;
                    // Lowering below the current active count is allowed: we
                    // do not preempt healthy work, so excess leases keep
                    // running and drain naturally. Admission (`can_admit`)
                    // refuses new starts until the set is compatible again.
                    if !active_leases.iter().any(|(id, _)| *id == attempt.id) {
                        return Err(ApiError::new(
                            error_codes::INVALID_STATE,
                            format!("job {} has no active run lease to update", row.id),
                        ));
                    }
                    db::set_active_attempt_max_parallel_runs(tx, attempt.id, *max_parallel_runs)?;
                    Some((attempt.id, active_count))
                }
                _ => unreachable!("state eligibility checked above"),
            };
            db::set_job_max_parallel_runs(tx, row.id, *max_parallel_runs, now)?;
            db::set_job_max_parallel_auto(tx, row.id, auto, now)?;
            db::append_event(
                tx,
                Some(row.id),
                active_attempt.map(|(attempt, _)| attempt),
                "max_parallel_runs_changed",
                "client",
                Some(
                    &json!({
                        "from": row.max_parallel_runs,
                        "to": max_parallel_runs,
                        "activeLeases": active_attempt.map(|(_, count)| count),
                    })
                    .to_string(),
                ),
            )?;
            Ok((job_reply(tx, paths, *job)?, Vec::new()))
        }
        Op::SetPriority { job, priority } => {
            let row = db::job_row(tx, *job)?.ok_or_else(|| api_not_found(*job))?;
            // Priority only affects scheduling order among non-running work.
            // Live jobs keep their lease; changing their priority would imply
            // preemption semantics we deliberately do not implement.
            if !matches!(row.state, JobState::Queued | JobState::Held) {
                return Err(ApiError::new(
                    error_codes::INVALID_STATE,
                    format!(
                        "priority can only be changed for queued or held jobs; job {} is {}",
                        row.id, row.state
                    ),
                ));
            }
            if row.priority == *priority {
                return Ok((job_reply(tx, paths, *job)?, Vec::new()));
            }
            if row.state == JobState::Queued {
                invalidate_reservation_if_protected(
                    tx,
                    row.id,
                    "protected job priority was changed",
                    now,
                )?;
            }
            db::set_job_priority(tx, row.id, *priority, now)?;
            db::append_event(
                tx,
                Some(row.id),
                None,
                "priority_changed",
                "client",
                Some(
                    &json!({
                        "from": row.priority,
                        "to": priority,
                    })
                    .to_string(),
                ),
            )?;
            Ok((job_reply(tx, paths, *job)?, Vec::new()))
        }
        Op::SetTimeLimit { job, time_limit_ms } => {
            let stored = validate_time_limit(*time_limit_ms)?;
            let row = db::job_row(tx, *job)?.ok_or_else(|| api_not_found(*job))?;
            if !matches!(
                row.state,
                JobState::Queued
                    | JobState::Held
                    | JobState::Starting
                    | JobState::Running
                    | JobState::NeedsAttention
            ) {
                return Err(ApiError::new(
                    error_codes::INVALID_STATE,
                    format!(
                        "time limit cannot be changed after a job finishes; job {} is {}",
                        row.id, row.state
                    ),
                ));
            }
            let current = row
                .time_limit_ms
                .and_then(|value| u64::try_from(value).ok());
            if current == *time_limit_ms {
                return Ok((job_reply(tx, paths, *job)?, Vec::new()));
            }
            let publish = match row.state {
                JobState::Queued | JobState::Held => None,
                JobState::Starting | JobState::Running | JobState::NeedsAttention => {
                    let attempt = db::live_attempt_for_job(tx, row.id)?.ok_or_else(|| {
                        ApiError::new(
                            error_codes::INVALID_STATE,
                            format!("job {} has no live attempt to update", row.id),
                        )
                    })?;
                    Some((attempt.id, attempt.launch_token))
                }
                _ => unreachable!("state eligibility checked above"),
            };
            db::set_job_time_limit(tx, row.id, stored, now)?;
            db::append_event(
                tx,
                Some(row.id),
                publish.as_ref().map(|(attempt, _)| *attempt),
                "time_limit_changed",
                "client",
                Some(
                    &json!({
                        "from": row.time_limit_ms,
                        "to": stored,
                    })
                    .to_string(),
                ),
            )?;
            let actions = publish
                .map(|(attempt_id, token)| Publish::TimeLimit {
                    attempt_id,
                    token,
                    time_limit_ms: *time_limit_ms,
                    updated_at: now,
                })
                .into_iter()
                .collect();
            Ok((job_reply(tx, paths, *job)?, actions))
        }
        Op::RecoverResolve {
            job,
            attempt,
            resolve_as,
        } => {
            let attempt_row = db::attempt_by_number(tx, *job, *attempt)?.ok_or_else(|| {
                ApiError::new(
                    error_codes::NOT_FOUND,
                    format!("job {job} has no attempt number {attempt}"),
                )
            })?;
            if !matches!(
                attempt_row.state,
                AttemptState::Orphaned | AttemptState::Quarantined
            ) {
                return Err(ApiError::new(
                    error_codes::INVALID_STATE,
                    format!(
                        "attempt {} is {}, not awaiting recovery",
                        attempt_row.id, attempt_row.state
                    ),
                ));
            }
            // Refuse to release the lease while known containment is live.
            if let (Some(pgid), Some(boot)) =
                (attempt_row.cmd_pgid, attempt_row.runner_boot_id.as_deref())
                && identity::group_possibly_alive(pgid, boot, attempt_row.cmd_start_time)
            {
                return Err(ApiError::new(
                    error_codes::UNSAFE_RESOLUTION,
                    format!(
                        "command process group {pgid} still has live members {:?}; \
                         resolve after they exit or are killed",
                        identity::group_members(pgid)
                    ),
                ));
            }
            if let Some(scope) =
                live_containment(paths, attempt_row.id, &attempt_row.launch_token)
                    .first()
            {
                return Err(ApiError::new(
                    error_codes::UNSAFE_RESOLUTION,
                    format!(
                        "scope {scope} still has live members {:?}; \
                         resolve after they exit or are killed",
                        cgroup::procs(scope)
                    ),
                ));
            }
            let (attempt_state, job_state) = match resolve_as {
                ResolveAs::Lost => (AttemptState::Lost, JobState::Lost),
                ResolveAs::Cancelled => (AttemptState::Cancelled, JobState::Cancelled),
            };
            // With no exec handshake the command's pgid was never learned, so
            // the safety gate above could not check anything: the release is
            // on the operator's judgement, and the record says so.
            let message = if attempt_row.cmd_pgid.is_none() {
                "resolved by operator via recover resolve (containment unknown: \
                 no exec handshake was recorded; verify no stray processes remain)"
            } else {
                "resolved by operator via recover resolve"
            };
            db::finalize_attempt(
                tx,
                attempt_row.id,
                attempt_state,
                None,
                None,
                Some(message),
                now,
            )?;
            db::release_lease(tx, attempt_row.id, now)?;
            db::update_job_state(tx, *job, job_state, Some(message), now)?;
            db::append_event(
                tx,
                Some(*job),
                Some(attempt_row.id),
                "recover_resolved",
                "client",
                Some(&json!({ "as": attempt_state.as_str() }).to_string()),
            )?;
            db::append_event(
                tx,
                Some(*job),
                None,
                match job_state {
                    JobState::Lost => "job_lost",
                    JobState::Cancelled => "job_cancelled",
                    _ => unreachable!("recovery resolves only to a terminal outcome"),
                },
                "client",
                None,
            )?;
            db::advance_dependency_graph(tx, now)?;
            Ok((job_reply(tx, paths, *job)?, Vec::new()))
        }
        Op::Pause | Op::Unpause => {
            let paused = matches!(op, Op::Pause);
            if db::set_paused(tx, paused, now)? {
                db::append_event(
                    tx,
                    None,
                    None,
                    if paused {
                        "queue_paused"
                    } else {
                        "queue_unpaused"
                    },
                    "client",
                    None,
                )?;
            }
            Ok((Reply::Paused { paused }, Vec::new()))
        }
        _ => Err(ApiError::new(
            error_codes::INTERNAL,
            "read op routed to mutation handler",
        )),
    }
}

fn cancel_job(tx: &Transaction<'_>, job: JobId, force: bool, now: i64) -> ApiResult<Vec<Publish>> {
    let row = db::job_row(tx, job)?.ok_or_else(|| api_not_found(job))?;
    match row.state {
        JobState::Queued | JobState::Held => {
            invalidate_reservation_if_protected(tx, row.id, "protected job was cancelled", now)?;
            db::update_job_state(
                tx,
                row.id,
                JobState::Cancelled,
                Some("cancelled before start"),
                now,
            )?;
            db::append_event(tx, Some(row.id), None, "job_cancelled", "client", None)?;
            db::advance_dependency_graph(tx, now)?;
            Ok(Vec::new())
        }
        JobState::Starting | JobState::Running | JobState::NeedsAttention => {
            let attempt = db::live_attempt_for_job(tx, row.id)?.ok_or_else(|| {
                ApiError::new(
                    error_codes::INVALID_STATE,
                    format!("job {} has no live attempt to cancel", row.id),
                )
            })?;
            let requested_at = attempt.cancel_requested_at.unwrap_or(now);
            let publish_force = attempt.cancel_force || force;
            db::set_attempt_cancel_requested(tx, attempt.id, force, now)?;
            db::append_event(
                tx,
                Some(row.id),
                Some(attempt.id),
                "cancel_requested",
                "client",
                Some(&json!({ "force": force }).to_string()),
            )?;
            match attempt.state {
                // Never authorized: `start` will never be published, so the
                // command can never run. Finalize immediately and release the
                // lease; the waiting runner exits on cancel.json.
                AttemptState::Prepared => {
                    db::finalize_attempt(
                        tx,
                        attempt.id,
                        AttemptState::Cancelled,
                        None,
                        None,
                        Some("cancelled before launch authorization"),
                        now,
                    )?;
                    db::release_lease(tx, attempt.id, now)?;
                    db::update_job_state(
                        tx,
                        row.id,
                        JobState::Cancelled,
                        Some("cancelled before launch"),
                        now,
                    )?;
                    db::append_event(tx, Some(row.id), None, "job_cancelled", "client", None)?;
                    db::advance_dependency_graph(tx, now)?;
                    Ok(vec![Publish::Cancel {
                        attempt_id: attempt.id,
                        token: attempt.launch_token.clone(),
                        force: publish_force,
                        requested_at,
                    }])
                }
                AttemptState::Authorized | AttemptState::Running => Ok(vec![Publish::Cancel {
                    attempt_id: attempt.id,
                    token: attempt.launch_token.clone(),
                    force: publish_force,
                    requested_at,
                }]),
                // Reconcile checks the group's boot and leader identity
                // before signalling. A bare pgid here could already name an
                // unrelated group that reused the original number.
                AttemptState::Orphaned => Ok(Vec::new()),
                AttemptState::Quarantined => Err(ApiError::new(
                    error_codes::UNSAFE_RESOLUTION,
                    format!(
                        "attempt {} is quarantined with unknown process containment; \
                         inspect and use `mlq recover resolve`",
                        attempt.id
                    ),
                )),
                _ => Err(ApiError::new(
                    error_codes::INVALID_STATE,
                    format!("attempt {} is already {}", attempt.id, attempt.state),
                )),
            }
        }
        state if state.is_terminal() => Err(ApiError::new(
            error_codes::INVALID_STATE,
            format!("job {} is already {state}", row.id),
        )),
        state => Err(ApiError::new(
            error_codes::INVALID_STATE,
            format!("job {} is {state} and cannot be cancelled", row.id),
        )),
    }
}

/// Longest accepted yield reason, in characters. Reasons are an audit note,
/// not a log.
const MAX_YIELD_REASON_CHARS: usize = 500;

fn yield_job(
    tx: &Transaction<'_>,
    job: JobId,
    reason: &str,
    hold: bool,
    interactive: bool,
    now: i64,
) -> ApiResult<Publish> {
    let reason = reason.trim();
    if reason.is_empty() || reason.contains('\0') || reason.chars().count() > MAX_YIELD_REASON_CHARS
    {
        return Err(ApiError::new(
            error_codes::INVALID_ARGUMENT,
            format!("a yield reason is required (at most {MAX_YIELD_REASON_CHARS} characters)"),
        ));
    }
    let row = db::job_row(tx, job)?.ok_or_else(|| api_not_found(job))?;
    let invalid = |message: String| ApiError::new(error_codes::INVALID_STATE, message);
    // The daemon only sends a signal the workload declared it understands.
    let Some(policy) = row.yield_policy else {
        return Err(invalid(format!(
            "job {} did not opt into cooperative yield at submission (--yield-signal)",
            row.id
        )));
    };
    if row.state != JobState::Running {
        return Err(invalid(format!(
            "only running jobs can yield; job {} is {}",
            row.id, row.state
        )));
    }
    let attempt = db::live_attempt_for_job(tx, row.id)?
        .filter(|attempt| attempt.state == AttemptState::Running)
        .ok_or_else(|| {
            invalid(format!(
                "job {} has no supervised running attempt to yield",
                row.id
            ))
        })?;
    if attempt.cancel_requested {
        return Err(invalid(format!(
            "job {} already has a cancellation in progress",
            row.id
        )));
    }
    // The first request stands; the runner delivers the signal only once.
    if let Some(requested_at) = attempt.yield_requested_at {
        return Ok(Publish::Yield {
            attempt_id: attempt.id,
            token: attempt.launch_token,
            requested_at,
        });
    }
    // Requeueing goes to the back of the job's priority class. With nothing
    // eligible at that priority or above, the job would simply restart from
    // its checkpoint, so the yield would cost work and free nothing.
    if !hold
        && !db::eligible_candidates(tx, now)?
            .iter()
            .any(|candidate| candidate.job_id != row.id && candidate.priority >= row.priority)
    {
        return Err(invalid(format!(
            "no queued job would run ahead of job {} if it yielded now; \
             pass --hold to park it until `mlq release`",
            row.id
        )));
    }
    db::set_attempt_yield_requested(tx, attempt.id, reason, hold, now)?;
    db::append_event(
        tx,
        Some(row.id),
        Some(attempt.id),
        "yield_requested",
        "client",
        Some(
            &json!({
                "reason": reason,
                "hold": hold,
                "signal": policy.signal,
                "interactive": interactive,
            })
            .to_string(),
        ),
    )?;
    Ok(Publish::Yield {
        attempt_id: attempt.id,
        token: attempt.launch_token,
        requested_at: now,
    })
}

/// Declarations must be positive, except VRAM, where 0 declares none;
/// `allow_clear` admits the 0 (VRAM: [`VRAM_CLEAR`]) that `set-resources`
/// uses to clear one.
///
/// [`VRAM_CLEAR`]: crate::resources::VRAM_CLEAR
fn validate_resources(resources: &crate::resources::Declared, allow_clear: bool) -> ApiResult<()> {
    let bad = |value: Option<u64>| value.is_some_and(|v| v == 0 && !allow_clear || v > i64::MAX as u64);
    let bad_vram = |value: Option<u64>| {
        value.is_some_and(|v| {
            if v == crate::resources::VRAM_CLEAR { !allow_clear } else { v > i64::MAX as u64 }
        })
    };
    if bad(resources.memory_bytes)
        || bad_vram(resources.vram_bytes)
        || bad(resources.cpu_millis.map(u64::from))
        || bad(resources.stall_timeout_ms)
    {
        return Err(ApiError::new(
            error_codes::INVALID_ARGUMENT,
            "resource declarations must be positive",
        ));
    }
    if resources.memory_bytes.is_some_and(|v| v != 0 && v < 32 * crate::resources::MIB) {
        return Err(ApiError::new(
            error_codes::INVALID_ARGUMENT,
            "--memory below 32M cannot hold a process",
        ));
    }
    Ok(())
}

fn validate_time_limit(limit: Option<u64>) -> ApiResult<Option<i64>> {
    match limit {
        None => Ok(None),
        Some(0) => Err(ApiError::new(
            error_codes::INVALID_ARGUMENT,
            "timeLimitMs must be a positive integer",
        )),
        Some(limit) => i64::try_from(limit)
            .map(Some)
            .map_err(|_| ApiError::new(error_codes::INVALID_ARGUMENT, "timeLimitMs is too large")),
    }
}

/// Argument and filesystem validation with no database dependency; runs on
/// the coordinator before the write transaction opens.
fn validate_submission_fs(params: &SubmitParams) -> ApiResult<()> {
    let invalid = |message: String| ApiError::new(error_codes::INVALID_ARGUMENT, message);
    if params.name.is_empty() || params.name.contains('\0') {
        return Err(invalid(
            "job name must be non-empty UTF-8 without NUL".into(),
        ));
    }
    if params.max_parallel_runs == 0 {
        return Err(invalid("maxParallelRuns must be a positive integer".into()));
    }
    if params.max_attempts == 0 {
        return Err(invalid("maxAttempts must be a positive integer".into()));
    }
    if i64::try_from(params.retry_delay_ms).is_err() {
        return Err(invalid("retryDelayMs is too large".into()));
    }
    if let Some(policy) = params.yield_policy
        && !domain::YIELD_EXIT_CODES.contains(&policy.exit_code.get())
    {
        return Err(invalid(format!(
            "yieldExitCode must be between {} and {}",
            domain::YIELD_EXIT_CODES.start(),
            domain::YIELD_EXIT_CODES.end()
        )));
    }
    if params.time_limit_ms == Some(0) {
        return Err(invalid("timeLimitMs must be a positive integer".into()));
    }
    if params
        .time_limit_ms
        .is_some_and(|limit| i64::try_from(limit).is_err())
    {
        return Err(invalid("timeLimitMs is too large".into()));
    }
    if params.args.is_empty() {
        return Err(invalid("a command argument vector is required".into()));
    }
    for arg in &params.args {
        if arg.contains('\0') {
            return Err(invalid("command arguments must not contain NUL".into()));
        }
    }
    for (key, value) in &params.env {
        if key.is_empty() || key.contains('\0') || key.contains('=') || value.contains('\0') {
            return Err(invalid(format!("invalid environment entry {key:?}")));
        }
    }
    let cwd = std::path::Path::new(&params.cwd);
    if !cwd.is_absolute() || params.cwd.contains('\0') {
        return Err(invalid("working directory must be an absolute path".into()));
    }
    // Fast feedback only; the launch path revalidates because queued
    // filesystem state can change.
    if !cwd.is_dir() {
        return Err(invalid(format!(
            "working directory {} is not a directory",
            params.cwd
        )));
    }
    let executable = &params.args[0];
    if executable.contains('/') {
        // A relative path launches relative to the job's cwd (the runner
        // chdirs before exec), so it must be validated there — never against
        // the daemon's own working directory.
        let resolved = cwd.join(executable);
        if !resolved.is_file() {
            return Err(invalid(format!(
                "executable {} does not exist",
                resolved.display()
            )));
        }
    } else {
        // The runner changes directory before exec. Relative PATH entries,
        // including an empty component denoting '.', use that same cwd.
        let found = params.env.get("PATH").is_some_and(|path| {
            std::env::split_paths(path).any(|dir| cwd.join(dir).join(executable).is_file())
        });
        if !found {
            return Err(invalid(format!(
                "executable {executable} not found on the persisted PATH"
            )));
        }
    }
    Ok(())
}

/// Parents are necessarily older jobs because edges are attached atomically
/// to a brand-new child. That makes cycles unrepresentable without a graph
/// traversal while still rejecting typos before insertion.
fn validate_submission_parents(tx: &Transaction<'_>, params: &SubmitParams) -> ApiResult<()> {
    for parent in params.dependencies.iter().map(|dependency| dependency.job) {
        if parent <= 0 || db::job_row(tx, parent)?.is_none() {
            return Err(ApiError::new(
                error_codes::NOT_FOUND,
                format!("dependency parent job {parent} does not exist"),
            ));
        }
    }
    Ok(())
}


/// `name` as an absolute path: itself if it has a slash, else the first hit
/// on the daemon's PATH or in `~/.local/bin`, where pipx installs py-spy.
fn find_executable(name: &str) -> Option<String> {
    use std::os::unix::fs::PermissionsExt;
    let runnable = |path: &std::path::Path| {
        path.metadata()
            .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
    };
    if name.contains('/') {
        return runnable(std::path::Path::new(name)).then(|| name.to_string());
    }
    let path = std::env::var_os("PATH").unwrap_or_default();
    let home = std::env::var_os("HOME").map(|home| std::path::PathBuf::from(home).join(".local/bin"));
    std::env::split_paths(&path)
        .chain(home)
        .map(|dir| dir.join(name))
        .find(|candidate| runnable(candidate))
        .map(|found| found.display().to_string())
}

/// Remove live measurements of attempts that ended without this daemon
/// finalizing them (an operator resolved them, or the database is new).
fn sweep_live_usage(conn: &Connection, paths: &Paths) -> Result<()> {
    let live: HashSet<std::ffi::OsString> = db::non_terminal_attempts(conn)?
        .iter()
        .filter_map(|attempt| Some(paths.live_usage(attempt.id).file_name()?.to_os_string()))
        .collect();
    for entry in fs::read_dir(paths.live_usage_dir()).into_iter().flatten().flatten() {
        if !live.contains(&entry.file_name()) {
            let _ = fs::remove_file(entry.path());
        }
    }
    Ok(())
}

/// The attempt's scope cgroup from its exec handshake. Only an mlq scope is
/// accepted: the daemon signals and `cgroup.kill`s what this returns.
fn attempt_scope(dir: &std::path::Path, token: &str) -> Option<String> {
    let exec = artifacts::read_artifact::<ExecFile>(&dir.join(EXEC_FILE)).ok()??;
    let cgroup = exec.cgroup.filter(|_| exec.token == token)?;
    let leaf = cgroup.rsplit('/').next()?;
    (leaf.starts_with("mlq-") && leaf.ends_with(".scope")).then_some(cgroup)
}

/// The attempt's populated containment: its own scope, and the scopes its
/// runner saw descendants escape into with no other process in them.
fn live_containment(paths: &Paths, attempt: AttemptId, token: &str) -> Vec<String> {
    let mut cgroups: Vec<String> =
        attempt_scope(&paths.attempt_dir(attempt), token).into_iter().collect();
    if let Some(usage) = admission::usage(paths, attempt) {
        cgroups.extend(usage.escaped_own.into_iter().filter(|cgroup| {
            cgroup.starts_with('/') && cgroup.ends_with(".scope") && !has_parent_component(cgroup)
        }));
    }
    cgroups.retain(|cgroup| cgroup::populated(cgroup));
    cgroups
}

/// A path with `..` could name a cgroup outside the tree it claims.
fn has_parent_component(cgroup: &str) -> bool {
    cgroup.split('/').any(|part| part == "..")
}

fn signal_scope(scope: &str, signal: i32) {
    if signal == libc::SIGKILL {
        cgroup::kill(scope);
    }
    for pid in cgroup::procs(scope) {
        unsafe {
            libc::kill(pid, signal);
        }
    }
}

/// Signal an orphaned attempt from outside: its process group, and the
/// members of its scope that left the group.
fn signal_orphan(pgid: i32, scope: Option<&str>, signal: i32) {
    unsafe {
        libc::killpg(pgid, signal);
    }
    if let Some(scope) = scope {
        signal_scope(scope, signal);
    }
}

/// Room a reply's envelope (request id, field names) needs beside its jobs.
const FRAME_ENVELOPE_BYTES: usize = 4 * 1024;

/// Shrink a `list` page until it fits one frame: halve it while more than
/// one job is left, then drop the last job's arguments, the one field
/// without a bound (a 300 KB command line is real). The reply keeps the
/// full `total`, so a reader sees that rows were left out and narrows the
/// filter. An oversized frame would otherwise read as an unreachable daemon.
fn fit_jobs_in_frame(jobs: &mut Vec<protocol::JobView>, max_frame_bytes: usize) {
    let budget = max_frame_bytes.saturating_sub(FRAME_ENVELOPE_BYTES);
    let size = |jobs: &[protocol::JobView]| serde_json::to_vec(jobs).map_or(usize::MAX, |bytes| bytes.len());
    while jobs.len() > 1 && size(jobs) > budget {
        jobs.truncate(jobs.len() / 2);
    }
    if size(jobs) > budget
        && let Some(job) = jobs.first_mut()
    {
        job.args.clear();
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn command(limit: Option<u64>) -> CommandFile {
        CommandFile {
            scope: None,
            ramp_ms: 0,
            stall: None,
            live_usage: None,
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
        }
    }

    pub(in crate::daemon) fn submission(cwd: &std::path::Path) -> SubmitParams {
        SubmitParams {
            exclusive: false,
            resources: Default::default(),
            name: "test-job".into(),
            cwd: cwd.display().to_string(),
            args: vec!["true".into()],
            env: BTreeMap::from([("PATH".into(), "/usr/bin:/bin".into())]),
            max_parallel_runs: 1,
            priority: 0,
            max_attempts: 1,
            retry_delay_ms: 0,
            time_limit_ms: None,
            dependencies: Vec::new(),
            yield_policy: None,
            hold: false,
        }
    }

    /// Finish one attempt of a fresh `test-job` the way its runner reports
    /// it, and count the samples its command's history now holds.
    fn learned_after(outcome: ResultOutcome, exit_code: Option<i32>, message: Option<&str>, usage: artifacts::Usage, oom: Option<OomKind>) -> usize {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths {
            runtime_dir: dir.path().join("runtime"),
            state_dir: dir.path().join("state"),
            config_file: dir.path().join("config.toml"),
        };
        let conn = db::open_in_memory().unwrap();
        let params = submission(dir.path());
        let now = now_ms();
        let job = db::insert_job(&conn, &params, now).unwrap();
        let row = db::job_row(&conn, job).unwrap().unwrap();
        let attempt = db::create_attempt_with_lease(&conn, &row, "token", now).unwrap();
        let mut coordinator = Coordinator::new(conn, Config::default(), paths).unwrap();
        let result = ResultFile {
            token: "token".into(),
            outcome,
            exit_code,
            term_signal: None,
            message: message.map(str::to_string),
            finished_at: now,
            usage: Some(usage),
            oom,
        };
        coordinator.finalize_from_result(&attempt, &result).unwrap();
        db::resource_history(&coordinator.conn, db::HistoryKey::Name, "test-job", 5)
            .unwrap()
            .len()
    }

    /// np-rank, idle in `mlq follow` on its queued GPU child, was killed
    /// as stalled after 17 min. A job with a live child is never offered
    /// to the stall detector; the others still are.
    #[test]
    fn a_job_waiting_on_its_live_child_is_not_contended() {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths {
            runtime_dir: dir.path().join("runtime"),
            state_dir: dir.path().join("state"),
            config_file: dir.path().join("config.toml"),
        };
        let conn = db::open_in_memory().unwrap();
        let now = now_ms();
        let start = |name: &str| {
            let mut params = submission(dir.path());
            params.name = name.into();
            let job = db::insert_job(&conn, &params, now).unwrap();
            let row = db::job_row(&conn, job).unwrap().unwrap();
            (job, db::create_attempt_with_lease(&conn, &row, name, now).unwrap().id)
        };
        let (parent, parent_attempt) = start("parent");
        let (other, other_attempt) = start("other");
        let mut child = submission(dir.path());
        child.env.insert(db::PARENT_ENV.into(), parent.to_string());
        let child = db::insert_job(&conn, &child, now).unwrap();
        let coordinator = Coordinator::new(conn, Config::default(), paths).unwrap();
        let lease = |job_id, limit| scheduler::ActiveLease { job_id, limit };
        let contended = |limit| {
            let leases = vec![(parent_attempt, lease(parent, limit)), (other_attempt, lease(other, limit))];
            let eligible = vec![scheduler::Candidate { job_id: child, ready_seq: 1, limit, priority: 0, urgent: true }];
            let mut queue = Queue::load(&coordinator.conn, coordinator.version(), now, false).unwrap();
            (queue.leases, queue.eligible) = (leases, eligible);
            coordinator.contended_attempts(&queue, &scheduler::PassOutcome::default(), false)
        };
        assert_eq!(contended(u32::MAX), vec![other_attempt]);
        // A child that can never start beside its parent (one run at a
        // time) waits on the parent's end: exempting the parent would
        // deadlock them, so the stall detector still sees it.
        assert_eq!(contended(1), vec![parent_attempt, other_attempt]);
    }

    /// Red team H1/H2: two idle parents whose children each fit only once
    /// the other parent drains, or a driver, sub-driver and worker, would
    /// hold each other forever if every parent were exempt. Only the
    /// highest-ranked fitting parent is, with its ancestors held beside it
    /// and exempt; a parent waiting on a running leaf child always is.
    #[test]
    fn only_one_lineage_waiting_on_a_queued_child_is_exempt() {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths {
            runtime_dir: dir.path().join("runtime"),
            state_dir: dir.path().join("state"),
            config_file: dir.path().join("config.toml"),
        };
        let conn = db::open_in_memory().unwrap();
        let now = now_ms();
        let submit = |parent: Option<JobId>, priority: i64| {
            let mut params = submission(dir.path());
            params.priority = priority;
            if let Some(parent) = parent {
                params.env.insert(db::PARENT_ENV.into(), parent.to_string());
            }
            db::insert_job(&conn, &params, now).unwrap()
        };
        let start = |job: JobId| {
            let row = db::job_row(&conn, job).unwrap().unwrap();
            db::create_attempt_with_lease(&conn, &row, "a", now).unwrap().id
        };
        // Two drivers, each waiting on a queued child; the second ranks higher.
        let (p1, p2) = (submit(None, 0), submit(None, 1));
        let (a1, a2) = (start(p1), start(p2));
        let (c1, c2) = (submit(Some(p1), 0), submit(Some(p2), 1));
        // A driver, a running sub-driver, and the sub-driver's queued worker.
        let d = submit(None, 0);
        let ad = start(d);
        let sub = submit(Some(d), 0);
        let asub = start(sub);
        let worker = submit(Some(sub), 0);
        // A driver whose child runs, with no child of its own.
        let p3 = submit(None, 0);
        let a3 = start(p3);
        let leaf = submit(Some(p3), 0);
        let aleaf = start(leaf);
        let coordinator = Coordinator::new(conn, Config::default(), paths).unwrap();
        let contended = |limit: u32, candidates: &[(JobId, i64)]| {
            let leases: Vec<_> = [(a1, p1), (a2, p2), (ad, d), (asub, sub), (a3, p3), (aleaf, leaf)]
                .into_iter()
                .map(|(attempt, job_id)| (attempt, scheduler::ActiveLease { job_id, limit }))
                .collect();
            let eligible = candidates
                .iter()
                .map(|&(job_id, priority)| scheduler::Candidate { job_id, ready_seq: job_id, limit, priority, urgent: true })
                .collect();
            let mut queue = Queue::load(&coordinator.conn, coordinator.version(), now, false).unwrap();
            (queue.leases, queue.eligible) = (leases, eligible);
            coordinator.contended_attempts(&queue, &scheduler::PassOutcome::default(), false)
        };
        let all = [(c2, 1), (c1, 0), (worker, 0)];
        assert_eq!(contended(u32::MAX, &all), vec![a1, ad, asub, aleaf], "p2 ranks first; p3 waits on a leaf");
        assert_eq!(contended(u32::MAX, &[(c1, 0), (worker, 0)]), vec![a2, ad, asub, aleaf], "p1 is older than sub");
        assert_eq!(contended(u32::MAX, &[(worker, 0)]), vec![a1, a2, aleaf], "the worker's lineage is held beside it");
        // Three runs at a time: the worker can't start beside both ancestors.
        assert_eq!(contended(2, &[(worker, 0)]), vec![a1, a2, ad, asub, aleaf]);
    }

    /// Only one child of a parent at a time passes reservations: the
    /// oldest queued one, while no other is starting or running. A sweep
    /// driver's two hundred children otherwise refill the protected job's
    /// room for as long as the driver lives.
    #[test]
    fn only_a_parents_oldest_waiting_child_is_urgent() {
        let dir = tempfile::tempdir().unwrap();
        let conn = db::open_in_memory().unwrap();
        let now = now_ms();
        let parent = db::insert_job(&conn, &submission(dir.path()), now).unwrap();
        let row = db::job_row(&conn, parent).unwrap().unwrap();
        db::create_attempt_with_lease(&conn, &row, "parent", now).unwrap();
        let child = || {
            let mut params = submission(dir.path());
            params.env.insert(db::PARENT_ENV.into(), parent.to_string());
            db::insert_job(&conn, &params, now).unwrap()
        };
        let (first, second, third) = (child(), child(), child());
        let urgent = || -> Vec<JobId> {
            db::eligible_candidates(&conn, now)
                .unwrap()
                .into_iter()
                .filter(|candidate| candidate.urgent)
                .map(|candidate| candidate.job_id)
                .collect()
        };
        assert_eq!(urgent(), vec![first]);
        // An older sibling backing off before a retry is not eligible, and
        // does not hold urgency from the next.
        db::set_job_retry_not_before(&conn, first, Some(now + 60_000), now).unwrap();
        assert_eq!(urgent(), vec![second]);
        let row = db::job_row(&conn, second).unwrap().unwrap();
        db::create_attempt_with_lease(&conn, &row, "second", now).unwrap();
        assert_eq!(urgent(), Vec::<JobId>::new(), "{third} waits for its sibling");
        // A hand-set parent id is stored canonically, so siblings agree.
        let mut params = submission(dir.path());
        params.env.insert(db::PARENT_ENV.into(), format!("0{parent}"));
        let tx = conn.unchecked_transaction().unwrap();
        let adopted = adopt_parent(&tx, &params).unwrap();
        assert_eq!(adopted.env[db::PARENT_ENV], parent.to_string());
    }

    /// A ten-minute run at `avg_millis` of CPU on average.
    fn run_at(avg_millis: u64) -> artifacts::Usage {
        artifacts::Usage {
            resident_peak: 40 << 20,
            cpu_usage_usec: avg_millis * 600_000,
            cpu_peak_millis: 110,
            cpu_granted_millis: 4000,
            wall_ms: 600_000,
            ..artifacts::Usage::default()
        }
    }

    /// Red team rt9 (live, 23010-23019): attempts that sat in gpuscope's
    /// queue for ten minutes, then were cancelled, taught their command
    /// 40 MB, no VRAM and a tenth of a CPU. The resubmits were admitted on
    /// that beside a full card, and CUDA OOMed.
    #[test]
    fn rt9_cancelled_stalled_and_idle_runs_teach_nothing() {
        let exited = |code| (ResultOutcome::Exited, Some(code), None);
        let cancelled = (ResultOutcome::Cancelled, None, Some("cancelled by user"));
        let stalled = (ResultOutcome::Stalled, None, Some("stalled: under 1% of a CPU"));
        let learned = |(outcome, code, message): (ResultOutcome, Option<i32>, Option<&str>), usage, oom| {
            learned_after(outcome, code, message, usage, oom)
        };
        // The waiter, cancelled.
        assert_eq!(learned(cancelled, run_at(10), None), 0);
        // Even a busy run says nothing once cancelled: it may not have
        // reached its peak phase.
        assert_eq!(learned(cancelled, run_at(900), None), 0);
        assert_eq!(learned(stalled, run_at(900), None), 0);
        // A waiter that got its turn and finished: the wait dominates.
        assert_eq!(learned(exited(0), run_at(10), None), 0);
        assert_eq!(learned(exited(1), run_at(10), None), 0);
        // Work done: learned.
        assert_eq!(learned(exited(0), run_at(900), None), 1);
        assert_eq!(learned(exited(1), run_at(900), None), 1);
        // An OOM's peak is what the job is known to need, busy or not.
        assert_eq!(learned(exited(1), run_at(10), Some(OomKind::OwnCap)), 1);
    }

    /// Samples an older daemon learned from the runs rt9 refuses are
    /// forgotten at start, and the others kept, idempotently.
    #[test]
    fn samples_of_runs_the_rule_refuses_are_forgotten_at_start() {
        let dir = tempfile::tempdir().unwrap();
        let conn = db::open_in_memory().unwrap();
        let params = submission(dir.path());
        // (state, message, average millicores, VRAM, OOM, kept)
        let rows = [
            (AttemptState::Cancelled, None, 10, 0, None, false),
            (AttemptState::Cancelled, None, 900, 0, None, false),
            (AttemptState::Cancelled, None, 900, 0, Some(OomKind::OwnCap), false),
            (AttemptState::Failed, Some("stalled: no output"), 900, 0, None, false),
            (AttemptState::Failed, Some("stalled: no output"), 900, 4 << 30, None, false),
            (AttemptState::Succeeded, None, 10, 0, None, false),
            (AttemptState::Succeeded, None, 10, 4 << 30, None, true),
            (AttemptState::Succeeded, None, 900, 0, None, true),
            (AttemptState::Failed, None, 10, 0, Some(OomKind::OwnCap), true),
            (AttemptState::Failed, None, 10, 0, Some(OomKind::Cuda), true),
        ];
        for (state, message, avg, vram, oom, kept) in rows {
            let now = now_ms();
            let job = db::insert_job(&conn, &params, now).unwrap();
            let row = db::job_row(&conn, job).unwrap().unwrap();
            let attempt = db::create_attempt_with_lease(&conn, &row, "token", now).unwrap();
            db::finalize_attempt(&conn, attempt.id, state, None, None, message, now).unwrap();
            db::set_attempt_usage(&conn, attempt.id, job, &run_at(avg), Some(vram), oom, true, false, now)
                .unwrap();
            // The purge and the rule agree on every row.
            let ending = admission::Ending {
                state,
                stalled: message.is_some(),
                oom: oom.is_some(),
                used_gpu: vram > 0,
            };
            assert_eq!(admission::learnable(&run_at(avg), ending, 30_000), kept, "{state:?} {avg} {oom:?}");
        }
        let history = |conn: &Connection| {
            db::resource_history(conn, db::HistoryKey::Name, "test-job", 10).unwrap().len()
        };
        assert_eq!(history(&conn), rows.len());
        let kept = rows.iter().filter(|row| row.5).count();
        assert_eq!(db::forget_unlearnable(&conn).unwrap(), rows.len() - kept);
        assert_eq!(history(&conn), kept);
        // What history says of the kept: succeeded and own-cap runs
        // confirm, a CUDA OOM is a bound.
        let samples = db::resource_history(&conn, db::HistoryKey::Name, "test-job", 10).unwrap();
        assert_eq!(samples.iter().filter(|s| s.confirms).count(), 3);
        assert_eq!(samples.iter().filter(|s| s.bound).count(), 1);
        assert_eq!(db::forget_unlearnable(&conn).unwrap(), 0);
    }

    /// Live, 2026-11-22: status said "effective limit 1" whenever a job
    /// without --max-parallel-runs ran under controlled admission, which
    /// correctly ignores its count.
    #[test]
    fn status_counts_leases_as_controlled_admission_does() {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths {
            runtime_dir: dir.path().join("runtime"),
            state_dir: dir.path().join("state"),
            config_file: dir.path().join("config.toml"),
        };
        let conn = db::open_in_memory().unwrap();
        let lease = |limit: u32, auto: bool| {
            let mut params = submission(dir.path());
            params.max_parallel_runs = limit;
            let now = now_ms();
            let job = db::insert_job(&conn, &params, now).unwrap();
            db::set_job_max_parallel_auto(&conn, job, auto, now).unwrap();
            let row = db::job_row(&conn, job).unwrap().unwrap();
            db::create_attempt_with_lease(&conn, &row, "token", now).unwrap();
        };
        lease(1, true);
        let view = views::status_view(&conn, &paths, false, None, true).unwrap();
        assert_eq!((view.active_leases, view.effective_limit, view.controlled), (1, None, true));
        // Count mode: the auto job is exclusive.
        let view = views::status_view(&conn, &paths, false, None, false).unwrap();
        assert_eq!(view.effective_limit, Some(1));
        // An explicit limit still binds under controlled admission.
        lease(3, false);
        let view = views::status_view(&conn, &paths, false, None, true).unwrap();
        assert_eq!((view.active_leases, view.effective_limit), (2, Some(3)));
    }

    #[test]
    fn retry_delays_outside_the_persisted_range_are_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let mut params = submission(dir.path());
        params.retry_delay_ms = i64::MAX as u64 + 1;
        let error = validate_submission_fs(&params).unwrap_err();
        assert_eq!(error.code, error_codes::INVALID_ARGUMENT);
        assert!(error.message.contains("retryDelayMs"));
        assert!(db::insert_job(&db::open_in_memory().unwrap(), &params, now_ms()).is_err());
    }

    #[test]
    fn retry_deadlines_saturate_instead_of_overflowing_the_coordinator() {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths {
            runtime_dir: dir.path().join("runtime"),
            state_dir: dir.path().join("state"),
            config_file: dir.path().join("config.toml"),
        };
        let conn = db::open_in_memory().unwrap();
        let mut params = submission(dir.path());
        params.max_attempts = 2;
        params.retry_delay_ms = i64::MAX as u64;
        validate_submission_fs(&params).unwrap();
        let now = now_ms();
        let job = db::insert_job(&conn, &params, now).unwrap();
        let row = db::job_row(&conn, job).unwrap().unwrap();
        let attempt = db::create_attempt_with_lease(&conn, &row, "token", now).unwrap();
        let mut coordinator = Coordinator::new(conn, Config::default(), paths).unwrap();
        coordinator
            .finalize_attempt_and_job(
                &attempt,
                AttemptState::Failed,
                Some(1),
                None,
                None,
                "runner",
            )
            .unwrap();
        let row = db::job_row(&coordinator.conn, job).unwrap().unwrap();
        assert_eq!(row.state, JobState::Queued);
        assert_eq!(row.retry_not_before, Some(i64::MAX));
        assert!(
            db::eligible_candidates(&coordinator.conn, now_ms())
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn cancelling_an_orphan_does_not_signal_a_reused_group() {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths {
            runtime_dir: dir.path().join("runtime"),
            state_dir: dir.path().join("state"),
            config_file: dir.path().join("config.toml"),
        };
        let conn = db::open_in_memory().unwrap();
        let params = submission(dir.path());
        let now = now_ms();
        let job = db::insert_job(&conn, &params, now).unwrap();
        let row = db::job_row(&conn, job).unwrap().unwrap();
        let attempt = db::create_attempt_with_lease(&conn, &row, "token", now).unwrap();

        // A new, unrelated group now owns the old numeric pgid. Its start
        // time proves that it cannot be the command recorded by the attempt.
        let mut unrelated = std::process::Command::new("sleep")
            .arg("30")
            .process_group(0)
            .spawn()
            .unwrap();
        let pid = unrelated.id() as i32;
        let stat = identity::proc_stat(pid).unwrap();
        db::set_attempt_runner_identity(
            &conn,
            attempt.id,
            pid,
            stat.start_time,
            identity::boot_id().unwrap(),
        )
        .unwrap();
        db::set_attempt_running(&conn, attempt.id, pid, pid, stat.start_time + 1, now, now)
            .unwrap();
        db::set_attempt_state(&conn, attempt.id, AttemptState::Orphaned, None).unwrap();
        db::update_job_state(&conn, job, JobState::NeedsAttention, None, now).unwrap();

        let mut coordinator = Coordinator::new(conn, Config::default(), paths).unwrap();
        let result = coordinator.handle_mutation(&Op::Cancel { job, force: true }, "cancel");
        std::thread::sleep(std::time::Duration::from_millis(100));
        let unrelated_status = unrelated.try_wait().unwrap();
        let _ = unrelated.kill();
        let _ = unrelated.wait();
        result.unwrap();
        assert!(
            unrelated_status.is_none(),
            "cancellation killed an unrelated group"
        );
        assert_eq!(
            db::job_row(&coordinator.conn, job).unwrap().unwrap().state,
            JobState::Cancelled
        );
        assert!(db::active_leases(&coordinator.conn).unwrap().is_empty());
    }

    #[test]
    fn published_time_limit_follows_the_override_or_the_launch_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        assert!(published_time_limit_is_current(
            dir.path(),
            "token",
            None,
            None
        ));

        artifacts::write_artifact(dir.path(), COMMAND_FILE, &command(Some(1_000)), true).unwrap();
        assert!(published_time_limit_is_current(
            dir.path(),
            "token",
            Some(1_000),
            None
        ));
        assert!(!published_time_limit_is_current(
            dir.path(),
            "token",
            Some(50),
            None
        ));
        assert!(!published_time_limit_is_current(
            dir.path(),
            "token",
            None,
            None
        ));
        assert!(!published_time_limit_is_current(
            dir.path(),
            "token",
            Some(1_000),
            Some(5)
        ));

        artifacts::write_artifact(
            dir.path(),
            LIMIT_FILE,
            &LimitFile {
                token: "token".into(),
                time_limit_ms: None,
                updated_at: Some(5),
            },
            false,
        )
        .unwrap();
        assert!(published_time_limit_is_current(
            dir.path(),
            "token",
            None,
            Some(5)
        ));
        assert!(!published_time_limit_is_current(
            dir.path(),
            "token",
            Some(1_000),
            Some(5)
        ));

        std::fs::write(dir.path().join(LIMIT_FILE), b"{ not json").unwrap();
        assert!(!published_time_limit_is_current(
            dir.path(),
            "token",
            Some(1_000),
            None
        ));
    }

    #[test]
    fn job_subscription_starts_at_head_and_replays_every_backlog_page() {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths {
            runtime_dir: dir.path().join("runtime"),
            state_dir: dir.path().join("state"),
            config_file: dir.path().join("config.toml"),
        };
        let conn = db::open_in_memory().unwrap();
        let params = SubmitParams {
            exclusive: false,
            resources: Default::default(),
            name: "subscribed".into(),
            cwd: "/tmp".into(),
            args: vec!["true".into()],
            env: BTreeMap::new(),
            max_parallel_runs: 1,
            priority: 0,
            max_attempts: 1,
            retry_delay_ms: 0,
            time_limit_ms: None,
            dependencies: Vec::new(),
            yield_policy: None,
            hold: false,
        };
        let job = db::insert_job(&conn, &params, 1000).unwrap();
        let other = db::insert_job(&conn, &params, 1000).unwrap();
        db::append_event(&conn, Some(job), None, "job_submitted", "client", None).unwrap();
        let mut coordinator = Coordinator::new(conn, Config::default(), paths).unwrap();
        let Reply::JobUpdate(initial) = coordinator
            .handle_read(&Op::SubscribeJob { job, after: None })
            .unwrap()
        else {
            panic!("expected job update")
        };
        assert_eq!(initial.job.id, job);
        assert_eq!(
            initial.cursor,
            db::latest_event_id(&coordinator.conn).unwrap()
        );
        assert!(
            initial.events.is_empty(),
            "initial subscribe does not replay history"
        );
        assert!(!initial.has_more);

        // All transitions commit before any reader gets another turn, just as
        // with coalesced watch wakeups and rapid starts/retries/completion.
        let mut expected = Vec::new();
        for _ in 0..200 {
            for event in ["attempt_running", "attempt_failed", "job_retry_scheduled"] {
                db::append_event(&coordinator.conn, Some(other), None, event, "daemon", None)
                    .unwrap();
                db::append_event(&coordinator.conn, Some(job), None, event, "daemon", None)
                    .unwrap();
                expected.push((
                    db::latest_event_id(&coordinator.conn).unwrap(),
                    event.to_string(),
                ));
            }
        }
        db::update_job_state(&coordinator.conn, job, JobState::Succeeded, None, 2000).unwrap();
        db::append_event(
            &coordinator.conn,
            Some(job),
            None,
            "job_succeeded",
            "daemon",
            None,
        )
        .unwrap();
        expected.push((
            db::latest_event_id(&coordinator.conn).unwrap(),
            "job_succeeded".into(),
        ));
        let mut cursor = initial.cursor;
        let mut actual = Vec::new();
        loop {
            let Reply::JobUpdate(page) = coordinator
                .handle_read(&Op::SubscribeJob {
                    job,
                    after: Some(cursor),
                })
                .unwrap()
            else {
                panic!("expected job update")
            };
            assert_eq!(page.job.state, "succeeded");
            assert!(page.events.iter().all(|event| event.job == Some(job)));
            if actual.is_empty() {
                assert!(page.has_more, "terminal snapshot must not hide a backlog");
            }
            assert!(page.events.len() <= 256);
            cursor = page.cursor;
            actual.extend(
                page.events
                    .into_iter()
                    .map(|event| (event.id, event.event_type)),
            );
            if !page.has_more {
                break;
            }
        }
        assert_eq!(actual, expected);
        let missing = coordinator
            .handle_read(&Op::SubscribeJob {
                job: other + 1,
                after: None,
            })
            .unwrap_err();
        assert_eq!(missing.code, error_codes::NOT_FOUND);
    }

    /// With every wakeup in place only an attempt or a retry delay keeps the
    /// backstop: both have deadlines or events a sleep can miss.
    #[tokio::test]
    async fn the_backstop_guards_attempts_and_retries_but_not_an_empty_queue() {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths {
            runtime_dir: dir.path().join("runtime"),
            state_dir: dir.path().join("state"),
            config_file: dir.path().join("config.toml"),
        };
        fs::create_dir_all(&paths.state_dir).unwrap();
        let conn = db::open(&paths.db()).unwrap();
        let mut coordinator = Coordinator::new(conn, Config::default(), paths.clone()).unwrap();
        db::set_paused(&coordinator.conn, true, 1).unwrap();
        let settled = |coordinator: &mut Coordinator| {
            coordinator.tick();
            coordinator.tick();
            coordinator.next_tick.map(|at| at.saturating_duration_since(Instant::now()))
        };
        let backstop = |wait: Option<Duration>| wait.is_some_and(|wait| wait <= IDLE_TICK_BACKSTOP);
        assert!(backstop(settled(&mut coordinator)), "nothing announces a write");
        coordinator.watch = Some(Watcher::new(&paths.db()).unwrap());
        coordinator.woken = true;
        assert_eq!(settled(&mut coordinator), None);

        let job = db::insert_job(&coordinator.conn, &submission(dir.path()), now_ms()).unwrap();
        assert_eq!(settled(&mut coordinator), None, "paused: only a request changes that");
        db::set_job_retry_not_before(&coordinator.conn, job, Some(now_ms() + 3_600_000), now_ms()).unwrap();
        assert!(backstop(settled(&mut coordinator)), "the clock may step");
        db::set_job_retry_not_before(&coordinator.conn, job, None, now_ms()).unwrap();
        assert_eq!(settled(&mut coordinator), None);

        let row = db::job_row(&coordinator.conn, job).unwrap().unwrap();
        let attempt = db::create_attempt_with_lease(&coordinator.conn, &row, "token", now_ms()).unwrap().id;
        fs::create_dir_all(paths.attempt_dir(attempt)).unwrap();
        coordinator.spawned.insert(attempt, Instant::now());
        assert!(backstop(settled(&mut coordinator)));
    }

    #[test]
    fn passes_are_paced_by_supervision_and_retry_deadlines() {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths {
            runtime_dir: dir.path().join("runtime"),
            state_dir: dir.path().join("state"),
            config_file: dir.path().join("config.toml"),
        };
        let conn = db::open_in_memory().unwrap();
        let config = Config::default();
        let poll = Duration::from_millis(config.tick_interval_ms);
        let mut coordinator = Coordinator::new(conn, config, paths).unwrap();
        let wait = |coordinator: &Coordinator, poll_again: bool| {
            coordinator
                .plan_next_tick(poll_again, now_ms())
                .expect("nothing watches the database here")
                .saturating_duration_since(Instant::now())
        };
        let near = |actual: Duration, expected: Duration| {
            actual <= expected && actual + Duration::from_millis(100) >= expected
        };

        coordinator.plan_supervision();
        // Nothing queued or supervised, but nothing would announce a write to
        // the database either: the backstop runs a pass.
        assert!(near(wait(&coordinator, false), IDLE_TICK_BACKSTOP));
        // A failed or state-changing pass is followed up promptly.
        assert!(near(wait(&coordinator, true), poll));
        // A pass that committed nothing leaves the queue asleep.
        coordinator.tick();
        assert!(near(
            coordinator
                .next_tick
                .unwrap()
                .saturating_duration_since(Instant::now()),
            IDLE_TICK_BACKSTOP
        ));

        // A pending retry delay wakes the pass when it elapses, never sooner
        // than the poll interval and never later than the backstop.
        let params = submission(dir.path());
        let job = db::insert_job(&coordinator.conn, &params, now_ms()).unwrap();
        let retry_in = |coordinator: &Coordinator, delay: i64| {
            db::set_job_retry_not_before(&coordinator.conn, job, Some(now_ms() + delay), now_ms())
                .unwrap();
        };
        retry_in(&coordinator, 1_000);
        assert!(near(wait(&coordinator, false), Duration::from_secs(1)));
        retry_in(&coordinator, 20);
        assert!(near(wait(&coordinator, false), poll));
        // A deadline that came due while the pass ran is not skipped as past.
        let started_at = now_ms();
        db::set_job_retry_not_before(&coordinator.conn, job, Some(started_at + 1), started_at)
            .unwrap();
        std::thread::sleep(Duration::from_millis(5));
        let next = coordinator.plan_next_tick(false, started_at).unwrap();
        assert!(near(next.saturating_duration_since(Instant::now()), poll));
        retry_in(&coordinator, i64::MAX / 2);
        assert!(near(wait(&coordinator, false), IDLE_TICK_BACKSTOP));
        db::set_job_retry_not_before(&coordinator.conn, job, Some(i64::MAX), now_ms()).unwrap();
        assert!(near(wait(&coordinator, false), IDLE_TICK_BACKSTOP));

        // A live attempt nothing watches is polled.
        let row = db::job_row(&coordinator.conn, job).unwrap().unwrap();
        db::create_attempt_with_lease(&coordinator.conn, &row, "token", now_ms()).unwrap();
        coordinator.plan_supervision();
        assert!(near(wait(&coordinator, false), poll));
    }

    #[test]
    fn committed_state_is_read_again_only_once_it_can_have_changed() {
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths {
            runtime_dir: dir.path().join("runtime"),
            state_dir: dir.path().join("state"),
            config_file: dir.path().join("config.toml"),
        };
        let conn = db::open_in_memory().unwrap();
        db::set_paused(&conn, true, 1).unwrap();
        let mut coordinator = Coordinator::new(conn, Config::default(), paths).unwrap();
        let pass = |coordinator: &mut Coordinator| {
            coordinator.tick();
            Arc::clone(coordinator.queue.as_ref().unwrap())
        };
        pass(&mut coordinator);
        let empty = pass(&mut coordinator);
        assert!(Arc::ptr_eq(&empty, &pass(&mut coordinator)));

        // A write is seen, and the dependency graph resolved for it.
        let job = db::insert_job(&coordinator.conn, &submission(dir.path()), now_ms()).unwrap();
        assert_eq!(pass(&mut coordinator).eligible.len(), 1);
        // So is time passing a retry delay.
        db::set_job_retry_not_before(&coordinator.conn, job, Some(now_ms() + 50), now_ms()).unwrap();
        pass(&mut coordinator);
        let delayed = pass(&mut coordinator);
        assert!(delayed.eligible.is_empty());
        assert!(Arc::ptr_eq(&delayed, &pass(&mut coordinator)));
        std::thread::sleep(Duration::from_millis(60));
        assert_eq!(pass(&mut coordinator).eligible.len(), 1);
    }

    /// Per-pass cost of the coordinator's hot paths against a real database:
    /// `MLQUEUE_BENCH_DB=/path/to/copy.db cargo test --release -- --ignored
    /// --nocapture hot_path_costs`. Point it at a copy; ticks may write.
    #[test]
    #[ignore = "benchmark; needs MLQUEUE_BENCH_DB"]
    fn hot_path_costs() {
        let Some(db_path) = std::env::var_os("MLQUEUE_BENCH_DB") else {
            return;
        };
        let dir = tempfile::tempdir().unwrap();
        let paths = Paths {
            runtime_dir: dir.path().join("runtime"),
            state_dir: dir.path().join("state"),
            config_file: dir.path().join("config.toml"),
        };
        let conn = db::open(std::path::Path::new(&db_path)).unwrap();
        let mut coordinator = Coordinator::new(conn, Config::default(), paths.clone()).unwrap();
        let time = |label: &str, iterations: u32, f: &mut dyn FnMut()| {
            f();
            let started = Instant::now();
            for _ in 0..iterations {
                f();
            }
            println!("{label}: {:?}/pass", started.elapsed() / iterations);
        };
        time("tick", 2_000, &mut || {
            coordinator.tick();
            coordinator.publish_revision();
        });
        time("status", 200, &mut || {
            views::status_view(&coordinator.conn, &paths, false, None, false).unwrap();
        });
        let latest = db::latest_job_id(&coordinator.conn).unwrap().unwrap();
        time("show", 200, &mut || {
            coordinator.handle_read(&Op::Show { job: latest }).map_err(|err| err.message).unwrap();
        });
    }

    /// An oversized page loses rows, then the one left loses its
    /// arguments: never a frame the transport refuses.
    #[test]
    fn list_pages_shrink_to_fit_a_frame() {
        let conn = db::open_in_memory().unwrap();
        let paths = Paths {
            runtime_dir: "/nonexistent/runtime".into(),
            state_dir: "/nonexistent/state".into(),
            config_file: "/nonexistent/config.toml".into(),
        };
        let mut params = submission(std::path::Path::new("/tmp"));
        params.args = vec!["x".repeat(10_000)];
        let id = db::insert_job(&conn, &params, 1).unwrap();
        let row = db::job_row(&conn, id).unwrap().unwrap();
        let view = views::job_view(&conn, &paths, &row, false, None).unwrap();
        let mut jobs = vec![view; 100];
        fit_jobs_in_frame(&mut jobs, 64 * 1024);
        assert!(!jobs.is_empty() && jobs.len() < 100);
        assert!(serde_json::to_vec(&jobs).unwrap().len() <= 60 * 1024);
        let mut one = vec![jobs[0].clone()];
        fit_jobs_in_frame(&mut one, 8 * 1024);
        assert_eq!(one.len(), 1);
        assert!(one[0].args.is_empty());
    }
}
