//! SQLite persistence: pragmas, embedded monotonic migrations, and the
//! transactional queries the coordinator composes. Every state transition and
//! its event are committed together by the caller.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::Path;

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, params};

use crate::domain::{
    AttemptId, AttemptState, DependencyCondition, DependencyResolution, JobId, JobState,
    SCHEDULER_SEMANTICS_VERSION, YieldPolicy, now_ms,
};
use crate::process::artifacts::{OomKind, Usage};
use crate::protocol::SubmitParams;
use crate::resources::{Declared, Forecast, Sample};
use crate::scheduler::{ActiveLease, Candidate};

const MIGRATIONS: &[&str] = &[
    // v1: initial schema.
    r#"
    CREATE TABLE jobs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL,
        state TEXT NOT NULL,
        cwd TEXT NOT NULL,
        args TEXT NOT NULL,
        env TEXT NOT NULL,
        max_parallel_runs INTEGER NOT NULL CHECK (max_parallel_runs >= 1),
        max_attempts INTEGER NOT NULL,
        retry_delay_ms INTEGER NOT NULL,
        retry_not_before INTEGER,
        attempt_count INTEGER NOT NULL DEFAULT 0,
        state_reason TEXT,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        finished_at INTEGER
    );
    CREATE INDEX jobs_state ON jobs(state);

    CREATE TABLE dependencies (
        parent_id INTEGER NOT NULL REFERENCES jobs(id),
        child_id INTEGER NOT NULL REFERENCES jobs(id),
        requirement TEXT NOT NULL,
        PRIMARY KEY (parent_id, child_id)
    ) WITHOUT ROWID;
    CREATE INDEX dependencies_child ON dependencies(child_id);

    CREATE TABLE attempts (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        job_id INTEGER NOT NULL REFERENCES jobs(id),
        number INTEGER NOT NULL,
        state TEXT NOT NULL,
        launch_token TEXT NOT NULL,
        max_parallel_runs INTEGER NOT NULL,
        runner_pid INTEGER,
        runner_start_time INTEGER,
        runner_boot_id TEXT,
        cmd_pid INTEGER,
        cmd_pgid INTEGER,
        cmd_start_time INTEGER,
        exit_code INTEGER,
        term_signal INTEGER,
        cancel_requested INTEGER NOT NULL DEFAULT 0,
        cancel_force INTEGER NOT NULL DEFAULT 0,
        cancel_requested_at INTEGER,
        message TEXT,
        created_at INTEGER NOT NULL,
        authorized_at INTEGER,
        running_at INTEGER,
        finished_at INTEGER,
        UNIQUE (job_id, number)
    );
    CREATE INDEX attempts_job ON attempts(job_id);
    CREATE INDEX attempts_state ON attempts(state);

    CREATE TABLE run_leases (
        attempt_id INTEGER PRIMARY KEY REFERENCES attempts(id),
        job_id INTEGER NOT NULL REFERENCES jobs(id),
        max_parallel_runs INTEGER NOT NULL,
        acquired_at INTEGER NOT NULL,
        released_at INTEGER
    );
    CREATE INDEX run_leases_open ON run_leases(attempt_id) WHERE released_at IS NULL;

    CREATE TABLE scheduler_reservation (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        job_id INTEGER NOT NULL REFERENCES jobs(id),
        cutoff_seq INTEGER NOT NULL,
        semantics_version INTEGER NOT NULL,
        status TEXT NOT NULL,
        reason TEXT,
        initial_blockers TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        resolved_at INTEGER
    );
    CREATE UNIQUE INDEX reservation_single_active
        ON scheduler_reservation(status) WHERE status = 'active';

    CREATE TABLE scheduler_reservation_backfills (
        reservation_id INTEGER NOT NULL REFERENCES scheduler_reservation(id),
        job_id INTEGER NOT NULL REFERENCES jobs(id),
        reason TEXT NOT NULL,
        attempt_id INTEGER REFERENCES attempts(id),
        created_at INTEGER NOT NULL,
        PRIMARY KEY (reservation_id, job_id)
    ) WITHOUT ROWID;

    CREATE TABLE operations (
        key TEXT PRIMARY KEY,
        op_type TEXT NOT NULL,
        request_hash TEXT NOT NULL,
        response TEXT NOT NULL,
        created_at INTEGER NOT NULL
    );

    CREATE TABLE events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ts INTEGER NOT NULL,
        job_id INTEGER,
        attempt_id INTEGER,
        type TEXT NOT NULL,
        actor TEXT NOT NULL,
        details TEXT
    );
    CREATE INDEX events_job ON events(job_id);
    "#,
    // v2: signed scheduling priority; higher values rank before lower values,
    // with the existing job ID remaining the FIFO tiebreaker.
    r#"
    ALTER TABLE jobs ADD COLUMN priority INTEGER NOT NULL DEFAULT 0;
    CREATE INDEX jobs_state_priority_sequence ON jobs(state, priority DESC, id ASC);
    UPDATE scheduler_reservation
       SET semantics_version = 3
     WHERE status = 'active' AND semantics_version IN (1, 2);
    "#,
    // v3: stop creating job dependency edges. Jobs whose prerequisites were
    // unresolved at upgrade time must never become runnable merely because
    // the feature disappeared; terminalize that snapshot before dropping the
    // edges. Historical skipped jobs remain truthful legacy records.
    r#"
    CREATE TEMP TABLE _mlqueue_v3_blocked_jobs (
        job_id INTEGER PRIMARY KEY,
        migrated_at INTEGER NOT NULL
    );
    INSERT INTO _mlqueue_v3_blocked_jobs (job_id, migrated_at)
    SELECT DISTINCT child.id,
           CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)
      FROM jobs child
      JOIN dependencies d ON d.child_id = child.id
      JOIN jobs parent ON parent.id = d.parent_id
     WHERE child.state IN ('queued', 'held')
       AND NOT (
           (d.requirement = 'success' AND parent.state = 'succeeded')
           OR (d.requirement = 'completion'
               AND parent.state IN ('succeeded','failed','cancelled','lost','skipped'))
       );
    UPDATE jobs
       SET state = 'cancelled',
           state_reason = 'dependency feature removed before prerequisites completed',
           updated_at = (SELECT migrated_at FROM _mlqueue_v3_blocked_jobs WHERE job_id = jobs.id),
           finished_at = (SELECT migrated_at FROM _mlqueue_v3_blocked_jobs WHERE job_id = jobs.id)
     WHERE id IN (SELECT job_id FROM _mlqueue_v3_blocked_jobs);
    INSERT INTO events (ts, job_id, attempt_id, type, actor, details)
    SELECT migrated_at, job_id, NULL, 'job_cancelled', 'migration',
           '{"reason":"dependency feature removed before prerequisites completed"}'
      FROM _mlqueue_v3_blocked_jobs;
    DROP TABLE _mlqueue_v3_blocked_jobs;
    DROP TABLE IF EXISTS dependencies;
    "#,
    // v4: optional per-attempt wall-clock limit, measured from command spawn.
    r#"
    ALTER TABLE jobs ADD COLUMN time_limit_ms INTEGER
        CHECK (time_limit_ms IS NULL OR time_limit_ms > 0);
    ALTER TABLE attempts ADD COLUMN command_started_at INTEGER;
    ALTER TABLE attempts ADD COLUMN timed_out_at INTEGER;
    "#,
    // v5: restore immutable dependency edges with latched outcomes. Readiness
    // gets its own monotonic sequence so a dependency-delayed job joins FIFO
    // when it becomes runnable instead of reserving its submission position.
    r#"
    ALTER TABLE jobs ADD COLUMN ready_seq INTEGER;
    CREATE TABLE scheduler_ready_sequence (
        singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
        value INTEGER NOT NULL CHECK (value >= 0)
    );
    INSERT INTO scheduler_ready_sequence (singleton, value)
    SELECT 1, COALESCE((SELECT seq FROM sqlite_sequence WHERE name = 'jobs'), 0);
    UPDATE jobs
       SET ready_seq = id
     WHERE state NOT IN ('queued', 'held')
        OR retry_not_before IS NULL
        OR retry_not_before <= CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER);
    CREATE UNIQUE INDEX jobs_ready_sequence ON jobs(ready_seq) WHERE ready_seq IS NOT NULL;
    DROP INDEX IF EXISTS jobs_state_priority_sequence;
    CREATE INDEX jobs_state_priority_ready
        ON jobs(state, priority DESC, ready_seq ASC);

    CREATE TABLE dependencies (
        parent_id INTEGER NOT NULL REFERENCES jobs(id),
        child_id INTEGER NOT NULL REFERENCES jobs(id),
        condition TEXT NOT NULL CHECK (condition IN ('succeeded', 'terminal')),
        resolution TEXT CHECK (resolution IN ('satisfied', 'violated')),
        parent_outcome TEXT CHECK (
            parent_outcome IS NULL OR parent_outcome IN
                ('succeeded','failed','cancelled','lost','skipped')
        ),
        resolved_at INTEGER,
        PRIMARY KEY (parent_id, child_id),
        CHECK (parent_id < child_id),
        CHECK (
            (resolution IS NULL AND parent_outcome IS NULL AND resolved_at IS NULL)
            OR
            (resolution IS NOT NULL AND parent_outcome IS NOT NULL AND resolved_at IS NOT NULL)
        )
    ) WITHOUT ROWID;
    CREATE INDEX dependencies_child ON dependencies(child_id);
    CREATE INDEX dependencies_unresolved_parent
        ON dependencies(parent_id) WHERE resolution IS NULL;

    UPDATE scheduler_reservation
       SET semantics_version = 4
     WHERE status = 'active' AND semantics_version = 3;
    "#,
    // v6: durable operator pause. Queued work stays queued; the scheduler
    // issues no new run leases until unpause. Running leases are untouched.
    r#"
    CREATE TABLE scheduler_pause (
        singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
        paused INTEGER NOT NULL CHECK (paused IN (0, 1)),
        updated_at INTEGER NOT NULL
    );
    INSERT INTO scheduler_pause (singleton, paused, updated_at) VALUES (1, 0, 0);
    "#,
    // v7: when the current time limit was installed. Null means the attempt
    // launched with it. Used so a later edit cannot reclassify an earlier cancel.
    r#"
    ALTER TABLE jobs ADD COLUMN time_limit_set_at INTEGER;
    "#,
    // v8: immutable repository/checkout context, discovered outside transactions.
    "ALTER TABLE jobs ADD COLUMN context TEXT;",
    // v9: opt-in cooperative yield. A yielded attempt returns its job to the
    // queue and does not consume the automatic retry budget.
    r#"
    ALTER TABLE jobs ADD COLUMN yield_policy TEXT;
    ALTER TABLE attempts ADD COLUMN yield_requested_at INTEGER;
    ALTER TABLE attempts ADD COLUMN yield_hold INTEGER NOT NULL DEFAULT 0;
    ALTER TABLE attempts ADD COLUMN yield_reason TEXT;
    ALTER TABLE attempts ADD COLUMN yield_delivered_at INTEGER;
    "#,
    // v10: index completion time. `status` (and every subscription refresh)
    // selects unfinished jobs plus the newest finished ones; without this it
    // scanned the whole job history, env blobs included.
    "CREATE INDEX jobs_finished ON jobs(finished_at, id);",
    // v11: resources. Declarations are optional; `max_parallel_auto` marks
    // a `maxParallelRuns` of 1 the submitter did not ask for (no flag), which
    // controlled admission does not treat as a cap. Rows from before keep
    // their explicit meaning. History keys index each job's command so the
    // controller can forecast from what the same command measured before;
    // attempt_resources holds what each attempt was granted and measured.
    r#"
    ALTER TABLE jobs ADD COLUMN max_parallel_auto INTEGER NOT NULL DEFAULT 0;
    ALTER TABLE jobs ADD COLUMN memory_bytes INTEGER;
    ALTER TABLE jobs ADD COLUMN vram_bytes INTEGER;
    ALTER TABLE jobs ADD COLUMN cpu_millis INTEGER;
    ALTER TABLE jobs ADD COLUMN stall_timeout_ms INTEGER;
    ALTER TABLE jobs ADD COLUMN command_key TEXT;
    ALTER TABLE jobs ADD COLUMN similar_key TEXT;
    ALTER TABLE jobs ADD COLUMN oom_requeues INTEGER NOT NULL DEFAULT 0;
    CREATE INDEX jobs_command_key ON jobs(command_key) WHERE command_key IS NOT NULL;
    CREATE INDEX jobs_similar_key ON jobs(similar_key) WHERE similar_key IS NOT NULL;
    CREATE INDEX jobs_name ON jobs(name);
    CREATE TABLE attempt_resources (
        attempt_id INTEGER PRIMARY KEY REFERENCES attempts(id),
        job_id INTEGER NOT NULL REFERENCES jobs(id),
        forecast TEXT,
        cpus TEXT,
        scope_unit TEXT,
        usage TEXT,
        oom TEXT,
        -- Learnable: measured from a scope with nothing escaping unseen,
        -- and the run got far enough to show its peak.
        resident_peak INTEGER,
        vram_peak INTEGER,
        cpu_peak_millis INTEGER,
        cpu_granted_millis INTEGER,
        cpu_saturated INTEGER,
        wall_ms INTEGER,
        finished_at INTEGER
    );
    CREATE INDEX attempt_resources_job ON attempt_resources(job_id, finished_at);
    "#,
];

/// Indexes on data every schema already holds. Created at open rather than
/// by a migration: an older daemon maintains an index it doesn't know, so
/// adding one here leaves a rollback possible.
const INDEXES: &str = "\
    CREATE INDEX IF NOT EXISTS jobs_parent
        ON jobs(CAST(json_extract(env, '$.MLQ_PARENT_JOB') AS INTEGER))
     WHERE CAST(json_extract(env, '$.MLQ_PARENT_JOB') AS INTEGER) IS NOT NULL;";

/// `Connection::query_row` through the statement cache. The daemon polls the
/// same handful of single-row lookups many times a second.
fn query_row_cached<T, P, F>(conn: &Connection, sql: &str, params: P, f: F) -> rusqlite::Result<T>
where
    P: rusqlite::Params,
    F: FnOnce(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
{
    conn.prepare_cached(sql)?.query_row(params, f)
}

pub fn open(path: &Path) -> Result<Connection> {
    let conn =
        Connection::open(path).with_context(|| format!("opening database {}", path.display()))?;
    configure(&conn)?;
    migrate(&conn)?;
    Ok(conn)
}

pub fn open_in_memory() -> Result<Connection> {
    let conn = Connection::open_in_memory()?;
    configure(&conn)?;
    migrate(&conn)?;
    Ok(conn)
}

fn configure(conn: &Connection) -> Result<()> {
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    conn.pragma_update(None, "foreign_keys", "ON")?;
    conn.busy_timeout(std::time::Duration::from_secs(10))?;
    // The coordinator reuses one connection for its whole life; keep every
    // static statement of a pass compiled instead of reparsing it each tick.
    conn.set_prepared_statement_cache_capacity(64);
    Ok(())
}

pub fn migrate(conn: &Connection) -> Result<()> {
    let current: i64 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    // A newer schema can hold states this binary cannot parse.
    ensure!(
        current <= MIGRATIONS.len() as i64,
        "database schema version {current} is newer than this mlqd supports ({}); \
         run the newer mlqd",
        MIGRATIONS.len()
    );
    for (idx, migration) in MIGRATIONS.iter().enumerate() {
        let version = idx as i64 + 1;
        if version <= current {
            continue;
        }
        conn.execute_batch(&format!(
            "BEGIN IMMEDIATE;\n{migration}\nPRAGMA user_version = {version};\nCOMMIT;"
        ))
        .with_context(|| format!("applying migration {version}"))?;
    }
    conn.execute_batch(INDEXES).context("creating indexes")?;
    Ok(())
}

#[derive(Debug, Clone)]
pub struct JobRow {
    pub id: JobId,
    pub name: String,
    pub state: JobState,
    pub cwd: String,
    pub context: Option<crate::job_context::JobContext>,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub max_parallel_runs: u32,
    pub priority: i64,
    pub max_attempts: i64,
    pub retry_delay_ms: i64,
    pub time_limit_ms: Option<i64>,
    /// When `time_limit_ms` was last changed after submission. Null means the
    /// submitted value is still in force.
    pub time_limit_set_at: Option<i64>,
    pub retry_not_before: Option<i64>,
    pub ready_seq: Option<i64>,
    pub attempt_count: i64,
    pub yield_policy: Option<YieldPolicy>,
    /// Attempts that ended by yielding (derived). They do not count toward
    /// `max_attempts`.
    pub yield_count: i64,
    pub state_reason: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    pub finished_at: Option<i64>,
    /// `max_parallel_runs` is the daemon's choice, not the submitter's.
    pub max_parallel_auto: bool,
    pub declared: Declared,
    pub oom_requeues: i64,
}

#[derive(Debug, Clone)]
pub struct DependencyRow {
    pub parent_id: JobId,
    pub child_id: JobId,
    pub condition: DependencyCondition,
    pub parent_state: JobState,
    pub resolution: Option<DependencyResolution>,
    pub parent_outcome: Option<JobState>,
    pub resolved_at: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct AttemptRow {
    pub id: AttemptId,
    pub job_id: JobId,
    pub number: i64,
    pub state: AttemptState,
    pub launch_token: String,
    pub max_parallel_runs: u32,
    pub runner_pid: Option<i32>,
    pub runner_start_time: Option<i64>,
    pub runner_boot_id: Option<String>,
    pub cmd_pid: Option<i32>,
    pub cmd_pgid: Option<i32>,
    pub cmd_start_time: Option<i64>,
    pub command_started_at: Option<i64>,
    pub exit_code: Option<i32>,
    pub term_signal: Option<i32>,
    pub cancel_requested: bool,
    pub cancel_force: bool,
    pub cancel_requested_at: Option<i64>,
    pub message: Option<String>,
    pub created_at: i64,
    pub authorized_at: Option<i64>,
    pub running_at: Option<i64>,
    pub finished_at: Option<i64>,
    pub timed_out_at: Option<i64>,
    pub yield_requested_at: Option<i64>,
    /// Requeue the job held, rather than queued, if the command yields.
    pub yield_hold: bool,
    pub yield_reason: Option<String>,
    /// When the runner committed to delivering the yield signal.
    pub yield_delivered_at: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct ReservationRow {
    pub id: i64,
    pub job_id: JobId,
    pub cutoff_seq: i64,
    pub semantics_version: i64,
    pub created_at: i64,
    pub initial_blockers: Vec<AttemptId>,
    pub consumed: BTreeSet<JobId>,
}

#[derive(Debug, Clone)]
pub struct EventRow {
    pub id: i64,
    pub timestamp: i64,
    pub job_id: Option<JobId>,
    pub job_name: Option<String>,
    pub attempt_id: Option<AttemptId>,
    pub attempt_number: Option<i64>,
    pub event_type: String,
}

const JOB_COLUMNS: &str = "id, name, state, cwd, args, env, max_parallel_runs, priority, \
     max_attempts, retry_delay_ms, time_limit_ms, time_limit_set_at, retry_not_before, ready_seq, \
     attempt_count, state_reason, created_at, updated_at, finished_at, context, yield_policy, \
     (SELECT COUNT(*) FROM attempts a WHERE a.job_id = jobs.id AND a.state = 'yielded'), \
     max_parallel_auto, memory_bytes, vram_bytes, cpu_millis, oom_requeues, stall_timeout_ms";

fn job_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<JobRow> {
    let state: String = row.get(2)?;
    let args: String = row.get(4)?;
    let env: String = row.get(5)?;
    Ok(JobRow {
        id: row.get(0)?,
        name: row.get(1)?,
        state: state.parse().expect("valid job state in database"),
        cwd: row.get(3)?,
        args: serde_json::from_str(&args).expect("valid args JSON in database"),
        env: serde_json::from_str(&env).expect("valid env JSON in database"),
        max_parallel_runs: row.get(6)?,
        priority: row.get(7)?,
        max_attempts: row.get(8)?,
        retry_delay_ms: row.get(9)?,
        time_limit_ms: row.get(10)?,
        time_limit_set_at: row.get(11)?,
        retry_not_before: row.get(12)?,
        ready_seq: row.get(13)?,
        attempt_count: row.get(14)?,
        state_reason: row.get(15)?,
        created_at: row.get(16)?,
        updated_at: row.get(17)?,
        finished_at: row.get(18)?,
        context: row.get::<_, Option<String>>(19)?.and_then(|encoded| {
            serde_json::from_str(&encoded).expect("valid context JSON in database")
        }),
        yield_policy: row.get::<_, Option<String>>(20)?.map(|encoded| {
            serde_json::from_str(&encoded).expect("valid yield policy JSON in database")
        }),
        yield_count: row.get(21)?,
        max_parallel_auto: row.get::<_, i64>(22)? != 0,
        declared: Declared {
            memory_bytes: row.get::<_, Option<i64>>(23)?.map(|v| v as u64),
            vram_bytes: row.get::<_, Option<i64>>(24)?.map(|v| v as u64),
            cpu_millis: row.get(25)?,
            stall_timeout_ms: row.get::<_, Option<i64>>(27)?.map(|v| v as u64),
        },
        oom_requeues: row.get(26)?,
    })
}

const ATTEMPT_COLUMNS: &str = "id, job_id, number, state, launch_token, max_parallel_runs, \
     runner_pid, runner_start_time, runner_boot_id, cmd_pid, cmd_pgid, cmd_start_time, \
     command_started_at, exit_code, term_signal, cancel_requested, cancel_force, \
     cancel_requested_at, message, created_at, authorized_at, running_at, finished_at, timed_out_at, \
     yield_requested_at, yield_hold, yield_reason, yield_delivered_at";

fn attempt_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<AttemptRow> {
    let state: String = row.get(3)?;
    Ok(AttemptRow {
        id: row.get(0)?,
        job_id: row.get(1)?,
        number: row.get(2)?,
        state: state.parse().expect("valid attempt state in database"),
        launch_token: row.get(4)?,
        max_parallel_runs: row.get(5)?,
        runner_pid: row.get(6)?,
        runner_start_time: row.get(7)?,
        runner_boot_id: row.get(8)?,
        cmd_pid: row.get(9)?,
        cmd_pgid: row.get(10)?,
        cmd_start_time: row.get(11)?,
        command_started_at: row.get(12)?,
        exit_code: row.get(13)?,
        term_signal: row.get(14)?,
        cancel_requested: row.get::<_, i64>(15)? != 0,
        cancel_force: row.get::<_, i64>(16)? != 0,
        cancel_requested_at: row.get(17)?,
        message: row.get(18)?,
        created_at: row.get(19)?,
        authorized_at: row.get(20)?,
        running_at: row.get(21)?,
        finished_at: row.get(22)?,
        timed_out_at: row.get(23)?,
        yield_requested_at: row.get(24)?,
        yield_hold: row.get::<_, i64>(25)? != 0,
        yield_reason: row.get(26)?,
        yield_delivered_at: row.get(27)?,
    })
}

// ---------------------------------------------------------------------------
// Jobs
// ---------------------------------------------------------------------------

/// Store a discovery result, including JSON null for directories outside Git.
pub fn set_job_context(
    conn: &Connection,
    job: JobId,
    context: Option<&crate::job_context::JobContext>,
) -> Result<()> {
    conn.execute(
        "UPDATE jobs SET context = ?1 WHERE id = ?2",
        params![serde_json::to_string(&context)?, job],
    )?;
    Ok(())
}

/// Upgrade legacy jobs once per cwd. Discovery happens before each short write,
/// never while a database transaction is open. Missing checkouts stay unknown.
pub fn backfill_job_context(conn: &Connection) -> Result<()> {
    let directories: Vec<String> = conn
        .prepare("SELECT DISTINCT cwd FROM jobs WHERE context IS NULL")?
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    for cwd in directories {
        let context = crate::job_context::discover(Path::new(&cwd));
        conn.execute(
            "UPDATE jobs SET context = ?1 WHERE cwd = ?2 AND context IS NULL",
            params![serde_json::to_string(&context)?, cwd],
        )?;
    }
    Ok(())
}

pub fn insert_job(conn: &Connection, params: &SubmitParams, now: i64) -> Result<JobId> {
    let keys = crate::resources::command_keys(&params.args, &params.cwd);
    conn.execute(
        "INSERT INTO jobs (name, state, cwd, args, env, max_parallel_runs, priority, \
         max_attempts, retry_delay_ms, time_limit_ms, yield_policy, attempt_count, created_at, \
         updated_at, max_parallel_auto, memory_bytes, vram_bytes, cpu_millis, command_key, \
         similar_key, stall_timeout_ms) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 0, ?12, ?12, ?13, ?14, ?15, ?16, \
         ?17, ?18, ?19)",
        params![
            params.name,
            JobState::Queued.as_str(),
            params.cwd,
            serde_json::to_string(&params.args)?,
            serde_json::to_string(&params.env)?,
            params.max_parallel_runs,
            params.priority,
            params.max_attempts,
            i64::try_from(params.retry_delay_ms)?,
            params.time_limit_ms.map(i64::try_from).transpose()?,
            params
                .yield_policy
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?,
            now,
            params.max_parallel_auto(),
            params.resources.memory_bytes.map(i64::try_from).transpose()?,
            params.resources.vram_bytes.map(i64::try_from).transpose()?,
            params.resources.cpu_millis,
            keys.0,
            keys.1,
            params.resources.stall_timeout_ms.map(i64::try_from).transpose()?,
        ],
    )?;
    let job_id = conn.last_insert_rowid();
    // A success condition is stricter than terminal, so duplicate declarations
    // collapse deterministically without weakening the prerequisite.
    let mut dependencies = BTreeMap::new();
    for dependency in &params.dependencies {
        dependencies
            .entry(dependency.job)
            .and_modify(|condition| {
                if dependency.condition == DependencyCondition::Succeeded {
                    *condition = DependencyCondition::Succeeded;
                }
            })
            .or_insert(dependency.condition);
    }
    let dependency_free = dependencies.is_empty();
    for (parent, condition) in dependencies {
        conn.execute(
            "INSERT INTO dependencies (parent_id, child_id, condition) VALUES (?1, ?2, ?3)",
            params![parent, job_id, condition.as_str()],
        )?;
    }
    if dependency_free {
        assign_next_ready_seq(conn, job_id, now)?;
    }
    Ok(job_id)
}

pub fn job_row(conn: &Connection, id: JobId) -> Result<Option<JobRow>> {
    Ok(query_row_cached(
        conn,
        &format!("SELECT {JOB_COLUMNS} FROM jobs WHERE id = ?1"),
        [id],
        job_from_row,
    )
    .optional()?)
}

/// Most recently submitted job (`MAX(id)`), if the queue is not empty.
pub fn latest_job_id(conn: &Connection) -> Result<Option<JobId>> {
    Ok(query_row_cached(
        conn,
        "SELECT MAX(id) FROM jobs",
        [],
        |row| row.get(0),
    )?)
}

/// Both halves seek the `jobs_finished` index; neither touches job history.
fn status_jobs_sql() -> String {
    format!(
        "SELECT {JOB_COLUMNS} FROM jobs WHERE id IN (
             SELECT id FROM jobs WHERE finished_at IS NULL
             UNION
             SELECT id FROM (
                 SELECT id FROM jobs WHERE finished_at IS NOT NULL
                 ORDER BY finished_at DESC, id DESC LIMIT ?1
             )
         ) ORDER BY id"
    )
}

/// Jobs shown by `status`: all non-terminal plus the most recent terminal.
pub fn status_jobs(conn: &Connection, recent_terminal: u32) -> Result<Vec<JobRow>> {
    let mut stmt = conn.prepare_cached(&status_jobs_sql())?;
    let rows = stmt.query_map([recent_terminal], job_from_row)?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

/// Compact summary of a job's latest attempt for status/list views.
#[derive(Debug, Clone, Default)]
pub struct AttemptSummary {
    pub state: String,
    pub started_at: Option<i64>,
    pub exit_code: Option<i32>,
    pub term_signal: Option<i32>,
    pub finished_at: Option<i64>,
}

/// Latest attempt's state, start timestamp, and terminal exit status, for
/// compact status/list views without loading full attempt histories.
pub fn latest_attempt_summary(conn: &Connection, job_id: JobId) -> Result<Option<AttemptSummary>> {
    let mut stmt = conn.prepare_cached(
        "SELECT state, COALESCE(command_started_at, running_at), exit_code, term_signal, finished_at
         FROM attempts WHERE job_id = ?1 ORDER BY number DESC LIMIT 1",
    )?;
    Ok(stmt
        .query_row([job_id], |row| {
            Ok(AttemptSummary {
                state: row.get(0)?,
                started_at: row.get(1)?,
                exit_code: row.get(2)?,
                term_signal: row.get(3)?,
                finished_at: row.get(4)?,
            })
        })
        .optional()?)
}

fn escape_like(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    out.push('%');
    // SQLite's built-in LOWER() is ASCII-only; fold ASCII to match it cleanly.
    for ch in text.to_ascii_lowercase().chars() {
        if matches!(ch, '%' | '_' | '\\') {
            out.push('\\');
        }
        out.push(ch);
    }
    out.push('%');
    out
}

/// The most rows one `list` returns.
pub const LIST_LIMIT_MAX: u32 = 500;
/// Rows `list` returns when the caller gives no limit.
pub const LIST_LIMIT_DEFAULT: u32 = 20;

/// The `list` filters other than state and age, as `AND` clauses with
/// anonymous placeholders, and their values in order.
fn list_filter_sql(params: &crate::protocol::ListParams) -> (String, Vec<rusqlite::types::Value>) {
    use rusqlite::types::Value;
    let mut sql = String::new();
    let mut values = Vec::new();
    if let Some(name) = params.name_contains.as_deref().filter(|s| !s.is_empty()) {
        sql.push_str(" AND LOWER(name) LIKE ? ESCAPE '\\'");
        values.push(Value::Text(escape_like(name)));
    }
    if let Some(cwd) = params.cwd_contains.as_deref().filter(|s| !s.is_empty()) {
        sql.push_str(
            " AND (LOWER(cwd) LIKE ? ESCAPE '\\' \
               OR LOWER(COALESCE(json_extract(context, '$.repository'), '')) LIKE ? ESCAPE '\\' \
               OR LOWER(COALESCE(json_extract(context, '$.worktree'), '')) LIKE ? ESCAPE '\\' \
               OR LOWER(COALESCE(json_extract(context, '$.subdirectory'), '')) LIKE ? ESCAPE '\\')",
        );
        values.extend(std::iter::repeat_n(Value::Text(escape_like(cwd)), 4));
    }
    if let Some(parent) = params.parent {
        // A subquery, so the walk of job history tests ids against the few
        // children instead of reading every job's environment.
        sql.push_str(
            " AND id IN (SELECT id FROM jobs INDEXED BY jobs_parent \
               WHERE CAST(json_extract(env, '$.MLQ_PARENT_JOB') AS INTEGER) = ?)",
        );
        values.push(Value::Integer(parent));
    }
    (sql, values)
}

/// One half of `list`: active jobs (`finished_at IS NULL`, newest first) or
/// finished ones (most recently finished first). Both walk `jobs_finished`,
/// which orders each half as listed, so a `LIMIT` stops early instead of
/// sorting job history; `states`, if any, are checked per row. Returns the
/// ids and, separately, how many rows match in all.
fn list_half(
    conn: &Connection,
    finished: bool,
    states: &[JobState],
    since: Option<i64>,
    filters: &(String, Vec<rusqlite::types::Value>),
    limit: u32,
) -> Result<(Vec<JobId>, u64)> {
    use rusqlite::types::Value;
    let since = since.filter(|_| finished);
    let (count_sql, page_sql) = list_half_sql(finished, states.len(), since.is_some(), &filters.0);
    let mut values: Vec<Value> = since.map(Value::Integer).into_iter().collect();
    values.extend(states.iter().map(|state| Value::Text(state.as_str().to_string())));
    values.extend(filters.1.iter().cloned());
    let total: i64 = conn
        .prepare_cached(&count_sql)?
        .query_row(rusqlite::params_from_iter(&values), |row| row.get(0))?;
    values.push(Value::Integer(i64::from(limit)));
    let mut stmt = conn.prepare_cached(&page_sql)?;
    let ids = stmt
        .query_map(rusqlite::params_from_iter(&values), |row| row.get(0))?
        .collect::<rusqlite::Result<Vec<JobId>>>()?;
    Ok((ids, total.max(0) as u64))
}

/// [`list_half`]'s count and page queries, with placeholders for the
/// cutoff (if `since`), then `states` states, then the filters'.
fn list_half_sql(finished: bool, states: usize, since: bool, filters: &str) -> (String, String) {
    let state_in = if states > 0 {
        format!(" AND state IN ({})", vec!["?"; states].join(", "))
    } else {
        String::new()
    };
    let mut sql = String::from(if finished {
        "FROM jobs INDEXED BY jobs_finished WHERE finished_at IS NOT NULL"
    } else {
        "FROM jobs INDEXED BY jobs_finished WHERE finished_at IS NULL"
    });
    if since {
        sql.push_str(" AND finished_at >= ?");
    }
    sql.push_str(&state_in);
    sql.push_str(filters);
    let order = if finished { "finished_at DESC, id DESC" } else { "id DESC" };
    let page = format!("SELECT id {sql} ORDER BY {order} LIMIT ?");
    // States of one half imply `finished_at`, so without a cutoff the count
    // walks the covering `jobs_state` index instead of every row: 1 ms
    // against 50 over 40k jobs of history.
    let count = if states > 0 && !since {
        format!("SELECT COUNT(*) FROM jobs INDEXED BY jobs_state WHERE 1{state_in}{filters}")
    } else {
        format!("SELECT COUNT(*) {sql}")
    };
    (count, page)
}

/// Query jobs across active and historical rows with optional filters:
/// active jobs first, newest first, then finished ones, most recently
/// finished first. An empty `states` matches every state; `since_ms`
/// limits only finished jobs, as active ones are current by definition.
/// Returns `(rows, total_matching)`.
pub fn list_jobs(
    conn: &Connection,
    params: &crate::protocol::ListParams,
    states: &[JobState],
    now: i64,
) -> Result<(Vec<JobRow>, u64)> {
    let limit = match params.limit {
        0 => LIST_LIMIT_DEFAULT,
        n => n.min(LIST_LIMIT_MAX),
    };
    let filters = list_filter_sql(params);
    let since = params.since_ms.map(|since| now.saturating_sub(since.max(0)));
    let (active_states, finished_states): (Vec<JobState>, Vec<JobState>) =
        states.iter().partition(|state| !state.is_terminal());
    let mut ids = Vec::new();
    let mut total = 0;
    for (finished, wanted) in [(false, active_states), (true, finished_states)] {
        // Asked for states of the other half only: skip this one.
        if !states.is_empty() && wanted.is_empty() {
            continue;
        }
        let room = limit.saturating_sub(ids.len() as u32);
        let (half, count) = list_half(conn, finished, &wanted, since, &filters, room)?;
        ids.extend(half);
        total += count;
    }
    Ok((jobs_by_ids(conn, &ids)?, total))
}

/// Rows for `ids`, in that order; ids with no row are skipped.
fn jobs_by_ids(conn: &Connection, ids: &[JobId]) -> Result<Vec<JobRow>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let placeholders = vec!["?"; ids.len()].join(", ");
    let mut stmt = conn.prepare(&format!("SELECT {JOB_COLUMNS} FROM jobs WHERE id IN ({placeholders})"))?;
    let mut rows: HashMap<JobId, JobRow> = stmt
        .query_map(rusqlite::params_from_iter(ids), job_from_row)?
        .map(|row| row.map(|row| (row.id, row)))
        .collect::<rusqlite::Result<_>>()?;
    Ok(ids.iter().filter_map(|id| rows.remove(id)).collect())
}

pub fn update_job_state(
    conn: &Connection,
    id: JobId,
    state: JobState,
    reason: Option<&str>,
    now: i64,
) -> Result<()> {
    // Entering a terminal state stamps finished_at; leaving one (retry)
    // clears it.
    let finished_at = state.is_terminal().then_some(now);
    conn.execute(
        "UPDATE jobs SET state = ?2, state_reason = ?3, updated_at = ?4, finished_at = ?5 \
         WHERE id = ?1",
        params![id, state.as_str(), reason, now, finished_at],
    )?;
    Ok(())
}

pub fn set_job_retry_not_before(
    conn: &Connection,
    id: JobId,
    at: Option<i64>,
    now: i64,
) -> Result<()> {
    conn.execute(
        "UPDATE jobs SET retry_not_before = ?2, updated_at = ?3 WHERE id = ?1",
        params![id, at, now],
    )?;
    Ok(())
}

pub fn clear_job_readiness(conn: &Connection, id: JobId, now: i64) -> Result<()> {
    conn.execute(
        "UPDATE jobs SET ready_seq = NULL, updated_at = ?2 WHERE id = ?1",
        params![id, now],
    )?;
    Ok(())
}

pub fn set_job_max_parallel_runs(conn: &Connection, id: JobId, value: u32, now: i64) -> Result<()> {
    conn.execute(
        "UPDATE jobs SET max_parallel_runs = ?2, updated_at = ?3 WHERE id = ?1",
        params![id, value, now],
    )?;
    Ok(())
}

pub fn set_job_max_parallel_auto(conn: &Connection, id: JobId, auto: bool, now: i64) -> Result<()> {
    conn.execute(
        "UPDATE jobs SET max_parallel_auto = ?2, updated_at = ?3 WHERE id = ?1",
        params![id, auto, now],
    )?;
    Ok(())
}

/// Apply a declaration change: `None` keeps a field, `Some(0)` clears it.
pub fn set_job_resources(conn: &Connection, id: JobId, change: &Declared, now: i64) -> Result<()> {
    let job = job_row(conn, id)?.context("job exists")?;
    let merge = |old: Option<u64>, new: Option<u64>| match new {
        None => old,
        Some(0) => None,
        Some(value) => Some(value),
    };
    let memory = merge(job.declared.memory_bytes, change.memory_bytes);
    // 0 declares no VRAM; only the clear sentinel removes the declaration.
    let vram = match change.vram_bytes {
        None => job.declared.vram_bytes,
        Some(crate::resources::VRAM_CLEAR) => None,
        Some(value) => Some(value),
    };
    let cpus = merge(
        job.declared.cpu_millis.map(u64::from),
        change.cpu_millis.map(u64::from),
    );
    let stall = merge(job.declared.stall_timeout_ms, change.stall_timeout_ms);
    conn.execute(
        "UPDATE jobs SET memory_bytes = ?2, vram_bytes = ?3, cpu_millis = ?4, updated_at = ?5, \
         stall_timeout_ms = ?6 WHERE id = ?1",
        params![
            id,
            memory.map(i64::try_from).transpose()?,
            vram.map(i64::try_from).transpose()?,
            cpus,
            now,
            stall.map(i64::try_from).transpose()?,
        ],
    )?;
    Ok(())
}

pub fn increment_oom_requeues(conn: &Connection, id: JobId, now: i64) -> Result<i64> {
    conn.execute(
        "UPDATE jobs SET oom_requeues = oom_requeues + 1, updated_at = ?2 WHERE id = ?1",
        params![id, now],
    )?;
    Ok(query_row_cached(
        conn,
        "SELECT oom_requeues FROM jobs WHERE id = ?1",
        [id],
        |row| row.get(0),
    )?)
}

/// What an attempt was granted, and once it finished, what it measured.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AttemptResourcesRow {
    pub forecast: Option<Forecast>,
    pub cpus: Option<String>,
    pub scope_unit: Option<String>,
    pub usage: Option<Usage>,
    pub oom: Option<OomKind>,
    pub vram_peak: Option<u64>,
}

pub fn insert_attempt_resources(
    conn: &Connection,
    attempt: AttemptId,
    job: JobId,
    forecast: &Forecast,
    cpus: Option<&str>,
    scope_unit: Option<&str>,
) -> Result<()> {
    conn.execute(
        "INSERT INTO attempt_resources (attempt_id, job_id, forecast, cpus, scope_unit) \
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![
            attempt,
            job,
            serde_json::to_string(forecast)?,
            cpus,
            scope_unit
        ],
    )?;
    Ok(())
}

/// Replace a live attempt's charge: what admission holds for it. Its scope
/// limits and cpuset are unchanged.
pub fn set_attempt_forecast(conn: &Connection, attempt: AttemptId, forecast: &Forecast) -> Result<()> {
    conn.execute(
        "UPDATE attempt_resources SET forecast = ?2 WHERE attempt_id = ?1",
        params![attempt, serde_json::to_string(forecast)?],
    )?;
    Ok(())
}

pub fn attempt_resources(conn: &Connection, attempt: AttemptId) -> Result<Option<AttemptResourcesRow>> {
    Ok(query_row_cached(
        conn,
        "SELECT forecast, cpus, scope_unit, usage, oom, vram_peak FROM attempt_resources \
         WHERE attempt_id = ?1",
        [attempt],
        |row| {
            let json = |i: usize| -> rusqlite::Result<Option<String>> { row.get(i) };
            Ok(AttemptResourcesRow {
                forecast: json(0)?.and_then(|text| serde_json::from_str(&text).ok()),
                cpus: row.get(1)?,
                scope_unit: row.get(2)?,
                usage: json(3)?.and_then(|text| serde_json::from_str(&text).ok()),
                oom: json(4)?.and_then(|text| serde_json::from_str(&format!("\"{text}\"")).ok()),
                vram_peak: row.get::<_, Option<i64>>(5)?.map(|bytes| bytes.max(0) as u64),
            })
        },
    )
    .optional()?)
}

/// Record what a finished attempt measured. `learnable` says whether its
/// peaks may teach the next forecast: the run was measured from its own
/// scope and lasted long enough, or was killed for memory, so the peak
/// means something.
#[allow(clippy::too_many_arguments)]
pub fn set_attempt_usage(
    conn: &Connection,
    attempt: AttemptId,
    job: JobId,
    usage: &Usage,
    vram_peak: Option<u64>,
    oom: Option<OomKind>,
    learnable: bool,
    succeeded: bool,
    now: i64,
) -> Result<()> {
    let oom = oom.map(|kind| {
        serde_json::to_value(kind)
            .ok()
            .and_then(|value| value.as_str().map(str::to_string))
            .unwrap_or_default()
    });
    conn.execute(
        "INSERT INTO attempt_resources (attempt_id, job_id) VALUES (?1, ?2) \
         ON CONFLICT(attempt_id) DO NOTHING",
        params![attempt, job],
    )?;
    // Waiting for a CPU on a cpuset another attempt shared says nothing
    // about the grant: the neighbour took it. Such a run keeps its grant,
    // neither doubled as starved nor shrunk to the peak it was squeezed to.
    let contended = usage.cpu_starved() && cpus_shared(conn, attempt, now)?;
    let starved = usage.cpu_starved() && !contended;
    let cpu_peak = if contended {
        usage.cpu_peak_millis.max(usage.cpu_granted_millis)
    } else {
        usage.cpu_peak_millis
    };
    conn.execute(
        "UPDATE attempt_resources SET usage = ?2, oom = ?3, resident_peak = ?4, vram_peak = ?5, \
         cpu_peak_millis = ?6, cpu_granted_millis = ?7, cpu_saturated = ?8, wall_ms = ?9, \
         finished_at = ?10 WHERE attempt_id = ?1",
        params![
            attempt,
            serde_json::to_string(usage)?,
            oom,
            learnable.then(|| i64::try_from(usage.resident_peak).unwrap_or(i64::MAX)),
            vram_peak.filter(|_| learnable).map(|v| i64::try_from(v).unwrap_or(i64::MAX)),
            learnable.then_some(cpu_peak),
            usage.cpu_granted_millis,
            starved,
            // Only a finished run says how long the command takes: a cancel
            // at 20 minutes would let a 10-hour job backfill as a short one.
            succeeded.then(|| i64::try_from(usage.wall_ms).unwrap_or(i64::MAX)),
            now
        ],
    )?;
    Ok(())
}

/// The env variable naming the running job that submitted this one and
/// waits on it. Kept in the persisted environment, so the child sees it and
/// no schema change is needed.
pub const PARENT_ENV: &str = "MLQ_PARENT_JOB";

/// Every live (queued, starting or running) child, with its parent.
pub fn live_children(conn: &Connection) -> Result<Vec<LiveChild>> {
    let mut stmt = conn.prepare_cached(
        "SELECT id, CAST(json_extract(env, '$.MLQ_PARENT_JOB') AS INTEGER), state FROM jobs \
         WHERE state IN ('queued','starting','running') \
           AND json_extract(env, '$.MLQ_PARENT_JOB') IS NOT NULL",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok(LiveChild {
            job: row.get(0)?,
            parent: row.get(1)?,
            queued: row.get::<_, String>(2)? == JobState::Queued.as_str(),
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

/// A job submitted from inside another, not yet finished.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LiveChild {
    pub job: JobId,
    pub parent: JobId,
    /// Still queued; otherwise starting or running.
    pub queued: bool,
}

/// Every `show` and mutation reply runs this. The expression must stay the
/// one `jobs_parent` indexes: without the index it reads every job ever
/// submitted, environment included.
const CHILDREN_OF: &str = "\
    SELECT id FROM jobs INDEXED BY jobs_parent
     WHERE CAST(json_extract(env, '$.MLQ_PARENT_JOB') AS INTEGER) = ?1
     ORDER BY id";

/// The children of `parent`, oldest first.
pub fn children_of(conn: &Connection, parent: JobId) -> Result<Vec<JobId>> {
    let mut stmt = conn.prepare_cached(CHILDREN_OF)?;
    let rows = stmt.query_map([parent], |row| row.get::<_, JobId>(0))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

/// Recompute every job's similar key under the current masking, so runs
/// recorded before a masking change still teach their successors. Exact
/// keys never change. Returns how many changed.
pub fn rekey_similar(conn: &mut Connection) -> Result<usize> {
    let tx = conn.transaction()?;
    let rows: Vec<(JobId, String, String, Option<String>)> = {
        let mut stmt = tx.prepare("SELECT id, args, cwd, similar_key FROM jobs")?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)))?;
        rows.collect::<rusqlite::Result<_>>()?
    };
    let mut changed = 0;
    {
        let mut update = tx.prepare("UPDATE jobs SET similar_key = ?2 WHERE id = ?1")?;
        for (id, args, cwd, stored) in rows {
            let Ok(args) = serde_json::from_str::<Vec<String>>(&args) else {
                continue;
            };
            let (_, similar) = crate::resources::command_keys(&args, &cwd);
            if stored.as_deref() != Some(similar.as_str()) {
                update.execute(params![id, similar])?;
                changed += 1;
            }
        }
    }
    tx.commit()?;
    Ok(changed)
}

/// How much of a run's cpuset-time another attempt must have shared for
/// its waits to be put down to neighbours rather than its own grant. With
/// grants overcommitted, cpusets overlap most of the time somewhere; one
/// neighbour on one CPU for a minute cannot explain a run that waited on
/// all of them throughout.
const SHARED_PERCENT: u128 = 50;

/// Whether other attempts shared at least [`SHARED_PERCENT`] of this
/// one's cpuset-time (CPUs in common, times how long both ran), up to `now`.
fn cpus_shared(conn: &Connection, attempt: AttemptId, now: i64) -> Result<bool> {
    let own: Option<(Option<String>, Option<i64>)> = conn
        .query_row(
            "SELECT r.cpus, a.command_started_at FROM attempt_resources r \
             JOIN attempts a ON a.id = r.attempt_id WHERE r.attempt_id = ?1",
            [attempt],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((Some(cpus), Some(started))) = own else {
        return Ok(false);
    };
    let Some(own) = crate::process::cgroup::parse_cpu_list(&cpus) else {
        return Ok(false);
    };
    let own: BTreeSet<u32> = own.into_iter().collect();
    let capacity = own.len() as u128 * u128::try_from(now.saturating_sub(started)).unwrap_or(0);
    if capacity == 0 {
        return Ok(false);
    }
    let mut stmt = conn.prepare_cached(
        "SELECT r.cpus, a.command_started_at, MIN(COALESCE(a.finished_at, ?2), ?2) \
         FROM attempt_resources r JOIN attempts a ON a.id = r.attempt_id \
         WHERE r.attempt_id != ?1 AND r.cpus IS NOT NULL AND a.command_started_at IS NOT NULL \
           AND a.command_started_at < ?2 AND COALESCE(a.finished_at, ?2) > ?3",
    )?;
    let others = stmt.query_map(params![attempt, now, started], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?))
    })?;
    let mut shared: u128 = 0;
    for other in others {
        let (cpus, from, to) = other?;
        let common = crate::process::cgroup::parse_cpu_list(&cpus)
            .map_or(0, |cpus| cpus.iter().filter(|cpu| own.contains(cpu)).count());
        let overlap = to.min(now).saturating_sub(from.max(started)).max(0);
        shared += common as u128 * u128::try_from(overlap).unwrap_or(0);
    }
    Ok(shared * 100 >= capacity * SHARED_PERCENT)
}

/// Forget samples the learning rule refuses (see `admission::learnable`
/// in the daemon) that an older daemon stored: cancels, and stall kills
/// and mostly idle runs that did not run out of memory or touch the GPU.
/// Wrapper waiters cancelled before controlled admission had taught their
/// commands ~40 MB, no VRAM and a tenth of a CPU. Idempotent, and run at
/// every start rather than as a migration, so the schema (and a rollback
/// to the previous daemon) is unchanged. Returns the rows forgotten.
pub fn forget_unlearnable(conn: &Connection) -> Result<usize> {
    Ok(conn.execute(
        "UPDATE attempt_resources AS r \
            SET resident_peak = NULL, vram_peak = NULL, cpu_peak_millis = NULL \
          WHERE r.resident_peak IS NOT NULL \
            AND (EXISTS (SELECT 1 FROM attempts a \
                          WHERE a.id = r.attempt_id AND a.state = 'cancelled') \
                 OR (r.oom IS NULL \
                     AND (EXISTS (SELECT 1 FROM attempts a \
                                   WHERE a.id = r.attempt_id AND a.state = 'failed' \
                                     AND a.message LIKE 'stalled:%') \
                          OR (COALESCE(r.vram_peak, 0) = 0 AND r.usage IS NOT NULL \
                              AND json_extract(r.usage, '$.cpuUsageUsec') \
                                  < ?1 * json_extract(r.usage, '$.wallMs')))))",
        [crate::resources::IDLE_MILLIS as i64],
    )?)
}

/// The newest learnable samples of jobs matching `key` on `column`
/// (`command_key`, `similar_key` or `name`), newest first.
pub fn resource_history(
    conn: &Connection,
    column: HistoryKey,
    key: &str,
    limit: u32,
) -> Result<Vec<Sample>> {
    let column = match column {
        HistoryKey::Exact => "command_key",
        HistoryKey::Similar => "similar_key",
        HistoryKey::Name => "name",
    };
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT r.resident_peak, r.vram_peak, r.cpu_peak_millis, r.cpu_granted_millis, \
         r.cpu_saturated, r.wall_ms, a.state = 'succeeded', \
         a.state = 'succeeded' OR r.oom = 'own_cap', r.oom IN ('external', 'cuda'), \
         json_extract(r.usage, '$.cpuWaitUsec') IS NOT NULL, \
         json_extract(r.usage, '$.rampPeak') \
         FROM attempt_resources r JOIN jobs j ON j.id = r.job_id \
         JOIN attempts a ON a.id = r.attempt_id \
         WHERE j.{column} = ?1 AND r.resident_peak IS NOT NULL \
         ORDER BY r.finished_at DESC LIMIT ?2"
    ))?;
    let rows = stmt.query_map(params![key, limit], |row| {
        Ok(Sample {
            resident_peak: row.get::<_, i64>(0)? as u64,
            vram_peak: row.get::<_, Option<i64>>(1)?.map(|v| v as u64),
            cpu_peak_millis: row.get::<_, Option<u32>>(2)?.unwrap_or(0),
            cpu_granted_millis: row.get::<_, Option<u32>>(3)?.unwrap_or(0),
            saturated: row.get::<_, Option<bool>>(4)?.unwrap_or(false),
            wall_ms: row.get::<_, Option<i64>>(5)?.unwrap_or(0) as u64,
            succeeded: row.get::<_, Option<bool>>(6)?.unwrap_or(false),
            confirms: row.get::<_, Option<bool>>(7)?.unwrap_or(false),
            bound: row.get::<_, Option<bool>>(8)?.unwrap_or(false),
            wait_measured: row.get::<_, Option<bool>>(9)?.unwrap_or(false),
            ramp_peak: row.get::<_, Option<i64>>(10)?.map(|peak| peak as u64),
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoryKey {
    Exact,
    Similar,
    Name,
}

/// The cpusets of attempts holding a lease, for allocating the next one.
pub fn active_cpusets(conn: &Connection) -> Result<Vec<String>> {
    let mut stmt = conn.prepare_cached(
        "SELECT r.cpus FROM attempt_resources r JOIN run_leases l ON l.attempt_id = r.attempt_id \
         WHERE l.released_at IS NULL AND r.cpus IS NOT NULL",
    )?;
    let rows = stmt.query_map([], |row| row.get(0))?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

pub fn set_job_priority(conn: &Connection, id: JobId, value: i64, now: i64) -> Result<()> {
    conn.execute(
        "UPDATE jobs SET priority = ?2, updated_at = ?3 WHERE id = ?1",
        params![id, value, now],
    )?;
    Ok(())
}

/// Replace the job's per-attempt wall-clock limit. `None` clears it. The
/// caller applies the same value to a live runner outside this transaction.
pub fn set_job_time_limit(
    conn: &Connection,
    id: JobId,
    value: Option<i64>,
    now: i64,
) -> Result<()> {
    if let Some(value) = value {
        ensure!(value > 0, "timeLimitMs must be a positive integer");
    }
    conn.execute(
        "UPDATE jobs SET time_limit_ms = ?2, time_limit_set_at = ?3, updated_at = ?3 WHERE id = ?1",
        params![id, value, now],
    )?;
    Ok(())
}

/// Change the declaration copied into a live attempt and its active lease.
/// The caller must run this inside the same transaction as the corresponding
/// job-row update. Lowering a limit may leave the active set temporarily
/// oversubscribed relative to the new declaration; that is intentional
/// (no preemption)—admission will refuse new starts until the set drains.
pub fn set_active_attempt_max_parallel_runs(
    conn: &Connection,
    attempt: AttemptId,
    value: u32,
) -> Result<()> {
    ensure!(value > 0, "maxParallelRuns must be positive");
    let mutable: bool = query_row_cached(
        conn,
        "SELECT EXISTS (
             SELECT 1 FROM attempts a
             JOIN run_leases l ON l.attempt_id = a.id
             WHERE a.id = ?1
               AND a.state IN ('prepared','authorized','running','orphaned','quarantined')
               AND l.released_at IS NULL
         )",
        [attempt],
        |row| row.get(0),
    )?;
    ensure!(
        mutable,
        "attempt {attempt} is not live with an active run lease"
    );

    let updated_attempts = conn.execute(
        "UPDATE attempts SET max_parallel_runs = ?2 WHERE id = ?1 \
         AND state IN ('prepared','authorized','running','orphaned','quarantined')",
        params![attempt, value],
    )?;
    debug_assert_eq!(updated_attempts, 1);

    let updated_leases = conn.execute(
        "UPDATE run_leases SET max_parallel_runs = ?2 \
         WHERE attempt_id = ?1 AND released_at IS NULL",
        params![attempt, value],
    )?;
    debug_assert_eq!(updated_leases, 1);
    Ok(())
}

pub fn max_job_seq(conn: &Connection) -> Result<i64> {
    // sqlite_sequence records the highest id ever allocated, so a future
    // retention cleanup deleting the newest rows can never lower the frozen
    // backfill cutoff. The row is absent until the first job is inserted.
    Ok(query_row_cached(
        conn,
        "SELECT seq FROM sqlite_sequence WHERE name = 'jobs'",
        [],
        |row| row.get(0),
    )
    .optional()?
    .unwrap_or(0))
}

pub fn max_ready_seq(conn: &Connection) -> Result<i64> {
    Ok(query_row_cached(
        conn,
        "SELECT value FROM scheduler_ready_sequence WHERE singleton = 1",
        [],
        |row| row.get(0),
    )?)
}

fn assign_next_ready_seq(conn: &Connection, job: JobId, now: i64) -> Result<i64> {
    conn.execute(
        "UPDATE scheduler_ready_sequence SET value = value + 1 WHERE singleton = 1",
        [],
    )?;
    let seq = max_ready_seq(conn)?;
    conn.execute(
        "UPDATE jobs SET ready_seq = ?2, updated_at = ?3 WHERE id = ?1 AND ready_seq IS NULL",
        params![job, seq, now],
    )?;
    Ok(seq)
}

pub fn count_jobs_in_state(conn: &Connection, state: JobState) -> Result<u32> {
    Ok(query_row_cached(
        conn,
        "SELECT COUNT(*) FROM jobs WHERE state = ?1",
        [state.as_str()],
        |row| row.get(0),
    )?)
}

pub fn bounded_job_names_in_state(
    conn: &Connection,
    state: JobState,
    name_chars: u32,
    limit: u32,
) -> Result<Vec<(JobId, String)>> {
    let mut stmt = conn.prepare_cached(
        "SELECT id, substr(name, 1, ?2) FROM jobs WHERE state = ?1 ORDER BY id LIMIT ?3",
    )?;
    let rows = stmt.query_map(params![state.as_str(), name_chars, limit], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

// ---------------------------------------------------------------------------
// Dependencies and readiness
// ---------------------------------------------------------------------------

pub fn dependencies_of(conn: &Connection, child: JobId) -> Result<Vec<DependencyRow>> {
    let mut stmt = conn.prepare_cached(
        "SELECT d.parent_id, d.child_id, d.condition, p.state, d.resolution,
                d.parent_outcome, d.resolved_at
           FROM dependencies d JOIN jobs p ON p.id = d.parent_id
          WHERE d.child_id = ?1 ORDER BY d.parent_id",
    )?;
    let rows = stmt.query_map([child], |row| {
        let condition: String = row.get(2)?;
        let parent_state: String = row.get(3)?;
        let resolution: Option<String> = row.get(4)?;
        let parent_outcome: Option<String> = row.get(5)?;
        Ok(DependencyRow {
            parent_id: row.get(0)?,
            child_id: row.get(1)?,
            condition: condition
                .parse()
                .expect("valid dependency condition in database"),
            parent_state: parent_state
                .parse()
                .expect("valid parent state in database"),
            resolution: resolution.map(|value| {
                value
                    .parse()
                    .expect("valid dependency resolution in database")
            }),
            parent_outcome: parent_outcome
                .map(|value| value.parse().expect("valid parent outcome in database")),
            resolved_at: row.get(6)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

pub fn unresolved_dependency_parents(conn: &Connection, child: JobId) -> Result<Vec<JobId>> {
    let mut stmt = conn.prepare_cached(
        "SELECT parent_id FROM dependencies
          WHERE child_id = ?1 AND resolution IS NULL ORDER BY parent_id",
    )?;
    let rows = stmt.query_map([child], |row| row.get(0))?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

/// CROSS JOIN pins the loop order: drive from the partial index of unresolved
/// edges (normally empty) and look parents up by key. Left to choose, the
/// planner walks every terminal job in history on every pass.
const UNRESOLVED_EDGES_OF_TERMINAL_PARENTS: &str = "\
    SELECT d.parent_id, d.child_id, d.condition, p.state
      FROM dependencies d
     CROSS JOIN jobs p ON p.id = d.parent_id
     WHERE d.resolution IS NULL
       AND p.state IN ('succeeded','failed','cancelled','lost','skipped')
     ORDER BY d.parent_id, d.child_id";

/// Latch terminal parent outcomes, cascade impossible success requirements,
/// and assign FIFO positions to jobs that have become runnable. Resolved
/// edges never reopen, including when a parent is manually retried later.
pub fn advance_dependency_graph(conn: &Connection, now: i64) -> Result<()> {
    loop {
        let unresolved = {
            let mut stmt = conn.prepare_cached(UNRESOLVED_EDGES_OF_TERMINAL_PARENTS)?;
            let rows = stmt.query_map([], |row| {
                let condition: String = row.get(2)?;
                let outcome: String = row.get(3)?;
                Ok((
                    row.get::<_, JobId>(0)?,
                    row.get::<_, JobId>(1)?,
                    condition
                        .parse::<DependencyCondition>()
                        .expect("valid dependency condition in database"),
                    outcome
                        .parse::<JobState>()
                        .expect("valid job state in database"),
                ))
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()?
        };
        for (parent, child, condition, outcome) in unresolved {
            let resolution =
                if condition == DependencyCondition::Terminal || outcome == JobState::Succeeded {
                    DependencyResolution::Satisfied
                } else {
                    DependencyResolution::Violated
                };
            conn.execute(
                "UPDATE dependencies
                    SET resolution = ?3, parent_outcome = ?4, resolved_at = ?5
                  WHERE parent_id = ?1 AND child_id = ?2 AND resolution IS NULL",
                params![parent, child, resolution.as_str(), outcome.as_str(), now],
            )?;
        }

        let violated = {
            let mut stmt = conn.prepare_cached(
                "SELECT d.child_id, d.parent_id
                   FROM dependencies d
                   JOIN jobs child ON child.id = d.child_id
                  WHERE d.resolution = 'violated'
                    AND child.state IN ('queued','held')
                  ORDER BY d.child_id, d.parent_id",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get::<_, JobId>(0)?, row.get::<_, JobId>(1)?))
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()?
        };
        if violated.is_empty() {
            break;
        }
        let mut by_child: BTreeMap<JobId, Vec<JobId>> = BTreeMap::new();
        for (child, parent) in violated {
            by_child.entry(child).or_default().push(parent);
        }
        for (child, parents) in by_child {
            let reason = format!("prerequisite jobs {parents:?} did not satisfy required outcomes");
            update_job_state(conn, child, JobState::Skipped, Some(&reason), now)?;
            clear_job_readiness(conn, child, now)?;
            append_event(
                conn,
                Some(child),
                None,
                "job_skipped",
                "daemon",
                Some(&serde_json::json!({ "failedPrerequisites": parents }).to_string()),
            )?;
        }
    }

    let ready = {
        let mut stmt = conn.prepare_cached(
            "SELECT j.id FROM jobs j
              WHERE j.state IN ('queued','held')
                AND j.ready_seq IS NULL
                AND (j.retry_not_before IS NULL OR j.retry_not_before <= ?1)
                AND NOT EXISTS (
                    SELECT 1 FROM dependencies d
                     WHERE d.child_id = j.id
                       AND (d.resolution IS NULL OR d.resolution = 'violated')
                )
              ORDER BY j.id",
        )?;
        let rows = stmt.query_map([now], |row| row.get::<_, JobId>(0))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()?
    };
    for job in ready {
        let ready_seq = assign_next_ready_seq(conn, job, now)?;
        append_event(
            conn,
            Some(job),
            None,
            "job_ready",
            "daemon",
            Some(&serde_json::json!({ "readySequence": ready_seq }).to_string()),
        )?;
    }
    Ok(())
}

/// Priority/FIFO-ordered jobs eligible for admission right now.
pub fn eligible_candidates(conn: &Connection, now: i64) -> Result<Vec<Candidate>> {
    eligible_candidates_with(conn, now, false)
}

/// [`eligible_candidates`], with `auto_unbounded` lifting the count cap of
/// jobs whose `maxParallelRuns` is the daemon's choice (controlled
/// admission).
pub fn eligible_candidates_with(
    conn: &Connection,
    now: i64,
    auto_unbounded: bool,
) -> Result<Vec<Candidate>> {
    let mut stmt = conn.prepare_cached(
        "SELECT j.id, j.ready_seq, \
         CASE WHEN ?2 AND j.max_parallel_auto THEN 4294967295 ELSE j.max_parallel_runs END, \
         j.priority FROM jobs j
         WHERE j.state = 'queued'
           AND j.ready_seq IS NOT NULL
           AND (j.retry_not_before IS NULL OR j.retry_not_before <= ?1)
         ORDER BY j.priority DESC, j.ready_seq ASC",
    )?;
    let rows = stmt.query_map(params![now, auto_unbounded], |row| {
        Ok(Candidate {
            job_id: row.get(0)?,
            ready_seq: row.get(1)?,
            limit: row.get(2)?,
            priority: row.get(3)?,
            urgent: false,
        })
    })?;
    let mut eligible = rows.collect::<rusqlite::Result<Vec<Candidate>>>()?;
    mark_urgent(conn, &mut eligible)?;
    Ok(eligible)
}

/// A candidate is urgent if a starting or running parent waits on it, and on
/// no sibling first: none is starting or running, nor eligible and older.
/// Read once for all candidates, through the index on the parent: asking per
/// candidate parsed every queued environment once per queued job.
fn mark_urgent(conn: &Connection, eligible: &mut [Candidate]) -> Result<()> {
    let children = live_children(conn)?;
    if children.is_empty() {
        return Ok(());
    }
    let parent_of: HashMap<JobId, JobId> = children.iter().map(|child| (child.job, child.parent)).collect();
    let mut first: HashMap<JobId, JobId> = HashMap::new();
    for candidate in eligible.iter() {
        if let Some(&parent) = parent_of.get(&candidate.job_id) {
            let first = first.entry(parent).or_insert(candidate.job_id);
            *first = (*first).min(candidate.job_id);
        }
    }
    let served: HashSet<JobId> =
        children.iter().filter(|child| !child.queued).map(|child| child.parent).collect();
    let mut active = conn.prepare_cached(
        "SELECT EXISTS (SELECT 1 FROM jobs WHERE id = ?1 AND state IN ('starting','running'))",
    )?;
    for candidate in eligible {
        let Some(&parent) = parent_of.get(&candidate.job_id) else {
            continue;
        };
        candidate.urgent = first.get(&parent) == Some(&candidate.job_id)
            && !served.contains(&parent)
            && active.query_row([parent], |row| row.get::<_, bool>(0))?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Attempts and leases
// ---------------------------------------------------------------------------

/// Create a `prepared` attempt and its run lease atomically and move the job
/// to `starting`. The caller wraps this in the pass-commit transaction.
pub fn create_attempt_with_lease(
    conn: &Connection,
    job: &JobRow,
    launch_token: &str,
    now: i64,
) -> Result<AttemptRow> {
    let number = job.attempt_count + 1;
    conn.execute(
        "INSERT INTO attempts (job_id, number, state, launch_token, max_parallel_runs, created_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            job.id,
            number,
            AttemptState::Prepared.as_str(),
            launch_token,
            job.max_parallel_runs,
            now
        ],
    )?;
    let attempt_id = conn.last_insert_rowid();
    conn.execute(
        "INSERT INTO run_leases (attempt_id, job_id, max_parallel_runs, acquired_at) \
         VALUES (?1, ?2, ?3, ?4)",
        params![attempt_id, job.id, job.max_parallel_runs, now],
    )?;
    conn.execute(
        "UPDATE jobs SET state = ?2, attempt_count = ?3, updated_at = ?4, state_reason = NULL \
         WHERE id = ?1",
        params![job.id, JobState::Starting.as_str(), number, now],
    )?;
    attempt_row(conn, attempt_id)?.context("attempt row just inserted")
}

pub fn attempt_row(conn: &Connection, id: AttemptId) -> Result<Option<AttemptRow>> {
    Ok(query_row_cached(
        conn,
        &format!("SELECT {ATTEMPT_COLUMNS} FROM attempts WHERE id = ?1"),
        [id],
        attempt_from_row,
    )
    .optional()?)
}

pub fn attempt_by_number(conn: &Connection, job: JobId, number: i64) -> Result<Option<AttemptRow>> {
    Ok(query_row_cached(
        conn,
        &format!("SELECT {ATTEMPT_COLUMNS} FROM attempts WHERE job_id = ?1 AND number = ?2"),
        params![job, number],
        attempt_from_row,
    )
    .optional()?)
}

pub fn attempts_for_job(conn: &Connection, job: JobId) -> Result<Vec<AttemptRow>> {
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {ATTEMPT_COLUMNS} FROM attempts WHERE job_id = ?1 ORDER BY number"
    ))?;
    let rows = stmt.query_map([job], attempt_from_row)?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

/// The single non-terminal attempt of a job, if any. The serialized
/// coordinator plus the unique lease per attempt guarantee at most one.
pub fn live_attempt_for_job(conn: &Connection, job: JobId) -> Result<Option<AttemptRow>> {
    Ok(query_row_cached(
        conn,
        &format!(
            "SELECT {ATTEMPT_COLUMNS} FROM attempts WHERE job_id = ?1 \
                 AND state IN ('prepared','authorized','running','orphaned','quarantined') \
                 ORDER BY number DESC LIMIT 1"
        ),
        [job],
        attempt_from_row,
    )
    .optional()?)
}

pub fn non_terminal_attempts(conn: &Connection) -> Result<Vec<AttemptRow>> {
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {ATTEMPT_COLUMNS} FROM attempts \
         WHERE state IN ('prepared','authorized','running','orphaned','quarantined') ORDER BY id"
    ))?;
    let rows = stmt.query_map([], attempt_from_row)?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

/// Whether any attempt still needs supervision: its runner, artifacts or
/// process group can change without a request reaching the daemon.
pub fn has_non_terminal_attempts(conn: &Connection) -> Result<bool> {
    Ok(query_row_cached(
        conn,
        "SELECT EXISTS (SELECT 1 FROM attempts \
         WHERE state IN ('prepared','authorized','running','orphaned','quarantined'))",
        [],
        |row| row.get(0),
    )?)
}

/// The earliest retry delay that has not elapsed yet. Readiness and
/// eligibility are otherwise functions of committed state alone, so this is
/// the only moment a quiet queue changes on its own.
pub fn next_retry_at(conn: &Connection, now: i64) -> Result<Option<i64>> {
    Ok(query_row_cached(
        conn,
        "SELECT MIN(retry_not_before) FROM jobs \
         WHERE state IN ('queued','held') AND retry_not_before > ?1",
        [now],
        |row| row.get(0),
    )?)
}

/// A job's current time limit and when it was installed, without loading its
/// argv and environment.
pub fn job_time_limit(conn: &Connection, id: JobId) -> Result<Option<(Option<i64>, Option<i64>)>> {
    Ok(query_row_cached(
        conn,
        "SELECT time_limit_ms, time_limit_set_at FROM jobs WHERE id = ?1",
        [id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .optional()?)
}

pub fn active_leases(conn: &Connection) -> Result<Vec<(AttemptId, ActiveLease)>> {
    active_leases_with(conn, false)
}

/// [`active_leases`]; see [`eligible_candidates_with`] for `auto_unbounded`.
pub fn active_leases_with(
    conn: &Connection,
    auto_unbounded: bool,
) -> Result<Vec<(AttemptId, ActiveLease)>> {
    let mut stmt = conn.prepare_cached(
        "SELECT l.attempt_id, l.job_id, \
         CASE WHEN ?1 AND j.max_parallel_auto THEN 4294967295 ELSE l.max_parallel_runs END \
         FROM run_leases l JOIN jobs j ON j.id = l.job_id \
         WHERE l.released_at IS NULL ORDER BY l.attempt_id",
    )?;
    let rows = stmt.query_map([auto_unbounded], |row| {
        Ok((
            row.get::<_, AttemptId>(0)?,
            ActiveLease {
                job_id: row.get(1)?,
                limit: row.get(2)?,
            },
        ))
    })?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

pub fn release_lease(conn: &Connection, attempt: AttemptId, now: i64) -> Result<()> {
    conn.execute(
        "UPDATE run_leases SET released_at = ?2 WHERE attempt_id = ?1 AND released_at IS NULL",
        params![attempt, now],
    )?;
    Ok(())
}

pub fn set_attempt_runner_identity(
    conn: &Connection,
    attempt: AttemptId,
    pid: i32,
    start_time: i64,
    boot_id: &str,
) -> Result<()> {
    conn.execute(
        "UPDATE attempts SET runner_pid = ?2, runner_start_time = ?3, runner_boot_id = ?4 \
         WHERE id = ?1",
        params![attempt, pid, start_time, boot_id],
    )?;
    Ok(())
}

pub fn set_attempt_authorized(conn: &Connection, attempt: AttemptId, now: i64) -> Result<()> {
    conn.execute(
        "UPDATE attempts SET state = ?2, authorized_at = ?3 WHERE id = ?1",
        params![attempt, AttemptState::Authorized.as_str(), now],
    )?;
    Ok(())
}

pub fn set_attempt_running(
    conn: &Connection,
    attempt: AttemptId,
    cmd_pid: i32,
    cmd_pgid: i32,
    cmd_start_time: i64,
    command_started_at: i64,
    now: i64,
) -> Result<()> {
    conn.execute(
        "UPDATE attempts SET state = ?2, cmd_pid = ?3, cmd_pgid = ?4, cmd_start_time = ?5, \
         command_started_at = ?6, running_at = ?7 WHERE id = ?1",
        params![
            attempt,
            AttemptState::Running.as_str(),
            cmd_pid,
            cmd_pgid,
            cmd_start_time,
            command_started_at,
            now
        ],
    )?;
    Ok(())
}

pub fn set_attempt_timed_out(conn: &Connection, attempt: AttemptId, deadline: i64) -> Result<()> {
    conn.execute(
        "UPDATE attempts SET timed_out_at = COALESCE(timed_out_at, ?2) WHERE id = ?1",
        params![attempt, deadline],
    )?;
    Ok(())
}

pub fn set_attempt_state(
    conn: &Connection,
    attempt: AttemptId,
    state: AttemptState,
    message: Option<&str>,
) -> Result<()> {
    conn.execute(
        "UPDATE attempts SET state = ?2, message = COALESCE(?3, message) WHERE id = ?1",
        params![attempt, state.as_str(), message],
    )?;
    Ok(())
}

pub fn finalize_attempt(
    conn: &Connection,
    attempt: AttemptId,
    state: AttemptState,
    exit_code: Option<i32>,
    term_signal: Option<i32>,
    message: Option<&str>,
    now: i64,
) -> Result<()> {
    debug_assert!(state.is_terminal());
    conn.execute(
        "UPDATE attempts SET state = ?2, exit_code = ?3, term_signal = ?4, \
         message = COALESCE(?5, message), finished_at = ?6 WHERE id = ?1",
        params![
            attempt,
            state.as_str(),
            exit_code,
            term_signal,
            message,
            now
        ],
    )?;
    Ok(())
}

/// Record a yield request. Callers reject a repeated request, so the first
/// reason and hold choice are the ones that stand.
pub fn set_attempt_yield_requested(
    conn: &Connection,
    attempt: AttemptId,
    reason: &str,
    hold: bool,
    now: i64,
) -> Result<()> {
    conn.execute(
        "UPDATE attempts SET yield_requested_at = ?2, yield_reason = ?3, yield_hold = ?4 \
         WHERE id = ?1 AND yield_requested_at IS NULL",
        params![attempt, now, reason, hold as i64],
    )?;
    Ok(())
}

pub fn set_attempt_yield_delivered(conn: &Connection, attempt: AttemptId, at: i64) -> Result<()> {
    conn.execute(
        "UPDATE attempts SET yield_delivered_at = COALESCE(yield_delivered_at, ?2) WHERE id = ?1",
        params![attempt, at],
    )?;
    Ok(())
}

pub fn set_attempt_cancel_requested(
    conn: &Connection,
    attempt: AttemptId,
    force: bool,
    now: i64,
) -> Result<()> {
    conn.execute(
        "UPDATE attempts SET cancel_requested = 1, cancel_force = MAX(cancel_force, ?2), \
         cancel_requested_at = COALESCE(cancel_requested_at, ?3) WHERE id = ?1",
        params![attempt, force as i64, now],
    )?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Reservation
// ---------------------------------------------------------------------------

/// Sentinel `cutoff_seq` for a reservation whose backfill window is still
/// open. Job sequences start at 1, so 0 is unambiguous, and it keeps the
/// column NOT NULL: the freeze can then be made idempotent (pin the real
/// cutoff exactly once, when the window closes) without a schema change.
pub const RESERVATION_CUTOFF_UNFROZEN: i64 = 0;

pub fn active_reservation(conn: &Connection) -> Result<Option<ReservationRow>> {
    let row = query_row_cached(
        conn,
        "SELECT id, job_id, cutoff_seq, semantics_version, created_at, initial_blockers \
             FROM scheduler_reservation WHERE status = 'active'",
        [],
        |row| {
            let blockers: String = row.get(5)?;
            Ok(ReservationRow {
                id: row.get(0)?,
                job_id: row.get(1)?,
                cutoff_seq: row.get(2)?,
                semantics_version: row.get(3)?,
                created_at: row.get(4)?,
                initial_blockers: serde_json::from_str(&blockers)
                    .expect("valid blockers JSON in database"),
                consumed: BTreeSet::new(),
            })
        },
    )
    .optional()?;
    let Some(mut reservation) = row else {
        return Ok(None);
    };
    let mut stmt = conn.prepare_cached(
        "SELECT job_id FROM scheduler_reservation_backfills WHERE reservation_id = ?1",
    )?;
    let consumed = stmt.query_map([reservation.id], |row| row.get::<_, JobId>(0))?;
    reservation.consumed = consumed.collect::<rusqlite::Result<BTreeSet<_>>>()?;
    Ok(Some(reservation))
}

/// Create an active reservation with an open backfill window
/// ([`RESERVATION_CUTOFF_UNFROZEN`]); the cutoff is pinned later by
/// [`freeze_reservation_cutoff`] when the initial blockers stop advancing.
pub fn create_reservation(
    conn: &Connection,
    job: JobId,
    semantics_version: i64,
    initial_blockers: &[AttemptId],
    now: i64,
) -> Result<i64> {
    conn.execute(
        "INSERT INTO scheduler_reservation \
         (job_id, cutoff_seq, semantics_version, status, initial_blockers, created_at) \
         VALUES (?1, ?2, ?3, 'active', ?4, ?5)",
        params![
            job,
            RESERVATION_CUTOFF_UNFROZEN,
            semantics_version,
            serde_json::to_string(initial_blockers)?,
            now
        ],
    )?;
    Ok(conn.last_insert_rowid())
}

/// Pin the frozen backfill cutoff. Guarded on the sentinel so a repeated
/// call (crash between commit and observation, or a racing recomputation)
/// can never advance an already-frozen frontier.
pub fn freeze_reservation_cutoff(conn: &Connection, id: i64, cutoff_seq: i64) -> Result<()> {
    debug_assert!(cutoff_seq != RESERVATION_CUTOFF_UNFROZEN);
    conn.execute(
        "UPDATE scheduler_reservation SET cutoff_seq = ?2 \
         WHERE id = ?1 AND cutoff_seq = ?3",
        params![id, cutoff_seq, RESERVATION_CUTOFF_UNFROZEN],
    )?;
    Ok(())
}

/// The backfill frontier of an active reservation, as scheduling interprets
/// it right now. Single source of truth for the coordinator and the views.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackfillFrontier {
    /// An initial blocker is still advancing: any equal-priority eligible job
    /// whose bypass is unconsumed may pass the protected job once.
    OpenWindow,
    /// The window closed but the sentinel is still stored; the next pass
    /// plans against this cutoff and pins it.
    FreezePending(i64),
    /// Pinned: jobs submitted after the cutoff may not pass.
    Frozen(i64),
    /// Unknown semantics version; ordinary admission must stay blocked.
    Unsupported(i64),
}

pub fn backfill_frontier(conn: &Connection, res: &ReservationRow) -> Result<BackfillFrontier> {
    match res.semantics_version {
        // v1 froze the cutoff at creation; a permanently frozen frontier at
        // the stored cutoff remains its exact meaning.
        1 => Ok(BackfillFrontier::Frozen(res.cutoff_seq)),
        2 | 3 | SCHEDULER_SEMANTICS_VERSION => {
            if res.cutoff_seq != RESERVATION_CUTOFF_UNFROZEN {
                Ok(BackfillFrontier::Frozen(res.cutoff_seq))
            } else if any_blockers_advancing(conn, &res.initial_blockers)? {
                Ok(BackfillFrontier::OpenWindow)
            } else {
                let cutoff = if res.semantics_version == SCHEDULER_SEMANTICS_VERSION {
                    max_ready_seq(conn)?
                } else {
                    max_job_seq(conn)?
                };
                Ok(BackfillFrontier::FreezePending(cutoff))
            }
        }
        version => Ok(BackfillFrontier::Unsupported(version)),
    }
}

/// True while any of the given attempts still holds an unreleased run lease
/// in a live-advancing state. Orphaned and quarantined attempts retain their
/// leases until resolved, but no longer advance: counting them would hold a
/// protected job's backfill window open indefinitely, admitting an unbounded
/// stream of later arrivals past it.
pub fn any_blockers_advancing(conn: &Connection, attempts: &[AttemptId]) -> Result<bool> {
    if attempts.is_empty() {
        return Ok(false);
    }
    let placeholders = vec!["?"; attempts.len()].join(",");
    // The placeholder count varies with the blocker set; not worth caching.
    let mut stmt = conn.prepare(&format!(
        "SELECT EXISTS (
             SELECT 1 FROM run_leases l
             JOIN attempts a ON a.id = l.attempt_id
             WHERE l.released_at IS NULL
               AND a.state IN ('prepared','authorized','running')
               AND l.attempt_id IN ({placeholders})
         )"
    ))?;
    Ok(
        stmt.query_row(rusqlite::params_from_iter(attempts.iter()), |row| {
            row.get(0)
        })?,
    )
}

pub fn resolve_reservation(
    conn: &Connection,
    id: i64,
    status: &str,
    reason: &str,
    now: i64,
) -> Result<()> {
    debug_assert!(status == "satisfied" || status == "invalidated");
    conn.execute(
        "UPDATE scheduler_reservation SET status = ?2, reason = ?3, resolved_at = ?4 \
         WHERE id = ?1",
        params![id, status, reason, now],
    )?;
    Ok(())
}

/// Record a consumed bypass. The unique reservation/job key enforces one
/// bypass per job across retries and restarts.
pub fn record_backfill(
    conn: &Connection,
    reservation: i64,
    job: JobId,
    reason: &str,
    attempt: Option<AttemptId>,
    now: i64,
) -> Result<()> {
    conn.execute(
        "INSERT OR IGNORE INTO scheduler_reservation_backfills \
         (reservation_id, job_id, reason, attempt_id, created_at) VALUES (?1, ?2, ?3, ?4, ?5)",
        params![reservation, job, reason, attempt, now],
    )?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Operator pause
// ---------------------------------------------------------------------------

pub fn is_paused(conn: &Connection) -> Result<bool> {
    Ok(query_row_cached(
        conn,
        "SELECT paused FROM scheduler_pause WHERE singleton = 1",
        [],
        |row| Ok(row.get::<_, i64>(0)? != 0),
    )?)
}

/// Set the operator pause flag. Returns whether the stored value changed.
pub fn set_paused(conn: &Connection, paused: bool, now: i64) -> Result<bool> {
    let changed = conn.execute(
        "UPDATE scheduler_pause
            SET paused = ?1, updated_at = ?2
          WHERE singleton = 1 AND paused != ?1",
        rusqlite::params![i64::from(paused), now],
    )? > 0;
    Ok(changed)
}

// ---------------------------------------------------------------------------
// Operations (idempotency)
// ---------------------------------------------------------------------------

pub fn lookup_operation(conn: &Connection, key: &str) -> Result<Option<(String, String)>> {
    Ok(query_row_cached(
        conn,
        "SELECT request_hash, response FROM operations WHERE key = ?1",
        [key],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .optional()?)
}

pub fn insert_operation(
    conn: &Connection,
    key: &str,
    op_type: &str,
    request_hash: &str,
    response: &str,
    now: i64,
) -> Result<()> {
    conn.execute(
        "INSERT INTO operations (key, op_type, request_hash, response, created_at) \
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![key, op_type, request_hash, response, now],
    )?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Events
// ---------------------------------------------------------------------------

/// Moves whenever the database changes: with the rows a connection wrote,
/// and the commits of any other. What was read under one version still holds
/// under the same version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Version {
    own: u64,
    foreign: i64,
}

impl Version {
    pub fn now(conn: &Connection) -> Result<Self> {
        let foreign = query_row_cached(conn, "PRAGMA data_version", [], |row| row.get(0))?;
        Ok(Self { own: conn.total_changes(), foreign })
    }

    /// Brought up to date with what `conn` itself wrote, without a query.
    pub fn with_own_writes(self, conn: &Connection) -> Self {
        Self { own: conn.total_changes(), ..self }
    }
}

pub fn latest_event_id(conn: &Connection) -> Result<i64> {
    Ok(query_row_cached(
        conn,
        "SELECT COALESCE(MAX(id), 0) FROM events",
        [],
        |row| row.get(0),
    )?)
}

pub fn events_after(conn: &Connection, after: i64, limit: u32) -> Result<Vec<EventRow>> {
    let mut stmt = conn.prepare_cached(
        "SELECT e.id, e.ts, e.job_id, substr(j.name, 1, 80), e.attempt_id, a.number, e.type \
         FROM events e \
         LEFT JOIN jobs j ON j.id = e.job_id \
         LEFT JOIN attempts a ON a.id = e.attempt_id \
         WHERE e.id > ?1 ORDER BY e.id LIMIT ?2",
    )?;
    let rows = stmt.query_map(params![after, limit], event_from_row)?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

/// The existing events_job index includes the INTEGER PRIMARY KEY (rowid) as
/// its suffix, so both the job filter and cursor seek are indexed. Never scan
/// the global event stream to find a particular job's next page.
pub fn job_events_after(
    conn: &Connection,
    job: JobId,
    after: i64,
    limit: u32,
) -> Result<Vec<EventRow>> {
    let mut stmt = conn.prepare_cached(
        "SELECT e.id, e.ts, e.job_id, substr(j.name, 1, 80), e.attempt_id, a.number, e.type \
         FROM events e \
         LEFT JOIN jobs j ON j.id = e.job_id \
         LEFT JOIN attempts a ON a.id = e.attempt_id \
         WHERE e.job_id = ?1 AND e.id > ?2 ORDER BY e.id LIMIT ?3",
    )?;
    let rows = stmt.query_map(params![job, after, limit], event_from_row)?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

fn event_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<EventRow> {
    Ok(EventRow {
        id: row.get(0)?,
        timestamp: row.get(1)?,
        job_id: row.get(2)?,
        job_name: row.get(3)?,
        attempt_id: row.get(4)?,
        attempt_number: row.get(5)?,
        event_type: row.get(6)?,
    })
}

pub fn append_event(
    conn: &Connection,
    job: Option<JobId>,
    attempt: Option<AttemptId>,
    event_type: &str,
    actor: &str,
    details: Option<&str>,
) -> Result<()> {
    conn.execute(
        "INSERT INTO events (ts, job_id, attempt_id, type, actor, details) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![now_ms(), job, attempt, event_type, actor, details],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::DependencySpec;
    use std::collections::BTreeMap;

    /// With grants overcommitted, cpusets overlap and a job waits for CPUs
    /// its neighbour holds. Learned as starved, its grant would double, and
    /// overlap more. Such a run keeps its grant instead.
    #[test]
    fn a_run_starved_on_a_shared_cpuset_keeps_its_grant() {
        let conn = open_in_memory().unwrap();
        let start = |name: &str, cpus: &str| {
            let job = insert_job(&conn, &submit_params(name, 1), 10).unwrap();
            let row = job_row(&conn, job).unwrap().unwrap();
            let attempt = create_attempt_with_lease(&conn, &row, name, 10).unwrap();
            insert_attempt_resources(&conn, attempt.id, job, &Forecast { cpu_millis: 4000, ..resources_forecast() }, Some(cpus), None).unwrap();
            conn.execute("UPDATE attempts SET command_started_at = 100 WHERE id = ?1", [attempt.id]).unwrap();
            (job, attempt.id)
        };
        let (job, attempt) = start("a", "0-3");
        let (_, _) = start("b", "2-5");
        let (alone_job, alone) = start("c", "8-11");
        // One neighbour CPU of four is not enough to explain the waits.
        let (_, _) = start("d", "16");
        let (brushed_job, brushed) = start("e", "16-19");
        let starved = Usage {
            cpu_peak_millis: 2500,
            cpu_granted_millis: 4000,
            cpu_wait_usec: Some(30_000_000),
            cpu_usage_usec: 100_000_000,
            wall_ms: 100_000,
            ..Usage::default()
        };
        assert!(starved.cpu_starved());
        let stored = |attempt: AttemptId| -> (bool, i64) {
            conn.query_row(
                "SELECT cpu_saturated, cpu_peak_millis FROM attempt_resources WHERE attempt_id = ?1",
                [attempt],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap()
        };
        set_attempt_usage(&conn, attempt, job, &starved, None, None, true, true, 200_000).unwrap();
        assert_eq!(stored(attempt), (false, 4000), "shared: neither starved nor shrunk");
        set_attempt_usage(&conn, alone, alone_job, &starved, None, None, true, true, 200_000).unwrap();
        assert_eq!(stored(alone), (true, 2500), "alone: starved by its grant");
        set_attempt_usage(&conn, brushed, brushed_job, &starved, None, None, true, true, 200_000).unwrap();
        assert_eq!(stored(brushed), (true, 2500), "a quarter shared: starved by its grant");
    }

    /// The ramp-end peak the daemon adds to a run's usage comes back with
    /// its history.
    #[test]
    fn the_ramp_end_peak_is_kept_with_the_run() {
        let conn = open_in_memory().unwrap();
        let job = insert_job(&conn, &submit_params("ramped", 1), 10).unwrap();
        let row = job_row(&conn, job).unwrap().unwrap();
        let attempt = create_attempt_with_lease(&conn, &row, "ramped", 10).unwrap();
        insert_attempt_resources(&conn, attempt.id, job, &resources_forecast(), None, None).unwrap();
        let usage = Usage { resident_peak: 6 << 30, wall_ms: 600_000, ramp_peak: Some(2 << 30), ..Usage::default() };
        set_attempt_usage(&conn, attempt.id, job, &usage, None, None, true, true, 700_000).unwrap();
        let history = resource_history(&conn, HistoryKey::Name, "ramped", 5).unwrap();
        assert_eq!(history[0].ramp_peak, Some(2 << 30));
        assert!(history[0].grew_late());
    }

    fn resources_forecast() -> Forecast {
        crate::resources::forecast(
            &Declared::default(),
            &[],
            &[],
            &crate::resources::ForecastPolicy::default(),
        )
    }

    #[test]
    fn context_survives_checkout_removal_and_legacy_backfill_is_idempotent() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("project");
        std::fs::create_dir(&repo).unwrap();
        assert!(
            std::process::Command::new("git")
                .args(["init", "--quiet"])
                .arg(&repo)
                .status()
                .unwrap()
                .success()
        );
        let conn = open_in_memory().unwrap();
        let mut params = submit_params("legacy", 1);
        params.cwd = repo.to_str().unwrap().into();
        let job = insert_job(&conn, &params, 10).unwrap();
        assert!(job_row(&conn, job).unwrap().unwrap().context.is_none());
        backfill_job_context(&conn).unwrap();
        let context = job_row(&conn, job).unwrap().unwrap().context.unwrap();
        assert_eq!(context.label(), "project");
        std::fs::remove_dir_all(&repo).unwrap();
        backfill_job_context(&conn).unwrap();
        assert_eq!(job_row(&conn, job).unwrap().unwrap().context, Some(context));
        let unknown = insert_job(&conn, &params, 11).unwrap();
        backfill_job_context(&conn).unwrap();
        assert!(job_row(&conn, unknown).unwrap().unwrap().context.is_none());
        assert_eq!(job_row(&conn, job).unwrap().unwrap().name, "legacy");
    }

    fn submit_params(name: &str, limit: u32) -> SubmitParams {
        SubmitParams {
            exclusive: false,
            resources: Default::default(),
            name: name.into(),
            cwd: "/tmp".into(),
            args: vec!["true".into()],
            env: BTreeMap::new(),
            max_parallel_runs: limit,
            priority: 0,
            max_attempts: 1,
            retry_delay_ms: 0,
            time_limit_ms: None,
            dependencies: vec![],
            yield_policy: None,
            hold: false,
        }
    }

    fn query_plan(conn: &Connection, sql: &str) -> String {
        let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let details = stmt
            .query_map(
                rusqlite::params_from_iter(std::iter::repeat_n(25, stmt.parameter_count())),
                |row| row.get::<_, String>(3),
            )
            .unwrap();
        details
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
            .join("\n")
    }

    /// These run on every pass, status refresh, `show` or mutation. Without statistics SQLite's
    /// plan does not depend on row counts, so an empty database shows the plan
    /// a long job history gets.
    #[test]
    fn hot_queries_never_walk_job_history() {
        let conn = open_in_memory().unwrap();
        let edges = query_plan(&conn, UNRESOLVED_EDGES_OF_TERMINAL_PARENTS);
        assert!(
            edges.starts_with("SCAN d USING INDEX dependencies_unresolved_parent"),
            "{edges}"
        );
        let status = query_plan(&conn, &status_jobs_sql());
        assert!(!status.contains("SCAN jobs"), "{status}");
        assert!(status.contains("jobs_finished"), "{status}");
        let children = query_plan(&conn, CHILDREN_OF);
        assert!(children.starts_with("SEARCH jobs USING"), "{children}");
        assert!(children.contains("INDEX jobs_parent (<expr>=?)"), "{children}");
        assert!(!children.contains("TEMP B-TREE"), "{children}");
    }

    /// The work a query does must not grow with finished jobs that have
    /// nothing to do with it, whatever its plan says.
    #[test]
    fn finding_children_costs_the_same_however_long_the_history() {
        let conn = open_in_memory().unwrap();
        let parent = insert_job(&conn, &submit_params("parent", 1), 1000).unwrap();
        let mut child = submit_params("child", 1);
        child.env.insert(PARENT_ENV.into(), parent.to_string());
        let child = insert_job(&conn, &child, 1000).unwrap();
        let steps = || {
            let mut stmt = conn.prepare(CHILDREN_OF).unwrap();
            let found: Vec<JobId> = stmt
                .query_map([parent], |row| row.get(0))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            assert_eq!(found, vec![child]);
            stmt.get_status(rusqlite::StatementStatus::VmStep)
        };
        let before = steps();
        for _ in 0..500 {
            let id = insert_job(&conn, &submit_params("history", 1), 1000).unwrap();
            update_job_state(&conn, id, JobState::Succeeded, None, 2000).unwrap();
        }
        assert_eq!(steps(), before);
        assert_eq!(children_of(&conn, parent).unwrap(), vec![child]);
    }

    /// A database from before the index gains it at open. The version stays,
    /// so the daemon being replaced can open the database again.
    #[test]
    fn the_parent_index_is_added_to_a_current_database_without_a_schema_bump() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mlqueue.db");
        let conn = open(&path).unwrap();
        conn.execute_batch("DROP INDEX jobs_parent").unwrap();
        drop(conn);
        let conn = open(&path).unwrap();
        assert!(children_of(&conn, 1).unwrap().is_empty());
        let version: i64 = conn.query_row("PRAGMA user_version", [], |row| row.get(0)).unwrap();
        assert_eq!(version, MIGRATIONS.len() as i64);
    }

    /// Each `list` half walks `jobs_finished` in its own order, so a page
    /// stops after `LIMIT` rows instead of sorting job history.
    #[test]
    fn list_pages_walk_the_finished_index_without_sorting() {
        let conn = open_in_memory().unwrap();
        let filters = list_filter_sql(&crate::protocol::ListParams {
            name_contains: Some("x".into()),
            ..Default::default()
        });
        for finished in [false, true] {
            for (states, since) in [(0, false), (2, true)] {
                let (count, page) = list_half_sql(finished, states, since, &filters.0);
                for sql in [count, page] {
                    let plan = query_plan(&conn, &sql);
                    assert!(!plan.contains("SCAN jobs"), "{sql}\n{plan}");
                    assert!(!plan.contains("TEMP B-TREE"), "{sql}\n{plan}");
                }
                let (count, _) = list_half_sql(finished, 2, false, "");
                let plan = query_plan(&conn, &count);
                assert!(plan.contains("COVERING INDEX jobs_state"), "{count}\n{plan}");
            }
        }
    }

    #[test]
    fn list_puts_active_jobs_first_and_bounds_only_finished_ones_by_age() {
        let conn = open_in_memory().unwrap();
        let job = |name: &str, at| insert_job(&conn, &submit_params(name, 1), at).unwrap();
        let old_running = job("train-old", 1_000);
        let queued = job("train-queued", 2_000);
        let finished_long_ago = job("train-a", 3_000);
        let finished_recently = job("eval-b", 4_000);
        update_job_state(&conn, old_running, JobState::Running, None, 1_000).unwrap();
        update_job_state(&conn, finished_recently, JobState::Failed, None, 90_000).unwrap();
        update_job_state(&conn, finished_long_ago, JobState::Succeeded, None, 10_000).unwrap();
        let list = |params: crate::protocol::ListParams, states: &[JobState]| {
            let (rows, total) = list_jobs(&conn, &params, states, 100_000).unwrap();
            (rows.iter().map(|row| row.id).collect::<Vec<_>>(), total)
        };
        let all = crate::protocol::ListParams::default();
        assert_eq!(
            list(all.clone(), &[]),
            (vec![queued, old_running, finished_recently, finished_long_ago], 4)
        );
        // Active jobs are current however long ago they started.
        let recent = crate::protocol::ListParams { since_ms: Some(30_000), ..all.clone() };
        assert_eq!(list(recent, &[]), (vec![queued, old_running, finished_recently], 3));
        // States of one half skip the other; the total counts every match.
        assert_eq!(list(all.clone(), &[JobState::Failed]), (vec![finished_recently], 1));
        let one = crate::protocol::ListParams { limit: 1, ..all.clone() };
        assert_eq!(list(one, &[JobState::Succeeded, JobState::Queued]), (vec![queued], 2));
        let named = crate::protocol::ListParams { name_contains: Some("TRAIN".into()), ..all };
        assert_eq!(list(named, &[]), (vec![queued, old_running, finished_long_ago], 3));
    }

    #[test]
    fn list_by_parent_combines_with_the_other_filters_and_skips_history() {
        let conn = open_in_memory().unwrap();
        let job = |name: &str, parent: Option<JobId>, finished: Option<i64>| {
            let mut params = submit_params(name, 1);
            params.env.extend(parent.map(|id| (PARENT_ENV.to_string(), id.to_string())));
            let id = insert_job(&conn, &params, 1_000).unwrap();
            if let Some(at) = finished {
                update_job_state(&conn, id, JobState::Succeeded, None, at).unwrap();
            }
            id
        };
        let parent = job("driver", None, None);
        let other = job("driver", None, None);
        let queued = job("train", Some(parent), None);
        let recent = job("eval", Some(parent), Some(90_000));
        let old = job("train", Some(parent), Some(10_000));
        job("train", Some(other), None);
        let list = |params: crate::protocol::ListParams, states: &[JobState]| {
            let (rows, total) = list_jobs(&conn, &params, states, 100_000).unwrap();
            (rows.iter().map(|row| row.id).collect::<Vec<_>>(), total)
        };
        let children = crate::protocol::ListParams { parent: Some(parent), ..Default::default() };
        assert_eq!(list(children.clone(), &[]), (vec![queued, recent, old], 3));
        assert_eq!(list(children.clone(), &[JobState::Succeeded]), (vec![recent, old], 2));
        let narrowed = crate::protocol::ListParams {
            name_contains: Some("train".into()),
            since_ms: Some(30_000),
            ..children.clone()
        };
        assert_eq!(list(narrowed.clone(), &[]), (vec![queued], 1));
        assert_eq!(list(narrowed, &[JobState::Succeeded]), (vec![], 0));

        let (filter, _) = list_filter_sql(&children);
        let (count, page) = list_half_sql(true, 0, false, &filter);
        for sql in [count, page] {
            let plan = query_plan(&conn, &sql);
            assert!(plan.contains("SEARCH jobs USING INDEX jobs_parent (<expr>=?)"), "{plan}");
        }
    }

    #[test]
    fn empty_database_migrates_to_current() {
        let conn = open_in_memory().unwrap();
        let version: i64 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(version, MIGRATIONS.len() as i64);
        // Idempotent.
        migrate(&conn).unwrap();
    }

    #[test]
    fn a_database_from_a_newer_mlqd_is_refused() {
        let conn = Connection::open_in_memory().unwrap();
        conn.pragma_update(None, "user_version", MIGRATIONS.len() as i64 + 1)
            .unwrap();
        let error = migrate(&conn).unwrap_err().to_string();
        assert!(error.contains("newer than this mlqd supports"), "{error}");
    }

    #[test]
    fn file_database_migrates_and_persists() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mlqueue.db");
        let id;
        {
            let conn = open(&path).unwrap();
            let mut params = submit_params("a", 1);
            params.priority = -2;
            id = insert_job(&conn, &params, 1000).unwrap();
        }
        let conn = open(&path).unwrap();
        let job = job_row(&conn, id).unwrap().unwrap();
        assert_eq!(job.name, "a");
        assert_eq!(job.state, JobState::Queued);
        assert_eq!(job.priority, -2);
        assert_eq!(job.time_limit_ms, None);
    }

    #[test]
    fn time_limit_is_persisted() {
        let conn = open_in_memory().unwrap();
        let mut params = submit_params("limited", 1);
        params.time_limit_ms = Some(12_345);
        let id = insert_job(&conn, &params, 1000).unwrap();
        assert_eq!(
            job_row(&conn, id).unwrap().unwrap().time_limit_ms,
            Some(12_345)
        );
    }

    #[test]
    fn set_job_time_limit_replaces_and_clears() {
        let conn = open_in_memory().unwrap();
        let id = insert_job(&conn, &submit_params("limited", 1), 1000).unwrap();
        set_job_time_limit(&conn, id, Some(5_000), 1001).unwrap();
        let job = job_row(&conn, id).unwrap().unwrap();
        assert_eq!(job.time_limit_ms, Some(5_000));
        assert_eq!(job.time_limit_set_at, Some(1001));
        assert_eq!(job.updated_at, 1001);
        set_job_time_limit(&conn, id, None, 1002).unwrap();
        let cleared = job_row(&conn, id).unwrap().unwrap();
        assert_eq!(cleared.time_limit_ms, None);
        assert_eq!(cleared.time_limit_set_at, Some(1002));
        assert!(set_job_time_limit(&conn, id, Some(0), 1003).is_err());
    }

    #[test]
    fn v3_database_migrates_existing_jobs_as_unlimited() {
        let conn = Connection::open_in_memory().unwrap();
        configure(&conn).unwrap();
        for migration in &MIGRATIONS[..3] {
            conn.execute_batch(migration).unwrap();
        }
        conn.pragma_update(None, "user_version", 3).unwrap();
        conn.execute_batch(
            r#"
            INSERT INTO jobs (
                name, state, cwd, args, env, max_parallel_runs, priority,
                max_attempts, retry_delay_ms, attempt_count, created_at, updated_at
            ) VALUES ('old', 'queued', '/tmp', '["true"]', '{}', 1, 0, 1, 0, 0, 1, 1);
            "#,
        )
        .unwrap();

        migrate(&conn).unwrap();
        assert_eq!(job_row(&conn, 1).unwrap().unwrap().time_limit_ms, None);
    }

    #[test]
    fn v4_migration_does_not_put_delayed_retries_before_a_frozen_frontier() {
        let conn = Connection::open_in_memory().unwrap();
        configure(&conn).unwrap();
        for migration in &MIGRATIONS[..4] {
            conn.execute_batch(migration).unwrap();
        }
        conn.pragma_update(None, "user_version", 4).unwrap();
        let retry_at = now_ms() + 60_000;
        conn.execute(
            "INSERT INTO jobs (
                id, name, state, cwd, args, env, max_parallel_runs, priority,
                max_attempts, retry_delay_ms, retry_not_before, attempt_count,
                created_at, updated_at
             ) VALUES (1, 'protected', 'queued', '/tmp', '[\"true\"]', '{}', 1, 0,
                       1, 0, NULL, 0, 1, 1),
                      (2, 'delayed-retry', 'queued', '/tmp', '[\"true\"]', '{}', 3, 0,
                       2, 60000, ?1, 1, 2, 2)",
            [retry_at],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO scheduler_reservation (
                job_id, cutoff_seq, semantics_version, status, initial_blockers, created_at
             ) VALUES (1, 2, 3, 'active', '[]', 3)",
            [],
        )
        .unwrap();

        migrate(&conn).unwrap();
        assert_eq!(job_row(&conn, 1).unwrap().unwrap().ready_seq, Some(1));
        assert_eq!(job_row(&conn, 2).unwrap().unwrap().ready_seq, None);
        let reservation = active_reservation(&conn).unwrap().unwrap();
        assert_eq!(reservation.semantics_version, SCHEDULER_SEMANTICS_VERSION);
        assert_eq!(reservation.cutoff_seq, 2);

        advance_dependency_graph(&conn, retry_at - 1).unwrap();
        assert_eq!(job_row(&conn, 2).unwrap().unwrap().ready_seq, None);
        advance_dependency_graph(&conn, retry_at).unwrap();
        assert!(
            job_row(&conn, 2).unwrap().unwrap().ready_seq.unwrap() > reservation.cutoff_seq,
            "a retry becoming ready after migration must not bypass the frozen frontier"
        );
    }

    #[test]
    fn set_job_priority_updates_row() {
        let conn = open_in_memory().unwrap();
        let id = insert_job(&conn, &submit_params("p", 1), 1000).unwrap();
        set_job_priority(&conn, id, 4, 1001).unwrap();
        assert_eq!(job_row(&conn, id).unwrap().unwrap().priority, 4);
        set_job_priority(&conn, id, -3, 1002).unwrap();
        assert_eq!(job_row(&conn, id).unwrap().unwrap().priority, -3);
    }

    #[test]
    fn pause_flag_defaults_off_and_is_idempotent() {
        let conn = open_in_memory().unwrap();
        assert!(!is_paused(&conn).unwrap());
        assert!(set_paused(&conn, true, 1).unwrap());
        assert!(is_paused(&conn).unwrap());
        assert!(!set_paused(&conn, true, 2).unwrap());
        assert!(is_paused(&conn).unwrap());
        assert!(set_paused(&conn, false, 3).unwrap());
        assert!(!is_paused(&conn).unwrap());
        assert!(!set_paused(&conn, false, 4).unwrap());
    }

    #[test]
    fn latest_job_id_tracks_max_rowid() {
        let conn = open_in_memory().unwrap();
        assert_eq!(latest_job_id(&conn).unwrap(), None);
        let first = insert_job(&conn, &submit_params("a", 1), 1).unwrap();
        let second = insert_job(&conn, &submit_params("b", 1), 2).unwrap();
        assert_eq!(latest_job_id(&conn).unwrap(), Some(second));
        assert!(second > first);
    }

    #[test]
    fn v1_database_migrates_priority_and_active_reservation_semantics() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mlqueue-v1.db");
        {
            let conn = Connection::open(&path).unwrap();
            configure(&conn).unwrap();
            conn.execute_batch(MIGRATIONS[0]).unwrap();
            conn.pragma_update(None, "user_version", 1).unwrap();
            conn.execute_batch(
                r#"
                INSERT INTO jobs (
                    name, state, cwd, args, env, max_parallel_runs, max_attempts,
                    retry_delay_ms, attempt_count, created_at, updated_at
                ) VALUES ('old', 'queued', '/tmp', '["true"]', '{}', 1, 1, 0, 0, 1, 1);
                INSERT INTO scheduler_reservation (
                    job_id, cutoff_seq, semantics_version, status, initial_blockers, created_at
                ) VALUES (1, 0, 2, 'active', '[]', 1);
                "#,
            )
            .unwrap();
        }

        let conn = open(&path).unwrap();
        assert_eq!(job_row(&conn, 1).unwrap().unwrap().priority, 0);
        assert_eq!(
            active_reservation(&conn)
                .unwrap()
                .unwrap()
                .semantics_version,
            SCHEDULER_SEMANTICS_VERSION
        );
    }

    #[test]
    fn v2_migration_never_releases_unresolved_dependency_jobs() {
        let conn = Connection::open_in_memory().unwrap();
        configure(&conn).unwrap();
        conn.execute_batch(MIGRATIONS[0]).unwrap();
        conn.execute_batch(MIGRATIONS[1]).unwrap();
        conn.pragma_update(None, "user_version", 2).unwrap();
        conn.execute_batch(
            r#"
            INSERT INTO jobs (
                id, name, state, cwd, args, env, max_parallel_runs, max_attempts,
                retry_delay_ms, attempt_count, created_at, updated_at
            ) VALUES
                (1, 'running-parent', 'running', '/tmp', '["true"]', '{}', 1, 1, 0, 1, 1, 10),
                (2, 'waiting-success', 'queued', '/tmp', '["true"]', '{}', 1, 1, 0, 0, 2, 20),
                (3, 'waiting-held', 'held', '/tmp', '["true"]', '{}', 1, 1, 0, 0, 3, 30),
                (4, 'succeeded-parent', 'succeeded', '/tmp', '["true"]', '{}', 1, 1, 0, 1, 4, 40),
                (5, 'ready-success', 'queued', '/tmp', '["true"]', '{}', 1, 1, 0, 0, 5, 50),
                (6, 'failed-parent', 'failed', '/tmp', '["true"]', '{}', 1, 1, 0, 1, 6, 60),
                (7, 'ready-completion', 'queued', '/tmp', '["true"]', '{}', 1, 1, 0, 0, 7, 70),
                (8, 'impossible-success', 'queued', '/tmp', '["true"]', '{}', 1, 1, 0, 0, 8, 80),
                (9, 'historical-skip', 'skipped', '/tmp', '["true"]', '{}', 1, 1, 0, 0, 9, 90);
            INSERT INTO dependencies (parent_id, child_id, requirement) VALUES
                (1, 2, 'success'),
                (1, 3, 'completion'),
                (4, 5, 'success'),
                (6, 7, 'completion'),
                (6, 8, 'success');
            "#,
        )
        .unwrap();

        migrate(&conn).unwrap();

        for id in [2, 3, 8] {
            let job = job_row(&conn, id).unwrap().unwrap();
            assert_eq!(
                job.state,
                JobState::Cancelled,
                "job {id} must not become runnable"
            );
            assert_eq!(
                job.state_reason.as_deref(),
                Some("dependency feature removed before prerequisites completed")
            );
            assert_eq!(job.finished_at, Some(job.updated_at));
            assert!(
                job.updated_at > 80,
                "job {id} needs an upgrade-time timestamp"
            );
        }
        assert_eq!(job_row(&conn, 5).unwrap().unwrap().state, JobState::Queued);
        assert_eq!(job_row(&conn, 7).unwrap().unwrap().state, JobState::Queued);
        assert_eq!(job_row(&conn, 9).unwrap().unwrap().state, JobState::Skipped);
        let dependencies_exist: bool = conn
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'dependencies')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(
            dependencies_exist,
            "the restored schema recreates an empty edge table"
        );
        let restored_edges: i64 = conn
            .query_row("SELECT COUNT(*) FROM dependencies", [], |row| row.get(0))
            .unwrap();
        assert_eq!(
            restored_edges, 0,
            "removed legacy edges cannot be reconstructed"
        );
        let migration_events: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM events WHERE type = 'job_cancelled' AND actor = 'migration'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(migration_events, 3);
    }

    #[test]
    fn eligible_candidates_order_by_priority_then_fifo() {
        let conn = open_in_memory().unwrap();
        let mut low = submit_params("low", 1);
        low.priority = -1;
        let low = insert_job(&conn, &low, 1000).unwrap();
        let default_first = insert_job(&conn, &submit_params("default-first", 1), 1001).unwrap();
        let default_second = insert_job(&conn, &submit_params("default-second", 1), 1002).unwrap();
        let mut high = submit_params("high", 1);
        high.priority = 1;
        let high = insert_job(&conn, &high, 1003).unwrap();

        let candidates = eligible_candidates(&conn, 2000).unwrap();
        assert_eq!(
            candidates
                .iter()
                .map(|candidate| candidate.job_id)
                .collect::<Vec<_>>(),
            vec![high, default_first, default_second, low]
        );
        assert_eq!(
            candidates
                .iter()
                .map(|candidate| candidate.priority)
                .collect::<Vec<_>>(),
            vec![1, 0, 0, -1]
        );
    }

    #[test]
    fn dependencies_latch_outcomes_cascade_skips_and_assign_readiness_order() {
        let conn = open_in_memory().unwrap();
        let parent = insert_job(&conn, &submit_params("parent", 1), 1000).unwrap();

        let mut child_params = submit_params("child", 1);
        child_params.dependencies = vec![DependencySpec {
            job: parent,
            condition: DependencyCondition::Succeeded,
        }];
        let child = insert_job(&conn, &child_params, 1001).unwrap();

        let mut grandchild_params = submit_params("grandchild", 1);
        grandchild_params.dependencies = vec![DependencySpec {
            job: child,
            condition: DependencyCondition::Succeeded,
        }];
        let grandchild = insert_job(&conn, &grandchild_params, 1002).unwrap();

        let mut cleanup_params = submit_params("cleanup", 1);
        cleanup_params.dependencies = vec![DependencySpec {
            job: parent,
            condition: DependencyCondition::Terminal,
        }];
        let cleanup = insert_job(&conn, &cleanup_params, 1003).unwrap();
        let independent = insert_job(&conn, &submit_params("independent", 1), 1004).unwrap();

        assert!(job_row(&conn, child).unwrap().unwrap().ready_seq.is_none());
        assert!(
            job_row(&conn, cleanup)
                .unwrap()
                .unwrap()
                .ready_seq
                .is_none()
        );
        update_job_state(&conn, parent, JobState::Failed, Some("test failure"), 2000).unwrap();
        advance_dependency_graph(&conn, 2000).unwrap();

        assert_eq!(
            job_row(&conn, child).unwrap().unwrap().state,
            JobState::Skipped
        );
        assert_eq!(
            job_row(&conn, grandchild).unwrap().unwrap().state,
            JobState::Skipped
        );
        let cleanup_row = job_row(&conn, cleanup).unwrap().unwrap();
        assert_eq!(cleanup_row.state, JobState::Queued);
        assert!(
            cleanup_row.ready_seq.unwrap()
                > job_row(&conn, independent)
                    .unwrap()
                    .unwrap()
                    .ready_seq
                    .unwrap(),
            "dependency-delayed work joins FIFO when it becomes ready"
        );

        let child_edge = dependencies_of(&conn, child).unwrap().pop().unwrap();
        assert_eq!(child_edge.resolution, Some(DependencyResolution::Violated));
        assert_eq!(child_edge.parent_outcome, Some(JobState::Failed));
        let cleanup_edge = dependencies_of(&conn, cleanup).unwrap().pop().unwrap();
        assert_eq!(
            cleanup_edge.resolution,
            Some(DependencyResolution::Satisfied)
        );

        // Manual retry is non-monotonic job state, but observed dependency
        // outcomes are immutable: descendants neither revive nor retract.
        update_job_state(&conn, parent, JobState::Queued, None, 3000).unwrap();
        advance_dependency_graph(&conn, 3000).unwrap();
        assert_eq!(
            job_row(&conn, child).unwrap().unwrap().state,
            JobState::Skipped
        );
        assert_eq!(
            dependencies_of(&conn, cleanup).unwrap()[0].resolution,
            Some(DependencyResolution::Satisfied)
        );
    }

    #[test]
    fn duplicate_dependency_declarations_keep_succeeded_condition() {
        let conn = open_in_memory().unwrap();
        let parent = insert_job(&conn, &submit_params("parent", 1), 1000).unwrap();
        let mut child = submit_params("child", 1);
        child.dependencies = vec![
            DependencySpec {
                job: parent,
                condition: DependencyCondition::Terminal,
            },
            DependencySpec {
                job: parent,
                condition: DependencyCondition::Succeeded,
            },
            DependencySpec {
                job: parent,
                condition: DependencyCondition::Terminal,
            },
        ];
        let child = insert_job(&conn, &child, 1001).unwrap();
        let dependencies = dependencies_of(&conn, child).unwrap();
        assert_eq!(dependencies.len(), 1);
        assert_eq!(dependencies[0].condition, DependencyCondition::Succeeded);
    }

    #[test]
    fn attempt_and_lease_lifecycle() {
        let conn = open_in_memory().unwrap();
        let id = insert_job(&conn, &submit_params("a", 3), 1000).unwrap();
        let job = job_row(&conn, id).unwrap().unwrap();
        let attempt = create_attempt_with_lease(&conn, &job, "token", 1001).unwrap();
        assert_eq!(attempt.number, 1);
        assert_eq!(attempt.max_parallel_runs, 3);
        assert_eq!(active_leases(&conn).unwrap().len(), 1);
        assert_eq!(
            job_row(&conn, id).unwrap().unwrap().state,
            JobState::Starting
        );

        set_active_attempt_max_parallel_runs(&conn, attempt.id, 4).unwrap();
        set_job_max_parallel_runs(&conn, id, 4, 1002).unwrap();
        assert_eq!(
            attempt_row(&conn, attempt.id)
                .unwrap()
                .unwrap()
                .max_parallel_runs,
            4
        );
        assert_eq!(active_leases(&conn).unwrap()[0].1.limit, 4);
        assert_eq!(job_row(&conn, id).unwrap().unwrap().max_parallel_runs, 4);

        release_lease(&conn, attempt.id, 1003).unwrap();
        assert!(active_leases(&conn).unwrap().is_empty());
        assert!(set_active_attempt_max_parallel_runs(&conn, attempt.id, 5).is_err());
        assert_eq!(
            attempt_row(&conn, attempt.id)
                .unwrap()
                .unwrap()
                .max_parallel_runs,
            4
        );
    }

    #[test]
    fn eligible_candidates_respect_retry_delay() {
        let conn = open_in_memory().unwrap();
        let job = insert_job(&conn, &submit_params("retry", 1), 1000).unwrap();
        set_job_retry_not_before(&conn, job, Some(9000), 1001).unwrap();
        assert!(eligible_candidates(&conn, 3000).unwrap().is_empty());
        assert_eq!(eligible_candidates(&conn, 9000).unwrap().len(), 1);
    }

    #[test]
    fn single_active_reservation_enforced_and_restored() {
        let conn = open_in_memory().unwrap();
        let a = insert_job(&conn, &submit_params("a", 1), 1000).unwrap();
        let b = insert_job(&conn, &submit_params("b", 1), 1001).unwrap();
        let res = create_reservation(&conn, a, SCHEDULER_SEMANTICS_VERSION, &[7], 1002).unwrap();
        assert!(create_reservation(&conn, b, SCHEDULER_SEMANTICS_VERSION, &[], 1003).is_err());

        record_backfill(&conn, res, b, "admitted", None, 1004).unwrap();
        // Second consumption attempt is ignored, not duplicated.
        record_backfill(&conn, res, b, "admitted", None, 1005).unwrap();

        let restored = active_reservation(&conn).unwrap().unwrap();
        assert_eq!(restored.job_id, a);
        assert_eq!(restored.cutoff_seq, RESERVATION_CUTOFF_UNFROZEN);
        assert_eq!(restored.initial_blockers, vec![7]);
        assert_eq!(restored.consumed, BTreeSet::from([b]));

        resolve_reservation(&conn, res, "satisfied", "protected job started", 2000).unwrap();
        assert!(active_reservation(&conn).unwrap().is_none());
    }

    #[test]
    fn freezing_the_cutoff_is_idempotent() {
        let conn = open_in_memory().unwrap();
        let a = insert_job(&conn, &submit_params("a", 1), 1000).unwrap();
        let res = create_reservation(&conn, a, SCHEDULER_SEMANTICS_VERSION, &[7], 1001).unwrap();

        freeze_reservation_cutoff(&conn, res, 9).unwrap();
        assert_eq!(active_reservation(&conn).unwrap().unwrap().cutoff_seq, 9);
        // A later attempt (crash replay, racing recomputation) must never
        // advance an already-frozen frontier.
        freeze_reservation_cutoff(&conn, res, 42).unwrap();
        assert_eq!(active_reservation(&conn).unwrap().unwrap().cutoff_seq, 9);
    }

    #[test]
    fn backfill_frontier_interprets_versions_and_window_state() {
        let conn = open_in_memory().unwrap();
        let blocker_job = insert_job(&conn, &submit_params("blocker", 2), 1000).unwrap();
        let row = job_row(&conn, blocker_job).unwrap().unwrap();
        let attempt = create_attempt_with_lease(&conn, &row, "token", 1001).unwrap();
        let protected = insert_job(&conn, &submit_params("protected", 1), 1002).unwrap();

        // Native version with a live blocker: the window is open.
        let rid = create_reservation(
            &conn,
            protected,
            SCHEDULER_SEMANTICS_VERSION,
            &[attempt.id],
            1003,
        )
        .unwrap();
        let res = active_reservation(&conn).unwrap().unwrap();
        assert_eq!(
            backfill_frontier(&conn, &res).unwrap(),
            BackfillFrontier::OpenWindow
        );

        // Blocker drained: a freeze at the current maximum sequence is
        // pending, then pinning makes it durable.
        release_lease(&conn, attempt.id, 1004).unwrap();
        assert_eq!(
            backfill_frontier(&conn, &res).unwrap(),
            BackfillFrontier::FreezePending(protected)
        );
        freeze_reservation_cutoff(&conn, rid, protected).unwrap();
        let res = active_reservation(&conn).unwrap().unwrap();
        assert_eq!(
            backfill_frontier(&conn, &res).unwrap(),
            BackfillFrontier::Frozen(protected)
        );
        resolve_reservation(&conn, rid, "invalidated", "test", 1005).unwrap();

        // A v1 reservation stays frozen at its stored cutoff even while a
        // blocker still runs: it never gains an open window retroactively.
        let row = job_row(&conn, blocker_job).unwrap().unwrap();
        let live = create_attempt_with_lease(&conn, &row, "token-2", 1006).unwrap();
        let rid = create_reservation(&conn, protected, 1, &[live.id], 1007).unwrap();
        freeze_reservation_cutoff(&conn, rid, 1).unwrap();
        let res = active_reservation(&conn).unwrap().unwrap();
        assert!(any_blockers_advancing(&conn, &res.initial_blockers).unwrap());
        assert_eq!(
            backfill_frontier(&conn, &res).unwrap(),
            BackfillFrontier::Frozen(1)
        );
        resolve_reservation(&conn, rid, "invalidated", "test", 1008).unwrap();

        // Unknown versions must surface as unsupported, never as a guess.
        create_reservation(&conn, protected, 99, &[], 1009).unwrap();
        let res = active_reservation(&conn).unwrap().unwrap();
        assert_eq!(
            backfill_frontier(&conn, &res).unwrap(),
            BackfillFrontier::Unsupported(99)
        );
    }

    #[test]
    fn blockers_advance_only_while_leased_in_a_live_state() {
        let conn = open_in_memory().unwrap();
        let job = insert_job(&conn, &submit_params("blocker", 2), 1000).unwrap();
        let row = job_row(&conn, job).unwrap().unwrap();
        let attempt = create_attempt_with_lease(&conn, &row, "token", 1001).unwrap();

        assert!(!any_blockers_advancing(&conn, &[]).unwrap());
        assert!(any_blockers_advancing(&conn, &[attempt.id]).unwrap());

        // Orphaned/quarantined attempts keep their lease but stop advancing:
        // the backfill window must not stay open on their account.
        set_attempt_state(&conn, attempt.id, AttemptState::Orphaned, None).unwrap();
        assert!(!any_blockers_advancing(&conn, &[attempt.id]).unwrap());

        set_attempt_state(&conn, attempt.id, AttemptState::Running, None).unwrap();
        assert!(any_blockers_advancing(&conn, &[attempt.id]).unwrap());
        release_lease(&conn, attempt.id, 2000).unwrap();
        assert!(!any_blockers_advancing(&conn, &[attempt.id]).unwrap());
    }

    #[test]
    fn job_sequence_never_decreases_after_deleting_the_newest_job() {
        let conn = open_in_memory().unwrap();
        insert_job(&conn, &submit_params("a", 1), 1000).unwrap();
        let b = insert_job(&conn, &submit_params("b", 1), 1001).unwrap();
        assert_eq!(max_job_seq(&conn).unwrap(), b);
        // Retention-style deletion of the highest row must not lower the
        // frozen backfill cutoff source.
        conn.execute("DELETE FROM jobs WHERE id = ?1", [b]).unwrap();
        assert_eq!(max_job_seq(&conn).unwrap(), b);
        let c = insert_job(&conn, &submit_params("c", 1), 1002).unwrap();
        assert!(c > b, "ids are never reused");
    }

    #[test]
    fn operations_are_idempotent_and_conflict_on_reuse() {
        let conn = open_in_memory().unwrap();
        insert_operation(&conn, "k1", "submit", "hash-a", "{\"jobId\":1}", 1000).unwrap();
        let (hash, response) = lookup_operation(&conn, "k1").unwrap().unwrap();
        assert_eq!(hash, "hash-a");
        assert_eq!(response, "{\"jobId\":1}");
        // Reusing the key is a constraint violation; the coordinator turns a
        // hash mismatch into a stable conflict error before inserting.
        assert!(insert_operation(&conn, "k1", "submit", "hash-b", "{}", 1001).is_err());
        assert!(lookup_operation(&conn, "missing").unwrap().is_none());
    }

    #[test]
    fn events_are_read_from_a_durable_monotonic_cursor() {
        let conn = open_in_memory().unwrap();
        let job = insert_job(&conn, &submit_params("event-job", 1), 1000).unwrap();
        append_event(&conn, Some(job), None, "job_submitted", "client", None).unwrap();
        append_event(&conn, Some(job), None, "job_succeeded", "daemon", None).unwrap();

        assert_eq!(latest_event_id(&conn).unwrap(), 2);
        let events = events_after(&conn, 0, 1).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].id, 1);
        assert_eq!(events[0].job_name.as_deref(), Some("event-job"));
        let events = events_after(&conn, events[0].id, 10).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].id, 2);
        assert_eq!(events[0].event_type, "job_succeeded");
    }

    #[test]
    fn job_event_pages_preserve_transitions_across_unrelated_events() {
        let conn = open_in_memory().unwrap();
        let job = insert_job(&conn, &submit_params("watched", 1), 1000).unwrap();
        let other = insert_job(&conn, &submit_params("other", 1), 1000).unwrap();
        let transitions = [
            "attempt_starting",
            "attempt_running",
            "attempt_failed",
            "job_retry_scheduled",
            "attempt_starting",
            "attempt_running",
            "job_succeeded",
        ];
        let mut expected_ids = Vec::new();
        for event in transitions {
            append_event(&conn, Some(other), None, "job_submitted", "client", None).unwrap();
            append_event(&conn, Some(job), None, event, "daemon", None).unwrap();
            expected_ids.push(latest_event_id(&conn).unwrap());
            append_event(&conn, None, None, "queue_paused", "client", None).unwrap();
        }
        let mut cursor = 0;
        let mut actual = Vec::new();
        loop {
            let page = job_events_after(&conn, job, cursor, 2).unwrap();
            assert!(page.len() <= 2);
            if page.is_empty() {
                break;
            }
            for event in page {
                assert_eq!(event.job_id, Some(job));
                cursor = event.id;
                actual.push((event.id, event.event_type));
            }
        }
        assert_eq!(
            actual,
            expected_ids
                .into_iter()
                .zip(transitions.map(str::to_string))
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn notification_queries_bound_job_names() {
        let conn = open_in_memory().unwrap();
        let long_name = "x".repeat(2_000);
        let job = insert_job(&conn, &submit_params(&long_name, 1), 1000).unwrap();
        update_job_state(&conn, job, JobState::Running, None, 1001).unwrap();
        append_event(&conn, Some(job), None, "attempt_running", "runner", None).unwrap();

        let names = bounded_job_names_in_state(&conn, JobState::Running, 80, 5).unwrap();
        assert_eq!(names[0].1.chars().count(), 80);
        let events = events_after(&conn, 0, 256).unwrap();
        assert_eq!(events[0].job_name.as_ref().unwrap().chars().count(), 80);
    }
}
