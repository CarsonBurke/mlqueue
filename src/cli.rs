//! The `mlq` CLI: argument parsing, environment capture, idempotency-key
//! generation, and human/JSON rendering of daemon replies.

use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Seek, SeekFrom, Write};
use std::num::NonZeroU8;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::{Args, Parser, Subcommand};

use crate::cli_view::{
    self, JobSpec, LOGS_BOUNDED_MAX_BYTES, SEE_MAX_BYTES, SEE_STDERR_TAIL_DEFAULT,
    SEE_STDOUT_TAIL_DEFAULT, STATUS_FINISHED_DEFAULT_LIMIT, STATUS_RECENT_DEFAULT_LIMIT,
    StatusOptions, expand_job_specs,
};
use crate::client::{self, ClientError};
use crate::domain::{
    AttemptState, DEFAULT_YIELD_EXIT_CODE, DependencyCondition, JobId, YieldPolicy, YieldSignal,
    now_ms,
};
use crate::paths::Paths;
use crate::protocol::{
    DependencySpec, EventView, JobView, ListParams, LogPathsView, Op, Reply, ResolveAs,
    SubmitParams,
};
use crate::resources::Declared;
use crate::systemd::{self, DAEMON_SERVICE};
use crate::update;

/// Environment variables captured by default at submission. Everything else
/// must be passed explicitly via `--env` or `--inherit-env`.
const BASELINE_ENV: &[&str] = &["PATH", "HOME", "USER", "LOGNAME", "SHELL", "LANG", "TMPDIR"];

const SENSITIVE_MARKERS: &[&str] = &[
    "TOKEN",
    "SECRET",
    "PASSWORD",
    "PASSWD",
    "APIKEY",
    "API_KEY",
    "CREDENTIAL",
    "PRIVATE",
];

#[derive(Parser)]
#[command(
    name = "mlq",
    version,
    about = "Machine-wide queue for local ML commands (talks to mlqd)"
)]
struct Cli {
    /// Durable idempotency key; pass the same key to safely rerun a whole
    /// invocation after losing its output. Generated automatically otherwise.
    #[arg(long, global = true)]
    idempotency_key: Option<String>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Submit a command to the queue.
    Submit(SubmitArgs),
    /// Show compact queue state, host/GPU headroom, active runs, and recent outcomes.
    Status(StatusArgs),
    /// Query and filter active and historical jobs beyond the status window.
    #[command(alias = "ls")]
    List(ListArgs),
    /// Stream queue snapshots as newline-delimited JSON (one complete snapshot
    /// per line, flushed immediately) for programmatic consumers.
    Subscribe,
    /// Announce queue transitions through the local `tts` command.
    FollowTts {
        /// Override the backend selected by the local `tts` configuration.
        #[arg(long)]
        tts_backend: Option<String>,
    },
    /// Show one or more jobs in detail, including attempts and resource peaks.
    Show {
        /// One or more job IDs, comma lists, or ranges (e.g. 42, 42,43, 42-45).
        #[arg(required = true)]
        jobs: Vec<JobSpec>,
        /// Print the full command line without truncating long inline scripts.
        #[arg(long, alias = "full")]
        full_command: bool,
        #[arg(long)]
        json: bool,
    },
    /// Inspect one job: detail plus bounded stdout and stderr tails. Omit JOB
    /// to pick the most recently submitted job.
    See {
        job: Option<JobId>,
        /// Lines to show from the end of stdout (and stderr, capped at 30 unless set).
        #[arg(short = 'n', long, conflicts_with = "all")]
        tail: Option<usize>,
        /// Print complete stdout and stderr without tail truncation.
        #[arg(long, conflicts_with = "tail")]
        all: bool,
        /// Show only stderr (omit stdout).
        #[arg(long)]
        stderr: bool,
        /// Print the full command line without truncation.
        #[arg(long, alias = "full")]
        full_command: bool,
        #[arg(long)]
        json: bool,
    },
    /// Print (or follow) an attempt's captured output.
    Logs {
        job: JobId,
        /// Attempt number (defaults to the latest attempt).
        #[arg(long)]
        attempt: Option<i64>,
        /// Read stderr instead of stdout.
        #[arg(long, conflicts_with = "both")]
        stderr: bool,
        /// Print both stdout and stderr (omitting empty streams).
        #[arg(short = 'b', long, conflicts_with_all = ["stderr", "follow"])]
        both: bool,
        /// Show only the last N lines (combinable with --follow).
        #[arg(short = 'n', long, conflicts_with_all = ["head", "path"])]
        tail: Option<usize>,
        /// Show only the first N lines.
        #[arg(long, conflicts_with_all = ["tail", "follow", "path"])]
        head: Option<usize>,
        /// Print the log file path(s) instead of contents.
        #[arg(long, conflicts_with_all = ["follow", "tail", "head"])]
        path: bool,
        #[arg(long, short = 'f')]
        follow: bool,
    },
    /// Subscribe to one or more jobs until terminal (or --any for first done).
    /// Exits with the command's outcome (or 128+signal), 124 on --timeout,
    /// or 200 if mlqd stays unreachable past --reconnect-timeout.
    Follow(crate::follow::FollowArgs),
    /// Cancel one or more jobs. Running work receives SIGTERM; --force
    /// escalates to SIGKILL after the configured grace period.
    Cancel {
        #[arg(required = true)]
        jobs: Vec<JobSpec>,
        #[arg(long)]
        force: bool,
        #[arg(long)]
        json: bool,
    },
    /// Ask a running job that opted in with --yield-signal to checkpoint and
    /// exit, returning it to the back of its priority class under the same
    /// job ID. The command chooses when to exit (or not to); mlq never
    /// escalates. An operator action: requires a terminal unless the daemon
    /// config sets allow_noninteractive_yield.
    Yield {
        job: JobId,
        /// Why the job is being yielded; recorded in the job's history.
        #[arg(long)]
        reason: String,
        /// Requeue the job held, so it resumes only after `mlq release`.
        #[arg(long)]
        hold: bool,
        #[arg(long)]
        json: bool,
    },
    /// Hold one or more queued jobs so the scheduler skips them.
    Hold {
        #[arg(required = true)]
        jobs: Vec<JobSpec>,
        #[arg(long)]
        json: bool,
    },
    /// Release one or more held jobs back to the queue.
    Release {
        #[arg(required = true)]
        jobs: Vec<JobSpec>,
        #[arg(long)]
        json: bool,
    },
    /// Stop new runs from starting. Queued work stays queued; running work continues.
    Pause {
        #[arg(long)]
        json: bool,
    },
    /// Resume admissions after `pause`.
    Unpause {
        #[arg(long)]
        json: bool,
    },

    /// Requeue one or more failed or lost jobs for one more attempt.
    Retry {
        #[arg(required = true)]
        jobs: Vec<JobSpec>,
        #[arg(long)]
        json: bool,
    },
    /// Change queued or live job(s)' concurrency declaration. `auto` hands
    /// the choice back to the daemon.
    SetMaxParallelRuns {
        /// Job ID, comma list, or range (e.g. 42, 42,43, 42-45).
        jobs: JobSpec,
        #[arg(value_parser = parse_max_parallel)]
        max_parallel_runs: MaxParallel,
        #[arg(long)]
        json: bool,
    },
    /// Change queued or held job(s)' resource declarations. `none` clears one.
    ///
    /// On a running job, `--memory` and `--vram` lower what admission
    /// charges its attempt (never raise it); its cpuset and memory limit
    /// stay as it started, and later attempts get the new declaration.
    SetResources {
        /// One or more job IDs, comma lists, or ranges (e.g. 42, 42,43, 42-45).
        #[arg(required = true)]
        jobs: Vec<JobSpec>,
        /// Hard memory cap (e.g. 6G): the attempt's MemoryMax.
        #[arg(long, value_parser = parse_size_or_none)]
        memory: Option<u64>,
        /// Expected VRAM (e.g. 8G, or 0 for none): charged until VRAM is
        /// measured. `none` clears it.
        #[arg(long, value_parser = parse_vram_or_none)]
        vram: Option<u64>,
        /// CPUs to grant (e.g. 4 or 0.5), instead of the learned grant.
        #[arg(long, value_parser = parse_cpus_or_none)]
        cpus: Option<u32>,
        /// Stall window (e.g. 1h), `never`, or `none` for the configured one.
        #[arg(long, value_parser = parse_stall_or_none)]
        stall_timeout: Option<u64>,
        #[arg(long)]
        json: bool,
    },
    /// Change queued or held job(s)' scheduling priority.
    SetPriority {
        /// Job ID, comma list, or range (e.g. 42, 42,43, 42-45).
        jobs: JobSpec,
        /// Higher values run before lower values; equal priorities remain FIFO.
        #[arg(allow_hyphen_values = true)]
        priority: i64,
        #[arg(long)]
        json: bool,
    },
    /// Change the per-attempt wall-clock limit of queued or live job(s).
    SetTimeLimit {
        /// Job ID, comma list, or range (e.g. 42, 42,43, 42-45).
        jobs: JobSpec,
        /// New limit (e.g. "30m", "2h"), measured from command spawn.
        #[arg(
            value_parser = humantime::parse_duration,
            required_unless_present = "clear",
            conflicts_with = "clear"
        )]
        time_limit: Option<Duration>,
        /// Remove the limit. The attempt runs until it exits or is cancelled.
        #[arg(long)]
        clear: bool,
        #[arg(long)]
        json: bool,
    },
    /// Daemon operations.
    Daemon {
        #[command(subcommand)]
        command: DaemonCommand,
    },
    /// Inspect and resolve attempts that need operator attention.
    Recover {
        #[command(subcommand)]
        command: RecoverCommand,
    },
}

#[derive(Subcommand)]
enum DaemonCommand {
    /// Report daemon liveness and counters.
    Status {
        #[arg(long)]
        json: bool,
    },
    /// Run mlqd in the foreground (this process becomes the daemon).
    Run,
    /// Install mlqd as a systemd user service and start it.
    Install {
        /// Write the unit file only; do not enable or start the service.
        #[arg(long)]
        no_enable: bool,
    },
    /// Stop, disable, and remove the systemd user service.
    Uninstall,
    /// Stage a new mlq and mlqd; the service switches to them once the
    /// queue is idle.
    Update(UpdateArgs),
}

/// With no subcommand, stage the binaries in --from. A separate systemd
/// watcher waits until no job is unfinished and no run lease is held, then
/// restarts the service on the new pair. Running jobs are never stopped.
#[derive(Args)]
#[command(args_conflicts_with_subcommands = true)]
struct UpdateArgs {
    #[command(subcommand)]
    command: Option<UpdateCommand>,
    /// Directory containing the new mlq and mlqd [default: this mlq's
    /// directory, e.g. target/release]
    #[arg(long, value_name = "DIR")]
    from: Option<PathBuf>,
    /// The daemon's systemd user unit.
    #[arg(long, default_value = systemd::DAEMON_SERVICE)]
    service: String,
}

#[derive(Subcommand)]
enum UpdateCommand {
    /// Show the staged update, if any.
    Status {
        #[arg(long)]
        json: bool,
    },
    /// Discard the staged update and any report of a failed one.
    Cancel {
        /// Also abandon an interrupted activation, leaving the daemon as it
        /// is. Check `systemctl --user status mlqd` afterwards.
        #[arg(long)]
        force: bool,
    },
    /// Wait for an idle queue and activate the staged update; run by the
    /// watcher service.
    #[command(hide = true)]
    Watch {
        #[arg(long)]
        root: PathBuf,
    },
}

#[derive(Subcommand)]
enum RecoverCommand {
    /// List orphaned and quarantined attempts.
    List {
        #[arg(long)]
        json: bool,
    },
    /// Resolve an orphaned/quarantined attempt once its processes are gone.
    Resolve {
        job: JobId,
        #[arg(long)]
        attempt: i64,
        #[arg(long = "as", value_parser = parse_resolve_as)]
        resolve_as: ResolveAsArg,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Clone, Copy)]
enum ResolveAsArg {
    Lost,
    Cancelled,
}

fn parse_resolve_as(value: &str) -> Result<ResolveAsArg, String> {
    match value {
        "lost" => Ok(ResolveAsArg::Lost),
        "cancelled" => Ok(ResolveAsArg::Cancelled),
        other => Err(format!("expected 'lost' or 'cancelled', got {other:?}")),
    }
}

#[derive(Args)]
struct StatusArgs {
    #[arg(long)]
    watch: bool,
    /// Show only finished runs.
    #[arg(short = 'f', long)]
    finished: bool,
    /// Expand held jobs instead of collapsing to a summary line.
    #[arg(long)]
    held: bool,
    /// Do not truncate queued or held sections.
    #[arg(short = 'a', long)]
    all: bool,
    /// Maximum rows per section (queued, held, or finished).
    #[arg(short = 'n', long)]
    limit: Option<usize>,
    /// Recent finished runs included in default status (0 hides them).
    #[arg(long, default_value_t = STATUS_RECENT_DEFAULT_LIMIT)]
    recent: usize,
    /// Filter jobs whose name contains TEXT (case-insensitive).
    #[arg(long = "match")]
    name_match: Option<String>,
    /// Filter jobs whose repo/worktree/cwd contains TEXT (case-insensitive).
    #[arg(long)]
    repo: Option<String>,
    /// Show raw eligibility strings and scheduler internals (window, ramping).
    #[arg(short = 'v', long)]
    verbose: bool,
    #[arg(long)]
    json: bool,
}

#[derive(Args)]
struct ListArgs {
    /// Filter by states (comma-separated: running, queued, held, failed, succeeded, cancelled, active, finished).
    #[arg(long, value_delimiter = ',')]
    state: Vec<String>,
    /// Shorthand for --state failed.
    #[arg(long)]
    failed: bool,
    /// Shorthand for --state active.
    #[arg(long)]
    active: bool,
    /// Shorthand for --state finished.
    #[arg(long)]
    finished: bool,
    /// Shorthand for --state held.
    #[arg(long)]
    held: bool,
    /// Shorthand for --state queued.
    #[arg(long)]
    queued: bool,
    /// Filter jobs whose name contains TEXT (case-insensitive).
    #[arg(long = "match")]
    name_match: Option<String>,
    /// Filter jobs whose repo/worktree/cwd contains TEXT (case-insensitive).
    #[arg(long)]
    repo: Option<String>,
    /// Show children submitted from inside JOB.
    #[arg(long)]
    parent: Option<JobId>,
    /// Only finished jobs that finished within DURATION (e.g. "2h", "30m", "1d"); active jobs always match.
    #[arg(long, value_parser = humantime::parse_duration)]
    since: Option<Duration>,
    /// Maximum jobs to return (1..=500, default 20).
    #[arg(short = 'n', long, default_value_t = 20, value_parser = clap::value_parser!(u32).range(1..=500))]
    limit: u32,
    /// Print only job IDs, one per line (for shell composition).
    #[arg(long)]
    ids: bool,
    #[arg(long)]
    json: bool,
}

#[derive(Args)]
struct SubmitArgs {
    /// Job name (defaults to the executable's basename).
    #[arg(long)]
    name: Option<String>,
    /// Working directory (defaults to the current directory), canonicalized.
    #[arg(long)]
    cwd: Option<PathBuf>,
    /// This job is safe only while the total number of concurrent managed
    /// jobs, including itself, stays at or below this value. Without it the
    /// daemon decides: one at a time under count admission, as many as the
    /// measured headroom allows under controlled admission.
    #[arg(long)]
    max_parallel_runs: Option<u32>,
    /// Hard memory cap (e.g. 6G). The attempt is killed above it; it is not
    /// what admission charges, which is learned from measured peaks.
    #[arg(long, value_parser = parse_size_arg)]
    memory: Option<u64>,
    /// Expected VRAM (e.g. 8G, or 0 for a CPU-only job). Charged until the
    /// probe has measured the command; then its measured peak is.
    #[arg(long, value_parser = parse_vram)]
    vram: Option<u64>,
    /// Kill an attempt after this long under 1% of a CPU with no GPU use and
    /// no output, after dumping its stacks (e.g. 1h, or `never`). Defaults to
    /// `isolation.stall_timeout_ms`.
    #[arg(long, value_parser = parse_stall)]
    stall_timeout: Option<u64>,
    /// CPUs to grant (e.g. 4 or 0.5) instead of the learned grant. The
    /// command sees only these CPUs, and thread pools are sized to them.
    #[arg(long, value_parser = parse_cpus_arg)]
    cpus: Option<u32>,
    /// Scheduling priority. Higher values run before lower values; jobs with
    /// equal priority remain FIFO. Running jobs are never preempted.
    #[arg(long, default_value_t = 0, allow_hyphen_values = true)]
    priority: i64,
    /// Total attempts allowed before the job fails permanently.
    #[arg(long, default_value_t = 1)]
    max_attempts: u32,
    /// Delay before an automatic retry (e.g. "30s", "5m").
    #[arg(long, value_parser = humantime::parse_duration)]
    retry_delay: Option<Duration>,
    /// Stop each attempt after this much wall-clock time (e.g. "30m", "2h").
    /// Time spent waiting in the queue is excluded; command startup and
    /// compilation are included.
    #[arg(long, value_parser = humantime::parse_duration)]
    time_limit: Option<Duration>,
    /// Opt into cooperative yield: on this signal (SIGUSR1 or SIGUSR2), the
    /// command's leader process saves a checkpoint when it can and then exits
    /// with --yield-exit-code. Only `mlq yield` sends it, at most once per
    /// attempt, and never escalates.
    #[arg(long, value_parser = parse_yield_signal)]
    yield_signal: Option<YieldSignal>,
    /// Exit code meaning "checkpointed and yielded": 3 to 125 (default 75,
    /// EX_TEMPFAIL).
    #[arg(long, requires = "yield_signal", value_parser = parse_yield_exit_code)]
    yield_exit_code: Option<NonZeroU8>,
    /// Start only after this job terminally succeeds (repeatable).
    #[arg(long = "after-success")]
    after_success: Vec<JobId>,
    /// Start after this job reaches any terminal outcome (repeatable).
    #[arg(long = "after-terminal", alias = "after-completion")]
    after_terminal: Vec<JobId>,
    /// Explicit KEY=VALUE environment entry (repeatable).
    #[arg(long = "env")]
    env: Vec<String>,
    /// Capture this variable from the submitting environment (repeatable).
    #[arg(long = "inherit-env")]
    inherit_env: Vec<String>,
    /// Inside a job, don't make this its child. A child (the default when
    /// MLQ_JOB_ID is set) ranks at least as high as its parent, is never
    /// held back by a reservation, and keeps the waiting parent from being
    /// killed as stalled.
    #[arg(long)]
    no_parent: bool,
    /// Submit directly in held state so the job will not start until released.
    #[arg(long, conflicts_with = "follow")]
    hold: bool,
    /// Print only the numeric job ID (for scripting/dependency chaining).
    #[arg(short = 'q', long, alias = "id-only", conflicts_with = "json")]
    quiet: bool,
    /// Submit and immediately follow the job until it finishes, exiting with
    /// its outcome code.
    #[arg(long, alias = "wait", conflicts_with = "hold")]
    follow: bool,
    #[arg(long)]
    json: bool,
    /// The command to run, after `--`.
    #[arg(trailing_var_arg = true, allow_hyphen_values = true, required = true)]
    command: Vec<String>,
}

fn parse_yield_signal(value: &str) -> Result<YieldSignal, String> {
    value.parse()
}

fn parse_yield_exit_code(value: &str) -> Result<NonZeroU8, String> {
    let range = crate::domain::YIELD_EXIT_CODES;
    value
        .parse::<u8>()
        .ok()
        .filter(|code| range.contains(code))
        .and_then(NonZeroU8::new)
        .ok_or_else(|| {
            format!(
                "expected an exit code from {} to {}, got {value:?}",
                range.start(),
                range.end()
            )
        })
}

pub fn main() -> Result<()> {
    let cli = Cli::parse();
    let paths = Paths::resolve()?;
    // One key per invocation: transport retries inside `client::request` and
    // user-supplied reruns with an explicit key both stay idempotent.
    let key = cli
        .idempotency_key
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());

    match cli.command {
        Command::Submit(args) => submit(&paths, args, key),
        Command::Status(args) => status(&paths, args),
        Command::List(args) => list_jobs(&paths, args),
        Command::Subscribe => subscribe(&paths),
        Command::FollowTts { tts_backend } => follow_tts(&paths, tts_backend.as_deref()),
        Command::Show {
            jobs,
            full_command,
            json,
        } => show_jobs(&paths, &expand_job_specs(&jobs)?, full_command, json),
        Command::See {
            job,
            tail,
            all,
            stderr,
            full_command,
            json,
        } => see(&paths, job, tail, all, stderr, full_command, json),
        Command::Logs {
            job,
            attempt,
            stderr,
            both,
            tail,
            head,
            path,
            follow,
        } => logs(&paths, job, attempt, stderr, both, tail, head, path, follow),
        Command::Follow(args) => {
            let code = crate::follow::run(&paths, args)?;
            if code != 0 {
                std::process::exit(code);
            }
            Ok(())
        }
        Command::Cancel { jobs, force, json } => mutate_jobs(
            &paths,
            &expand_job_specs(&jobs)?,
            |job| Op::Cancel { job, force },
            key,
            json,
        ),
        Command::Yield {
            job,
            reason,
            hold,
            json,
        } => {
            let interactive = std::io::IsTerminal::is_terminal(&std::io::stdin());
            if interactive && !confirm_yield(&paths, job, hold)? {
                bail!("yield not confirmed; job {job} was not signalled");
            }
            mutate_job(
                &paths,
                Op::Yield {
                    job,
                    reason,
                    hold,
                    interactive,
                },
                key,
                json,
            )
        }
        Command::Hold { jobs, json } => {
            mutate_jobs(&paths, &expand_job_specs(&jobs)?, |job| Op::Hold { job }, key, json)
        }
        Command::Release { jobs, json } => mutate_jobs(
            &paths,
            &expand_job_specs(&jobs)?,
            |job| Op::Release { job },
            key,
            json,
        ),
        Command::Pause { json } => mutate_pause(&paths, Op::Pause, key, json),
        Command::Unpause { json } => mutate_pause(&paths, Op::Unpause, key, json),
        Command::Retry { jobs, json } => mutate_jobs(
            &paths,
            &expand_job_specs(&jobs)?,
            |job| Op::Retry { job },
            key,
            json,
        ),
        Command::SetMaxParallelRuns {
            jobs,
            max_parallel_runs,
            json,
        } => {
            let (max_parallel_runs, exclusive) = match max_parallel_runs {
                MaxParallel::Auto => (1, false),
                MaxParallel::Limit(limit) => (limit, limit == 1),
            };
            mutate_jobs(
                &paths,
                &jobs.0,
                |job| Op::SetMaxParallelRuns {
                    job,
                    max_parallel_runs,
                    exclusive,
                },
                key,
                json,
            )
        }
        Command::SetResources {
            jobs,
            memory,
            vram,
            cpus,
            stall_timeout,
            json,
        } => {
            let resources = Declared {
                memory_bytes: memory,
                vram_bytes: vram,
                cpu_millis: cpus,
                stall_timeout_ms: stall_timeout,
            };
            mutate_jobs(
                &paths,
                &expand_job_specs(&jobs)?,
                |job| Op::SetResources { job, resources },
                key,
                json,
            )
        }
        Command::SetPriority {
            jobs,
            priority,
            json,
        } => mutate_jobs(
            &paths,
            &jobs.0,
            |job| Op::SetPriority { job, priority },
            key,
            json,
        ),
        Command::SetTimeLimit {
            jobs,
            time_limit,
            clear,
            json,
        } => {
            let time_limit_ms = if clear {
                None
            } else {
                let limit = time_limit.context("a duration or --clear is required")?;
                let millis = u64::try_from(limit.as_millis()).context("time limit is too large")?;
                if millis == 0 {
                    bail!("time limit must be at least 1ms");
                }
                Some(millis)
            };
            mutate_jobs(
                &paths,
                &jobs.0,
                |job| Op::SetTimeLimit { job, time_limit_ms },
                key,
                json,
            )
        }
        Command::Daemon {
            command: DaemonCommand::Status { json },
        } => {
            let reply = send(&paths, Op::DaemonStatus, None)?;
            let Reply::DaemonStatus(view) = reply else {
                bail!(client::unexpected("daemon status"))
            };
            if json {
                println!("{}", serde_json::to_string_pretty(&view)?);
            } else {
                println!("mlqd {} (pid {})", view.version, view.pid);
                println!("  socket:         {}", view.socket_path);
                println!("  database:       {}", view.db_path);
                println!("  active leases:  {}", view.active_leases);
                println!("  queued jobs:    {}", view.queued_jobs);
                if view.paused {
                    println!("  paused");
                }
                if view.admission_blocked {
                    println!("  admission blocked");
                }
            }
            Ok(())
        }
        Command::Daemon {
            command: DaemonCommand::Run,
        } => daemon_run(),
        Command::Daemon {
            command: DaemonCommand::Install { no_enable },
        } => daemon_install(no_enable),
        Command::Daemon {
            command: DaemonCommand::Uninstall,
        } => daemon_uninstall(&paths),
        Command::Daemon {
            command: DaemonCommand::Update(args),
        } => daemon_update(&paths, args),
        Command::Recover { command } => match command {
            RecoverCommand::List { json } => {
                let reply = send(&paths, Op::RecoverList, None)?;
                let Reply::RecoverList { attempts } = reply else {
                    bail!(client::unexpected("recover list"))
                };
                if json {
                    println!("{}", serde_json::to_string_pretty(&attempts)?);
                } else if attempts.is_empty() {
                    println!("no attempts need recovery");
                } else {
                    println!("{:<6} {:<9} {:<12} MESSAGE", "JOB", "ATTEMPT", "STATE");
                    for attempt in attempts {
                        println!(
                            "{:<6} {:<9} {:<12} {}",
                            attempt.job_id,
                            attempt.number,
                            attempt.state,
                            attempt.message.as_deref().unwrap_or("-")
                        );
                    }
                }
                Ok(())
            }
            RecoverCommand::Resolve {
                job,
                attempt,
                resolve_as,
                json,
            } => {
                let resolve_as = match resolve_as {
                    ResolveAsArg::Lost => ResolveAs::Lost,
                    ResolveAsArg::Cancelled => ResolveAs::Cancelled,
                };
                mutate_job(
                    &paths,
                    Op::RecoverResolve {
                        job,
                        attempt,
                        resolve_as,
                    },
                    key,
                    json,
                )
            }
        },
    }
}

fn daemon_unreachable(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<ClientError>(),
        Some(ClientError::Unavailable { .. })
    )
}

fn send(paths: &Paths, op: Op, key: Option<String>) -> Result<Reply> {
    match client::request(paths, op, key) {
        Ok(reply) => Ok(reply),
        Err(ClientError::Daemon(body)) => bail!("{}: {}", body.code, body.message),
        Err(err) => Err(err.into()),
    }
}

/// Ask the person at the terminal to confirm a yield. A terminal on stdin is
/// all the daemon is told, and agent harnesses that run commands in a
/// pseudo-terminal have one too; the prompt makes passing the gate an answer
/// to a question rather than a side effect of how the command was run.
fn confirm_yield(paths: &Paths, job: JobId, hold: bool) -> Result<bool> {
    use std::io::Write as _;

    let Reply::Job { job } = send(paths, Op::Show { job }, None)? else {
        bail!(client::unexpected("job"))
    };
    let afterwards = if hold {
        "held until `mlq release`"
    } else {
        "requeued behind the work waiting at its priority"
    };
    eprint!(
        "Yield job {} [{}] ({}, attempt {})? It is asked to checkpoint and exit, then {afterwards}. [y/N] ",
        job.id, job.name, job.state, job.attempt_count
    );
    std::io::stderr().flush()?;
    let mut answer = String::new();
    std::io::stdin().read_line(&mut answer)?;
    Ok(matches!(
        answer.trim().to_ascii_lowercase().as_str(),
        "y" | "yes"
    ))
}

fn mutate_job(paths: &Paths, op: Op, key: String, json: bool) -> Result<()> {
    let reply = send(paths, op.clone(), Some(key))?;
    let Reply::Job { job } = reply else {
        bail!(client::unexpected("job"))
    };
    if json {
        println!("{}", serde_json::to_string_pretty(&job)?);
    } else {
        println!("{}", format_mutation_message(&op, &job));
    }
    Ok(())
}

fn mutate_jobs(
    paths: &Paths,
    jobs: &[JobId],
    build_op: impl Fn(JobId) -> Op,
    key: String,
    json: bool,
) -> Result<()> {
    if jobs.len() == 1 {
        return mutate_job(paths, build_op(jobs[0]), key, json);
    }
    let mut updated = Vec::new();
    let mut failures = 0usize;
    for (index, &id) in jobs.iter().enumerate() {
        let op = build_op(id);
        let item_key = format!("{key}:{id}");
        match send(paths, op.clone(), Some(item_key)) {
            Ok(Reply::Job { job }) => {
                if json {
                    updated.push(job);
                } else {
                    println!("{}", format_mutation_message(&op, &job));
                }
            }
            Ok(_) => {
                eprintln!("error: job {id}: {}", client::unexpected("job"));
                failures += 1;
            }
            // Every later request would wait out the same retries.
            Err(err) if daemon_unreachable(&err) => {
                if json {
                    println!("{}", serde_json::to_string_pretty(&updated)?);
                }
                bail!(
                    "{err:#}\nstopped at job {id}: {} of {} jobs not updated",
                    jobs.len() - index,
                    jobs.len()
                );
            }
            Err(err) => {
                eprintln!("error: job {id}: {err:#}");
                failures += 1;
            }
        }
    }
    if json {
        println!("{}", serde_json::to_string_pretty(&updated)?);
    }
    if failures > 0 {
        bail!("{failures} of {} job updates failed", jobs.len());
    }
    Ok(())
}

fn mutate_pause(paths: &Paths, op: Op, key: String, json: bool) -> Result<()> {
    let reply = send(paths, op.clone(), Some(key))?;
    let Reply::Paused { paused } = reply else {
        bail!(client::unexpected("paused"))
    };
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({ "paused": paused }))?
        );
    } else if matches!(op, Op::Pause) {
        println!("queue paused");
    } else {
        println!("queue unpaused");
    }
    Ok(())
}

/// Human-readable result of a mutating op. Cancel of live work is asynchronous
/// (state stays starting/running until the process group drains), so that path
/// reports intent rather than a false "is now running".
fn format_mutation_message(op: &Op, job: &JobView) -> String {
    if let Op::Cancel { force, .. } = op
        && matches!(
            job.state.as_str(),
            "starting" | "running" | "needs_attention"
        )
    {
        let force = if *force { " (force)" } else { "" };
        return format!("job {} [{}] cancel requested{force}", job.id, job.name);
    }

    if matches!(op, Op::Yield { .. })
        && let (Some(request), Some(policy)) = (&job.yield_request, job.yield_policy)
    {
        // Report the standing request: a repeat changes nothing, and the
        // signal it asked for may already have been sent and declined.
        let requeue = if request.hold { "held" } else { "queued" };
        let status = if request.delivered {
            format!(
                "{} was already sent and is not sent again; the command owes the yield at its next checkpoint",
                policy.signal
            )
        } else {
            "yield requested".to_string()
        };
        return format!(
            "job {} [{}] {status}; it returns {requeue} if the command exits with code {}",
            job.id, job.name, policy.exit_code
        );
    }

    if matches!(op, Op::SetMaxParallelRuns { .. }) {
        let auto = job.resources.as_ref().is_some_and(|r| r.max_parallel_auto);
        return if auto {
            format!("job {} [{}] maxParallelRuns is now auto", job.id, job.name)
        } else {
            format!(
                "job {} [{}] maxParallelRuns is now {}",
                job.id, job.name, job.max_parallel_runs
            )
        };
    }

    if matches!(op, Op::SetResources { .. }) {
        let declared = job.resources.as_ref().map(|r| r.declared).unwrap_or_default();
        return format!(
            "job {} [{}] resources are now {}",
            job.id,
            job.name,
            cli_view::describe_declared(&declared)
        );
    }

    if matches!(op, Op::SetPriority { .. }) {
        return format!(
            "job {} [{}] priority is now {}",
            job.id, job.name, job.priority
        );
    }

    if matches!(op, Op::SetTimeLimit { .. }) {
        return match job.time_limit_ms {
            Some(limit) => format!(
                "job {} [{}] time limit is now {}",
                job.id,
                job.name,
                humantime::format_duration(Duration::from_millis(limit))
            ),
            None => format!("job {} [{}] time limit cleared", job.id, job.name),
        };
    }

    let extra = match (&job.eligibility, &job.state_reason) {
        (_, Some(reason)) => format!(" ({reason})"),
        (Some(reason), _) => format!(" ({reason})"),
        _ => String::new(),
    };
    format!(
        "job {} [{}] is now {}{}",
        job.id, job.name, job.state, extra
    )
}

fn submit(paths: &Paths, args: SubmitArgs, key: String) -> Result<()> {
    if args.command.is_empty() {
        bail!("a command is required after `--`");
    }
    let cwd = match args.cwd {
        Some(dir) => dir,
        None => std::env::current_dir()?,
    };
    let cwd = cwd
        .canonicalize()
        .with_context(|| format!("canonicalizing working directory {}", cwd.display()))?;

    // Documented baseline, then client-resolved --inherit-env, then explicit
    // --env (highest precedence). The daemon persists exactly this map.
    let mut env: BTreeMap<String, String> = BTreeMap::new();
    for name in BASELINE_ENV {
        if let Ok(value) = std::env::var(name) {
            env.insert((*name).to_string(), value);
        }
    }
    // Submitted from inside a job: that job waits on this one.
    if !args.no_parent
        && let Ok(parent) = std::env::var("MLQ_JOB_ID")
    {
        env.insert(crate::db::PARENT_ENV.to_string(), parent);
    }
    for name in &args.inherit_env {
        let value = std::env::var(name)
            .with_context(|| format!("--inherit-env {name}: variable is not set"))?;
        env.insert(name.clone(), value);
    }
    for entry in &args.env {
        let (name, value) = entry
            .split_once('=')
            .with_context(|| format!("--env {entry:?} is not KEY=VALUE"))?;
        env.insert(name.to_string(), value.to_string());
    }
    for name in env.keys() {
        let upper = name.to_uppercase();
        if SENSITIVE_MARKERS
            .iter()
            .any(|marker| upper.contains(marker))
        {
            eprintln!(
                "warning: environment variable {name} looks sensitive; it will be stored \
                 in plaintext in the queue database. Prefer a credential file read by the \
                 workload at launch."
            );
        }
    }

    let name = match args.name {
        Some(name) => name,
        None => PathBuf::from(&args.command[0])
            .file_name()
            .map(|base| base.to_string_lossy().into_owned())
            .unwrap_or_else(|| args.command[0].clone()),
    };
    let time_limit_ms = args
        .time_limit
        .map(|limit| {
            let millis = u64::try_from(limit.as_millis()).context("--time-limit is too large")?;
            if millis == 0 {
                bail!("--time-limit must be at least 1ms");
            }
            Ok(millis)
        })
        .transpose()?;
    let retry_delay_ms = args
        .retry_delay
        .map(|delay| u64::try_from(delay.as_millis()).context("--retry-delay is too large"))
        .transpose()?
        .unwrap_or(0);
    let params = SubmitParams {
        name,
        cwd: cwd.display().to_string(),
        args: args.command,
        env,
        max_parallel_runs: args.max_parallel_runs.unwrap_or(1),
        exclusive: args.max_parallel_runs == Some(1),
        resources: Declared {
            memory_bytes: args.memory,
            vram_bytes: args.vram,
            cpu_millis: args.cpus,
            stall_timeout_ms: args.stall_timeout,
        },
        priority: args.priority,
        max_attempts: args.max_attempts,
        retry_delay_ms,
        time_limit_ms,
        yield_policy: args.yield_signal.map(|signal| YieldPolicy {
            signal,
            exit_code: args.yield_exit_code.unwrap_or(DEFAULT_YIELD_EXIT_CODE),
        }),
        dependencies: args
            .after_terminal
            .into_iter()
            .map(|job| DependencySpec {
                job,
                condition: DependencyCondition::Terminal,
            })
            .chain(args.after_success.into_iter().map(|job| DependencySpec {
                job,
                condition: DependencyCondition::Succeeded,
            }))
            .collect(),
        hold: args.hold,
    };
    let reply = match client::request(paths, Op::Submit(params), Some(key)) {
        Ok(reply) => reply,
        Err(ClientError::Daemon(body))
            if args.hold && body.code == crate::protocol::error_codes::MALFORMED_REQUEST =>
        {
            bail!(
                "the running mlqd does not support `submit --hold` yet; upgrade mlqd"
            );
        }
        Err(ClientError::Daemon(body)) => bail!("{}: {}", body.code, body.message),
        Err(err) => return Err(err.into()),
    };
    let Reply::Submitted { mut job } = reply else {
        bail!(client::unexpected("submitted job"))
    };
    ContextCache::default().enrich(&mut job);
    if args.follow {
        if !args.quiet && !args.json {
            eprintln!("submitted job {} [{}]; following...", job.id, job.name);
        }
        let code = crate::follow::run(paths, crate::follow::FollowArgs::for_single(job.id, args.json))?;
        if code != 0 {
            std::process::exit(code);
        }
        return Ok(());
    }
    if args.json {
        println!("{}", serde_json::to_string_pretty(&job)?);
    } else if args.quiet {
        println!("{}", job.id);
    } else {
        println!("{}", format_submit_message(&job));
    }
    Ok(())
}

fn format_submit_message(job: &JobView) -> String {
    let mut extras = Vec::new();
    if job.priority != 0 {
        extras.push(format!("pri={}", job.priority));
    }
    if !cli_view::is_auto_parallel(job) {
        extras.push(format!("max={}", job.max_parallel_runs));
    }
    if let Some(limit) = job.time_limit_ms {
        extras.push(format!("limit={}", cli_view::fmt_duration_ms(limit)));
    }
    if let Some(resources) = &job.resources
        && !resources.declared.is_empty()
    {
        extras.push(cli_view::describe_declared(&resources.declared));
    }
    if !job.dependencies.is_empty() {
        let deps: Vec<String> = job.dependencies.iter().map(|d| d.parent.to_string()).collect();
        extras.push(format!("after={}", deps.join(",")));
    }
    if let Some(context) = &job.context {
        extras.push(format!("({})", context.label()));
    }
    if extras.is_empty() {
        format!("job {} {} [{}]", job.id, job.state, job.name)
    } else {
        format!(
            "job {} {} [{}] {}",
            job.id,
            job.state,
            job.name,
            extras.join(" ")
        )
    }
}

/// Older daemons have only cwd. Resolve those snapshots locally and cache each
/// directory for the lifetime of a watch/stream; persisted context wins.
#[derive(Default)]
struct ContextCache(HashMap<String, Option<crate::job_context::JobContext>>);

impl ContextCache {
    fn enrich_jobs(&mut self, jobs: &mut [JobView]) {
        let current: std::collections::HashSet<_> =
            jobs.iter().map(|job| job.cwd.clone()).collect();
        self.0.retain(|cwd, _| current.contains(cwd));
        for job in jobs {
            self.enrich(job);
        }
    }

    fn enrich(&mut self, job: &mut JobView) {
        if job.context.is_none() {
            job.context = self
                .0
                .entry(job.cwd.clone())
                .or_insert_with(|| crate::job_context::discover(std::path::Path::new(&job.cwd)))
                .clone();
        }
    }
}

fn status(paths: &Paths, args: StatusArgs) -> Result<()> {
    let opts = StatusOptions {
        finished_only: args.finished,
        show_held: args.held,
        show_all: args.all,
        limit: args.limit,
        recent: args.recent,
        name_match: args.name_match.clone(),
        repo_match: args.repo.clone(),
        verbose: args.verbose,
    };
    let mut contexts = ContextCache::default();
    loop {
        // `--json` keeps the `StatusView` shape scripts already parse.
        if args.finished && !args.json {
            let list_params = ListParams {
                states: vec!["finished".into()],
                name_contains: args.name_match.clone(),
                cwd_contains: args.repo.clone(),
                parent: None,
                since_ms: None,
                limit: if args.all {
                    500
                } else {
                    args.limit
                        .unwrap_or(STATUS_FINISHED_DEFAULT_LIMIT)
                        .clamp(1, 500) as u32
                },
                compact: true,
            };
            match client::request(paths, Op::List(list_params), None) {
                Ok(Reply::Jobs { mut jobs, total }) => {
                    contexts.enrich_jobs(&mut jobs);
                    if args.watch {
                        print!("\x1b[2J\x1b[H");
                    }
                    let refs: Vec<&JobView> = jobs.iter().collect();
                    print!(
                        "{}",
                        cli_view::render_finished_only(&refs, Some(total), &opts, now_ms())
                    );
                    std::io::stdout().flush()?;
                    if !args.watch {
                        return Ok(());
                    }
                    std::thread::sleep(Duration::from_secs(2));
                    continue;
                }
                // Fall back to Op::Status if talking to an older mlqd without Op::List.
                Err(ClientError::Daemon(body))
                    if body.code == crate::protocol::error_codes::MALFORMED_REQUEST => {}
                Err(ClientError::Daemon(body)) => bail!("{}: {}", body.code, body.message),
                Err(err) => return Err(err.into()),
                Ok(_) => bail!(client::unexpected("jobs")),
            }
        }

        let reply = send(paths, Op::Status, None)?;
        let Reply::Status(mut view) = reply else {
            bail!(client::unexpected("status"))
        };
        if args.json {
            if args.finished {
                view.jobs.retain(|job| job.finished_at.is_some());
            } else {
                view.jobs.retain(|job| job.finished_at.is_none());
            }
            if args.name_match.is_some() || args.repo.is_some() {
                view.jobs.retain(|job| {
                    cli_view::job_matches_filters(
                        job,
                        args.name_match.as_deref(),
                        args.repo.as_deref(),
                    )
                });
            }
            contexts.enrich_jobs(&mut view.jobs);
            println!("{}", serde_json::to_string_pretty(&view)?);
        } else {
            contexts.enrich_jobs(&mut view.jobs);
            if args.watch {
                // Clear screen and home the cursor.
                print!("\x1b[2J\x1b[H");
            }
            print!("{}", cli_view::render_status(&view, &opts, now_ms()));
            std::io::stdout().flush()?;
        }
        if !args.watch {
            return Ok(());
        }
        std::thread::sleep(Duration::from_secs(2));
    }
}

fn list_jobs(paths: &Paths, args: ListArgs) -> Result<()> {
    let mut states = args.state;
    if args.failed {
        states.push("failed".into());
    }
    if args.active {
        states.push("active".into());
    }
    if args.finished {
        states.push("finished".into());
    }
    if args.held {
        states.push("held".into());
    }
    if args.queued {
        states.push("queued".into());
    }
    let since_ms = args
        .since
        .map(|d| i64::try_from(d.as_millis()).context("--since is too large"))
        .transpose()?;
    let params = ListParams {
        states,
        name_contains: args.name_match,
        cwd_contains: args.repo,
        parent: args.parent,
        since_ms,
        limit: args.limit,
        compact: !args.json,
    };
    let reply = match client::request(paths, Op::List(params), None) {
        Ok(reply) => reply,
        Err(ClientError::Daemon(body))
            if body.code == crate::protocol::error_codes::MALFORMED_REQUEST =>
        {
            bail!(
                "the running mlqd does not support `mlq list` yet; upgrade mlqd or use `mlq status`"
            );
        }
        Err(ClientError::Daemon(body)) => bail!("{}: {}", body.code, body.message),
        Err(err) => return Err(err.into()),
    };
    let Reply::Jobs { mut jobs, total } = reply else {
        bail!(client::unexpected("jobs"))
    };
    ContextCache::default().enrich_jobs(&mut jobs);
    if args.ids {
        for job in &jobs {
            println!("{}", job.id);
        }
        // IDs feed control commands: a silently partial list is a hazard.
        if total > jobs.len() as u64 {
            eprintln!(
                "[mlq] {} of {total} matching jobs listed; raise -n to include the rest",
                jobs.len()
            );
        }
    } else if args.json {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "jobs": jobs,
                "total": total,
            }))?
        );
    } else {
        print!("{}", cli_view::render_list(&jobs, total, now_ms()));
    }
    Ok(())
}

fn show_jobs(paths: &Paths, job_ids: &[JobId], full_command: bool, json: bool) -> Result<()> {
    let mut contexts = ContextCache::default();
    if job_ids.len() == 1 {
        let reply = send(paths, Op::Show { job: job_ids[0] }, None)?;
        let Reply::Job { mut job } = reply else {
            bail!(client::unexpected("job"))
        };
        contexts.enrich(&mut job);
        if json {
            println!("{}", serde_json::to_string_pretty(&job)?);
        } else {
            print!("{}", cli_view::render_job_detail(&job, full_command, now_ms()));
        }
        return Ok(());
    }

    let mut found = Vec::new();
    let mut failures = 0usize;
    let mut printed = 0usize;
    let now = now_ms();
    for &id in job_ids {
        match send(paths, Op::Show { job: id }, None) {
            Err(err) if daemon_unreachable(&err) => return Err(err),
            Ok(Reply::Job { mut job }) => {
                contexts.enrich(&mut job);
                if json {
                    found.push(job);
                } else {
                    if printed > 0 {
                        println!();
                    }
                    print!("{}", cli_view::render_job_detail(&job, full_command, now));
                    printed += 1;
                }
            }
            Ok(_) => {
                eprintln!("error: job {id}: {}", client::unexpected("job"));
                failures += 1;
            }
            Err(err) => {
                eprintln!("error: job {id}: {err:#}");
                failures += 1;
            }
        }
    }
    if json {
        println!("{}", serde_json::to_string_pretty(&found)?);
    }
    if failures > 0 {
        bail!("{failures} of {} jobs could not be shown", job_ids.len());
    }
    Ok(())
}

/// Machine-facing stream: one compact JSON snapshot per line, no rendering and
/// no colours, ending with exit 0 when the daemon shuts down cleanly.
fn subscribe(paths: &Paths) -> Result<()> {
    let mut out = std::io::stdout().lock();
    let mut contexts = ContextCache::default();
    let result = client::subscribe(paths, |mut view| {
        contexts.enrich_jobs(&mut view.jobs);
        serde_json::to_writer(&mut out, &view)?;
        out.write_all(b"\n")?;
        // A consumer must see each snapshot as it happens, not per block.
        out.flush()?;
        Ok(())
    });
    match result {
        Ok(()) => Ok(()),
        Err(ClientError::Daemon(body)) => bail!("{}: {}", body.code, body.message),
        Err(err) => Err(err.into()),
    }
}

fn follow_tts(paths: &Paths, tts_backend: Option<&str>) -> Result<()> {
    use std::os::fd::AsRawFd;

    paths.ensure_dirs()?;
    let mut follower_lock = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(paths.follow_tts_lock())
        .with_context(|| format!("opening {}", paths.follow_tts_lock().display()))?;
    let lock_result =
        unsafe { libc::flock(follower_lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if lock_result != 0 {
        let error = std::io::Error::last_os_error();
        if error.kind() == std::io::ErrorKind::WouldBlock {
            bail!("another mlq follow-tts process is already running");
        }
        return Err(error).context("locking the follow-tts singleton");
    }
    follower_lock.set_len(0)?;
    writeln!(follower_lock, "{}", std::process::id())?;

    let reply = send(paths, Op::FollowTtsSnapshot, None)?;
    let Reply::FollowTtsSnapshot(snapshot) = reply else {
        bail!(client::unexpected("follow TTS snapshot"))
    };
    let mut cursor = snapshot.latest_event_id;

    println!("following queue with TTS announcements (Ctrl-C to stop)");
    let mut running = snapshot
        .running_jobs
        .iter()
        .map(|job| spoken_job_name(job.id, &job.name))
        .collect::<Vec<_>>();
    if snapshot.additional_running_jobs > 0 {
        running.push(format!("{} more", snapshot.additional_running_jobs));
    }
    let body = if running.is_empty() {
        "Queue monitor started. No runs are currently active.".to_string()
    } else {
        format!(
            "Queue monitor started. Currently running: {}.",
            running.join(", ")
        )
    };
    speak_tts(tts_backend, "ML queue monitor", &body);

    let mut daemon_unavailable = false;
    loop {
        std::thread::sleep(Duration::from_secs(1));
        let mut events = match follow_tts_events(paths, &mut cursor) {
            Ok(events) => {
                if daemon_unavailable {
                    eprintln!("mlqd is reachable again; resumed TTS monitoring");
                    daemon_unavailable = false;
                }
                events
            }
            Err(error) => {
                if !daemon_unavailable {
                    eprintln!("warning: lost contact with mlqd: {error:#}; retrying");
                    daemon_unavailable = true;
                }
                continue;
            }
        };
        if events.is_empty() {
            continue;
        }
        // Give the scheduler one tick to pair a completion with the work it
        // admits next, producing one useful utterance instead of two.
        std::thread::sleep(Duration::from_millis(350));
        match follow_tts_events(paths, &mut cursor) {
            Ok(more) => events.extend(more),
            Err(error) => {
                eprintln!("warning: lost contact with mlqd: {error:#}; retrying");
                daemon_unavailable = true;
            }
        }
        if let Some(body) = follow_tts_announcement(&events) {
            println!("{body}");
            speak_tts(tts_backend, "ML queue update", &body);
        }
    }
}

fn follow_tts_events(paths: &Paths, cursor: &mut i64) -> Result<Vec<EventView>> {
    const PAGE_SIZE: u32 = 256;

    let mut all = Vec::new();
    let mut next_cursor = *cursor;
    loop {
        let reply = send(
            paths,
            Op::Events {
                after: next_cursor,
                limit: PAGE_SIZE,
            },
            None,
        )?;
        let Reply::Events { events } = reply else {
            bail!(client::unexpected("events"))
        };
        let full_page = events.len() == PAGE_SIZE as usize;
        if let Some(last) = events.last() {
            next_cursor = last.id;
        }
        all.extend(events);
        if !full_page {
            *cursor = next_cursor;
            return Ok(all);
        }
    }
}

fn follow_tts_announcement(events: &[EventView]) -> Option<String> {
    let mut outcomes = Vec::new();
    let mut started = BTreeMap::new();
    for event in events {
        let name = || spoken_event_job(event);
        match event.event_type.as_str() {
            "job_succeeded" => {
                outcomes.push(format!("{} finished successfully", name()));
                started.remove(&event.job);
            }
            "job_failed" => {
                outcomes.push(format!("{} failed", name()));
                started.remove(&event.job);
            }
            "job_cancelled" => {
                outcomes.push(format!("{} was cancelled", name()));
                started.remove(&event.job);
            }
            "job_lost" => {
                outcomes.push(format!("{} was lost", name()));
                started.remove(&event.job);
            }
            "job_skipped" => {
                outcomes.push(format!("{} was skipped", name()));
                started.remove(&event.job);
            }
            "retry_scheduled" => {
                outcomes.push(match event.attempt_number {
                    Some(attempt) => {
                        format!(
                            "Attempt {attempt} for {} failed and a retry is queued",
                            name()
                        )
                    }
                    None => format!("An attempt for {} failed and a retry is queued", name()),
                });
                started.remove(&event.job);
            }
            "job_yielded" => {
                outcomes.push(format!("{} checkpointed and yielded its turn", name()));
                started.remove(&event.job);
            }
            "attempt_orphaned" | "attempt_quarantined" => {
                outcomes.push(format!("{} needs operator attention", name()));
                started.remove(&event.job);
            }
            "attempt_running" => {
                started.insert(event.job, name());
            }
            _ => {}
        }
    }
    if outcomes.is_empty() && started.is_empty() {
        return None;
    }

    const MAX_SPOKEN_OUTCOMES: usize = 8;
    const MAX_SPOKEN_STARTS: usize = 5;

    let omitted_outcomes = outcomes.len().saturating_sub(MAX_SPOKEN_OUTCOMES);
    let mut sentences = outcomes
        .into_iter()
        .take(MAX_SPOKEN_OUTCOMES)
        .collect::<Vec<_>>();
    if omitted_outcomes > 0 {
        sentences.push(format!("{omitted_outcomes} more queue updates"));
    }
    if !started.is_empty() {
        let omitted_starts = started.len().saturating_sub(MAX_SPOKEN_STARTS);
        let mut running = started
            .into_values()
            .take(MAX_SPOKEN_STARTS)
            .collect::<Vec<_>>();
        if omitted_starts > 0 {
            running.push(format!("{omitted_starts} more"));
        }
        sentences.push(format!("Now running: {}", running.join(", ")));
    }
    Some(format!("{}.", sentences.join(". ")))
}

fn spoken_event_job(event: &EventView) -> String {
    match (event.job, event.job_name.as_deref()) {
        (Some(id), Some(name)) => spoken_job_name(id, name),
        (Some(id), None) => format!("job {id}"),
        (None, Some(name)) => {
            let name = normalized_spoken_name(name);
            if name.is_empty() {
                "an unnamed job".to_string()
            } else {
                name
            }
        }
        (None, None) => "an unknown job".to_string(),
    }
}

fn spoken_job_name(id: JobId, name: &str) -> String {
    let normalized = normalized_spoken_name(name);
    if normalized.is_empty() {
        format!("job {id}")
    } else {
        format!("job {id}, {normalized}")
    }
}

fn normalized_spoken_name(name: &str) -> String {
    let normalized = name
        .chars()
        .map(|character| match character {
            '_' | '-' => ' ',
            character if character.is_control() => ' ',
            character => character,
        })
        .collect::<String>();
    let normalized = normalized.split_whitespace().collect::<Vec<_>>().join(" ");
    cli_view::truncate(&normalized, 60)
}

fn speak_tts(backend: Option<&str>, title: &str, body: &str) {
    const TTS_TIMEOUT: Duration = Duration::from_secs(60);

    let result = tts_command(backend)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .spawn();
    let mut child = match result {
        Ok(child) => child,
        Err(error) => {
            eprintln!("warning: could not run tts: {error}; continuing to follow the queue");
            return;
        }
    };
    let text = format!("{title}. {body}");
    if let Some(mut stdin) = child.stdin.take()
        && let Err(error) = stdin.write_all(text.as_bytes())
    {
        eprintln!("warning: could not send text to tts: {error}; continuing to follow the queue");
        let _ = child.kill();
    }
    let deadline = Instant::now() + TTS_TIMEOUT;
    loop {
        match child.try_wait() {
            Ok(Some(status)) if status.success() => return,
            Ok(Some(status)) => {
                eprintln!("warning: tts exited with {status}; continuing to follow the queue");
                return;
            }
            Ok(None) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(100));
            }
            Ok(None) => {
                eprintln!(
                    "warning: tts timed out after 60 seconds; continuing to follow the queue"
                );
                let _ = child.kill();
                let _ = child.wait();
                return;
            }
            Err(error) => {
                eprintln!(
                    "warning: could not wait for tts: {error}; continuing to follow the queue"
                );
                let _ = child.kill();
                let _ = child.wait();
                return;
            }
        }
    }
}

fn tts_command(backend: Option<&str>) -> std::process::Command {
    let mut command = std::process::Command::new("tts");
    command.args(["speak", "--daemon"]);
    if let Some(backend) = backend {
        command.args(["--backend", backend]);
    }
    command.args(["--level", "status", "--text-stdin"]);
    command
}

fn see(
    paths: &Paths,
    job: Option<JobId>,
    tail: Option<usize>,
    all: bool,
    stderr_only: bool,
    full_command: bool,
    json: bool,
) -> Result<()> {
    let reply = send(paths, Op::See { job }, None)?;
    let Reply::Job { mut job } = reply else {
        bail!(client::unexpected("job"))
    };
    ContextCache::default().enrich(&mut job);
    if json {
        println!("{}", serde_json::to_string_pretty(&job)?);
        return Ok(());
    }
    print!("{}", cli_view::render_job_detail(&job, full_command, now_ms()));
    if job.attempts.is_empty() {
        return Ok(());
    }
    let reply = send(
        paths,
        Op::Logs {
            job: job.id,
            attempt: None,
        },
        None,
    )?;
    let Reply::LogPaths(view) = reply else {
        bail!(client::unexpected("log paths"))
    };

    let stdout_lines = tail.unwrap_or(SEE_STDOUT_TAIL_DEFAULT);
    let stderr_lines = tail.unwrap_or(SEE_STDERR_TAIL_DEFAULT);
    let mut printed_any = false;
    let out = std::io::stdout();

    if !stderr_only {
        printed_any |= print_log_section(
            PathBuf::from(&view.stdout).as_path(),
            "stdout",
            if all { None } else { Some(stdout_lines) },
            None,
            SEE_MAX_BYTES,
            Some(&format!("mlq logs {}", job.id)),
            true,
            &out,
        )?;
    }
    printed_any |= print_log_section(
        PathBuf::from(&view.stderr).as_path(),
        "stderr",
        if all { None } else { Some(stderr_lines) },
        None,
        SEE_MAX_BYTES,
        Some(&format!("mlq logs {} --stderr", job.id)),
        true,
        &out,
    )?;

    if !printed_any {
        if tail == Some(0) {
            // User explicitly asked for 0 lines.
        } else if stderr_only {
            println!("\n(no stderr)");
        } else {
            println!("\n(no output)");
        }
    }
    Ok(())
}

/// One log stream under a header. `terminal` renders what a terminal shows
/// (see [`cli_view::terminal_view`]) for summaries; raw bytes otherwise.
#[allow(clippy::too_many_arguments)]
fn print_log_section(
    path: &std::path::Path,
    stream: &str,
    tail: Option<usize>,
    head: Option<usize>,
    max_bytes: usize,
    full_hint: Option<&str>,
    terminal: bool,
    stdout: &std::io::Stdout,
) -> Result<bool> {
    if std::fs::metadata(path).map_or(true, |meta| meta.len() == 0) {
        return Ok(false);
    }
    let mut lock = stdout.lock();
    let slice = match (tail, head) {
        (Some(lines), _) => cli_view::tail_file_lines(path, lines, max_bytes)?,
        (None, Some(lines)) => cli_view::head_file_lines(path, lines, max_bytes)?,
        (None, None) => {
            writeln!(lock)?;
            writeln!(lock, "--- {stream} ---")?;
            let mut file = std::fs::File::open(path)?;
            let mut offset = 0u64;
            copy_log_snapshot(&mut file, &mut offset, &mut lock)?;
            return Ok(true);
        }
    };
    if slice.bytes.is_empty() {
        return Ok(false);
    }
    writeln!(lock)?;
    writeln!(lock, "{}", slice.header(stream, full_hint))?;
    let bytes = if terminal {
        cli_view::terminal_view(&slice.bytes, cli_view::SEE_LINE_MAX_BYTES)
    } else {
        slice.bytes
    };
    lock.write_all(&bytes)?;
    if !bytes.ends_with(b"\n") {
        writeln!(lock)?;
    }
    lock.flush()?;
    Ok(true)
}

/// Raw `logs -n`/`--head` output stays clean for pipes; say on stderr when
/// the byte bound, not the line count, ended it.
fn note_byte_cap(slice: &cli_view::FileSlice) {
    if slice.byte_capped {
        let end = if slice.from_start { "first" } else { "last" };
        eprintln!(
            "[mlq] showed only the {end} {} of {}; use --path for the whole file",
            cli_view::fmt_size(slice.bytes.len() as u64),
            cli_view::fmt_size(slice.total_bytes)
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn logs(
    paths: &Paths,
    job: JobId,
    attempt: Option<i64>,
    stderr: bool,
    both: bool,
    tail: Option<usize>,
    head: Option<usize>,
    path_only: bool,
    follow: bool,
) -> Result<()> {
    let fetch = |attempt| -> Result<LogPathsView> {
        let reply = send(paths, Op::Logs { job, attempt }, None)?;
        let Reply::LogPaths(view) = reply else {
            bail!(client::unexpected("log paths"))
        };
        Ok(view)
    };
    let view = fetch(attempt)?;

    if path_only {
        if both {
            println!("stdout: {}", view.stdout);
            println!("stderr: {}", view.stderr);
        } else if stderr {
            println!("{}", view.stderr);
        } else {
            println!("{}", view.stdout);
        }
        return Ok(());
    }

    let stdout = std::io::stdout();
    if both {
        let attempt_flag = attempt
            .map(|n| format!(" --attempt {n}"))
            .unwrap_or_default();
        let mut printed = false;
        printed |= print_log_section(
            PathBuf::from(&view.stdout).as_path(),
            "stdout",
            tail,
            head,
            LOGS_BOUNDED_MAX_BYTES,
            Some(&format!("mlq logs {job}{attempt_flag}")),
            false,
            &stdout,
        )?;
        printed |= print_log_section(
            PathBuf::from(&view.stderr).as_path(),
            "stderr",
            tail,
            head,
            LOGS_BOUNDED_MAX_BYTES,
            Some(&format!("mlq logs {job}{attempt_flag} --stderr")),
            false,
            &stdout,
        )?;
        if !printed && tail != Some(0) && head != Some(0) {
            eprintln!("(no output)");
        }
        return Ok(());
    }

    let path = PathBuf::from(if stderr { &view.stderr } else { &view.stdout });

    if let Some(lines) = head {
        if path.exists() {
            let slice = cli_view::head_file_lines(&path, lines, LOGS_BOUNDED_MAX_BYTES)?;
            let mut lock = stdout.lock();
            lock.write_all(&slice.bytes)?;
            lock.flush()?;
            note_byte_cap(&slice);
        }
        return Ok(());
    }

    // Client and daemon share the machine and user; logs are read straight
    // from the attempt directory.
    let mut offset: u64 = 0;
    if let Some(lines) = tail {
        if path.exists() {
            let slice = cli_view::tail_file_lines(&path, lines, LOGS_BOUNDED_MAX_BYTES)?;
            let mut lock = stdout.lock();
            lock.write_all(&slice.bytes)?;
            lock.flush()?;
            note_byte_cap(&slice);
            offset = slice.end_offset;
        }
        if !follow {
            return Ok(());
        }
    }

    let mut recovery_notice_shown = false;
    loop {
        if path.exists() {
            let mut file = std::fs::File::open(&path)?;
            copy_log_snapshot(&mut file, &mut offset, &mut stdout.lock())?;
        }
        if !follow {
            return Ok(());
        }
        // Stop following once the attempt is terminal and everything written
        // has been drained.
        let latest = fetch(Some(view.attempt_number))?;
        let state = latest.attempt_state.parse::<AttemptState>().ok();
        // Orphaned/quarantined attempts may still have a live command
        // writing logs; keep following, but say why this never ends.
        if matches!(
            state,
            Some(AttemptState::Orphaned | AttemptState::Quarantined)
        ) && !recovery_notice_shown
        {
            recovery_notice_shown = true;
            eprintln!(
                "[mlq] attempt is {}: the command may still be running; \
                 following until it drains (Ctrl-C to stop, see `mlq recover list`)",
                latest.attempt_state
            );
        }
        if state.is_some_and(AttemptState::is_terminal) {
            if let Ok(meta) = std::fs::metadata(&path)
                && meta.len() > offset
            {
                continue;
            }
            // Report why the stream ended, and reflect the outcome in this
            // process's exit code so scripted tails can branch on it.
            eprintln!(
                "[mlq] attempt {} {}{}",
                latest.attempt_number,
                latest.attempt_state,
                latest
                    .message
                    .as_deref()
                    .map(|message| format!(" — {message}"))
                    .unwrap_or_default()
            );
            let code = outcome_exit_code(
                state == Some(AttemptState::Succeeded),
                latest.exit_code,
                latest.term_signal,
            );
            if code != 0 {
                std::process::exit(code);
            }
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(300));
    }
}

/// Drain a fixed snapshot with bounded memory. Writes arriving while we copy
/// belong to the next pass, and the offset records bytes actually delivered.
fn copy_log_snapshot(
    file: &mut std::fs::File,
    offset: &mut u64,
    output: &mut impl Write,
) -> std::io::Result<()> {
    let available = file.metadata()?.len().saturating_sub(*offset);
    if available > 0 {
        file.seek(SeekFrom::Start(*offset))?;
        *offset += std::io::copy(&mut file.take(available), output)?;
        output.flush()?;
    }
    Ok(())
}

/// Map a terminal outcome onto a process exit code: 0 for success, 128+N
/// for a death by signal N, the command's own non-zero exit code where one
/// exists, and 1 otherwise (legacy skipped, lost, cancelled or failed pre-launch).
pub(crate) fn outcome_exit_code(
    succeeded: bool,
    exit_code: Option<i32>,
    term_signal: Option<i32>,
) -> i32 {
    if succeeded {
        return 0;
    }
    match (term_signal, exit_code) {
        (Some(signal), _) => 128 + signal,
        (None, Some(code)) if code != 0 => code,
        _ => 1,
    }
}

// ---------------------------------------------------------------------------
// Daemon lifecycle: foreground run and systemd user-service management
// ---------------------------------------------------------------------------

/// Locate the `mlqd` binary: preferring the one installed alongside this
/// `mlq` binary (they are built and versioned together), then PATH.
fn mlqd_path() -> Result<PathBuf> {
    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        let sibling = dir.join("mlqd");
        if sibling.is_file() {
            return Ok(sibling.canonicalize()?);
        }
    }
    let path = std::env::var_os("PATH").unwrap_or_default();
    for dir in std::env::split_paths(&path) {
        if dir.as_os_str().is_empty() {
            continue;
        }
        let candidate = dir.join("mlqd");
        if candidate.is_file() {
            return Ok(candidate.canonicalize()?);
        }
    }
    bail!("mlqd not found next to mlq or on PATH; install with `cargo install --path .`")
}

fn daemon_run() -> Result<()> {
    use std::os::unix::process::CommandExt;
    let path = mlqd_path()?;
    // exec only returns on failure.
    let err = std::process::Command::new(&path).exec();
    Err(err).with_context(|| format!("executing {}", path.display()))
}

fn daemon_install(no_enable: bool) -> Result<()> {
    let mlqd = mlqd_path()?;
    let unit_path = systemd::user_unit_dir()?.join(DAEMON_SERVICE);
    // Mirrors contrib/systemd/mlqd.service, with the resolved binary.
    let unit = format!(
        "[Unit]\n\
         Description=mlqueue machine-wide ML job queue daemon\n\
         \n\
         [Service]\n\
         Type=simple\n\
         ExecStart={}\n\
         Restart=on-failure\n\
         RestartSec=2\n\
         # Workers must survive daemon restarts: kill only the daemon itself.\n\
         KillMode=process\n\
         \n\
         [Install]\n\
         WantedBy=default.target\n",
        mlqd.display()
    );
    let dir = unit_path.parent().expect("unit path has a parent");
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    std::fs::write(&unit_path, unit).with_context(|| format!("writing {}", unit_path.display()))?;
    println!("wrote {}", unit_path.display());
    if no_enable {
        println!("not enabled; start with: systemctl --user enable --now {DAEMON_SERVICE}");
        return Ok(());
    }
    systemd::systemctl(&["daemon-reload"])?;
    systemd::systemctl(&["enable", "--now", DAEMON_SERVICE])?;
    println!("mlqd enabled and started (systemctl --user status {DAEMON_SERVICE})");
    Ok(())
}

fn daemon_uninstall(paths: &Paths) -> Result<()> {
    let unit_path = systemd::user_unit_dir()?.join(DAEMON_SERVICE);
    if !unit_path.exists() {
        bail!(
            "{} is not installed (expected {})",
            DAEMON_SERVICE,
            unit_path.display()
        );
    }
    let (path_unit, watch_unit) = update::watcher_units(DAEMON_SERVICE);
    let root = std::path::absolute(paths.updates_dir())?;
    if update::uninstall_watcher(&update::Systemd, &root, DAEMON_SERVICE)? {
        println!("removed {path_unit} and {watch_unit}");
    }
    // Stopping the daemon never kills workers (KillMode=process); a later
    // daemon start adopts anything still running. A unit that was installed
    // with --no-enable was never loaded, so disable failing is not fatal.
    if let Err(err) = systemd::systemctl(&["disable", "--now", DAEMON_SERVICE]) {
        eprintln!("warning: {err:#} (removing the unit file anyway)");
    }
    std::fs::remove_file(&unit_path)
        .with_context(|| format!("removing {}", unit_path.display()))?;
    systemd::systemctl(&["daemon-reload"])?;
    println!("removed {}", unit_path.display());
    Ok(())
}

fn daemon_update(paths: &Paths, args: UpdateArgs) -> Result<()> {
    // systemd units refer to it, so it must not depend on the working directory.
    let root = std::path::absolute(paths.updates_dir())?;
    match args.command {
        None => {
            refuse_legacy_python_update()?;
            let updater = std::env::current_exe().context("locating this mlq")?;
            let source_dir = match args.from {
                Some(dir) => dir,
                None => updater
                    .parent()
                    .context("this mlq has no parent directory")?
                    .to_owned(),
            };
            let manifest = update::stage(
                &update::Systemd,
                update::StageRequest {
                    root: &root,
                    source_dir: &source_dir,
                    service: &args.service,
                    updater: &updater,
                    env: update::observer_env(),
                },
            )?;
            println!(
                "staged mlq and mlqd {} for {}; they replace the installed pair once no job is \
                 unfinished and no run lease is held",
                manifest.version,
                manifest.install_dir.display()
            );
            println!("check progress with: mlq daemon update status");
            Ok(())
        }
        Some(UpdateCommand::Status { json }) => {
            let status = update::status(&root)?;
            if json {
                println!("{}", serde_json::to_string_pretty(&status)?);
                return Ok(());
            }
            if let Some(failed) = &status.failed {
                println!("{}", failed.describe());
            }
            match &status.interrupted {
                Some(restart) if status.locked => println!(
                    "activating mlqd {}: {} is restarting",
                    restart.manifest.version, restart.manifest.service
                ),
                Some(restart) => println!(
                    "the activation of mlqd {} was interrupted; the watcher restarts {} \
                     (systemctl --user status {})",
                    restart.manifest.version,
                    restart.manifest.service,
                    update::watcher_units(&restart.manifest.service).1
                ),
                None => {}
            }
            if let Some(manifest) = &status.pending
                && !(status.locked && status.interrupted.is_some())
            {
                println!(
                    "mlqd {} staged for {}; waiting until no job is unfinished and no run lease \
                     is held",
                    manifest.version,
                    manifest.install_dir.display()
                );
            }
            if let Some(error) = &status.watcher_error {
                println!("the watcher's last attempt failed and will be retried: {error}");
            }
            if status.pending.is_none() && status.interrupted.is_none() && status.failed.is_none() {
                println!("no update staged");
            }
            Ok(())
        }
        Some(UpdateCommand::Cancel { force }) => {
            let cancelled = update::cancel(&update::Systemd, &root, force)?;
            if let Some(restart) = &cancelled.interrupted {
                println!(
                    "abandoned the interrupted activation of mlqd {}; check {}",
                    restart.manifest.version, restart.manifest.service
                );
            }
            if let Some(failed) = &cancelled.failed {
                println!("cleared the report of mlqd {}", failed.manifest.version);
            }
            match &cancelled.pending {
                Some(manifest) if cancelled.pending_installed => {
                    println!("mlqd {} was already installed", manifest.version);
                }
                Some(manifest) => println!("discarded the staged mlqd {}", manifest.version),
                None => {}
            }
            if let Some(previous) = &cancelled.kept_originals {
                println!("the binaries it replaced are in {}", previous.display());
            }
            if cancelled == update::Cancelled::default() {
                println!("no update staged");
            }
            Ok(())
        }
        Some(UpdateCommand::Watch { root }) => update::watch(&update::Systemd, &root),
    }
}

/// The Python updater kept its state outside the mlqueue state directory.
/// Staging rewrites its systemd units, so an update it still owns would be
/// orphaned.
fn refuse_legacy_python_update() -> Result<()> {
    let state_home = match std::env::var_os("XDG_STATE_HOME").filter(|v| !v.is_empty()) {
        Some(dir) => PathBuf::from(dir),
        None => match std::env::var_os("HOME") {
            Some(home) => PathBuf::from(home).join(".local/state"),
            None => return Ok(()),
        },
    };
    let legacy = state_home.join("mlqueue-updates");
    for name in ["pending.json", "restart.json"] {
        let path = legacy.join(name);
        if path.exists() {
            bail!(
                "{} belongs to the retired Python updater; let it finish or remove it first",
                path.display()
            );
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MaxParallel {
    Auto,
    Limit(u32),
}

fn parse_max_parallel(text: &str) -> Result<MaxParallel, String> {
    if text == "auto" {
        return Ok(MaxParallel::Auto);
    }
    match text.parse::<u32>() {
        Ok(0) | Err(_) => Err(format!("expected a positive integer or auto, got {text:?}")),
        Ok(limit) => Ok(MaxParallel::Limit(limit)),
    }
}

fn parse_size_arg(text: &str) -> Result<u64, String> {
    crate::resources::parse_size(text)
}

fn parse_cpus_arg(text: &str) -> Result<u32, String> {
    crate::resources::parse_cpus(text)
}

/// `none` clears a declaration; the wire encodes that as 0.
fn parse_size_or_none(text: &str) -> Result<u64, String> {
    if text == "none" { Ok(0) } else { parse_size_arg(text) }
}

/// A size, or zero (`0`, `0G`) for a job that uses no VRAM.
fn parse_vram(text: &str) -> Result<u64, String> {
    let digits = text.trim_end_matches(|c: char| c.is_ascii_alphabetic());
    if digits.parse::<f64>().is_ok_and(|value| value == 0.0) {
        return Ok(0);
    }
    parse_size_arg(text)
}

fn parse_vram_or_none(text: &str) -> Result<u64, String> {
    if text == "none" { Ok(crate::resources::VRAM_CLEAR) } else { parse_vram(text) }
}

fn parse_stall(text: &str) -> Result<u64, String> {
    if text == "never" {
        return Ok(crate::resources::STALL_NEVER);
    }
    let duration = humantime::parse_duration(text).map_err(|err| err.to_string())?;
    match u64::try_from(duration.as_millis()) {
        Ok(ms) if (60_000..crate::resources::STALL_NEVER).contains(&ms) => Ok(ms),
        _ => Err(format!("a stall window must be at least 1m, or never; got {text:?}")),
    }
}

fn parse_stall_or_none(text: &str) -> Result<u64, String> {
    if text == "none" { Ok(0) } else { parse_stall(text) }
}

fn parse_cpus_or_none(text: &str) -> Result<u32, String> {
    if text == "none" { Ok(0) } else { parse_cpus_arg(text) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{StatusView, YieldRequestView};

    #[test]
    fn submit_rejects_a_retry_delay_that_overflows_milliseconds() {
        let cli = Cli::try_parse_from([
            "mlq",
            "submit",
            "--retry-delay",
            "18446744073709551615s",
            "--",
            "true",
        ])
        .unwrap();
        let Command::Submit(args) = cli.command else {
            panic!("expected submit")
        };
        let temp = tempfile::tempdir().unwrap();
        let paths = Paths {
            runtime_dir: temp.path().join("runtime"),
            state_dir: temp.path().join("state"),
            config_file: temp.path().join("config.toml"),
        };
        assert_eq!(
            submit(&paths, args, "test".into()).unwrap_err().to_string(),
            "--retry-delay is too large"
        );
    }

    #[test]
    fn log_snapshot_defers_concurrent_appends_without_repeating_bytes() {
        struct AppendingWriter {
            log: std::fs::File,
            bytes: Vec<u8>,
        }
        impl Write for AppendingWriter {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                if self.bytes.is_empty() {
                    self.log.write_all(b"later\n")?;
                }
                self.bytes.extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stdout.log");
        std::fs::write(&path, b"first\n").unwrap();
        let mut file = std::fs::File::open(&path).unwrap();
        let mut output = AppendingWriter {
            log: std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap(),
            bytes: Vec::new(),
        };
        let mut offset = 0;
        copy_log_snapshot(&mut file, &mut offset, &mut output).unwrap();
        assert_eq!(output.bytes, b"first\n");
        copy_log_snapshot(&mut file, &mut offset, &mut output).unwrap();
        copy_log_snapshot(&mut file, &mut offset, &mut output).unwrap();
        assert_eq!(output.bytes, b"first\nlater\n");
        assert_eq!(offset, 12);
    }

    fn event(id: i64, job: JobId, name: &str, event_type: &str) -> EventView {
        EventView {
            id,
            timestamp: id,
            job: Some(job),
            job_name: Some(name.into()),
            attempt: None,
            attempt_number: None,
            event_type: event_type.into(),
        }
    }

    #[test]
    fn status_keeps_repository_and_worktree_separate_from_the_job_name() {
        let mut job = status_job(42, "running", None);
        job.name = "deep-tests".into();
        job.context = Some(crate::job_context::JobContext {
            repository: "/repos/cb-bc2".into(),
            worktree: "/repos/cb-bc2/.worktrees/deep".into(),
            subdirectory: "tests/gpu".into(),
        });
        let view = StatusView {
            telemetry: None,
            controller: None,
            jobs: vec![job.clone()],
            active_leases: 1,
            effective_limit: Some(1),
            reservation: None,
            admission_blocked: false,
            controlled: false,
            paused: false,
        };
        let output = cli_view::render_status(&view, &StatusOptions::default(), 1_000);
        assert!(output.contains("deep-tests"), "{output}");
        assert!(output.contains("cb-bc2 · worktree deep · tests/gpu"), "{output}");

        job.context = None;
        let unknown_view = StatusView { jobs: vec![job], ..view };
        let unknown = cli_view::render_status(&unknown_view, &StatusOptions::default(), 1_000);
        assert!(unknown.contains("cwd /tmp"), "{unknown}");
    }

    fn status_job(id: JobId, state: &str, finished_at: Option<i64>) -> JobView {
        JobView {
            resources: None,
            id,
            name: format!("{state}-{id}"),
            state: state.into(),
            parent: None,
            children: Vec::new(),
            eligibility: None,
            state_reason: None,
            max_parallel_runs: 1,
            priority: 0,
            cwd: "/tmp".into(),
            context: None,
            args: vec!["true".into()],
            max_attempts: 1,
            retry_delay_ms: 0,
            time_limit_ms: None,
            retry_not_before: None,
            ready_sequence: Some(id),
            attempt_count: finished_at.is_some() as i64,
            created_at: id,
            updated_at: finished_at.unwrap_or(id),
            started_at: None,
            finished_at,
            exit_code: None,
            term_signal: None,
            dependencies: vec![],
            attempts: vec![],
            cancel_requested: None,
            yield_policy: None,
            yield_count: 0,
            yield_request: None,
        }
    }

    #[test]
    fn cancel_of_running_job_does_not_claim_it_is_now_running() {
        let mut job = status_job(106, "running", None);
        job.name = "normuon_2k".into();
        job.cancel_requested = Some(true);

        let msg = format_mutation_message(
            &Op::Cancel {
                job: 106,
                force: false,
            },
            &job,
        );
        assert_eq!(msg, "job 106 [normuon_2k] cancel requested");

        let force = format_mutation_message(
            &Op::Cancel {
                job: 106,
                force: true,
            },
            &job,
        );
        assert_eq!(force, "job 106 [normuon_2k] cancel requested (force)");
    }

    #[test]
    fn submit_accepts_negative_priority() {
        let cli = Cli::try_parse_from(["mlq", "submit", "--priority", "-1", "--", "true"]).unwrap();
        let Command::Submit(args) = cli.command else {
            panic!("expected submit command")
        };
        assert_eq!(args.priority, -1);
    }

    #[test]
    fn submit_parses_a_wall_clock_time_limit() {
        let cli =
            Cli::try_parse_from(["mlq", "submit", "--time-limit", "1h 30m", "--", "true"]).unwrap();
        let Command::Submit(args) = cli.command else {
            panic!("expected submit command")
        };
        assert_eq!(args.time_limit, Some(Duration::from_secs(90 * 60)));
    }

    #[test]
    fn submit_parses_a_yield_policy_and_bounds_its_exit_code() {
        let parse = |extra: &[&str]| {
            let mut argv = vec!["mlq", "submit"];
            argv.extend_from_slice(extra);
            argv.extend_from_slice(&["--", "true"]);
            Cli::try_parse_from(argv)
        };
        let Command::Submit(args) = parse(&["--yield-signal", "usr1"]).unwrap().command else {
            panic!("expected submit command")
        };
        assert_eq!(args.yield_signal, Some(YieldSignal::Usr1));
        assert_eq!(args.yield_exit_code, None);
        let Command::Submit(args) = parse(&["--yield-signal", "SIGUSR2", "--yield-exit-code", "3"])
            .unwrap()
            .command
        else {
            panic!("expected submit command")
        };
        assert_eq!(args.yield_signal, Some(YieldSignal::Usr2));
        assert_eq!(args.yield_exit_code.map(NonZeroU8::get), Some(3));

        for rejected in [
            &["--yield-signal", "TERM"][..],
            &["--yield-signal", "USR1", "--yield-exit-code", "1"],
            &["--yield-signal", "USR1", "--yield-exit-code", "126"],
            // An exit code alone would declare nothing.
            &["--yield-exit-code", "75"],
        ] {
            assert!(parse(rejected).is_err(), "{rejected:?}");
        }
    }

    #[test]
    fn yield_requires_a_reason() {
        assert!(Cli::try_parse_from(["mlq", "yield", "4"]).is_err());
        let cli =
            Cli::try_parse_from(["mlq", "yield", "4", "--reason", "drain", "--hold"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Yield {
                job: 4,
                hold: true,
                ..
            }
        ));
    }

    #[test]
    fn yield_mutation_message_reports_the_standing_request() {
        let mut job = status_job(9, "running", None);
        job.yield_policy = Some(YieldPolicy {
            signal: YieldSignal::Usr1,
            exit_code: DEFAULT_YIELD_EXIT_CODE,
        });
        job.yield_request = Some(YieldRequestView {
            reason: "drain".into(),
            requested_at: 1,
            hold: true,
            delivered: false,
        });
        // A repeat without --hold reports the first request's choice.
        let op = Op::Yield {
            job: 9,
            reason: "again".into(),
            hold: false,
            interactive: true,
        };
        assert_eq!(
            format_mutation_message(&op, &job),
            "job 9 [running-9] yield requested; it returns held if the command exits with code 75"
        );
        job.yield_request.as_mut().unwrap().delivered = true;
        assert_eq!(
            format_mutation_message(&op, &job),
            "job 9 [running-9] SIGUSR1 was already sent and is not sent again; the command owes \
             the yield at its next checkpoint; it returns held if the command exits with code 75"
        );
    }

    #[test]
    fn status_counts_only_non_yielded_attempts_and_flags_a_pending_yield() {
        let mut job = status_job(5, "running", None);
        job.attempt_count = 3;
        job.yield_count = 2;
        job.yield_request = Some(YieldRequestView {
            reason: "drain".into(),
            requested_at: 1,
            hold: false,
            delivered: false,
        });
        let view = StatusView {
            telemetry: None,
            controller: None,
            jobs: vec![job],
            active_leases: 1,
            effective_limit: None,
            reservation: None,
            admission_blocked: false,
            controlled: false,
            paused: false,
        };
        let output = cli_view::render_status(&view, &StatusOptions::default(), 1_000);
        assert!(output.contains("try 1/1"), "{output}");
        assert!(output.contains("yielding"), "{output}");
    }

    #[test]
    fn submit_parses_dependency_conditions_and_legacy_completion_alias() {
        let cli = Cli::try_parse_from([
            "mlq",
            "submit",
            "--after-success",
            "4",
            "--after-terminal",
            "5",
            "--after-completion",
            "6",
            "--",
            "true",
        ])
        .unwrap();
        let Command::Submit(args) = cli.command else {
            panic!("expected submit command")
        };
        assert_eq!(args.after_success, vec![4]);
        assert_eq!(args.after_terminal, vec![5, 6]);
    }

    #[test]
    fn set_priority_accepts_negative_value_and_job_ranges() {
        let cli = Cli::try_parse_from(["mlq", "set-priority", "7", "-2"]).unwrap();
        let Command::SetPriority { jobs, priority, .. } = cli.command else {
            panic!("expected set-priority command")
        };
        assert_eq!(jobs.0, vec![7]);
        assert_eq!(priority, -2);

        let batch = Cli::try_parse_from(["mlq", "set-priority", "10-12,15", "3"]).unwrap();
        let Command::SetPriority { jobs, priority, .. } = batch.command else {
            panic!("expected set-priority command")
        };
        assert_eq!(jobs.0, vec![10, 11, 12, 15]);
        assert_eq!(priority, 3);
    }

    #[test]
    fn set_priority_mutation_message_reports_new_value() {
        let mut job = status_job(7, "queued", None);
        job.name = "retune".into();
        job.priority = 3;
        let msg = format_mutation_message(
            &Op::SetPriority {
                job: 7,
                priority: 3,
            },
            &job,
        );
        assert_eq!(msg, "job 7 [retune] priority is now 3");
    }

    #[test]
    fn set_time_limit_parses_a_duration_or_clear() {
        let cli = Cli::try_parse_from(["mlq", "set-time-limit", "4", "1h 30m"]).unwrap();
        let Command::SetTimeLimit {
            jobs,
            time_limit,
            clear,
            ..
        } = cli.command
        else {
            panic!("expected set-time-limit command")
        };
        assert_eq!(jobs.0, vec![4]);
        assert_eq!(time_limit, Some(Duration::from_secs(90 * 60)));
        assert!(!clear);

        let cli = Cli::try_parse_from(["mlq", "set-time-limit", "4", "--clear"]).unwrap();
        let Command::SetTimeLimit {
            jobs,
            time_limit,
            clear,
            ..
        } = cli.command
        else {
            panic!("expected set-time-limit command")
        };
        assert_eq!(jobs.0, vec![4]);
        assert_eq!(time_limit, None);
        assert!(clear);
        assert!(Cli::try_parse_from(["mlq", "set-time-limit", "4"]).is_err());
        assert!(Cli::try_parse_from(["mlq", "set-time-limit", "4", "90m", "--clear"]).is_err());
    }

    #[test]
    fn set_time_limit_mutation_message_reports_the_new_bound() {
        let mut job = status_job(7, "running", None);
        job.name = "bounded".into();
        job.time_limit_ms = Some(90 * 60 * 1_000);
        let msg = format_mutation_message(
            &Op::SetTimeLimit {
                job: 7,
                time_limit_ms: Some(90 * 60 * 1_000),
            },
            &job,
        );
        assert_eq!(msg, "job 7 [bounded] time limit is now 1h 30m");

        job.time_limit_ms = None;
        let cleared = format_mutation_message(
            &Op::SetTimeLimit {
                job: 7,
                time_limit_ms: None,
            },
            &job,
        );
        assert_eq!(cleared, "job 7 [bounded] time limit cleared");
    }

    #[test]
    fn see_accepts_optional_job_id_and_tail_flags() {
        assert!(matches!(
            Cli::try_parse_from(["mlq", "see"]).unwrap().command,
            Command::See {
                job: None,
                tail: None,
                all: false,
                stderr: false,
                full_command: false,
                json: false,
            }
        ));
        assert!(matches!(
            Cli::try_parse_from(["mlq", "see", "12", "-n", "25", "--json"])
                .unwrap()
                .command,
            Command::See {
                job: Some(12),
                tail: Some(25),
                all: false,
                stderr: false,
                full_command: false,
                json: true,
            }
        ));
    }

    #[test]
    fn pause_and_unpause_are_top_level_commands() {
        assert!(matches!(
            Cli::try_parse_from(["mlq", "pause"]).unwrap().command,
            Command::Pause { json: false }
        ));
        assert!(matches!(
            Cli::try_parse_from(["mlq", "unpause", "--json"])
                .unwrap()
                .command,
            Command::Unpause { json: true }
        ));
    }

    #[test]
    fn status_announces_operator_pause() {
        let view = StatusView {
            telemetry: None,
            controller: None,
            jobs: vec![],
            active_leases: 0,
            effective_limit: None,
            reservation: None,
            admission_blocked: false,
            controlled: false,
            paused: true,
        };
        let shown = cli_view::render_status(&view, &StatusOptions::default(), 1_000);
        assert!(shown.contains("PAUSED"), "{shown}");
    }

    #[test]
    fn controlled_status_with_only_auto_leases_has_no_effective_limit() {
        let view = StatusView {
            telemetry: None,
            controller: None,
            jobs: vec![],
            active_leases: 4,
            effective_limit: None,
            controlled: true,
            reservation: None,
            admission_blocked: false,
            paused: false,
        };
        let shown = cli_view::render_status(&view, &StatusOptions::default(), 1_000);
        assert!(shown.contains("queue: 4 run (controlled)"), "{shown}");
        assert!(!shown.contains("limit "), "{shown}");
    }

    /// Per-job memory resident/charge appears inline on the running row instead
    /// of a wide comma-separated header line.
    #[test]
    fn status_shows_inline_ram_growth_cpu_and_gpu_metrics() {
        let gib = 1u64 << 30;
        let metrics = |job, resident, cpu_used_millis, vram_used| crate::protocol::LiveJobMetrics {
            job,
            resident,
            cpu_used_millis,
            cpu_granted_millis: 4_000,
            vram_used,
        };
        let charge = |job, memory, resident, vram, ramping| crate::protocol::JobCharge {
            job,
            memory,
            resident,
            cpu_millis: 4_000,
            vram,
            ramping,
        };
        let view = StatusView {
            controller: Some(crate::protocol::ControllerView {
                mem_available: 24 * gib,
                memory_reserve: 7 * gib,
                memory_headroom: 11 * gib as i64,
                cpu_budget_millis: 22_000,
                cpu_charged_millis: 8_000,
                cpu_granted_millis: 8_000,
                cpu_grant_cap_millis: 48_000,
                vram_free: Some(29 * gib),
                charges: vec![
                    charge(23101, 8 * gib, 2 * gib, 3 * gib, false),
                    charge(23102, gib, gib, 0, true),
                ],
                at: 59_000,
                ..Default::default()
            }),
            telemetry: Some(crate::protocol::TelemetryView {
                at: 59_000,
                mem_available: 24 * gib,
                mem_total: 64 * gib,
                vram_free: Some(29 * gib),
                vram_total: Some(32 * gib),
                gpu_util_pct: Some(64),
                gpu_power_w: Some(210),
                jobs: vec![
                    metrics(23101, 2 * gib, Some(1_500), Some(3 * gib)),
                    metrics(23102, gib, None, Some(0)),
                ],
            }),
            jobs: vec![
                status_job(23101, "running", None),
                status_job(23102, "running", None),
            ],
            active_leases: 2,
            effective_limit: None,
            reservation: None,
            admission_blocked: false,
            controlled: true,
            paused: false,
        };
        let shown = cli_view::render_status(&view, &StatusOptions::default(), 60_000);
        assert!(shown.contains("VRAM 29.0G/32.0G free | util 64% | 210W\n"), "{shown}");
        assert!(shown.contains("2.0G/8.0G"), "{shown}");
        assert!(shown.contains("1.50/4"), "used of granted: {shown}");
        assert!(shown.contains("-/4"), "no rate yet: {shown}");
        assert!(shown.contains("3.0G"), "{shown}");
        assert!(shown.contains("ramping"), "{shown}");
        assert!(!shown.contains("as of"), "fresh readings: {shown}");
    }

    /// Count mode has no controller, but scopes still measure: the host,
    /// the card and each job's use are shown, and old readings say so.
    #[test]
    fn count_mode_status_shows_telemetry_and_marks_it_stale() {
        let gib = 1u64 << 30;
        let mut view = StatusView {
            controller: None,
            telemetry: Some(crate::protocol::TelemetryView {
                at: 30_000,
                mem_available: 24 * gib,
                mem_total: 64 * gib,
                vram_free: Some(20 * gib),
                vram_total: Some(32 * gib),
                jobs: vec![crate::protocol::LiveJobMetrics {
                    job: 23101,
                    resident: 2 * gib,
                    cpu_used_millis: Some(2_000),
                    cpu_granted_millis: 0,
                    vram_used: Some(5 * gib),
                }],
                ..Default::default()
            }),
            jobs: vec![status_job(23101, "running", None)],
            active_leases: 1,
            effective_limit: Some(1),
            reservation: None,
            admission_blocked: false,
            controlled: false,
            paused: false,
        };
        let shown = cli_view::render_status(&view, &StatusOptions::default(), 31_000);
        assert!(shown.contains("host:  RAM 24.0G avail of 64.0G\n"), "{shown}");
        assert!(shown.contains("gpu:   VRAM 20.0G/32.0G free\n"), "{shown}");
        assert!(shown.contains("5.0G"), "{shown}");
        let shown = cli_view::render_status(&view, &StatusOptions::default(), 90_000);
        assert!(shown.contains("avail of 64.0G (as of 1m ago)"), "{shown}");
        view.telemetry = None;
        let shown = cli_view::render_status(&view, &StatusOptions::default(), 31_000);
        assert!(!shown.contains("host:"), "{shown}");
    }

    #[test]
    fn status_warns_of_a_job_the_drained_card_cannot_hold() {
        let gib = 1u64 << 30;
        let short = |job, need, confirmed| crate::controller::VramShort { job, need, drained: 21 * gib, confirmed };
        let view = StatusView {
            telemetry: None,
            controller: Some(crate::protocol::ControllerView {
                vram_never_fits: vec![short(23088, 22 * gib, true), short(23090, 24 * gib, false)],
                ..Default::default()
            }),
            jobs: vec![],
            active_leases: 0,
            effective_limit: None,
            reservation: None,
            admission_blocked: false,
            controlled: false,
            paused: false,
        };
        let shown = cli_view::render_status(&view, &StatusOptions::default(), 1_000);
        assert!(
            shown.contains("warn:  job 23088 never fits VRAM (peak 22.0G, card drains to 21.0G)\n"),
            "{shown}"
        );
        assert!(
            shown.contains("warn:  job 23090 never fits VRAM (charged 24.0G, card drains to 21.0G)\n"),
            "{shown}"
        );
    }

    #[test]
    fn status_names_a_job_thrashing_at_its_own_cap() {
        let view = StatusView {
            telemetry: None,
            controller: Some(crate::protocol::ControllerView {
                at_memory_cap: vec![(23035, 9100)],
                ..Default::default()
            }),
            jobs: vec![],
            active_leases: 0,
            effective_limit: None,
            reservation: None,
            admission_blocked: false,
            controlled: false,
            paused: false,
        };
        let shown = cli_view::render_status(&view, &StatusOptions::default(), 1_000);
        assert!(
            shown.contains("warn:  job 23035 thrashing at memory cap (91% full): raise --memory"),
            "{shown}"
        );
    }

    #[test]
    fn queued_status_orders_by_priority_then_fifo() {
        let low = status_job(1, "queued", None);
        let mut high_first = status_job(2, "queued", None);
        high_first.priority = 1;
        let mut high_second = status_job(3, "queued", None);
        high_second.priority = 1;
        let jobs = [low, high_second, high_first];
        let (_, queued, _, _) = cli_view::partition_status_jobs(&jobs, None, None);
        assert_eq!(
            queued.iter().map(|job| job.id).collect::<Vec<_>>(),
            vec![2, 3, 1]
        );
    }

    #[test]
    fn cancel_of_queued_job_reports_terminal_state() {
        let mut job = status_job(7, "cancelled", Some(1));
        job.name = "queued-cancel".into();
        job.state_reason = Some("cancelled before start".into());

        let msg = format_mutation_message(
            &Op::Cancel {
                job: 7,
                force: false,
            },
            &job,
        );
        assert_eq!(
            msg,
            "job 7 [queued-cancel] is now cancelled (cancelled before start)"
        );
    }

    #[test]
    fn status_marks_cancel_requested_on_live_jobs() {
        let mut job = status_job(42, "running", None);
        job.cancel_requested = Some(true);
        let view = StatusView {
            telemetry: None,
            controller: None,
            jobs: vec![job],
            active_leases: 1,
            effective_limit: None,
            reservation: None,
            admission_blocked: false,
            controlled: false,
            paused: false,
        };
        let out = cli_view::render_status(&view, &StatusOptions::default(), 1_000);
        assert!(out.contains("cancelling"), "got: {out}");
    }

    #[test]
    fn status_prioritizes_live_work_collapses_held_and_shows_counts_and_recent() {
        let mut jobs = vec![
            status_job(2, "starting", None),
            status_job(1, "needs_attention", None),
            status_job(3, "running", None),
        ];
        jobs.extend((50..62).rev().map(|id| status_job(id, "held", None)));
        jobs.extend((100..112).rev().map(|id| status_job(id, "queued", None)));
        jobs.extend((0..12).map(|index| {
            let finished_at = (index * 7) % 12;
            status_job(200 + index, "succeeded", Some(finished_at))
        }));
        let view = StatusView {
            telemetry: None,
            controller: None,
            jobs,
            active_leases: 1,
            effective_limit: Some(1),
            reservation: None,
            admission_blocked: false,
            controlled: false,
            paused: false,
        };

        let (live, queued, held, finished) = cli_view::partition_status_jobs(&view.jobs, None, None);
        assert_eq!(
            live.iter().map(|job| job.id).collect::<Vec<_>>(),
            vec![3, 2, 1]
        );
        assert_eq!(queued.len(), 12);
        assert_eq!(held.len(), 12);
        assert_eq!(finished.len(), 12);

        // Default status shows exact counts, truncates queued to 8 with trailer,
        // collapses 12 held jobs into 1 line, and includes last 5 recent runs.
        let default = cli_view::render_status(&view, &StatusOptions::default(), 1_000);
        assert!(default.contains("queue: 3 run (limit 1), 12 queued, 12 held"), "{default}");
        assert!(default.contains("QUEUED (12, showing 8)"), "{default}");
        assert!(default.contains("+4 more queued"), "{default}");
        assert!(default.contains("HELD: 12 jobs (50-61;"), "{default}");
        assert!(!default.contains("held-61"), "{default}");
        assert!(default.contains("RECENT (last 5"), "{default}");
        assert!(default.contains("succeeded-205"), "{default}");
        assert!(default.find("running-3").unwrap() < default.find("queued-100").unwrap());

        // --held expands held jobs.
        let with_held = cli_view::render_status(
            &view,
            &StatusOptions {
                show_held: true,
                ..Default::default()
            },
            1_000,
        );
        assert!(with_held.contains("HELD (12, showing 8)"), "{with_held}");
        assert!(with_held.contains("held-50"), "{with_held}");
        assert!(with_held.contains("+4 more held"), "{with_held}");

        // -f is finished-only: no live queue rows or admission header.
        let finished_only = cli_view::render_status(
            &view,
            &StatusOptions {
                finished_only: true,
                ..Default::default()
            },
            1_000,
        );
        assert!(finished_only.starts_with("FINISHED (12)"), "{finished_only}");
        assert!(!finished_only.contains("queue:"), "{finished_only}");
        assert!(!finished_only.contains("running-3"), "{finished_only}");
        assert!(!finished_only.contains("queued-100"), "{finished_only}");
        assert!(finished_only.contains("succeeded-205"), "{finished_only}");
    }

    #[test]
    fn status_finished_only_empty_when_no_history() {
        let empty = StatusView {
            controller: None,
            telemetry: None,
            jobs: vec![],
            active_leases: 0,
            effective_limit: None,
            reservation: None,
            admission_blocked: false,
            controlled: false,
            paused: false,
        };
        let fin_opts = StatusOptions {
            finished_only: true,
            ..Default::default()
        };
        assert_eq!(
            cli_view::render_status(&empty, &fin_opts, 1_000).trim(),
            "no finished runs"
        );

        let live_only = StatusView {
            controller: None,
            telemetry: None,
            jobs: vec![status_job(1, "running", None)],
            active_leases: 1,
            effective_limit: Some(1),
            reservation: None,
            admission_blocked: false,
            controlled: false,
            paused: false,
        };
        assert_eq!(
            cli_view::render_status(&live_only, &fin_opts, 1_000).trim(),
            "no finished runs"
        );

        let history = StatusView {
            controller: None,
            telemetry: None,
            jobs: vec![status_job(9, "succeeded", Some(100))],
            active_leases: 0,
            effective_limit: None,
            reservation: None,
            admission_blocked: false,
            controlled: false,
            paused: false,
        };
        let shown = cli_view::render_status(&history, &fin_opts, 1_000);
        assert!(shown.contains("FINISHED (1)"), "{shown}");
        assert!(shown.contains("succeeded-9"), "{shown}");

        let default = cli_view::render_status(&history, &StatusOptions::default(), 1_000);
        assert!(default.contains("queue: idle"), "{default}");
        assert!(default.contains("RECENT (last 1"), "{default}");

        let no_recent = cli_view::render_status(
            &history,
            &StatusOptions {
                recent: 0,
                ..Default::default()
            },
            1_000,
        );
        assert!(no_recent.contains("queue: idle"), "{no_recent}");
        assert!(!no_recent.contains("RECENT"), "{no_recent}");
    }

    #[test]
    fn show_truncates_long_inline_commands_unless_full_command_is_requested() {
        let mut job = status_job(77, "failed", Some(20_000));
        job.started_at = Some(5_000);
        job.exit_code = Some(1);
        job.args = vec!["python".into(), "-c".into(), "x = 1\n".repeat(200)];

        let compact = cli_view::render_job_detail(&job, false, 30_000);
        assert!(compact.contains("--full-command"), "{compact}");
        assert!(compact.contains("ran 15s"), "{compact}");
        assert!(compact.len() < 800, "compact show should stay short: {}", compact.len());

        let full = cli_view::render_job_detail(&job, true, 30_000);
        assert!(!full.contains("--full-command"), "{full}");
        assert!(full.len() > 1_000, "{full}");
    }

    #[test]
    fn submit_message_reports_auto_without_lying_max_1() {
        let mut job = status_job(12, "queued", None);
        job.name = "train".into();
        job.resources = Some(crate::protocol::JobResourcesView {
            max_parallel_auto: true,
            ..Default::default()
        });
        let msg = format_submit_message(&job);
        assert_eq!(msg, "job 12 queued [train]");
        assert!(!msg.contains("max=1"), "{msg}");
    }

    #[test]
    fn follow_tts_batches_outcomes_retries_and_started_work() {
        let mut retry = event(2, 2, "retry_job", "retry_scheduled");
        retry.attempt = Some(20);
        retry.attempt_number = Some(1);
        let events = vec![
            event(1, 1, "finished-job", "job_succeeded"),
            retry,
            event(3, 3, "next-job", "attempt_running"),
        ];

        assert_eq!(
            follow_tts_announcement(&events).as_deref(),
            Some(
                "job 1, finished job finished successfully. Attempt 1 for job 2, retry job failed and a retry is queued. Now running: job 3, next job."
            )
        );
    }

    #[test]
    fn follow_tts_ignores_irrelevant_events_and_sanitizes_names() {
        assert!(follow_tts_announcement(&[event(1, 1, "secret", "job_submitted")]).is_none());
        assert_eq!(
            spoken_job_name(7, "  odd\nname_with-control\t"),
            "job 7, odd name with control"
        );
    }

    #[test]
    fn follow_tts_bounds_large_announcement_batches() {
        let events = (1..=10)
            .map(|id| event(id, id, &format!("failed-{id}"), "job_failed"))
            .collect::<Vec<_>>();
        let announcement = follow_tts_announcement(&events).unwrap();
        assert!(announcement.contains("job 8, failed 8 failed"));
        assert!(announcement.contains("2 more queue updates"));
        assert!(!announcement.contains("job 9, failed 9 failed"));
    }

    #[test]
    fn follow_tts_inherits_the_default_backend_unless_overridden() {
        let args = |backend| {
            tts_command(backend)
                .get_args()
                .map(|arg| arg.to_string_lossy().into_owned())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            args(None),
            ["speak", "--daemon", "--level", "status", "--text-stdin"]
        );
        assert_eq!(
            args(Some("system")),
            [
                "speak",
                "--daemon",
                "--backend",
                "system",
                "--level",
                "status",
                "--text-stdin",
            ]
        );
    }
}
