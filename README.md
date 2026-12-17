# mlqueue

A shared queue for expensive local work: training, evaluation, preprocessing,
and benchmarks. Submit commands with `mlq`; `mlqd` schedules them for the same
Linux user. Jobs run alone by default and survive daemon restarts.

## Install

Requires Linux and Rust with 2024 edition support.

```bash
git clone https://github.com/CarsonBurke/mlqueue.git
cd mlqueue
git checkout v0.3.0
cargo install --path . --locked
mlq daemon install
```

Keep `~/.cargo/bin` on your `PATH`. Without systemd, run `mlq daemon run` in a
terminal. For an existing installation, see [Upgrade](#upgrade).

## Use

```bash
mlq submit --name train -- python train.py
mlq status                       # queue, recent runs, and measured host/GPU use
mlq list --failed -n 10          # query history (--match, --repo, --since, --ids)
mlq see 42                       # job details + bounded stdout and stderr tails
mlq logs 42 -n 50 --follow       # tail and stream stdout (--stderr, --both, --path)
mlq follow 42 43                 # wait on one or more jobs (--any for first done)
mlq cancel 42-45                 # single ID, comma list, or range across control ops
```

Submission prints the job ID (`-q` for ID only, `--hold` to submit held, `--follow`
to submit and wait). Commands run in the submission directory, with
arguments after `--` passed directly, without a shell. Use `--cwd` to choose
another directory and `--env KEY=VALUE` or `--inherit-env VAR` for environment
variables beyond the small baseline. Environment values are stored in plaintext.

`follow` exits 124 after 55 minutes without stopping the job. Change the wait
with `--timeout 4h`. Jobs keep running while `mlqd` restarts, and `follow`
reconnects and resumes without losing or repeating events. If the daemon stays
unreachable for 5 minutes (`--reconnect-timeout`), including when `follow`
starts, `follow` exits 200, which
means "daemon gone", not "job failed". Following several jobs exits 0 only
if every one succeeded, otherwise with the first failure's code; with `--any`,
with the first finisher's. Use `show 42 --json` for attempt
history or `subscribe` for streaming queue snapshots.

## Scheduling

`--max-parallel-runs N` declares that a job is safe with at most N managed jobs
active, including itself. A start must fit every active job's cap. Three cap-3
jobs can share the machine. Without the flag a job is `auto`, which means 1,
so it runs alone, unless controlled admission is on.

By default (`[admission] mode = "count"`) the queue does not measure GPU
memory or CPU load, or count external work. Keep commands and descendants in
the foreground so they stay supervised.

### Resource admission

With `[isolation] scopes = true`, every attempt runs in its own systemd scope
in `mlqueue.slice`, with a granted cpuset, thread-pool variables set to it, an
optional memory cap, and its use measured. `mlq show` reports peaks and
warnings. With `[admission] mode = "controlled"` the queue also admits by
measured headroom: free memory, the CPU budget and free VRAM, less what
running jobs are forecast to grow into. The forecasts are learned from each
command's earlier runs. Declarations are optional:

```bash
mlq submit -- python train.py                 # learned from earlier runs
mlq submit --memory 12G -- python train.py    # hard cap: killed above it
mlq submit --cpus 8 -- python featurize.py    # grant 8 CPUs, not the learned grant
mlq submit --vram 20G -- python finetune.py   # charged until VRAM is measured
mlq submit --vram 0 -- python featurize.py    # uses no VRAM
mlq submit --stall-timeout 1h -- python crawl.py
mlq set-resources 42 --memory none --cpus 4
mlq set-resources 43 --vram 2G                # running: lower a loose charge
```

An attempt using under 1% of a CPU, with no output, no I/O and no GPU use,
for 15 minutes (`--stall-timeout`, or `never`), is killed while queued work
waits for what it holds. Its stacks are dumped into stderr.log first, and it
is recorded as stalled. Every process a job starts is charged to it, including
ones it moves into scopes of its own with `systemd-run --scope`.

`mlq submit` inside a job makes the new job its child (`--no-parent` opts
out). A child ranks at least as high as its parent, and a reservation of no higher
priority never holds back a parent's oldest waiting child (one at a time). A
parent waiting on a running child is never killed as stalled; of the parents
waiting on a queued child that could start beside them, the highest ranked
isn't either.
[Resource admission](ARCHITECTURE.md#resource-admission) has the details and
the configuration.

```toml
# ~/.config/mlqueue/config.toml
version = 1

[isolation]
scopes = true
slice_memory_max = "44G"     # all jobs together
default_memory_max = "24G"   # per attempt without --memory

[admission]
mode = "controlled"
memory_reserve = "10G"       # left free for the desktop
cpu_budget = 20
vram_probe = "nvidia-smi"
vram_reserve = "3.5G"

[admission.pressure]
desktop_io_full = 20.0
```

```bash
mlq submit --max-parallel-runs 3 -- python evaluate.py
mlq submit --after-success 42 -- python report.py
mlq submit --max-attempts 3 --retry-delay 30s -- python train.py
mlq submit --time-limit 2h -- python benchmark.py
mlq pause                        # stop new starts; running jobs continue
mlq unpause
```

Higher `--priority` values run first; the default is 0. Running jobs are not
preempted. Time limits apply per attempt, excluding queue wait. Use `hold`,
`release`, `retry`, `set-priority`, `set-max-parallel-runs`, and `set-time-limit`
to adjust jobs, and `set-resources` for declarations. See `mlq <command> --help`
for options.

Commands that checkpoint and resume can opt into `--yield-signal SIGUSR1`.
`mlq yield JOB --reason TEXT` asks them to checkpoint and exit 75, then requeues
them under the same ID without consuming a retry attempt. See the
[yield protocol](ARCHITECTURE.md#cooperative-yield) before opting in.

## Upgrade

Build the new release in your checkout and stage it with the `mlq` you just
built:

```bash
git fetch --tags && git checkout vX.Y.Z
cargo build --release --locked
target/release/mlq daemon update
```

The installed binaries stay in place until the queue is idle. A systemd
watcher waits until no job is queued, held, running, or awaiting recovery,
then restarts `mlqd.service` on the new `mlq` and `mlqd`. Keep submitting as
usual; the update waits for that work too. `mlq daemon update status` shows
the staged release, and `mlq daemon update cancel` discards it. If the new
daemon does not start, the watcher restores the previous pair, unless the new
daemon already migrated the database, and `status` reports the outcome. The
binaries the last update replaced stay in
`~/.local/state/mlqueue/updates/previous/`.

Staging needs a release that has `mlq daemon update` (after v0.3.0), the
service from `mlq daemon install`, and an installed v0.3.0 or later, whose
`mlq subscribe` the watcher uses.
Otherwise, wait for the queue to empty and run:

```bash
systemctl --user stop mlqd
cargo install --path . --locked --force
systemctl --user start mlqd
```

Without systemd, stop and restart the foreground daemon around installation.
v0.3.0 uses protocol 8 and schema 10. Resource admission keeps protocol 8 and
migrates to schema 11, so the previous daemon cannot open the database
afterwards. Back up the state directory before
upgrading if you need to roll back. `mlq daemon update` replaces the Python
`contrib/mlq-update` script and takes over its systemd units; delete
`~/.local/bin/mlq-update` if you installed it.

Configuration: `~/.config/mlqueue/config.toml`. State and logs:
`~/.local/state/mlqueue/`. Both follow XDG overrides.

[Architecture and recovery](ARCHITECTURE.md) ·
[Agent skill](skills/queue-ml-jobs/SKILL.md) · `mlq --help`
