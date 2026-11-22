---
name: queue-ml-jobs
description: Submit and manage local training, evaluation, preprocessing, and benchmarks through mlq, or inspect its queue and daemon.
---

# Queue local ML work

Use `mlq` for expensive local workloads so they share the machine's queue.

```bash
mlq submit --name NAME --cwd /path/to/repo -- COMMAND...
mlq follow JOB
```

Submission returns a job ID. Report it so the work can be found later.
`follow` waits for the outcome and exits with its status. Its default 55-minute
timeout exits 124 without stopping the job; reattach rather than resubmit.
It rides out daemon restarts. Exit 200 means mlqd stayed unreachable for 5
minutes, not that the job failed: the job may still be running, so reattach
once mlqd is back.

Submit the command itself. Don't wrap it in your own resource ledger,
lock or GPU wrapper: a wrapper that waits inside a job holds the job's slot
while doing nothing. Under the default count admission, jobs without
`--max-parallel-runs` run alone. Set `--max-parallel-runs N` when a job is safe
with N total managed jobs active, including itself.

When the queue runs controlled admission (`mlq status` shows a controller
line), it measures each command's memory, CPU and VRAM and admits by measured
headroom. There, leave `--max-parallel-runs` unset and declare only what you
know:

- `--memory 12G`: a hard cap; the job is killed above it. Not what admission
  charges.
- `--cpus 4`: the CPUs the job gets, as a cpuset. Thread-pool variables
  (`OMP_NUM_THREADS` and others, `MLQ_CPUS`) are set to match. Size worker
  pools from `MLQ_CPUS` or `os.sched_getaffinity(0)`, not `os.cpu_count()`.
- `--vram 20G`: charged until a run has measured VRAM; then the measured
  peak is, whatever was declared. `--vram 0` for a job that uses no GPU.
- `--stall-timeout 1h` or `never`: for jobs that sit under 1% of a CPU
  with no output, no I/O and no GPU use, such as waits on an external
  event. Others are killed after 15 minutes like that while queued work
  waits for what they hold, with their stacks in stderr.log.

Don't call `systemd-run --scope` inside a job. Its processes are still
charged to the job, but they leave its cpuset and cap. `mlq show JOB` lists
measured peaks and warnings (over-declared, near the cap, escaped scopes).
Use them to correct declarations.

Useful submission options:

- `--env KEY=VALUE` or `--inherit-env VAR`: pass required environment explicitly.
  Values are stored in plaintext; use credential files for secrets.
- `--after-success JOB` or `--after-terminal JOB`: declare dependencies.
- `--max-attempts N --retry-delay 30s`: retry failed attempts.
- `--time-limit 2h`: bound each attempt from command spawn, excluding queue wait.
- `--priority P`: change ordering; higher values run first, default 0.

Use `status` for the queue, `see JOB` for details and recent output, and
`logs JOB --follow` to stream stdout (`--stderr` for stderr). `show JOB --json`
returns attempt history; `subscribe` streams queue snapshots.

Use `cancel`, `retry`, `hold`, `release`, and the `set-*` commands as needed
(`set-resources JOB --memory none` clears a declaration).
`pause` stops new starts across the queue; running work continues.

For checkpoint-capable commands, `--yield-signal SIGUSR1` opts into yielding.
The command must handle the signal, checkpoint, and exit 75 so the same command
can resume later. Read the [yield protocol](../../ARCHITECTURE.md#cooperative-yield)
when implementing this. See the [README](../../README.md#upgrade) for upgrades
and `mlq <command> --help` for other options.
