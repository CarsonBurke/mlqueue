---
name: queue-ml-jobs
description: Submit and manage local training, evaluation, preprocessing, and benchmarks through mlq, or inspect its queue and daemon.
---

# Queue local ML work

Use `mlq` for expensive local workloads so they share the machine's queue.

```bash
mlq submit --name NAME --cwd /path/to/repo -- COMMAND...
mlq follow JOB [JOB...]          # wait for one or more jobs (--any for first done)
mlq submit --follow --name NAME -- COMMAND...   # submit and wait in one call
ID=$(mlq submit -q --name step1 -- COMMAND...)  # -q prints only the job ID
```

Submission returns a job ID. Report it so the work can be found later.
`follow` waits for the outcome and exits with its status. Given several jobs
(`mlq follow 10 12`, `10,12`, or `10-13`), it prints each outcome as it lands and
exits 0 only if all succeeded, else with the first failure's code; `--any` exits
with the first job to finish, whatever its outcome. Its default 55-minute timeout exits 124 without stopping the job;
reattach rather than resubmit. It rides out daemon restarts. Exit 200 means
mlqd stayed unreachable for 5 minutes, not that the job failed: the job may
still be running, so reattach once mlqd is back.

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
- `--hold`: submit directly in held state. `-q` prints only the numeric ID.

Inspection and history (all compact and bounded for low token overhead):

- `mlq status`: the queue, with a host/GPU summary (RAM, CPU, VRAM, GPU
  util/power) and each running job's RAM/CPU/VRAM where mlqd measures them
  (`[isolation] scopes = true`), queued jobs with counts, collapsed held
  summary (`--held` or `--all` to expand), and last 5 finished runs (`--recent 0`
  to hide, `-f` for finished-only, `--match TEXT`, `--repo TEXT`).
- `mlq list` (`ls`): search and filter history beyond `status` (`--failed`,
  `--active`, `--finished`, `--held`, `--queued`, `--match TEXT`, `--repo TEXT`,
  `--since 2h`, `-n 20`, `--ids` for shell composition).
- `mlq see [JOB]`: job details plus bounded stdout (40 lines) and stderr (30
  lines) tails (`-n N`, `--all`, `--stderr`, `--full-command`).
- `mlq logs JOB`: log access with `-n/--tail N`, `--head N`, `--both`, `--path`,
  `--stderr`, and `-f/--follow` (combinable with `-n`).
- `mlq show JOB...`: detailed metadata, timing, and resource peaks (`--full-command`, `--json`).
- `mlq subscribe`: stream queue snapshots as NDJSON.

Control commands accept single IDs, multiple IDs, comma lists, or ranges
(`mlq release 10-15`, `mlq cancel 10,12 14`, `mlq set-priority 10-15 2`,
`mlq set-resources 10,11 --vram 0`, `mlq set-resources JOB --memory none`).
Job IDs are shared by everyone using the machine, so a range can include other
people's jobs. Use the IDs you submitted, or build the list with
`mlq list --match NAME --ids`.
`pause` stops new starts across the queue; running work continues.

For checkpoint-capable commands, `--yield-signal SIGUSR1` opts into yielding.
The command must handle the signal, checkpoint, and exit 75 so the same command
can resume later. Read the [yield protocol](../../ARCHITECTURE.md#cooperative-yield)
when implementing this. See the [README](../../README.md#upgrade) for upgrades
and `mlq <command> --help` for other options.
