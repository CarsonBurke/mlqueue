# Architecture

mlqueue is a **coordination service** for local ML commands on a single Linux
user account. One durable daemon (`mlqd`) is the only admission authority;
clients (`mlq`) talk to it over a Unix socket. It is not a cluster scheduler
or a security boundary. With `[admission] mode = "controlled"` it also admits
against measured memory, CPU and VRAM (see
[Resource admission](#resource-admission)).

Operator-facing usage lives in [README.md](README.md). This document describes
how the system is built and the invariants it maintains.

## Goals

- Independently acting agents and shells share one machine-wide queue.
- One scheduler admits every CPU and GPU job, and nothing holds a lease while
  it waits: a job either runs or waits in the queue, never inside a wrapper
  that already holds a slot.
- Submitting stays close to "submit the command". In controlled mode the
  daemon learns what a command needs from what it measured before.
  Declarations (`--memory`, `--vram`, `--cpus`) are optional caps and grants,
  not the basis of admission.
- The desktop stays responsive, and hardware is not left idle behind
  guesses. Both over-admission and under-admission are failures.
- Every process an attempt spawns is the attempt's: measured, charged and
  cleaned up with it, including what a job moves into scopes of its own.
- Daemon restart and upgrade never kill workers.
- Mutations are durable and safely retryable.

The count formula was the whole admission model until resource admission.
It failed in practice in two ways:
- Agents declared resources 3-10x their real use, and wrapped jobs in
  ledgers (`cpujob`, `gpuscope`) that held mlq leases while waiting.
- A hung job held its declaration indefinitely: one GPU trainer sat at 0% CPU
  for 43 min holding 24 GiB, at 9% card utilisation, and nothing noticed.

The kernel already measures what jobs use (cgroup v2, PSI), so the daemon
now reads those counters instead of trusting declarations.

## Non-goals

The daemon does **not**:

- Parse ROCm telemetry, or place jobs on particular GPUs of a multi-GPU host.
  VRAM is read from an opt-in probe (`nvidia-smi`, or the driver library
  under it, in a helper process that keeps the driver open, when that loads)
  and summed over the cards.
- Promise start times. EASY backfill uses forecast wall times only to let a
  job run ahead of the protected head when it is forecast to end first; an
  overrun delays the head, never starves it, since the head stays protected.
- Infer workload type from commands or repositories. Commands are keyed only
  to look up their own measured history.
- Preempt, suspend or checkpoint healthy work on its own initiative. An
  operator may ask an opted-in job to yield (see
  [Cooperative yield](#cooperative-yield)); the job decides whether and when
  to stop. A *stalled* attempt is not healthy: in a scope it is killed after
  its stall window (see [Stalls](#stalls)).
- Kill or account foreign work. Foreign load is seen only as reduced
  headroom (MemAvailable, free VRAM, PSI).
- Accept remote submission or multi-user isolation.

Bypassing `mlq` (`python train.py`, `nohup`, detached terminals, repo-local
workers) is invisible to the model. Without scopes, submitted workloads and
their descendants must stay in the runner’s process group (no `setsid` /
daemonizing). With scopes, the attempt's cgroup holds them wherever they move
in the process tree. Descendants that ask systemd for a scope of their own are
found through the parent chain and charged to the attempt (see
[Nested scopes](#nested-scopes)).

## Components

One Rust package, two public binaries, one internal runner role:

| Binary / role | Responsibility |
|---|---|
| `mlq` | CLI, socket client, local log tailing |
| `mlqd` | Singleton daemon, protocol, scheduling, recovery |
| `mlqd __runner` | Detached per-attempt process supervisor |

### Source layout

```text
src/bin/mlq.rs          CLI entry
src/bin/mlqd.rs         daemon / runner entry
src/lib.rs
src/cli.rs              clap surface and human/JSON formatting
src/client.rs           framed client
src/config.rs           TOML config
src/paths.rs            XDG paths (overridable in tests)
src/domain.rs           IDs, states, scheduler semantics version
src/protocol.rs         wire ops, public camelCase views, framing
src/db.rs               migrations, repositories, operations, events
src/scheduler.rs        pure admission + backfill policy (no I/O)
src/systemd.rs          systemctl --user helpers
src/update.rs           staged daemon updates (`mlq daemon update`)
src/daemon/
  mod.rs                listen loop, singleton lock, runner adopt
  coordinator.rs        serialized mutations and schedule passes
  views.rs              status/job eligibility explanations
src/process/
  runner.rs             spawn, handshake, cancel, result
  identity.rs           PID/pgid + boot/start-time identity
  artifacts.rs          exclusive/fsync artifact publication
```

Dependencies of note: Tokio (socket/orchestration), Clap, Serde/JSON,
`rusqlite` (bundled SQLite), `libc` for `setsid`/`setpgid`/`killpg`/`flock`,
`tracing`.

**Serialization rule:** all scheduling and DB writes go through one
coordinator path. Handlers never launch work themselves. Transactions and
mutexes are never held across socket I/O, filesystem waits, or process spawn.

## Admission model

Each job declares:

```text
maxParallelRuns  positive integer, default 1   CLI: --max-parallel-runs
priority         signed i64, default 0         CLI: --priority
timeLimitMs      optional positive integer     CLI: --time-limit DURATION
```

JSON uses camelCase (`maxParallelRuns`). Rust/SQLite use snake_case.

### Compatibility formula

Let `R` be attempts that currently hold run leases. Candidate `j` may acquire
a lease iff:

```text
|R| + 1  <=  min(j.maxParallelRuns,  every r.maxParallelRuns for r in R)
```

The limit is **global and symmetric**: every running declaration must remain
true after admission. It does not count “only copies of the same command.”
Default `1` serializes unknown work.

One integer cannot express pair-specific compatibility. Agents must pick the
value safe next to *arbitrary* other managed jobs (`1` when type-dependent).

### Queue rank

Eligible jobs (dependencies satisfied, not held, retry delay elapsed) are
ordered by:

1. **priority** descending  
2. **readiness sequence** ascending (FIFO from when the job became runnable)

Priority never preempts an active lease. Strict priority can starve lower
priorities under sustained higher-priority arrivals.

### Dependency readiness

Submission may attach immutable backward edges to existing jobs. Repeated
conditions are ANDed:

- `succeeded`: the parent must reach `succeeded`; any other terminal outcome
  permanently skips the child.
- `terminal`: any terminal parent outcome satisfies the edge, for cleanup and
  unconditional follow-up work.

Every edge records its first observed terminal parent outcome. Resolution is
monotonic: manually retrying a failed or lost parent does not revive skipped
children or retract already-ready terminal follow-ups. Automatic attempts do
not terminalize the parent between retries, so children wait for the final
outcome. A fixed-point transaction cascades skips and assigns readiness order
before admission observes the new state.

### Protection and backfill (semantics v4)

When the highest-ranked eligible job cannot start only because of active
limits, it becomes the **protected** job. One global reservation is persisted.

1. **Open window** — while any *initial blocker* attempt still advances
   (`prepared` / `authorized` / `running`), equal-priority eligible jobs may
   backfill open slots **once each**. Lower priorities cannot.
2. **Freeze** — when the last initial blocker stops advancing, pin
   `max(readiness sequence)` as the backfill cutoff exactly once.
3. **Frozen frontier** — only equal-priority, unconsumed jobs at or before the
   cutoff may still bypass; later submissions wait.
4. **Protected first** — whenever the formula allows the protected job, it
   starts before further backfill.
5. **Supersede** — a newly eligible higher-priority job invalidates a lower-
   priority reservation (running leases untouched).

Orphaned/quarantined blockers keep their leases (containment) but count as
drained for the window so they cannot hold it open forever.

**Children.** `mlq submit` inside a job (`MLQ_JOB_ID` set, no
`--no-parent`) records the job as the child's parent, in its persisted
environment as `MLQ_PARENT_JOB`. That needs no schema change, and the child
can read it. The daemon keeps the parent only while that job is starting or
running.
- **Priority:** the child ranks at least as high as its parent.
- **Reservations:** while its parent runs, the parent's oldest eligible
  queued child (ready, not backing off before a retry) is *urgent*, as long
  as no other child of it is starting or running. It may start past any
  reservation of no higher priority than its own, regardless of cutoff or a
  consumed bypass, and the fit doesn't hold it out of that protected job's
  shadow. A higher-priority protected job holds it like any backfill, or
  one driver's serial children could starve it for the driver's whole
  life. One child at a time keeps EASY's bound: a sweep driver's two
  hundred children would otherwise refill the protected job's room for as
  long as the driver lives. Its parent
  already holds more than the protected job could gain by waiting, and can't
  progress without it. That is a priority inversion the reservation would
  otherwise cause: np-rank held 13G and 6 CPUs for 17 min while its GPU
  child queued behind a backfill window.
- **Stalls:** these parents are never offered to the stall detector:
  - a parent whose starting or running child is a leaf (no live child of
    its own): it waits on work that runs;
  - of the parents whose urgent child could start beside them, only the
    highest ranked (priority, then age). "Beside" means every other attempt
    of ours ended, while the parent and its live ancestors keep what they
    hold, in memory, CPU and VRAM (count mode: their run-count limits allow
    one more);
  - every ancestor of an exempt parent.
  Exempting two waiting parents could deadlock: each child would need the
  room the other parent holds. So could a driver, sub-driver and worker
  if the driver were drained. A child that can never fit beside its
  lineage leaves the lineage to the detector, which breaks the cycle.
- **Shown:** `mlq show` lists `parent` and `children`.
- **Lending (a note, not built):**
  - CPU is lent already: an idle parent's measured use is about 0, so it's
    charged a quarter CPU rather than its grant.
  - Memory could be lent by capping a waiting parent's forecast growth at
    what it holds. But a parent resumes when its child ends, and may then
    grow into what it was forecast. Lending is sound only if the child must
    end first, which a `follow` with a timeout doesn't guarantee.
  - Under count admission, a parent at `--max-parallel-runs 1` still keeps
    its child out. Controlled admission has no count cap by default.

### Live mutations

| Mutation | Allowed when | Notes |
|---|---|---|
| `set-max-parallel-runs` | queued, held, starting, running, needs_attention | Live path updates job + attempt + lease atomically; lowering may leave the set temporarily oversubscribed until excess leases drain |
| `set-priority` | queued, held only | No preemption; invalidates reservation if the protected job’s priority changes |
| `set-time-limit` | queued, held, starting, running, needs_attention | Replaces the per-attempt wall-clock limit (`--clear` removes it). A live runner adopts the new deadline, still measured from command spawn, as soon as it is published. A limit already in the past begins termination; the runner records that commitment, and a later extension does not revive the attempt even if the runner then dies. An earlier cancellation stays a cancellation. On an orphan, a limit just moved into the past still gets the full SIGTERM grace; a limit that was already in force is enforced from its original deadline. Later attempts use the updated limit |
| `yield` | running, opted in | Asks the command to checkpoint and exit; see [Cooperative yield](#cooperative-yield) |
| `hold` | queued | Invalidates reservation if protected |
| `cancel` | most states | Before start → terminal; after start → signal process group |
| `pause` / `unpause` | always | Durable operator gate. Submissions still enqueue; running leases continue; the scheduler issues no new leases until unpause. Pause survives daemon restart. |

## Resource admission

Configured by `[admission]` and `[isolation]`. The default is `mode = "count"`
with `scopes = false`, which is exactly the count formula above. Turning on
`isolation.scopes` with the count mode kept adds enforcement and measurement
without changing admission. That is the first rollout stage. `mode =
"controlled"` requires scopes.

### Scopes

Each attempt runs in a transient unit `mlq-<job>-<attempt>-<token8>.scope`
inside `isolation.slice` (default `mlqueue.slice`). The runner forks the
command gated: the child blocks before exec until the runner has started the
scope through the bus and verified from `/proc/<pid>/cgroup` that the child
sits under `/<slice>/`. It also reads back `memory.max` and `cpuset.cpus`. A
scope that a drop-in moved elsewhere, or a limit systemd dropped, fails the
launch: the command never runs unbounded. Each scope sets:
- `AllowedCPUs` to the granted cpuset (whole cores first, least loaded).
  `CPUQuota` is added only for fractional grants. A quota alone does not size
  thread pools, and `os.cpu_count()` ignores affinity before Python 3.13, so
  the runner also sets `OMP_NUM_THREADS`, `MKL_NUM_THREADS`,
  `RAYON_NUM_THREADS`, `PYTHON_CPU_COUNT` and the rest from the grant,
  keeping smaller positive values the user set.
- `MemoryMax`, the declared `--memory` or `isolation.default_memory_max`, and
  `MemoryHigh = max - max(5%, 128 MiB)`, with `MemorySwapMax=0`.
- `OOMPolicy=kill`.
- `oom_score_adj` 800 while ramping and 300 after, so a host OOM kills the
  newest job rather than one that is ten hours in.

The slice gets `MemoryMax` (all jobs together), `CPUWeight=20` and
`IOWeight=20`, and no `MemoryHigh`: throttling at the slice stalls every job
at once and reads as pressure that shuts admission.

### Forecasts

A job's demand comes from its command's history in `attempt_resources`,
looked up by exact key, then similar key, then job name. The exact key is the
argv and cwd. The similar key masks digits in the cwd and in paths, hex
digests (7+ hex characters with a digit: a snapshot or commit), and seed,
run and id flag values, but keeps batch sizes and worker counts. casmi runs
each submission from a fresh `.snap/<hash>`, so before digests were masked
no run shared a key with another and most ran on the defaults. The daemon
re-keys stored jobs at start, so older runs still teach.
- **Memory:** the largest recent resident peak × 1.25, bounded by
  `--memory`. The declaration is also the floor until a run confirms a
  lower peak, as for VRAM: a cold declared command is charged its
  `--memory`, and an undeclared one `default_memory`. On 2026-11-22, 23060
  declared 13G for a stage that peaks at 9G and was charged the 2G default. A job granted more CPUs
  than its runs had grows by the slope measured across the grants it ran at,
  or by half of proportional from a single grant, and never by more than
  proportional: weights and datasets do not grow with workers, and a
  saturated job's doubling grant must not compound its memory forecast.
- **CPU:** the largest peak of runs the grant did not bound, rounded up. A
  run it did bound (starved: a task waited for a CPU, per the scope's
  cpu.pressure `some` total, or the quota throttled it, for at least 10% of
  the wall) only says the job wanted more. Using the whole grant is not
  starvation: a pool sized to the grant uses all of it at any grant, and
  doubling on that ran such jobs to the maximum. Rows from runners before
  the wait was measured fall back to 80% average use, or a peak at 95% of
  the grant. Unless a run at a larger grant was not starved, the grant is
  at least twice the starved one and at least the cold default, so a grant
  the job was starved at never sizes the next one down. Memory is forecast
  at the grant the job will run at. Clamped to `max_job_cpus`; `--cpus`
  replaces it.
- **Confirmation:** runs that succeeded confirm what they measured; runs
  killed at their own memory cap confirm memory only, since they may die
  before their GPU phase. Other learnable runs (failed past the
  ramp) count, but don't confirm. A learned memory or VRAM value below 25%
  of the declaration is charged at least 40% of it (as casmi's cpujob floor
  does) until two runs confirm it, and VRAM is charged its whole declaration
  until one does: the card cannot be capped. A run cut short by contention
  (a CUDA OOM, the slice or host out of memory) is a lower bound: charged no
  less than the declaration, and never a confirmation.
- **VRAM:** the largest measured peak × 1.1, above or below the
  declaration: a job declared at 24 GiB that used 10 is charged 11, and one
  that used more than declared is charged that, since the card cannot be
  capped. A command never measured is charged its `--vram` (`0`: none): two
  cold trainers charged less than they declared share a card that holds
  one. Without a declaration it is charged `default_vram`, 0 unless set: a
  GPU job declares. A 4G default had held CPU-only jobs (23060, 23071) off
  a busy card.
- **Which runs teach:** a sample is trusted over a declaration, so a wrong
  one is worse than none. Learned: runs that succeeded, and failed runs past
  the ramp (`ramp_ms`). Never learned: cancels, stall kills, and any run
  that averaged under 5% of a CPU over its wall without touching the GPU,
  which was mostly waiting. An OOM always teaches its peak, as a lower bound
  unless it was at the job's own cap. On 2026-11-22, wrapper waiters cancelled
  after ten minutes had taught their command 40 MB, no VRAM and a tenth of
  a CPU; the resubmits, declared at 24G of VRAM, were charged none, started
  beside two trainers, and hit CUDA OOM. The daemon forgets such samples
  that older versions stored, at every start.
- **VRAM learning:** each pass, every GPU process the probe lists is
  attributed by its cgroup, a cgroup an attempt's descendants escaped into,
  or its ancestry, so a trainer a wrapper put in a scope of its own is
  still found. A run learns 0 only if a fresh probe reading taken after it
  started saw it and none of its processes escaped; otherwise it learns
  nothing, rather than a 0 that would put two trainers on one card.

### Fit

`ResourceFit` replaces the count check inside the same `plan_pass`, so
protection, priority and the single-bypass backfill rules are unchanged.
Headroom per pass:
- **Memory:** `MemAvailable - memory_reserve`, limited by the slice's room
  (`memory.max` less resident use; reclaimable page cache does not count, or
  a slice full of dataset cache would admit nothing), less each running
  attempt's forecast growth beyond its resident memory.
- **CPU:** `cpu_budget` less what running attempts are charged: the grant
  while an attempt ramps or has no rate yet, then its busiest 15 s span of
  the last five minutes, × 1.25, rounded up to a quarter CPU, at most the
  grant. Separately, the grants together stay under `cpu_overcommit` (2) ×
  the online CPUs. See [CPU on measured use](#cpu-on-measured-use).
- **VRAM:** free VRAM less `vram_reserve`, less each running attempt's growth
  beyond what the probe attributes to it. An attempt the probe has not seen
  yet is charged its whole forecast. A stale probe (older than 15 s) holds
  back jobs that need VRAM.

#### CPU on measured use

Charging grants left the GPU at 13% with nine GPU jobs queued
(2026-11-22): the budget read 20/20 while the host's load was 14.8 of 24.
GPU jobs averaged 0.2-1.4 CPUs on 4-CPU grants, with one-second peaks of 2
to 4. Learning can't close that gap, since it learns the peak, which pool
sizes need. So a grant now sizes the cpuset and thread pools, and the
budget counts measured use.
- **The trade-off.** Utilisation is bought with noisy neighbours. Grants
  past the host's CPUs overlap, since the allocator takes the least-loaded
  CPUs, so pins share only once every CPU is taken. A job bursting above
  its measured use then competes with whoever shares its CPUs, and a job
  charged at its quiet phase can be crowded when it wakes.
- **What bounds the trade-off:**
  - The charge is the busiest span of five minutes plus a quarter, so a
    burst every few minutes stays charged.
  - Measured use can't exceed the host's CPUs, so admission stops once jobs
    really use the budget.
  - Overlap is at most `cpu_overcommit`-deep on average.
  - The desktop's CPU PSI gate is unchanged.
  - A run that waited for CPUs on a cpuset other attempts shared for at
    least half its cpuset-time (CPUs in common times time both ran) is
    learned as contended, not starved. It keeps its grant, since doubling
    on a neighbour's load would grow overlap without end. Any overlap at
    all would have switched starvation learning off under overcommit.
  - The rate is trusted only once its readings cover the five-minute
    window (or the whole run, if shorter). After a daemon restart, a gap
    in sampling (paused, blocked) or a stale usage file, the attempt is
    charged its grant until they do, so one quiet span cannot charge every
    running job a quarter CPU at once.
  - `cpu_overcommit = 1` keeps grants from overlapping, and `cpu_budget`
    still bounds use.
- **Not chosen:**
  - cpu.weight instead of cpusets would lose the pinning that keeps a
    pool's threads on its own cores.
  - Charging by a jobs-slice CPU PSI switch would flap, since pools contend
    within their own cpusets too.
- **Also:** a cold job that declares VRAM, or was measured using it, is
  granted `default_gpu_cpus` (2), not `default_cpus` (4).

On an idle queue the CPU budget is waived, and memory is charged down to the
measured peak when only the margin above it does not fit, never below it:
below, the job would come out of the desktop's reserve. VRAM is charged at
most the card less twice its reserve, so a trainer learned at nearly the
whole card runs once foreign use is within the reserve. A peak a succeeded
run confirmed is charged its margin only as far as the drained card holds
it, min(peak × 1.1, max(peak, drained)), where drained is free VRAM less the
reserve with every attempt of ours ended: with the desktop holding a few
GiB, the margin alone had passed over for good a job whose peak fit. A
declaration, or one standing in for a peak too low to trust, is not cut.
Whatever still exceeds the drained card (a confirmed peak, a declaration)
can never start until foreign use shrinks, and `mlq status` says so:
"warning: job N can never run with current desktop VRAM use".

A reading lags an exit: the probe runs every two seconds and CUDA frees on
teardown. VRAM the latest probe attributes to an attempt that no longer
holds a lease is not foreign use: the drained card gets it back. And a
protected job's "cannot fit even once the queue drains" drops its
reservation only once it has held 5 s and, with a fresh probe, been seen on
one at least that much newer than its first sighting; until then the job
stays protected and its shadow holds backfill. On 2026-11-22 23102 (17G)
exited 139 ms before a pass whose probe still showed its memory, 23088's
reservation dropped, and backfill (23112) took the card.

**EASY backfill.** The head that does not fit is protected. Its shadow start
is when, releasing running attempts in order of their end, enough is free
for it; what is left over then, once it is admitted, is the extra. An end is
the start plus the forecast wall, or the time limit with its kill grace if
that is sooner: the runner enforces a limit, so it bounds what a forecast
only estimates. Unknown ends come last and, being in no known order,
release smallest first, so the extra is the least it could be. A backfill
candidate must fit now, and either end before the shadow start (its wall
bounded the same way, so a time-limited job with no history qualifies) or
fit in the extra, which each such admission then spends. So backfill never delays the head beyond what
the forecasts imply, and leaves open whatever the head does not need: a head
short only on VRAM does not hold memory or CPUs from CPU-only jobs. No timer
ends backfill. Two kinds of head are passed over instead of protected, and
judged again every pass:
- `exceeds_host`: it would not fit even with all of our work drained.
- `needs_idle_queue`: its memory is above three quarters of the host's, so
  it runs alone, once the queue is idle. Reserving for it would hold everyone
  behind it for the longest running job's remaining wall time. On cpujob,
  2026-11-21, such a head stalled the queue for 9 h. VRAM has no such
  ceiling: one trainer owning most of the card is normal.

A head backfill can wait behind is therefore always one that some drain will
admit.

#### Memory on measured use

Declarations as the forecast floor made memory the limit: on 2026-11-22
three jobs charged their 8G declarations used 1.1-1.9G, headroom read 2G,
and the GPU sat at 15% with eight GPU jobs queued.
- **The charge.** In its ramp a running attempt is charged its forecast
  (the declaration while unconfirmed). Past it, max(resident, peak so far
  × 1.25, learned peak), capped at the forecast. np-rank, at 2G now but
  11.2G at its peak, stays charged near its 13G cap. The declaration stays
  the scope's memory.max.
- **Late peaks.** The daemon notes each attempt's resident peak as its ramp
  ends and stores it with the run's usage (`rampPeak`). A command with a
  run that grew past 1.25× that and by at least 512M is charged its
  forecast all run. Runs without the reading say nothing either way.
- **The risk** is a cold job peaking late, about a quarter of CASMI's peak
  after the ramp. The desktop is safe behind the slice's MemoryMax. The
  danger is a slice OOM, where the kernel kills by badness: usually the
  biggest long-running neighbour, whose hours are lost.
- **Elastic memory.high.** Every pass, each scope's memory.high is its
  charge plus a share of what headroom is left, oldest first, up to what
  its memory.max implies. A job growing past its charge reclaims in its
  own scope, the newest first. The next pass sees it grow, raises its
  charge (which stops admission), and returns room as it frees. A scope
  at a high the daemon lowered is judged against its declaration: its
  PSI counts as shortage, and no "raise --memory" warning.
- **OOM order.** Overcommitted scopes (charged below their forecast) get
  oom_score_adj between `settled_oom_score_adj` and
  `ramp_oom_score_adj`, the newest highest, so a slice OOM that still
  happens takes the newcomer, which requeues cheaply.
- **Left open.** A job allocating faster than a pass can still reach the
  slice cap; the OOM order is the backstop. Rolling back to an older
  daemon leaves lowered highs in place until those attempts end.

### Gates and the window

Before any fit, a pass starts nothing when any of these holds:
- **pressure:** PSI avg10 crossed its threshold on the desktop cgroups
  (`session.slice`, `app.slice`), or jobs memory-full did. Host-wide PSI is
  not used, because jobs throttling at their own limits inflate it. For the
  same reason, jobs memory-full is the worst child of the slice that is not
  an attempt scope at its own limit. A scope is at its limit when its
  resident memory (page cache excluded) is within 5% of its memory.high or
  memory.max, or when its memory.events high or max count climbed since the
  last reading; either is held for 30 s while avg10 decays. While the host
  is short (`MemAvailable` within half of `memory_reserve` above it), or
  the slice's resident use is within 5% of its MemoryMax, every job
  reclaims whatever its limit, so all children and the slice's own
  memory-full count. The host stays short until it has read clear for
  60 s, so the gate doesn't flip at the line. Otherwise an attempt scope
  stalling alone is its own churn: a job well under its cap stalls on its
  own refaults (mmap'd files) or compaction, which more starts don't
  deepen. Its pressure counts beside a scope at its own limit, or when a
  second attempt scope stalls too (at `jobs_memory_full`): jobs evicting
  each other's page cache leave `MemAvailable` high. A child of the slice
  that is no attempt scope always counts.
  23122 read 11-21% full at half its 5G cap with 24 GB available and no
  scope at a limit, and held every start. On 2026-11-22, one job
  thrashing at an under-declared 3G cap pushed the slice to 75-91% full and
  held every start while the host had 25 GB free. `mlq status` names such
  jobs: `job N is thrashing at its memory cap (memory full X%): raise
  --memory`.
- **ramp_limit:** the slow-start window is full of ramping attempts. Tiny
  jobs are exempt, both from the window and from counting in it: what they
  can take is known small, not guessed. A job is tiny when its memory is
  bounded at 1 GiB, by its own `--memory` cap or by a learned peak that a
  confirming run measured; its grant is at most one CPU; and its VRAM is
  declared `0` or measured none by a run that succeeded. A cold job is never
  tiny. Tiny jobs still pass the pressure gate and the resource fit, and
  start in queue order; none starts while a reservation protects a head.
- **legacy_drain:** attempts started before scopes still hold leases. Their
  use says nothing about what a wrapper inside them may claim later.

A closed gate protects no one. The window starts at `initial_window`, grows
by one per attempt that leaves its ramp, or succeeds, without a back-off, and
halves once per pressure episode. An episode ends only after 60 s with no
back-off, so a signal hovering at its threshold is one episode, not a halving
per crossing (on 2026-11-22, desktop io-full at 20.2-21.1% against 20 pinned
the window at 1). Every back-off, the first or a later one, keeps the ramps
it lands in from growing the window. An OOM kill that the job's own cap did
not cause (memory.events.local) counts as a back-off, as does a CUDA OOM. Such an
attempt is requeued without spending an attempt, up to `oom_requeues` times,
but only when other leases were active.

### Liveness and cleanup

A lease is released only when the process group is empty, the scope is
empty, and so is every scope the attempt's descendants escaped into with no
other process in it (`escapedOwn`, which the runner also writes to the
attempt directory's `usage.json` whenever that set grows, so cleanup survives
the loss of the runtime directory). The runner is a subreaper:
descendants orphaned by a parent's exit are reparented to it, stay found,
and are reaped. Leftovers of an exited command get SIGTERM after 2 s, then
`cgroup.kill` one grace period later. Cancel and timeout signal every member
of the scope, and SIGKILL goes through `cgroup.kill`. The daemon's orphan
reconciliation and `recover resolve` apply the same rule from the exec
handshake's recorded cgroup, which must be an `mlq-*.scope`, and from the
escaped scopes the runner persisted as the job's own.

### Nested scopes

A job that calls `systemd-run --scope`, as wrappers like cpujob do, moves
part of itself out of the attempt's cgroup. Every 2 s the meter walks the
process tree from the scope's members and from the leader, which may have
moved itself. It reads the whole of `/proc` only once a descendant is outside
the scope. Each descendant found in another cgroup is charged to the attempt:
- the whole cgroup's counters, if the job has it to itself;
- otherwise the resident memory of its own processes only.

The escape is logged and listed in `usage.escaped`, `mlq show` warns about
it, and cancel signals those processes too. Such a scope's own `MemoryMax`
still applies inside it. An OOM there is classified as the job's own cap.
Refusing nested scopes outright would break existing wrappers. Jobs should
still not create them: the attempt's cpuset and cap do not follow a process
into a scope systemd made.

### Stalls

In a scope, an attempt is stalled when, for its stall window
(`isolation.stall_timeout_ms`, 15 min, or `--stall-timeout`), all of these
hold:
- its CPU use stays under 1% of one CPU;
- its stdout and stderr do not grow;
- it does no I/O: io.stat of its cgroups and every process's rchar/wchar,
  which include pipes and sockets, so a quiet download is not idle;
- `nvidia-smi pmon` shows no SM use by its processes.

An idle attempt is killed only while it is contended: the daemon lists, in
`$XDG_RUNTIME_DIR`'s `contention.json`, the attempts queued work has waited
on for `stall_contention_ms` (60 s) without a break. In count mode that is
every lease while an eligible job is left unstarted; in controlled mode every
attempt while one waits for memory, CPUs or an idle queue, and the attempts
on the card while one waits only for VRAM. A list older than two minutes
counts as empty. An idle job nobody waits on costs nothing, and is left.

A hung Python process (a deadlocked DataLoader, a collective wait) sits there
holding its memory, cpuset, VRAM and lease. Before the kill, the runner runs
`py-spy dump` on each process into stderr.log, on a thread with a 60 s
budget while supervision goes on. The leader names the runner as its Yama
ptracer so the dump can attach to it; its children cannot be attached. When
nothing attaches, the attempt's Python processes get SIGABRT with their core
limit zeroed, and faulthandler (`PYTHONFAULTHANDLER=1` is set in scoped
attempts) prints every thread's stack. Then comes SIGTERM, then SIGKILL
after the grace. The outcome is `stalled`, recorded as failed with the reason
even if the job exits 0 on SIGTERM, and retry policy applies. Jobs that
legitimately sit idle without output declare `--stall-timeout never` or a
longer window.

### Measurement

The runner samples the scope each second into
`$XDG_RUNTIME_DIR/mlqueue/usage/<attempt>.json`, on tmpfs so that a reading
good for one second never reaches the disk (the attempt directory's
`usage.json` is a copy at most a minute old, for an attempt lost to a
reboot): resident memory
(`memory.current` less page cache), peaks, CPU, MemoryHigh and max events,
and OOM kills. The final usage goes into `result.json`, and the daemon stores
it with the attempt. Peaks become history only when the run means something:
it succeeded, it was killed for memory, or it outlived the ramp. `mlq show`
warns on:
- declarations 3x or more above use;
- peaks above the forecast;
- MemoryHigh reclaim;
- a saturated grant;
- escapes;
- VRAM above its declaration.

`status` carries a `telemetry` view in either admission mode whenever scopes
measure jobs: MemAvailable and MemTotal, the card's free and total VRAM, its
utilization and power, and per running job its resident memory, its current
CPU rate against its grant, and the VRAM attributed to it. It only reads
(`/proc/meminfo`, the probe's shared reading, each attempt's live usage), so it never
moves admission state. Passes refresh it at most once a second, before any
early return, so it stays current while paused or blocked; a `status` older
than two seconds refreshes it, since a quiet queue may not pass for five. The
CPU rate spans the job's two latest readings at least two seconds apart,
unlike the windowed maximum admission charges. Under controlled admission the
`controller` view adds the accounting (headroom, charges per job, gates) and
the time of the pass that produced it; both carry `at`, and the CLI says how
old a reading over fifteen seconds is.

The probe asks for utilization and power with the free and total memory. A
probe that refuses that query (a custom script, some drivers) is asked the
plain one, and spared the richer query for ten minutes, so a refusal costs
one extra call per ten minutes rather than every reading.

### Mode switches and updates

The reservation's frontier semantics do not depend on the mode; only the fit
changes. Switching from controlled to count with `auto` jobs running stalls
admission until they drain, because auto means unbounded in controlled mode
and 1 in count mode. `maxParallelRuns` defaults to `auto` for new jobs; an
explicit `--max-parallel-runs 1` means exclusive in both modes.

## Scheduling pass (outline)

On each pass the coordinator:

1. Reconciles leases and terminal attempts.
2. If the operator pause is set, stops there: no new attempts, no reservation
   mutations. Running work and dependency resolution continue on other paths.
3. Supersedes a protected job if a higher-priority eligible head exists.
4. Starts the protected job if now compatible.
5. If still reserved and blocked, considers only equal-priority unconsumed
   candidates (window or frozen cutoff rules).
6. Else walks eligible jobs in priority/FIFO; protects the first incompatible
   head; admits greedily against a **shadow** running set (never evaluate the
   whole batch against the same initial count).
7. Commits attempts, leases, reservation rows, and events in one transaction
   after revalidation.

Unknown reservation semantics versions block ordinary admission until an
operator migrates or invalidates the reservation (`admission_blocked`).

Every mutation runs a pass. Otherwise the coordinator sleeps until something
happens, and a pass skips what cannot have changed:

- **Attempts** wake it. It watches each live attempt's directory (inotify) for
  the artifacts it acts on (`identity`, `exec`, `yield_sent`, `result`), and each
  runner's death (pidfd). A wakeup only says when to look: the artifacts and
  `/proc` still decide. An orphan has no runner to announce anything, so it is
  polled every `tick_interval_ms`, as is any attempt that cannot be watched.
- **Committed state** (queue, leases, limits, reservation) is read once and
  reused until the database changes or a retry delay elapses. A pass that
  failed or changed something is followed by another one `tick_interval_ms`
  later.
- **The database** wakes it when written to by anyone (inotify on the
  write-ahead log). A write shows before its commit can be read, so one that
  changed nothing is followed by a single look 5 s later.
- **Measurements** announce nothing: under controlled admission memory, PSI and
  the runners' usage are read once a second while an attempt runs or a job
  waits to start, since elastic limits, the ramp window, CPU rates and ramp
  peaks all come from them. This is what a busy queue costs when nothing
  happens, under a millisecond of CPU a pass.
- **VRAM** is read every 2 s, on its own thread, under the same condition, and
  outside controlled admission while attempts run, to learn their peaks: there
  each reading wakes the coordinator. Otherwise nothing is read, readings
  already taken no longer count, and the process that holds the driver open
  ends 30 s later. The first job after that is not planned for until a new
  reading lands, or for at most 2 s.
- **A backstop** looks at every attempt and retry delay at least every 5 s, so
  a wakeup that never came, or a suspend or clock step that makes a sleep
  overshoot a wall-clock deadline, delays work but never strands it. If the
  kernel's notifications cannot be used, it runs with an empty queue too.

With no attempt, no retry delay and nothing to start, none of these applies and
the daemon does not wake at all. `mlq status` then runs a pass itself to show
the host as it is, without VRAM.

Runners work the same way. One sleeps until the daemon publishes a request in
its directory, the command's leader exits, a deadline passes, or its next
measurement is due (one a second in a scope, none otherwise). It polls every
`runner_poll_ms` only for what announces nothing, such as the rest of the
process group draining after the leader's exit.


## Protocol

- Unix stream socket, big-endian `u32` length-prefixed JSON
- Hard frame limit checked before allocation
- Peer UID must match the daemon
- Protocol version is exact-match (currently **8**)
- Mutations require a durable **idempotency key**; identical retry returns the
  original result; same key + different payload → conflict

Log bytes are not streamed through the daemon. `mlq logs` asks for paths and
reads files directly (same user, same machine).

### Streaming subscriptions

`{"op":{"type":"subscribe"}}` is a read op that changes the *shape* of the
connection, not the framing: after one subscribe request, that connection stops
being request/response and becomes a one-way stream of `status` replies.

- Frame 1 is the current queue snapshot, echoing the subscribe `request_id`;
  every later frame is another complete snapshot with the same `request_id`.
  Consumers never replay events to reconstruct state.
- The coordinator publishes the committed event id on a `tokio::sync::watch`
  channel once per handled message — after the transaction closed, before the
  reply leaves for the socket. Every committed change appends an event, so that
  cursor is a single choke point covering mutations, reconciliation and
  scheduling passes, and no lock is ever held across a subscriber's socket I/O.
  The one snapshot field derived outside the event log is `admissionBlocked`
  (in-memory, set by a scheduling pass), so the coordinator compares a mirror of
  it alongside the cursor; any future field derived outside the log needs the
  same treatment.
- Coalescing is inherent: `watch` keeps only the newest revision, so a burst
  (or a slow reader) collapses into one refresh instead of a queue of frames.
  A refresh whose snapshot is byte-identical to the last one sent is dropped.
- The idle read timeout does not apply to a subscription — silence is the normal
  state of a quiet queue. Two bounds replace it: streams may occupy at most a
  quarter of `max_connections` (an excess subscriber is refused with
  `too_many_subscriptions` instead of starving request/response clients), and a
  frame write that stalls for the idle timeout ends the connection, so a peer
  that stops reading cannot hold its slot forever.
- The stream ends on client EOF (or any further bytes from the client, which
  would desynchronise it) and on daemon shutdown, which drops the coordinator's
  sender.
- Purely additive: no new reply type, no view change, so `PROTOCOL_VERSION`
  stays 8. An older daemon rejects `subscribe` as a malformed request.

### Listing jobs

`{"op":{"type":"list", ...}}` returns `{"jobs":[...],"total":N}`: active jobs,
newest first, then finished ones, most recently finished first. Filters are
states (names, `active`, or `finished`), substrings of the name and of the
working directory or repository context, the parent job, and `sinceMs`,
which bounds only finished jobs: active ones are current however long ago
they started. `total` counts every match; `limit` (default 20, at most 500)
bounds the page. `ListParams` refuses unknown fields, so a filter a newer
client adds fails on this daemon instead of silently widening a match that
may feed `cancel`.

Each half walks `jobs_finished` in its own order and stops at the limit, then
reads full rows only for the page; with state filters and no cutoff the count
walks the covering `jobs_state` index. A parent filter seeks `jobs_parent`.
Name and context filters scan rows (tens of milliseconds over 40k jobs), which
only an explicit `--match` or `--repo` asks for. Job views of one reply share
one read of the reservation and pause flag. A page that would exceed the frame
limit is halved until it fits, and a single oversized job loses its `args`;
`total` still shows the omission.

`submit` takes `hold`, inserting the job held in the same transaction, so no
pass can start it first. Omitted when false, it leaves existing request
hashes unchanged.

Job views add `startedAt`, `exitCode` and `termSignal` for the attempt that
is the job's current run or decided its outcome; a retry's earlier failure
never shows on the queued job. A cancel pending when an attempt yielded ends
the job with that run: its start shows, but not the yield code.

These are additive, so the protocol version stays 8. Older daemons reject the
`list` op and the `hold` field; they never ignore them.

### Job event subscriptions and local following

`{"op":{"type":"subscribe_job","job":42}}` opens a job-scoped stream of
`job_update` replies. Its initial read transaction captures the current compact
job snapshot (latest attempt only) and the global event head together, with no
historical event replay. Supplying `after` resumes after that durable cursor.
This additive operation does not change existing request/reply shapes; protocol
version stays 8. Older daemons reject the new operation; update `mlqd` with `mlq`.

Each update contains `job`, `cursor`, `events`, and `hasMore`. Event pages use the
existing job index with a cursor seek, at most 256 records plus lookahead, and
shrink further when needed to fit a frame. `hasMore` drains immediately; consumers
must drain the backlog before treating the current snapshot as terminal. Unlike
queue snapshots, job lifecycle events are not discarded when watch wakeups
coalesce: even a brief running transition remains in the durable log.
Unrelated queue revisions do not emit job frames. Subscription quotas, peer UID
checks, framing, disconnect detection, and slow-reader timeouts are shared.

`mlq follow` uses this stream with no job-state polling. Observation has a
55-minute default deadline, overridable with `--timeout`; expiry exits `124`
without mutating the job. The deadline spans queueing, execution, and retries,
but not finish-hook delivery after a terminal outcome is known. The async
client keeps an in-progress frame read pinned across local timer ticks; cancelling
a partial `read_exact` would otherwise desynchronize framing. EOF before a terminal
snapshot is never taken as completion. Runners outlive the daemon, so `follow`
treats an unreachable daemon, EOF, or a full subscription budget as transient. It
reconnects with backoff (50 ms doubling to 2 s), resuming `after` its last
delivered cursor, so events are neither repeated nor skipped across a restart.
An outage longer than `--reconnect-timeout` (default 5 minutes) exits `200`
("daemon gone"). That code lies outside the yield range (3 to 125), `124`,
`126`/`127`, and 128+signal. The first connection gets the same retries, so a
follower started mid-restart attaches. Other daemon errors and malformed frames
still fail immediately.
Final output uses the compact terminal snapshot; full attempt history is
available separately through `show --json`.

Following several jobs is the one place `follow` polls. A stream per job lets a
few agents watching batches exhaust the machine-wide subscription budget, and
a queue subscription would make the coordinator rebuild the full snapshot for
every change, for every follower, until it outgrows the frame limit. Instead it
takes the event head, looks up every job, then reads `events` after that cursor
every 250 ms to 1 s (backing off while quiet). That is an indexed seek that
costs the same at any queue size and holds no subscription slot. The durable
cursor means no lifecycle event is missed across coalescing or restarts.
Outcomes come from `show` for jobs whose events arrived, in arrival order, so
`--any` and the first-failure exit code follow completion order. `--config`
(checks and hooks) is single-job only.

The follower owns explicitly selected TOML checks and notification hooks, never
the daemon. Default output is only the final outcome. Checks are enabled only by
selecting warning events, run only while running, and commit deduplication state
after an async batch completes so an interrupted batch cannot consume unseen
warnings. Stable keys, fresh-step clearance, and a per-session warning budget
bound notifications before a hook or LLM sees them. A single-threaded Tokio runtime
handles subscription I/O, opt-in timers, and bounded subprocesses. Neither command
output nor queue snapshots are forwarded wholesale to an overseeing agent.

## Filesystem layout

XDG conventions (overridable in tests):

```text
$XDG_RUNTIME_DIR/mlqueue/mlqd.sock
$XDG_RUNTIME_DIR/mlqueue/usage/<id>.json     # live measurements of a running attempt
$XDG_STATE_HOME/mlqueue/mlqueue.db
$XDG_STATE_HOME/mlqueue/daemon.lock          # stable singleton (not under runtime)
$XDG_STATE_HOME/mlqueue/updates/             # staged daemon updates
$XDG_STATE_HOME/mlqueue/attempts/<id>/
  stdout.log  stderr.log
  identity.json
  start                 # launch authorization marker
  exec.json             # command identity / running
  cancel.json
  yield.json            # yield request for the runner to deliver
  yield_sent.json       # written once, before the yield signal is sent
  limit.json            # live time-limit override; absent means command.json still applies
  timeout.json          # written once, when timeout termination starts
  usage.json            # measurements, refreshed once a minute and on an escape
  result.json
$XDG_CONFIG_HOME/mlqueue/config.toml
```

Directories `0700`, artifacts `0600`. Singleton lock lives in **state**, not
runtime, so a recreated `$XDG_RUNTIME_DIR` cannot create a second lock.

## Persistence

SQLite: foreign keys, WAL, `synchronous=FULL`, busy timeout, embedded
migrations, one serialized writer.

The v3 migration removed the original dependency edges. A queued or held job
whose legacy prerequisites were unresolved was cancelled rather than allowed
to run out of order. Those deleted edges cannot be reconstructed. Migration v5
restores dependencies for new submissions with latched outcomes and a durable
readiness sequence; historical cancelled and skipped records remain truthful.

| Table | Role |
|---|---|
| `jobs` | Command, cwd, env, state, concurrency/priority, readiness order, retries, optional time limit, timestamps |
| `dependencies` | Immutable parent conditions with monotonic observed-outcome resolution |
| `attempts` | Launch token, state, copied limit, runner/command identity, exit |
| `run_leases` | One active lease per attempt; source of truth for the formula |
| `scheduler_reservation` | Protected job, cutoff, initial blockers, semantics version |
| `scheduler_reservation_backfills` | One bypass consumption per job per reservation |
| `scheduler_pause` | Singleton operator pause flag (migration v6) |
| `operations` | Idempotency keys, request hash, stored response / tombstone |
| `events` | Append-only audit log |

Migration v9 adds the job's yield policy and each attempt's yield request
(time, reason, hold) and delivery time. The yield count is derived from
attempts in state `yielded`, so it cannot drift from the history.

Migration v10 indexes `jobs(finished_at, id)`: `status` and every subscription
refresh read unfinished jobs plus the newest finished ones, which would
otherwise scan the whole job history.

`jobs_parent` indexes the parent recorded in each child's environment. Every
`show` and mutation reply lists a job's children, which would otherwise read
every job's environment. The daemon creates this index at open, not in a
migration, so the schema version stays the same and an older daemon can still
open the database (it maintains the index without using it).


Job IDs are `AUTOINCREMENT` rowids. Scheduling uses a separate durable
readiness sequence, so pre-enqueued dependency waiters do not reserve old FIFO
positions. Its monotonic counter also prevents retention from lowering a
frozen frontier.

## Job and attempt states

```text
Job:
  held ⇄ queued → starting → running → succeeded | failed | cancelled | lost
  queued | held → skipped (an observed success prerequisite became impossible)
  starting | running → needs_attention → lost | cancelled

Attempt (persisted):
  prepared → authorized → running → finalized (success/fail/cancel/lost/yielded)
  authorized | running → orphaned | quarantined → resolved when group empty
```

`prepared` holds a lease before authorization. Eligibility strings
(`protected_drain`, `waiting_for_higher_priority`, …) are **derived** for
status, not stored states.

## Crash-safe attempt lifecycle

Process spawn and SQLite are not atomic. Flow:

1. Transaction: create `prepared` attempt + lease, job → `starting`.
2. Spawn detached runner (new session); exclusive per-attempt flock.
3. Publish runner identity; coordinator attaches it.
4. Revalidate formula; commit `authorized`; publish `start`.
5. Runner forks command into its own process group; publishes `exec.json`;
   job/attempt → `running`.
6. Runner waits for process-group emptiness (not just leader exit), then
   publishes `result.json`.
7. Daemon finalizes job/attempt, releases lease, appends events.

After authorization, a missing ack means the command **may** have run—never
launch a replacement until the group is proven empty.

On daemon restart: adopt live runners, finalize complete results, respawn
prepared runners under the same flock, republish `start` only when still
valid, quarantine corrupt identity, retain leases for orphans.

### Cancellation

- Before authorization: never publish `start`; finalize cancelled.
- After: durable intent + `cancel.json`; runner signals the **command** group
  (SIGTERM, optional SIGKILL after grace).
- Lease released only when the group is empty.
- Natural exit before signal delivery can win (`cancellation_too_late`).

### Cooperative yield

A job opts in at submission with `--yield-signal SIGUSR1|SIGUSR2` and
optionally `--yield-exit-code N` (3–125, default 75, `EX_TEMPFAIL`). That
declares: on this signal the command saves a checkpoint when it can, then exits
with this code. Only the user signals qualify. Cancellation and time limits
send SIGTERM, and the other catchable signals already mean something to shells
and runtimes, so the workload could not tell a yield from an abort. Exit codes
1, 2 and 126+ are excluded because crashes and signal deaths produce them.

`mlq yield JOB --reason TEXT [--hold]`:

- Refused unless the job opted in and its attempt is `running`. During
  `starting` there is nothing to checkpoint. The daemon does not probe the
  runner first: if it has died, the request is never delivered, the event log
  records `yield_unfulfilled`, and the attempt resolves as any orphan does.
- Refused, unless `--hold`, when no eligible queued job has equal or higher
  priority. The requeued job would be the head again and restart at once,
  costing work and freeing nothing.
- Refused when the client's stdin is not a terminal, unless the daemon config
  sets `allow_noninteractive_yield = true`. On a terminal, `mlq yield` names
  the job and asks for confirmation before sending anything. Every client runs
  as the same UID and the daemon trusts the client's `interactive` flag, so
  this is a speed bump, not access control: an agent driving a pseudo-terminal
  can answer the prompt. It keeps an agent from yielding by running a command,
  and the recorded reason makes any yield attributable. The reason, hold flag
  and `interactive` are recorded in the `yield_requested` event and on the
  attempt.
- A repeat request returns success without changing anything: the first
  reason and hold choice stand, and the signal is not sent again. The job
  view's `yieldRequest` shows the standing request and whether it was
  delivered.

The request is committed, then published as `yield.json` (reconcile
republishes it). The runner delivers the signal **once, to the command's
leader only**, and never escalates. The leader owns the checkpoint: sending
the signal to the group would kill launchers and forked workers through the
signal's default action, or run the trainer's inherited handler inside them.
A launcher (`sh -c`, `uv run`, `torchrun`) must `exec` or forward it. The
unreaped leader keeps its PID pinned while the runner checks that it has not
exited, so the PID cannot name another process. A request that arrives after
cancellation or timeout termination has started is not delivered.

Before signalling, the runner writes `yield_sent.json` exclusively, and it
does not signal until that write succeeds (it retries at its poll interval). It then
checks once more that the leader has not exited. The attempt is `yielded`
only if the signal was sent, the exit code is the declared one, and neither
cancellation nor timeout classified the run. A leader that exits on its own
in the instant between that last check and `kill()`, with the declared code,
is still counted as yielded; that code means "try again later" either way.
Any other exit is the ordinary outcome, and the event log records
`yield_unfulfilled` with `delivered`: whether `yield_sent.json` was written
(a leader that exited during the final check leaves it written but unsignalled). Because the signal comes
only once, a command with no checkpoint yet must remember the request, keep
running, and exit with the yield code after its next save (or never).

On a `yielded` attempt the job returns to `queued` (or `held`) with the same
ID, command and dependency edges. Its readiness sequence is cleared, so it
rejoins at the back of its priority class and behind any frozen backfill
frontier. The job never becomes terminal, so dependents keep waiting. Yielded
attempts do not count toward `maxAttempts`. A cancel committed before
finalization still cancels the job, even if the command had already yielded.

If the runner dies after `yield_sent.json` exists, the drained orphan's exit
code is unknown. The attempt is `lost`, but the job goes to `held` rather
than `lost`, because a terminal `lost` would permanently skip its
`--after-success` dependents. The operator releases or cancels it.

Every attempt's environment carries `MLQ_JOB_ID` and `MLQ_ATTEMPT`, and an
opted-in job's also carries `MLQ_YIELD_SIGNAL` and `MLQ_YIELD_EXIT_CODE`.
These override submitted values of the same name. An unchanged command can
then resume idempotently from its own run directory. mlq never stores,
validates or discovers checkpoints.

`mlq follow --events yielded` reports a yield; it is not a terminal outcome.
The `yield` op and the `yieldPolicy` submit field are additive, so the protocol
version stays 8; an older daemon rejects them.

### Per-attempt wall-clock limits

- An optional limit starts at successful command spawn, not submission or
  authorization. Queue wait is excluded; everything executed by the command,
  including compilation and descendants, is included.
- Expiry is a failed attempt and therefore follows the ordinary retry policy.
- The runner sends SIGTERM to the command process group and always schedules
  SIGKILL after the cancellation grace period. It publishes the timed-out
  result only after the group is empty, so the run lease remains truthful.
- The detached runner owns the monotonic deadline, so daemon restart does not
  reset it. The command spawn time is also persisted; if the runner dies, the
  daemon takes over SIGTERM/SIGKILL enforcement while retaining the lease.

### Group emptiness

- Runner: `waitid(WNOWAIT)` keeps the zombie leader pinning the pgid while
  scanning `/proc`; reaps after consecutive empty scans.
- Daemon (no zombie): conservative—same-boot pgid + start-time checks; false
  release is impossible; stuck D-state holds the lease visibly.
- With scopes, both also require the attempt's cgroup to be empty.

## Command and environment model

- Exact argv after `--` (UTF-8, no shell reconstruction).
- Explicit cwd; revalidated at launch.
- Env = small baseline + `--env` / `--inherit-env` only (not full parent env).
- Secrets in SQLite are plaintext; prefer credential files read by the job.
- No GPU env interpretation by the daemon. With scopes, thread-pool variables
  are set from the CPU grant (smaller user values are kept), with `MLQ_CPUS`.

## Configuration

Small versioned TOML under `$XDG_CONFIG_HOME/mlqueue/`: grace periods,
protocol limits, retention knobs, and `[admission]` and `[isolation]`.
Unknown fields are rejected, and a reload requires a restart. Scheduling
semantics are code-versioned. The exception is `admission.mode`, which is a
config toggle: controlled admission depends on host facts (a systemd user
manager, cgroup v2, an optional GPU probe) that code cannot assume, and
rollout needs a stage that measures without changing admission.

## Agent skill

[`skills/queue-ml-jobs/`](skills/queue-ml-jobs/) is versioned with the repo.
It covers submission, monitoring, concurrency limits, dependencies, and job
controls for agents using the shared queue.

## Staged daemon updates

`mlq daemon update` copies a built `mlq`/`mlqd` pair into the updates
directory and records it in `pending.json`. It never replaces the running
installation itself. A systemd path unit starts `mlqd-update.service` while an
update is pending. That watcher runs a pinned copy of the `mlq` that staged
it, because activation must stop the daemon and so cannot run inside it.

The installed daemon may speak an older protocol, so the watcher never sends
it requests. Staging also pins a copy of the *installed* `mlq` as the
observer. The watcher runs `observer subscribe` and reads only `activeLeases`,
`admissionBlocked`, and each job's `finishedAt`. It blocks on that single
subscription until no lease is active, admission is not blocked, and every
listed job has finished. A job in a state this binary does not know counts as
unfinished. A daemon restart ends the subscription; the watcher resubscribes
for up to two minutes before it counts as a failure.

Activation, under `update.lock`:

1. Re-verify the candidate checksums. Check that the unit is persistent, uses
   `KillMode=process`, runs the recorded `mlqd`, and that its `MainPID` is the
   daemon the observer reaches.
2. While the daemon still runs, back up each installed binary this staging
   has not yet replaced into `staged-<id>/original/`, and copy its candidate
   to a synced temporary file beside it. Nothing is copied while the daemon
   is stopped.
3. Write `restart.json`, then stop the unit. Workers keep running.
4. Take `daemon.lock` without blocking. If another daemon holds it, nothing
   can be replaced safely.
5. Read the database directly. Any job with `finished_at IS NULL` or lease
   with `released_at IS NULL` defers the update. That catches work admitted
   after the idle snapshot.
6. If the installed binaries are unchanged since step 2, record the schema
   version (`user_version`) in `restart.json`, then rename the candidates
   over the installed binaries, `mlq` first. A rename never truncates a
   running executable. A half-replaced pair is a new `mlq` with the old
   `mlqd`, which the observer can still watch, so a later activation
   finishes it.
7. Release `daemon.lock`, start the unit, and wait until its main process
   runs the installed `mlqd` and the socket accepts connections. A unit that
   exits or restarts while starting fails at once; a slow start has two
   minutes. On success, remove `restart.json`, then make `original/` the new
   `previous/` and remove `pending.json`. A pending update whose pair is
   already installed is finished this way without waiting on the observer,
   which may not speak the new daemon's protocol. If renaming failed, put
   back any `mlq` already replaced.

If the new daemon does not come up, `failed.json` records the update and
`pending.json` is removed before anything else, so the build is never
retried. The watcher then restores `original/`, unless the schema version
changed since step 6: an older `mlqd` refuses a newer schema, so the new pair
stays installed under systemd's restarts, `original/` becomes `previous/`, and
the record says an operator is needed. Until the record shows the outcome,
`restart.json` stays, and a new watcher completes the rollback.

If the watcher dies between steps 3 and 7, systemd restarts it after the
current retry delay (the path unit, seeing `restart.json`, covers a reboot).
The new watcher puts back an `mlq` replaced without its `mlqd` and restarts
the daemon, rolling back if the new `mlqd` was installed and does not come
up. It finishes the update if the pair was already replaced, and waits again
otherwise. Other failures leave `pending.json` in place. The watcher retries
with a backoff from 30 seconds to 30 minutes, and `status` shows its last
error. The daemon stays stopped only while a watcher killed mid-activation
waits for that retry.

Whatever removes a staging directory (finishing, cancelling, restaging, or
concluding a rollback) first puts back a half-replaced pair, and moves
`original/` to `previous/` if those binaries are no longer installed, so the
only copy of a replaced pair is never deleted.
`mlq daemon update cancel --force` abandons an interrupted activation that
cannot finish. Staging checks up front what activation would otherwise
retry forever: that the installed `mlq` can subscribe, and that the install
directory is writable.

## Invariants

1. One daemon is authoritative for managed admission.
2. Every starting/running attempt owns exactly one durable run lease.
3. Leases are acquired transactionally before launch authorization.
4. Admission never creates an active lease set that violates any member’s
   `maxParallelRuns`. Operator lowers of a live limit may leave the set
   temporarily oversubscribed; excess leases drain without preemption and no
   new starts are admitted until the set is compatible again. In controlled
   mode, a pass also admits only what fits the measured headroom less the
   running attempts' forecast growth, and starts nothing while a gate is
   closed.
5. Leases release only when the attempt’s process group is empty and, with
   scopes, when its cgroup is empty too.
6. A protected job is considered before ordinary admissions each pass.
7. At most one bypass per job per reservation; post-cutoff jobs cannot pass a
   frozen frontier. Under the count fit, lower priority cannot backfill a
   higher protected job. Under a resource fit, backfill fits beside the
   protected job's demand, and only a job that some drain would admit is
   protected; there a lower-priority job may also backfill, if it fits the
   protected job's leftover (or a time limit ends it inside the shadow) and
   the protected job stays admissible by lease count beside it and every
   running lease.
8. Commands are argv + cwd + explicit env—no shell strings.
9. Every mutation is idempotent under its key.
10. The daemon does not kill foreign work or preempt healthy managed work. A
    yield signal is sent only on an operator request, only to jobs that
    declared they handle it, and is never escalated. A stalled attempt
    (idle CPU, no output, no GPU use for its stall window) is killed after
    its stacks are dumped, with the reason recorded.
12. A scoped command never runs outside the configured slice, or without the
    memory and CPU limits it was launched with.
13. Every process an attempt spawns is charged to it, including those in
    scopes of their own.
11. Events, results, and logs remain inspectable without a live daemon.

## Known limitations

- Pair-specific compatibility needs `1` or future lanes/groups (not built).
- Without scopes, descendants that call `setsid` escape the lease model.
- A strict resource reservation under-admits on its own dimension: while a
  protected head waits for memory, no backfill that needs memory starts.
  Jobs that need VRAM do not hold back CPU-only jobs.
- A head that only an idle queue admits (`needs_idle_queue`) waits until the
  queue idles by itself, which a constant stream of work may never do.
- After the runner dies, the daemon cleans up the scope but no longer tracks
  descendants that escaped into scopes of their own.
- The stall check is blind to jobs that work only on files or the network at
  under 1% of a CPU. Such jobs need `--stall-timeout`.
- VRAM is summed across cards, and per-process use comes from the probe
  every 2 s, so a burst between probes is unseen.
- Uninterruptible D-state after SIGKILL can hold a lease indefinitely
  (visible; no silent release).
- Strict priority can starve lower priorities.
- No remote clients; no multi-tenant isolation.
