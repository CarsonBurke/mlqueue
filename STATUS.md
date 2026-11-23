# Resource-aware admission: status

The branch is `feat/resources`, in worktree `.worktrees/resources`, built on main. Nothing has been deployed.

## Built
- **Declarations**, all optional:
  - `--memory` is a hard cap.
  - `--cpus` is the grant, as a cpuset.
  - `--vram` is charged until the command has been measured; `0` declares a CPU-only job.
  - `--stall-timeout` takes a duration or `never`.

  They are set on submit or with `mlq set-resources`, where `--vram none` clears the declaration. `--max-parallel-runs` defaults to `auto`, and an explicit 1 means exclusive. Schema v11; the protocol stays at 8.
- **Modes**:
  - `[admission] mode = "count"` is the default and behaves exactly as before.
  - `[isolation] scopes = true` adds scopes and measurement in either mode.
  - `"controlled"` admits by measured headroom and exports `MLQ_ADMISSION=controlled` to each attempt.
- **Fit** (`src/controller.rs`):
  - **Headroom:** MemAvailable less the reserve, limited by the slice's room (page cache excluded), less the running jobs' forecast growth. Then the CPU budget, then free VRAM less the reserve and any unattributed growth.
  - **Gates:** PSI, the AIMD ramp window, and the legacy fence.
- **Protection and EASY backfill.**
  - The head that doesn't fit is protected, and its earliest start is computed from the running jobs' forecast end times (`wall_ms`).
  - Backfill is admitted if it ends before then, or if it fits in what is left once the head starts. Its unused dimensions are open: a head short only on VRAM doesn't hold back CPU-only jobs.
  - There is no starvation timer.
  - Two kinds of head are passed over instead of protected, judged again every pass:
    - one that can't fit even with all of our jobs drained (`exceeds_host`);
    - one whose memory is above 3/4 of the host (`needs_idle_queue`, runs alone).
  - VRAM has no run-alone ceiling, so a 24 GiB trainer is protected.
- **Measured admission.** A forecast is the measured peak plus margin, learned per command; a VRAM peak is used even when it is above the declaration.
  - A never-measured command is charged its declared VRAM, or `default_vram` without one.
  - Memory scales with the CPU grant by the slope measured across grants. From a single grant it scales at half of proportional, and never by more than proportional.
  - An idle queue waives the CPU budget only; memory is always charged in full.
- **VRAM learning.** GPU pids are attributed to an attempt by its scope, by the cgroups its descendants escaped into, or by process ancestry, which covers gpuscope's `casmi-gpu-*` scopes. This happens on every pass, in any mode, including while paused. A run learns 0 only if a fresh probe saw it run and nothing escaped; otherwise it learns nothing.
- **Stall kill.** An attempt is idle when it shows, for `stall_timeout_ms` (15 min) or its `--stall-timeout`, all of the following:
  - under 1% of a CPU;
  - no output growth;
  - no I/O (io.stat, and rchar/wchar, which include sockets and pipes);
  - no SM use by its PIDs.

  It is killed only if the daemon has listed it as contended for `stall_contention_ms` (60 s). Contended means it holds what queued work waits for:
  - count mode: any eligible job is left unstarted;
  - controlled mode: memory, CPU or idle-queue waits implicate every running job, and VRAM-only waits implicate only the jobs on the card.

  Before the kill:
  - py-spy dumps each process it can attach to into stderr.log. This runs off the supervision loop, with a 60 s budget.
  - Failing that, SIGABRT goes to the Python processes with RLIMIT_CORE=0, and `PYTHONFAULTHANDLER=1` prints their stacks.

  Then SIGTERM, and SIGKILL after the grace. The outcome is `stalled`, recorded as failed even if the job exits 0 on SIGTERM.
- **Scopes.** Each attempt runs in a scope through a gated fork: the command execs only once it is verified inside the slice, with the right `memory.max` and `cpuset.cpus`.
  - The runner is a subreaper, so orphaned descendants stay found. It reaps the ones it adopts.
  - Scopes a job's descendants escaped into, with no other process in them, are persisted (`usage.json` `escapedOwn`). The runner, orphan reconciliation and `recover resolve` hold the lease until those scopes and the job's own are empty.
- **OOMs** are classified as own-cap, external or CUDA. A contention OOM next to other leases is requeued without spending an attempt.

## Tested
- 212 lib tests and 65 e2e tests pass; clippy (all targets) is clean. `passes_are_paced...` can flake at load averages above 30, and passes alone.
- The red team's proofs rt1-rt6 are kept as tests (`controller::redteam`, `resources::rt6`). Each was run against the previous commit (df67122) and failed there.
- The e2e tests run on the real user bus, each in a throwaway slice:
  - **cpuset:** cpuset, thread env, `MLQ_ADMISSION`, measured peak and the status controller line;
  - **nested scope:** a nested `systemd-run --user --scope` charged to the attempt;
  - **stalls:**
    - an idle job is left alone while nothing waits;
    - it is killed, with its stack, once an exclusive job waits;
    - a busy job, a quiet reader and an opted-out job survive;
  - **declarations:** round-trips including `--vram 0` and `none`.
- A second red team of de2ccd5 found no over-admission and two under-admission blockers, both proven by scratch tests and fixed: a VRAM cap that a full-card trainer could only meet with zero desktop VRAM, now the card less twice the reserve (rt7); and an idle queue charging the memory margin, now charged down to the measured peak but never below it (rt8). Also fixed: wall time is learned only from succeeded runs; I/O under 64 KiB/s (a heartbeat) is not activity; a job that exits on its own before any stall signal is not recorded as stalled; a contention timestamp in the future is stale.

## Live fixes, 2026-11-22 (after the 14:25 controlled deploy; back in count mode since 14:40)
- **Learning (c3b6540, bc04db3):**
  - Cancelled wrapper waiters (23010-23019) had taught their command 40 MB, no VRAM and 0.1 CPU. 23032 (declared 24G) was then charged ~0 VRAM, started beside 12G and 9G, and hit CUDA OOM.
  - Learned: succeeded runs, failed runs past the ramp, and OOMs.
  - Never learned: cancels, stall kills, and runs that averaged under 5% of a CPU without touching the GPU.
  - Confirm: succeeded runs and own-cap OOMs only.
  - Lower bound: a CUDA or external OOM, charged at least the declaration and never a confirmation.
  - VRAM is charged its whole declaration until one run confirms it. Memory or VRAM below 25% of the declaration is floored at 40% of it until two runs confirm.
  - Starved: a task waited for a CPU (scope cpu.pressure `some` total), or the quota throttled it, for at least 10% of the wall. Throttling alone can't be the signal, because whole-CPU grants are cpusets with no quota, and every live row shows 0 throttled time. A pool sized to its grant is not starved and converges. Older rows without the measurement fall back to 80% average use, or a peak at 95% of the grant (18203, 18206). The next grant after a starved run is at least 2x and the cold default, and memory is forecast at that grant.
  - Only succeeded runs confirm VRAM; own-cap OOMs confirm memory only.
  - The daemon forgets stored samples of refused runs at every start, matching `learnable`. There's no schema bump, so rollback still works. On the live DB: 22977, 23010-23013, 23019, 23020.
  - mlq never sets CUDA_VISIBLE_DEVICES; 23034's "No CUDA GPUs" was its own import.
  - Known and accepted (S5): a single-threaded job is over-granted once every sixth run, when its unconstrained run leaves the five-sample window.
- **PSI gate (a08d2ba, bc04db3):**
  - 23035, thrashing at its own 3G cap, pushed the slice's memory full to 75-91% and held all starts with 25 GB free.
  - Jobs memory-full is now the worst child of the slice that isn't an attempt scope at its own limit. At its limit: resident memory within 5% of high or max, or climbing memory.events; held 30 s.
  - Squeezed (host within memory_reserve × 1.5, or slice resident within 5% of its cap): everything counts, including the slice's PSI.
  - Not squeezed, an attempt scope's pressure counts only beside a scope at its own limit or a second stalling attempt scope; non-attempt children always count; short is held 60 s after it clears (H). 23122 at 11-21% full, half its 5G cap, 24 GB available, nothing at a limit, had held every start on its own mmap refaults.
  - Page cache alone never marks a scope or the slice.
  - `mlq status` names thrashing jobs: "raise --memory".
- **Window (after beef283):**
  - Pressure episodes are hysteretic: one ends only after 60 s continuously below every threshold. Desktop io-full at 20.2-21.1% against 20 had halved the window at each crossing, and held it at 1. The 20% threshold is unchanged. Every back-off within an episode still marks the ramps it lands in, so they don't grow the window.
  - Tiny jobs bypass the window and don't count in it: at most 1 GiB, known from a `--memory` cap or a confirmed learned peak; at most one CPU; VRAM declared 0 or confirmed none. Cold jobs never qualify. They still pass the pressure gate and the fit, and don't start while a reservation is active.
  - The app.slice io-full driver (one-minute sample, 2026-11-22) is desktop work, not a job; mlqueue.slice did under 0.2 MB/s.
- **Charges (after a6253ca):**
  - `set-resources` on a queued job is forecast again. The daemon had cached the forecast from submit: 23060 kept 8 CPUs and 4G of VRAM after `--cpus 6 --vram 0`, and waited for CPUs.
  - On a running job, `--memory`/`--vram` lower its attempt's charge (never raise; an event `charge_lowered` logs from/to). The cpuset and MemoryMax stay; the fit still charges at least the measured use. For 23022: 13G declared, 1.3G used. A follow-up: after a grace period, charge measured peak × 1.25 for a job whose history shows the declaration is loose.
  - `default_vram` is now 0: an undeclared job with no measured VRAM is charged none.
  - A memory declaration is the forecast floor until a run confirms a lower peak (23060: 13G declared, charged the 2G default). A cold declaration above three quarters of the host's memory now waits for an idle queue (`needs_idle_queue`).
  - EASY backfill bounds ends by time limits plus the kill grace, for running attempts and candidates alike. Unknown ends release smallest first. A backfill candidate's reason now names the fit's blocker, e.g. `backfill_window_open: job N (waiting_for_vram)`.
- **CPU on measured use (F):**
  - The GPU sat at 13% with nine GPU jobs queued. Grants read 20/20 while use was about 15 of 24, because GPU jobs average 0.2-1.4 CPUs on 4-CPU grants.
  - After its ramp, a running attempt is charged its busiest 15 s span of the last five minutes × 1.25, at most its grant. Grants are capped at 2 × online CPUs (`cpu_overcommit`).
  - Runs starved on a cpuset shared for at least half its cpuset-time keep their grant; any lesser overlap is still learned as starved.
  - The rate counts only once its readings cover the five-minute window (or the whole run); after a restart, a sampling gap or a stale usage file, the grant is charged until then.
  - Cold GPU jobs get 2 CPUs.
  - The similar key masks hex digests and the cwd. casmi's per-submission `.snap/<hash>` had kept 41 of the last day's 66 attempts on defaults. Jobs are re-keyed at daemon start.
  - Status reads `CPUs 6.25/22 in use (granted 18/48)`.
  - Design note: ARCHITECTURE.md, "CPU on measured use".
- **Memory on measured use (I):** past its ramp a running attempt is charged max(resident, peak × 1.25, learned peak), capped at its forecast; in its ramp, or if its history grew late (rampPeak recorded per run), its forecast. Each pass sets memory.high to charge plus headroom lent oldest first, and oom_score_adj newest-highest on overcommitted scopes. Design note: ARCHITECTURE.md, "Memory on measured use".
- **VRAM margin within the drained card:** a confirmed VRAM peak is charged min(peak × 1.1, max(peak, drained)), drained being free VRAM less the reserve with all our attempts ended (`vramFloor` in the forecast JSON; no schema change). Declarations are not cut. Any queued job whose VRAM need still exceeds the drained card gets a status warning, "can never run with current desktop VRAM use", instead of waiting silently on `exceeds_host`. 23088 was declared `--vram 24` (24G) against a drained 23.98G, so this cut would not have applied to it, but the warning would have named it.
- **Exit lag:** VRAM the probe still attributes to an ended attempt counts as drained, not foreign, and an exceeds-host verdict drops a reservation only after 5 s and a probe that much newer. 23102 exited 139 ms before 23088's reservation (15369) was dropped on a probe still showing its 17G, and 23112 took the card.
- **Parent and child jobs (G):** `mlq submit` inside a job records `MLQ_PARENT_JOB` in the child's env (no schema change). The child inherits max(own, parent) priority. While its parent runs, the parent's oldest eligible queued child (none of its siblings starting or running) starts past any reservation of no higher priority. Exempt from stall kills: parents of a running leaf child, the single highest-ranked parent whose urgent child fits beside it and its ancestors, and every exempt parent's ancestors. Deadlock-free by construction: a child that can't fit beside its lineage leaves it to the stall detector. `mlq show` lists parent and children. CPU lending already falls out of the measured CPU charge. Memory lending is a note in ARCHITECTURE.md, "Children".
- **follow (32a4245):** it reconnects across daemon restarts for `--reconnect-timeout` (5m), then exits 200 ("daemon gone"); otherwise it exits only on a terminal state.
- **Regression tests:**
  - rt9-rt12 fail on 62b1558.
  - The tests for blockers B1-B4 and should-fix S4 fail on a08d2ba: rt10, rt11, contention OOMs, the default floor, rt12 with page cache.
  - S1, S2, S3 and S6 have tests.
  - A follow e2e test restarts the daemon (graceful and crash) under a follower.
- **Pre-existing load flakes, under load averages of 48-68:**
  - `a_scoped_attempt_sees_its_cpuset...` and the follow e2e group fail about 1 run in 10 on 62b1558 too, and pass alone.
  - `passes_are_paced...` also flakes under load and passes alone.

## Rollout (the lead decides; nothing deployed)
`mlq daemon update` waits for an empty queue, which won't happen, so this is a manual swap with live runners. Runners are detached, the unit has KillMode=process, and the new daemon adopts the old runners. Old artifacts parse, and the protocol stays at 8. After the swap the database is v11, and the old mlqd can't open it.

### How gpuscope and cpujob coexist during the switch
- **Old attempts** started before the swap have no resources row, so they are legacy. Controlled mode starts nothing while any of them holds a lease (`legacy_drain`). So switch to controlled only once they have finished. Stage 1 below doesn't gate on them.
- **gpuscope trainers** run in `casmi-gpu-*` scopes outside mlq's scope.
  - mlq attributes their VRAM by ancestry and through the escaped scope.
  - It records the run as unmeasured (not 0) whenever it can't attribute the VRAM, or the job escaped, or the probe was stale. So a wrapped trainer is charged its declaration until a clean measurement exists, and it never learns 0.
- **Waiters.** In controlled mode the wrappers step aside: with `MLQ_ADMISSION=controlled` they exec the command (`rollout/casmi-passthrough.patch`), so no waiter holds a lease.
  - **cpujob:** it re-execs the casmi main checkout's copy, so the patch takes effect for jobs already queued once it is on casmi main.
  - **gpuscope:** it runs from each job's snapshot, so already-queued jobs keep the old gpuscope. Under controlled mode they still drain:
    1. mlq starts one only once its declared VRAM is free (`rollout/redeclare.py` copies `--mem`/`--vram` from the wrapper argv into mlq).
    2. Its ledger then sees that room and admits at once.
    3. Its 5 s poll reads files, which counts as I/O, so a waiting one isn't stall-killed.
- **Stall kills stay off** (`stall_timeout_ms = 0`) through stage 1. Turn them on with controlled mode: by then they only fire under sustained contention.

### Steps
1. **Build:**
   ```
   cd ~/Documents/repositories/mlqueue && git merge --ff-only feat/resources && cargo build --release --locked
   ```
2. **Swap, measuring only.** Write `~/.config/mlqueue/config.toml`:
   ```toml
   version = 1
   [isolation]
   scopes = true
   slice_memory_max = "44G"
   default_memory_max = "24G"
   stall_timeout_ms = 0
   [admission]
   vram_probe = "nvidia-smi"   # mode stays "count"
   ```
   Then:
   ```
   systemctl --user stop mlqd
   sqlite3 ~/.local/state/mlqueue/mlqueue.db ".backup ~/.local/state/mlqueue/mlqueue.pre-v11.db"
   install -m755 target/release/{mlq,mlqd} ~/.cargo/bin/
   systemctl --user start mlqd
   mlq status    # running jobs listed as before
   ```
   - Rollback works only before any new attempt starts: stop mlqd, restore the backup and the old binaries, start it.
3. **Re-declare the queued jobs, and apply the casmi patch on casmi main:**
   ```
   rollout/redeclare.py           # dry run: prints the set-resources calls
   rollout/redeclare.py --apply
   git -C ~/Documents/repositories/casmi apply ~/Documents/repositories/mlqueue/.worktrees/resources/rollout/casmi-passthrough.patch
   ```
   The patch also makes new casmi submissions pass `--memory`/`--vram` to mlq.

   An exclusive job (an explicit `--max-parallel-runs 1`, such as 23004) drains the queue in either mode. If that isn't intended, run `mlq set-max-parallel-runs <id> auto`.
4. **Controlled**, once no attempt from before the swap holds a lease. Watch `mlq status` until it stops showing the `legacy_drain` gate after this step, or check beforehand that every running attempt started after the swap. Config:
   ```toml
   version = 1
   [isolation]
   scopes = true
   slice_memory_max = "44G"
   default_memory_max = "24G"
   stall_timeout_ms = 900000
   [admission]
   mode = "controlled"
   memory_reserve = "10G"
   cpu_budget = 20             # of 24 threads
   vram_probe = "nvidia-smi"
   vram_reserve = "3.5G"
   [admission.pressure]
   desktop_io_full = 20.0      # app.slice idles at 3-7% io-full (cagentsd)
   ```
   Then `systemctl --user restart mlqd`; runners survive.
   - Watch the `controller:` line in `mlq status`. If the window stays at 1 or a gate stays shut, raise the PSI thresholds.
   - To revert, set `mode = "count"` and restart.
5. **Host notes:**
   - systemd-oomd is inactive. The slice cap and the per-attempt caps bound memory, with the victim order (ramping jobs at 800 die first).
   - mlqd.service's own MemoryMax of 20G doesn't bound jobs, which live in mlqueue.slice.

## casmi migration, after the switch
- Drop the wrappers from the submit lines (`scripts/omni/snap_submit.py:302`, `scripts/ranker/queue.sh:56`), together with:
  - the DBUS env;
  - the time-limit extension;
  - `mlq-jobs.slice`;
  - the casmi-side `--max-parallel-runs 8`/`4`. In controlled mode `auto` is unbounded; in count mode they still matter.
- The CPU work run outside the lease (ranker `queue.sh`, `lab.py`/`stage1_extra.py` stages, `snap_submit --check`) becomes ordinary mlq jobs, with `--after-success` where needed.
- `CASMI_THREADS` readers fall back to `MLQ_CPUS`.
- AGENTS.md lines 89-109 move to the skill's wording.
- `scripts/chain_sf/rss.py` is replaced by `mlq show <job>`.

## Not done
- **SF9:** the legacy fence still shuts the queue while a quarantined pre-swap attempt is leased. Resolve it with `mlq recover` before stage 4.
- **Nits:**
  - a free OOM requeue on an earlier OOM;
  - forecast cache churn;
  - an old CLI's explicit 1;
  - NULL command keys on pre-v11 jobs;
  - a `jobs_memory_full` trip on a single job.
- **From Codex:** throughput-based window growth, GPU UUID binding, and cwd-independent history keys.
