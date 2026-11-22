# Resource-aware admission: status

The branch is in worktree `.worktrees/resources`, built on main. Nothing has been deployed.

## Built
- **Declarations**, all optional: `--memory` is a hard cap, `--cpus` is the grant (a cpuset), `--vram` bounds the cold guess, and `--stall-timeout` is a duration or `never`. They are set on submit or with `mlq set-resources`. `--max-parallel-runs` defaults to `auto`, and an explicit 1 means exclusive. Schema v11; the protocol stays at v8.
- **Modes**: `[admission] mode = "count"` is the default and behaves exactly as before. `[isolation] scopes = true` adds scopes and measurement in either mode. `"controlled"` admits by measured headroom.
- **Fit** (`src/controller.rs`):
  - headroom is MemAvailable less the reserve, limited by the slice's room, less the running jobs' forecast growth; plus the CPU budget, and free VRAM less the reserve and unattributed growth;
  - pass-level gates: PSI, the AIMD ramp window, and a legacy-lease fence;
  - an idle queue waives only demand above 3/4 of capacity.
- **Gap 1 is fixed.** A protected head holds its demand back from backfill, so a stream of small jobs cannot starve it. A head that could never fit (`exceeds_host`), or that only an idle queue admits (`needs_idle_queue`), is passed over instead of protected, so it blocks no one. Both are judged again every pass.
- **Measured admission.** Memory and VRAM forecasts are measured peak plus margin, learned per command and scaled by the CPU grant. A VRAM declaration only bounds the cold guess: a job declared at 24 GiB that measured 10 is charged 11. A measured peak above the declaration wins, because the card cannot be capped.
- **Stall kill.** An attempt in a scope is killed after `stall_timeout_ms` (15 min) or its `--stall-timeout` when all three hold: under 1% of a CPU, no output growth, and no SM use by its PIDs in `nvidia-smi pmon`.
  - Before the kill, py-spy dumps each process into stderr.log. The leader names the runner as its Yama ptracer so the dump can attach.
  - If nothing attaches, the leader gets SIGABRT for faulthandler.
  - Then SIGTERM, and SIGKILL after the grace. The reason is recorded.
- **Scopes.** Each attempt runs in a scope through a gated fork: the command runs only once it is verified inside the slice with the requested `memory.max` and `cpuset.cpus`. That includes AllowedCPUs, MemoryMax/High/SwapMax=0, thread env, and an oom_score_adj of 800 while ramping and 300 after. The lease is released only once the pgid and the scope are both empty; the runner, orphan reconciliation and `recover resolve` all check this.
- **Nested scopes.** Escapes such as `systemd-run --scope` are found from scope members and the leader, then charged and signalled. This holds even when the leader itself moves out and the attempt scope is collected.
- **OOMs** are classified as own-cap, external or CUDA. A contention OOM next to other leases is requeued without spending an attempt.
- **Daemon children** (the VRAM probe, slice setup) now run correctly under mlqd's ignored SIGCHLD. Before this fix the probe never produced a reading.

## Tested
- 201 lib tests and 65 e2e tests pass; clippy is clean.
- Mutation checks: removing the reservation hold fails 3 tests, and removing the passed-over rule fails 2.
- The e2e tests on the real user bus, each with its own throwaway slice:
  - cpuset, thread env, measured peak and the status controller line;
  - a nested `systemd-run --user --scope` charged to the attempt;
  - a hung Python killed with a py-spy stack, a busy job and an opted-out job left alone;
  - declarations round-tripping through submit, set-resources and show.
- The proposed host config was checked against the built mlqd with isolated state and a throwaway slice: the probe reads and the slice limits apply.

## Codex blockers
1. **An empty lease set bypasses the resource checks.** Fixed. Only demand above the idle ceiling is waived; the measured checks always apply.
2. **A cold command gets a zero-VRAM forecast.** Fixed. It gets `default_vram`, and only a measured run teaches 0.
3. **A scope can land outside the slice.** Fixed. The launch fails, with readback of memory.max and cpuset.

## Rollout (the lead decides; nothing deployed)
`mlq daemon update` activates only once no job is queued, held, running or awaiting recovery, which a busy queue never reaches. A deploy today is therefore a manual swap with live runners. The design supports it: runners are detached, the unit has KillMode=process, the new daemon adopts the runners, old-format artifacts parse because every new field defaults, and the protocol stays at 8, so existing `mlq` clients keep working.

1. **Build:**
   ```
   git -C ~/Documents/repositories/mlqueue merge --ff-only resources
   cargo build --release --locked
   ```
2. **Stage 1: measure, without changing admission.** In `~/.config/mlqueue/config.toml`:
   ```toml
   version = 1
   [isolation]
   scopes = true
   slice_memory_max = "44G"
   default_memory_max = "24G"
   stall_timeout_ms = 0        # until casmi's wrappers are gone (see below)
   [admission]
   vram_probe = "nvidia-smi"   # mode stays "count"
   ```
   Then stop the daemon, back up the database while it is stopped, install the new binaries and start it again:
   ```
   systemctl --user stop mlqd
   sqlite3 ~/.local/state/mlqueue/mlqueue.db ".backup ~/.local/state/mlqueue/mlqueue.pre-v11.db"
   install -m755 target/release/{mlq,mlqd} ~/.cargo/bin/
   systemctl --user start mlqd
   ```
   Running jobs continue. Check `mlq status` and `mlq show <new job>`: the resources block should list the cpus and scope.
   - Rollback is possible only before new attempts start: stop mlqd, restore the backup and the old binaries, start it.
   - After v11, the old mlqd cannot open the database.
3. **Drain the gpuscope waiters safely.**
   - A gpuscope job waits inside an mlq lease at 0% CPU with no output, then allocates VRAM later against its own ledger. Neither its current use nor its history says what it will claim.
   - Controlled mode starts nothing while any lease from before scopes is held (`legacy_drain`). The swap in step 2 is what makes old attempts "legacy".
   - Attempts started in stage 1 that still wrap gpuscope or cpujob are not fenced.
   - So enter stage 4 only after casmi's submit lines have dropped the wrappers (next section) and every job submitted before that has finished. Check that this prints nothing:
     ```
     mlq status --json | jq -r '.jobs[] | select(.state != "succeeded" and .state != "failed" and .state != "cancelled") | select(.args | join(" ") | test("gpuscope|cpujob")) | .id'
     ```
   - Keep `stall_timeout_ms = 0` until then. A waiting gpuscope looks exactly like a stall, and would be killed after 15 min.
4. **Stage 2: controlled admission.** In the config:
   ```toml
   [isolation]
   stall_timeout_ms = 900000
   [admission]
   mode = "controlled"
   memory_reserve = "10G"
   cpu_budget = 20             # of 24 threads
   vram_probe = "nvidia-smi"
   vram_reserve = "3.5G"
   [admission.pressure]
   desktop_io_full = 20.0      # app.slice idles at 3-7% io-full from cagentsd; the 5% default would hold starts
   ```
   Then `systemctl --user restart mlqd`; running jobs survive. Watch the `controller:` line in `mlq status`: headroom, CPUs, VRAM, window and gate.
   - If the window stays at 1, or a gate stays closed, raise the PSI thresholds.
   - To revert to count mode, change the mode back and restart.
5. Host notes:
   - systemd-oomd is inactive. The 44G slice cap and the per-attempt caps are the bound, with the victim order (ramping jobs at 800 die first).
   - mlqd.service has its own MemoryMax of 20G. That limit no longer bounds jobs, which live in mlqueue.slice.

## casmi migration (read only; for casmi to apply)
- **cpujob → `mlq submit --memory <cap> --cpus <n>`.**
  - The cpuset, the thread env (including `MLQ_CPUS`) and the cap come from mlq. casmi's `casmi_threads.pth` and `CASMI_THREADS` readers should fall back to `MLQ_CPUS`.
  - The `--mem` declaration becomes optional, since the forecast is learned; keep it only as a cap.
  - The CPU work done "outside the lease" (`scripts/ranker/queue.sh`, `scripts/ranker/lab.py` and `stage1_extra.py` stages, `scripts/omni/snap_submit.py --check`) becomes ordinary mlq jobs, using `--after-success` where a GPU fit waits on them.
- **gpuscope → plain `mlq submit`, optionally with `--vram`.**
  - Remove the wrapper prefix in `scripts/omni/snap_submit.py:302` and `scripts/ranker/queue.sh:56`.
  - Drop the following, because mlq now handles each of them:
    - `--max-parallel-runs 8`/`4`/`2`: leave the default `auto`;
    - the DBUS env;
    - the time-limit extension for the admission wait: mlq doesn't start a job until it fits;
    - nested `systemd-run` scopes;
    - `mlq-jobs.slice`.
  - Also look at `scripts/e2s/coupling_submit.sh`, `scripts/fcp/*` and `src/casmi/studies/*`, which use `--max-parallel-runs N`.
- Update AGENTS.md lines 89-109 to the skill's wording: submit the command, declare only what you know, and use `--stall-timeout never` for jobs that wait silently.
- `scripts/chain_sf/rss.py` becomes `mlq show <job>`, which lists peaks against declarations along with the warnings.

## Open
- The implementation red team (over- and under-admission) is running. Its findings will be folded in before handover.
- Not adopted from Codex:
  - throughput-based window growth;
  - GPU UUID binding (single-GPU host);
  - dropping cwd from the exact key, which still fragments history across worktrees; the similar key and the job-name fallback cover part of that.
