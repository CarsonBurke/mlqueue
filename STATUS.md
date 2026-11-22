# Resource-aware admission: status

Branch worktree `.worktrees/resources`. Nothing has been deployed: the live mlqd is untouched.

## Built
- Optional `--memory`, `--vram` and `--cpus` on submit, plus `mlq set-resources`. `--max-parallel-runs` now defaults to `auto`, and an explicit 1 means exclusive. All are stored in migration v11 (`jobs` columns, the `attempt_resources` table). The protocol stays at v8, and every new field is optional.
- `[admission] mode = "count"` is the default and behaves exactly as before. `"controlled"` requires `[isolation] scopes = true`.
- Pure controller (`src/controller.rs`):
  - `ResourceFit` plugs into the existing `plan_pass`, so protection and backfill are unchanged.
  - Pass-level gates: pressure (desktop-cgroup and jobs-slice PSI), the AIMD ramp window, and a legacy-lease fence.
  - Headroom covers MemAvailable less the reserve less in-flight growth, the slice room, the CPU budget, and VRAM free less the reserve less unattributed growth.
- Forecasts (`src/resources.rs`):
  - Learned from history, looked up by exact command key, then similar key, then job name, then a default.
  - Memory scales with the CPU grant actually given.
  - A declaration never becomes the forecast: memory is a cap, VRAM is a floor hint, and CPUs are the grant.
- Enforcement (`src/process/cgroup.rs`, `runner.rs`, `meter.rs`):
  - Each attempt runs in a systemd scope (`mlq-<job>-<attempt>-<tok>.scope`) in the configured slice.
  - The scope gets an AllowedCPUs cpuset and MemoryMax/High/SwapMax=0, through a gated fork: the command does not exec until it is verified inside the scope.
  - Thread-pool env vars are set from the grant.
  - The victim policy sets oom_score_adj to 800 while ramping and 300 once settled.
- Liveness:
  - The runner waits for an empty pgid and an empty scope: leftovers get SIGTERM, then `cgroup.kill`.
  - Daemon-side orphan reconciliation and `recover resolve` also require an empty scope (`attempt_scope` in coordinator.rs).
- Nested scopes (the ranker/cpujob case): descendants that escape into other cgroups, such as `systemd-run --scope`, are found by walking the /proc ppid tree.
  - They are charged to the attempt: the whole cgroup if the job has it to itself, otherwise per-process RSS.
  - They are listed in usage.escaped with a warning, and they are signalled on cancel.
- Measurement:
  - `usage.json` holds peaks, CPU saturation and OOM events.
  - OOMs are classified as own-cap, external or CUDA.
  - A contention OOM is requeued without spending an attempt (at most 3, with backoff).
  - Over-declaration and overrun warnings appear in `mlq show`.

## Tested
- `cargo test --lib`: 194 pass, 1 ignored. They cover forecasts, similar keys, grant scaling, the cold VRAM default, the idle ceiling, foreign VRAM, gates, the window, the stale probe, scope args, cpu lists, escaped-descendant attribution, OOM kinds, probe parsing and config validation, plus a randomized oracle for the fit.
- `cargo test --tests`: all green (194 lib, 61 e2e, 6 follow_output). Existing e2e behaviour is unchanged.
- **Not yet written:** the e2e scope tests. These need the user bus and should be skipped without it:
  - a controlled-mode cpuset, thread env and usage test;
  - the nested `systemd-run --user --scope` attribution test the lead asked for;
  - set-resources and auto max-parallel through the CLI.
- clippy has not been run. No red team of the implementation yet.

## Codex blockers (MLQ-DESIGN.md)
1. **An empty lease set bypasses the resource checks.** Fixed. An idle queue still applies the measured memory, slice and VRAM checks. Only demand above 3/4 of (total less reserve) is waived, along with the CPU budget, which the cpuset enforces anyway. Tests: `foreign_vram_use_holds_back_the_first_gpu_job_too` and the idle-head test.
2. **An unknown command gets a zero-VRAM forecast.** Fixed. With a probe configured, a cold command forecasts `default_vram` (4G). Only a measured run teaches zero. A stale probe holds back jobs that need VRAM.
3. **A scope can land outside the slice.** Fixed. `start_scope` now fails when the scope's cgroup is not under `/<slice>/`: it stops the unit, and the command never execs. It also reads back memory.max and cpuset.cpus and fails on a mismatch. Granted CPUs are intersected with the daemon's own affinity.
- **Legacy gpuscope waiters hold leases and allocate later:** controlled mode refuses all starts (`legacy_drain`) while any leased attempt predates scopes.

## Known gaps and next steps
1. **Starvation:** the reservation protects the protected head's count slot only, not its memory. Small jobs can backfill past a large head that is waiting for memory forever. Fix: carry a resource reservation, so backfill may not consume the head's shortfall. See the TODO in `controller.rs`.
2. Write the e2e tests above, including the nested-scope one, with a unique test slice and cleanup. Make `kill_leftover_work` in tests also `cgroup.kill` the exec.json cgroup.
3. Run clippy and the full suite. Get a subagent red team of the implementation covering both over-admission and under-admission.
4. Docs: ARCHITECTURE.md (revised goals and non-goals, the admission model, the nested-scope policy), README, and skills/queue-ml-jobs/SKILL.md.
5. Not adopted from Codex yet: throughput-based window growth (useful work per busy second), GPU UUID binding, and dropping cwd from the exact command key.
6. Rollout, for the lead to decide:
   - stage 1 is count mode with scopes on, then controlled mode once the legacy wrappers drain;
   - the updater waits for an idle DB, and rollback is impossible after v11;
   - suggested host config: memory_reserve 8-10G, slice_memory_max about 44G, cpu_budget 20 (24 threads), vram_probe "nvidia-smi", vram_reserve about 3.5G.
