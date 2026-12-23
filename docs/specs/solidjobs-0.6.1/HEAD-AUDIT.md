# SolidJobs 0.6.1 — HEAD audit (Gate A)

Status: **Gate A validated with amendments on 2026-12-23** (decision record in
`IMPLEMENTATION-PLAN.md`). Phase 2 is in progress. The Phase 1 audit below did
not modify production code, tests, CI or public documentation, and nothing was
committed, pushed, tagged or released during Phase 1.

Phase 2 updates to this audit (2026-12-23):
- N-01 becomes **SJ-R-05** (P0), as approved (Q-a).
- New static findings **N-06** and **N-07** (§5), found while specifying
  SJ-R-05.
- New §2.5: HEAD baseline against the pinned SolidEngine `v1.2.1` binary
  (D-02), and a full HEAD baseline on Ruby 3.3.12.

| Item | Value |
|---|---|
| Audited revision | `9da0654b6f0c46ba5917bd367a7d098bbb78fb17` (`main`, tag `v0.6.0`, equal to `origin/main`) |
| Reference of the initial (static) audit | same commit: every finding below was re-verified on HEAD |
| Gem version | `SolidJobs::VERSION = "0.6.0"` (`lib/solid_jobs/version.rb:4`) |
| Working tree | `?? docs/solid-jobs/` (normative specs, untracked, provided by the maintainer) and, after this audit, `?? docs/specs/` (this folder). Nothing else. |
| Audit date | 2026-12-23 |
| Normative inputs | `docs/solid-jobs/00-MASTER-SPEC.md` … `10-PERFORMANCE-ROADMAP.md` (read in full), README, CHANGELOG, `docs/reliability.md`, gemspec, Gemfile/Gemfile.lock, `.github/workflows/*`, `lib/`, `app/`, `script/`, `exe/`, `test/` |
| Contribution conventions | none in the repository (no AGENTS.md, CONTRIBUTING, CLAUDE.md, copilot instructions or RuboCop/Standard config). Conventions were inferred from the code: Minitest 6, `rake test` / `rake stress`, frozen string literals, `Service::Base` services. |

Status vocabulary: CONFIRMED, ALREADY_FIXED, NOT_APPLICABLE, NEEDS_VALIDATION
and BLOCKED, as defined in 00 §4. The evidence column marks each proof as **DYN**
(reproduced on HEAD with a script or test) or **STAT** (code-path proof with
file:line references but no execution).

---

## 1. Environment (00 §4 Gate A.1, 09 §1)

| Component | Value |
|---|---|
| OS / arch | macOS 27.0.1 (build 26A434), arm64 |
| Ruby (default) | `ruby 3.4.4 (2025-05-14 revision a38531fd3f) +PRISM [arm64-darwin24]` |
| Ruby (via `RBENV_VERSION`) | `ruby 4.0.7 (2026-09-15 revision 229531a6cf) +PRISM [arm64-darwin27]`; `ruby 3.2.2 (2023-03-30 revision e51014f9c0) [arm64-darwin25]` |
| Ruby 3.3 | **not installed**. Not tested. |
| RubyGems / Bundler | 4.0.8 / 4.0.12 on 3.4.4; 4.0.22 / 4.0.12 on 4.0.7 |
| Resolved dependencies (Gemfile.lock) | minitest 6.0.6, rake 13.4.2, solid-resp-ractor 0.1.5. No rails/activejob in the bundle. |
| Path dependencies (Gemfile:6-9) | `../solid-redis` b58c37f (tag v1.0.13, = origin/main, clean); `../base-service` 29864bb (v0.1.3); `../callback-collection` b00d3f3 (v0.2.2) |
| Redis | `redis-server` 8.10.0, one throwaway process per test or script: `--bind 127.0.0.1 --save "" --appendonly no` with a temp `--dir` (`test/support/redis_test_server.rb:43-52`; same flags in the audit scripts). Persistence is disabled, so no durability claim is tested. The developer's own `redis-server 127.0.0.1:6379` (pid 4561) was **not** used or touched. |
| SolidEngine server | **BLOCKED for qualification.** `SOLID_ENGINE_BIN` is unset and no pinned or verified binary exists. Details are in §2.4. |

---

## 2. Test execution record

All runs used `--seed=4242` (`TESTOPTS="-v --seed=4242"`). Logs are stored in
the session workspace (see §10), not in the repository.

### 2.1 Baseline suites (production code untouched)

| Command | Ruby | Result | Duration |
|---|---|---|---|
| `bundle exec rake test` | 3.4.4 | 121 runs, 375 assertions, 0 F, 0 E, **16 skips** | 33.0 s |
| `bundle exec rake test` | 4.0.7 | 121 runs, 375 assertions, 0 F, 0 E, **16 skips** | 32.8 s |
| `bundle exec rake test` | 3.2.2 | 121 runs, 375 assertions, 0 F, 0 E, **16 skips** | 33.0 s |
| `bundle exec rake stress` | 3.4.4 | 6 runs, 33 assertions, 0 F, 0 E, **2 skips** (`skip_multi_ractor_on_ruby34!`, `test/stress/stress_test_helper.rb:20`) | 0.24 s |
| `bundle exec rake stress` | 4.0.7 | 6 runs, 47 assertions, 0 F, 0 E, 0 skips | 5.6 s |

The 16 skips are `SolidEngineBackendTest` (9) and `SolidEngineReliabilityTest`
(7), all because `SOLID_ENGINE_BIN` is unset. These skips are **not**
qualification passes (09 §1).

Masked errors: `SolidEngineReliabilityTest#teardown`
(`test/solid_engine_reliability_test.rb:29`) raises `NoMethodError` (`@pids` is
nil) seven times. Minitest reports these runs as skips, so the teardown defect
is invisible.

**Not run** (they are gated by environment variables and are not part of the
CI): `test/stress/torture_test.rb` (`SOLID_JOBS_TORTURE`), startup torture, soak
(`SOLID_JOBS_SOAK`) and long stress (`SOLID_JOBS_LONG_STRESS`).

CI today (`.github/workflows/ci.yml`):
- Ruby matrix `["3.4", "4.0"]` (line 15).
- Steps: `rake test` (29), `STRESS_JOBS=2000 rake stress` (32) and `rake build` (35).
- No SolidEngine job, no installed-gem job and no Linux/macOS split.
- `release.yml` builds and publishes with Ruby 3.4 (line 23) through `rubygems/release-gem@v1` (line 31).

### 2.2 Test-suite integrity: six integration tests never run (new finding N-03)

`test/integration_test.rb` contains six test methods that Minitest never
executes, because they are defined *inside* the `ensure` clauses of other tests:

- `test_crash_after_application_effect_before_ack_replays_job` (line 477) is
  defined in the `ensure` (471) of `test_job_reserved_by_killed_process_is_recovered` (443).
- Five more tests are defined in the `ensure` (512) of the 477 test:
  - `two_recoverers` (519)
  - `collective_process_crash` (543)
  - `connection_lost_before_ack` (581)
  - `ack_executed_but_response_lost` (609)
  - `backpressure` (635)
- The nesting is closed at lines 658-659.

These are exactly the QF04/QF05/QF06/QF07 regression tests. Only 19 of the 25
integration tests run.

A second defect sits in the support classes at lines 24-60:
- `AfterEffectCrashJob` (33) is nested inside `GracefulJob` (24).
- `AckWindowJob` (43) and `AckWindowInterceptor` (51) are nested inside
  `GracefulJob::AfterEffectCrashJob`.
- The tests reference bare `AckWindowJob` and `AckWindowInterceptor`, which are
  undefined.
- `AfterEffectCrashJob` exists at top level only in the subprocess script
  `test/support/crash_worker.rb:16`.

**Execution of the hidden tests.** They were extracted with Prism into a
`HiddenIntegrationTest < IntegrationTest` subclass. No repository file changed.
Command: `bundle exec ruby -Ilib -Itest hidden_integration_tests.rb -v --seed=4242`.

| Test | 4.0.7 as written | 4.0.7 + top-level aliases (simulated test fix) | 3.4.4 as written (6 runs) |
|---|---|---|---|
| crash_after_application_effect_before_ack_replays_job | ERROR: `condition not reached in 5s` (506), 5.23 s | PASS 0.46 s | ERROR (same): 5.31–5.36 s in 5 runs; **125.27 s in 1 run** (heartbeat stop lost, see below) |
| two_recoverers_atomically_restore_each_job_once | FAIL (539) | **FAIL (539)** | FAIL (539), 6/6 |
| collective_process_crash_recovers_all_reserved_jobs | PASS 0.16 s | PASS 0.15 s | PASS 0.18–0.20 s, 6/6 |
| connection_lost_before_ack_replays_reserved_job | ERROR `NameError AckWindowInterceptor` (589) | PASS 25.60 s | ERROR (same), 6/6 |
| ack_executed_but_response_lost_does_not_lose_or_replay_job | ERROR `NameError AckWindowJob` (619) | PASS 0.81 s | ERROR (same), 6/6 |
| backpressure_limits_reservations_to_processor_capacity | PASS 25.07 s | PASS 25.10 s | PASS 25.05–25.09 s, 6/6 |
| Totals | 6 runs, 11 assertions, 1 F, 3 E; exit 1 | 6 runs, 19 assertions, **1 F**, 0 E | 5 runs: 6 runs, 11 assertions, 1 F, 3 E, exit 1 in about 31 s. 1 run: tests finished but the **process never exited** (SIGKILL, exit 137) |

Logs: `hidden-integration-tests-ruby4.0.7.log`,
`hidden-integration-tests-aliased-ruby4.0.7.log`,
`hidden-integration-tests-ruby3.4.4.log` (the run that hung at exit),
`hidden-integration-tests-ruby3.4.4-rerun-sync.log` and
`hidden-loop-ruby3.4.4-run{1..4}.log` with `hidden-loop-ruby3.4.4-summary.log`.

Root causes:
- **crash_after_application_effect** is a test defect. After the subprocess is
  killed, the test starts a `Conductor` in the test process (505). That
  process can only resolve `GracefulJob::AfterEffectCrashJob`, so the replay
  of the `AfterEffectCrashJob` task fails and the job goes dead
  (`max_failures: 0`, 484); the second attempt awaited at 506 never happens.
  This mechanism is inferred from the code path (the failure is not logged
  under the test configuration). It is corroborated by the aliased run: the
  test passes in 0.46 s once the class is reachable at top level.
- **two_recoverers** is a product finding (N-02):
  - Lines 537 and 538 pass: exactly 100 restorations and no duplicates. The
    atomicity property holds.
  - Line 539 fails because `RESTORE_ONE` re-encodes every legacy payload
    through cjson: keys are reordered and `_solid_jobs_publication` is added.
- **Ruby 3.4.4: intermittent stop and exit hang (1 of 6 runs).**
  - In the first run (15:11), the cleanup of `crash_after` (`server&.stop`,
    512-513) could not stop the heartbeat Ractor. The log shows
    `SolidJobs heartbeat did not stop within 30.0s, re-sending :stop (1/3)`,
    then `(2/3)` and `(3/3)`, then `did not stop; abandoning it`. This comes
    from `conductor.rb:382-404`, with a deadline of `shutdown_timeout +
    stop_grace` = 30 s per attempt. The test took 125.27 s instead of about
    5.3 s.
  - All six tests then completed: `Finished in 150.555846s`, and backpressure
    **passed** in 25.07 s. The process, however, never exited. The 240 s
    `alarm` wrapper did not end it; it was terminated with SIGKILL (exit 137,
    `Killed: 9`). The end of the report and the summary line were lost in the
    unflushed stdout buffer, because Minitest restores block buffering before
    it prints the report.
  - The five later runs were clean: one with synchronous stdout, four through
    `hidden_loop.rb`. Each took about 31 s, exited 1 and logged no
    `re-sending :stop`.
  - Mechanism: `conductor.rb:378-381` documents that Ruby 3.4 can lose the
    wakeup of a `Ractor.receive` running in a secondary thread, and the
    re-sends are the mitigation. Here they did not help. `stop` then completes
    normally (`conductor.rb:247-255`) and `running?` turns false while a
    heartbeat Ractor is still alive. That abandoned Ractor plausibly blocked
    VM teardown. This last point is a hypothesis: no stack sample was
    captured for that run.
  - Correction to an earlier draft: the hang was first attributed to the
    backpressure test. The complete log shows that backpressure passed, and
    that the stall happened in the stop path and at process exit.
  - **Consequence:** once the tests are un-nested, a Ruby 3.4 CI leg can hang
    intermittently. CI test jobs need a process-level timeout (lot P0-A), and
    SJ-C-04 must handle an abandoned unit explicitly.
- **25 s durations** (backpressure, connection_lost) are not drains. They come
  from the stop-latency defect L3 (SJ-C-04).

### 2.3 Audit reproduction scripts

Location: `~/.copilot/session-state/555cbdc4-29b4-4c2c-87f1-ce4ef351c6f3/files/repro/`
(not in the repository). Each script starts its own throwaway `redis-server`
or a local fake server and cleans up after itself.

| Script | Scenarios | Ruby | Typical command |
|---|---|---|---|
| `redis_repros.rb` | R01a–d, R02a–d, R03a–b, C01–C03, R04a–e, B01, B03, O01 | 3.4.4 | `bundle exec ruby -Ilib redis_repros.rb [IDs]` |
| `solidredis_replay_repro.rb` | RR1–RR3 (TCP proxy that drops exactly one reply) | 3.4.4 and 4.0.7 | `bundle exec ruby -Ilib solidredis_replay_repro.rb` |
| `lifecycle_repros.rb` | L1 (partial start), L2 (counters), L3 (stop latency) | 4.0.7 | `RBENV_VERSION=4.0.7 bundle exec ruby -Ilib lifecycle_repros.rb L1 L2 L3` |
| `supervision_repro.rb` | Engine death while channels paused | 4.0.7 | same pattern |
| `startup_race.rb` | heartbeat/claim startup race loop | 4.0.7 | `ITER=25 JOBS=16 CONCURRENCY=4 …` and `ITER=15 JOBS=32 CONCURRENCY=8 …` |
| `worker_protocol_repros.rb` | W01–W06, P01–P04 (stub backend and fake socket) | 3.4.4 | same pattern |
| `protocol_budget_repro.rb` | SolidEngine client time budget and frame length bound | 3.4.4 | same pattern |
| `g01_installed_gem_warm_pool.rb`, run by `g01_run.sh` | gem built from the working tree, installed in an isolated `GEM_HOME`, run from a temp dir | 3.4.4 | `bash g01_run.sh` → `repro-g01-installed-gem-ruby344.log` |
| `hidden_integration_tests.rb` | the six nested tests (§2.2); `AUDIT_ALIAS_NESTED_CLASSES=1` simulates the class fix | 4.0.7 and 3.4.4 | see §2.2 |
| `hidden_loop.rb` | repeats the hidden tests and captures `ps`/`sample` if the process outlives its summary | 3.4.4 | `RUBY_UNDER_TEST=3.4.4 RUNS=4 ruby hidden_loop.rb` |
| `cli_repros.rb` | CLI-1 (private `remote_signal`, no stop on crash) and CLI-2 (`-e` applied after `-r`) with the real `exe/solid-jobs` and a throwaway Redis | 3.4.4 | `bundle exec ruby cli_repros.rb` → `repro-cli-ruby344.log` |

### 2.4 SolidEngine runs: exploratory only, NON-QUALIFYING

| Item | Value |
|---|---|
| Checkout | `../solid-engine` HEAD `58bcebe` ("update test", `v1.2.1-1-g58bcebe`, 2026-12-23 13:52) |
| Checkout state | **dirty and modified concurrently during this audit**: 18 status entries, `7 files changed, 59 insertions(+), 315 deletions(-)`; `engine.rs` and `Cargo.toml` were modified at 15:21, during the audit. |
| Binary used | `target/debug/solid-engine-server`, sha256 `2eca84dd13b819cdd1bdc94907dd055174b80b924420fb6691d83ccaa8c2cfbc` at 14:59. It was **rebuilt at 15:03** and its sha256 is now `de5b39a698e2fc0ef121dcdf7637d051a4f1219bec657719d76d6305996916ff`, so the binary that was tested no longer exists. |
| Release binary | `target/release/solid-engine-server` dated Dec 9 (sha256 prefix `234d26b8809c594e`). It predates the current storage changes and was not used. |
| Command | `SOLID_ENGINE_BIN=… bundle exec rake test TEST="test/solid_engine_*_test.rb" TESTOPTS="-v --seed=4242"` |
| Result | 3.4.4: 16 runs, 120 assertions, 0 F/E/S (9.78 s). 4.0.7: 16 runs, 120 assertions, 0 F/E/S (9.62 s). |
| Durability options / data_dir / lease_ms | test defaults from the test files; no strict, balanced or memory matrix was run |

These runs show that the Ruby client and an unpinned engine build can talk to
each other. They are **not** Q02/Q03/Q04 evidence (09 §1: do not ship or
qualify against an arbitrary server revision).

### 2.5 Phase 2 baselines: pinned SolidEngine and Ruby 3.3 (D-02, D-03)

Production code was still untouched (HEAD `9da0654`).

| Item | Value |
|---|---|
| Pinned SolidEngine | fresh clone of `github.com/nicolasva/solid-engine` at tag `v1.2.1`, which resolves to `3d77b21176694a256ecc7979cdfb0cd188091e22`; working tree clean. The developer checkout `../solid-engine` was not used. |
| Build | `cargo build --release --locked -p solid-engine-server --bin solid-engine-server`, rustc 1.97.1 (Homebrew), exit 0 |
| Binary sha256 | `bbb64e33dab1e707aa79423bb69096dca23dda38abbb6705a483074de30e83c0` |
| SolidEngine tests | `SOLID_ENGINE_BIN=<pinned> bundle exec rake test TEST="test/solid_engine_*_test.rb" TESTOPTS="-v --seed=4242"` |
| Result 3.4.4 | 16 runs, 120 assertions, 0 failures, 0 errors, 0 skips (10.37 s) |
| Result 4.0.7 | 16 runs, 120 assertions, 0 failures, 0 errors, 0 skips (10.23 s) |
| Ruby 3.3.12 | installed with rbenv (ruby-build 20260924); `Gemfile.lock` unchanged |
| Full suite 3.3.12 | `SOLID_ENGINE_BIN=<pinned> bundle exec rake test TESTOPTS="-v --seed=4242"`: 121 runs, 495 assertions, 0 failures, 0 errors, 0 skips (43.93 s) |

Limits of these runs:
- They use the test files' default server options. The strict, balanced and
  memory matrix (Q02–Q04) is not run yet; it is part of P0-F.
- The six hidden integration tests (N-03) still do not run, so "0 skips"
  does not mean that the whole suite was exercised. P0-A fixes this first.
- The second campaign against `4f4a151` waits for that revision's own
  qualification (D-02).

### 2.6 Phase 2 (P0-A): stop and exit hang on Ruby 3.3.12 and 3.4.4

With the six hidden tests un-nested (lot P0-A, test-only), full `rake test`
runs on the four Rubies gave the following. Production code is unchanged.

| Ruby | Full runs | Runs where a processor ignored `:stop` | Tests that left a processor running |
|---|---|---|---|
| 3.2.2 | 2 | 0 | — |
| 3.3.12 | 4 (seeds 28326 twice, 7932, 61783) | 2, both with seed 28326 | `test_backpressure_limits_reservations_to_processor_capacity` |
| 3.4.4 | 2 (seeds 36060, 46157) | 1 (seed 46157) | the same test and `test_worker_ractors_share_node_identity_and_use_distinct_integer_ids` (visible on HEAD) |
| 4.0.7 | 2 | 0 | — |

The backpressure test alone on 3.3.12 passed 3 of 3 times (about 25 s each,
SJ-C-04 stop latency), so the abandon depends on test order or load.

- The log shows the same sequence as the 3.4.4 run of §2.2:
  `processor N did not stop within 30.0s, re-sending :stop (1/3)`, `(2/3)`,
  `(3/3)`, then `did not stop; abandoning it`. Each abandon costs 120 s.
- In the first 3.3.12 run (seed 28326), every test result was printed and
  then the process never exited. It was killed after about 330 s. A native
  sample (`sample`) shows the main thread in `rb_ec_cleanup →
  rb_ractor_terminate_all → rb_vm_cond_timedwait`, and every other native
  thread idle. Ruby was waiting at exit for the abandoned processor Ractor.
  This confirms the mechanism that §2.2 could only presume for 3.4.4.
- A Ractor that only waits in `Ractor.receive` does not hang the exit: Ruby
  interrupts it (checked on the four Rubies). The abandoned processors are
  therefore stuck elsewhere; the native stacks do not show where (the
  processor Ractors run on M:N native threads on 3.3).
- Since P0-A, a run that leaves Ractors running ends with exit status 124
  under `SOLID_JOBS_TEST_WATCHDOG`. It names the leaked Ractors
  (`conductor.rb:147`) and the tests that left them, instead of hanging. The
  3.3.12 and 3.4.4 CI legs can therefore fail intermittently until SJ-C-04 is
  fixed (P1-C). Logs and commands: LOT-EVIDENCE.md, P0-A.

---

## 3. Findings matrix

| ID | Prio | Status | Ev. | One-line mechanism | Repro |
|---|---|---|---|---|---|
| SJ-R-01 | P0 | CONFIRMED | DYN | `POP_DUE` ZREMs before a separate, fallible Ruby `publish`. Any error, suppression or lost reply between them loses the job. | R01a–d, RR3 |
| SJ-R-02 | P1 | CONFIRMED | DYN | `FailurePolicy` writes RETRIES/DEAD and then calls `complete` separately. A crash or an invalid delay leaves contradictory states or kills the Engine. | R02a–d |
| SJ-R-03 | P1 | CONFIRMED | DYN | `StoredTask#requeue` = unconditional `remove` + `publish`, which can produce a ghost duplicate or a loss. | R03a–b |
| SJ-R-04 | P1 | CONFIRMED | DYN | Liveness misjudges live nodes; `RESTORE_ONE` destroys malformed entries and re-encodes legacy payloads; an unconditional `DEL` erases a new live reservation; a replayed claim detaches a reservation. | R04a–e, RR1, startup loop |
| SJ-E-01 | P1 | CONFIRMED | DYN | `settle` swallows stale/unknown outcomes; the caller still emits `acknowledged`, `retry_scheduled` or `dead` and counts the job as processed. | W03, W04 |
| SJ-E-02 | P1 | CONFIRMED | DYN | A keepalive error silently stops lease extension; `join` is unbounded; there is no LOST/UNCERTAIN signal. | W06 |
| SJ-E-03 | P1 | CONFIRMED | DYN | `overloaded`, `shutting_down`, `internal` and malformed JSON on claim kill the worker thread. | W01, W02 |
| SJ-E-04 | P1 | CONFIRMED | DYN+STAT | Server `attempt` is used as `failure_count`; `retry_within` is measured from creation; a raising final-failure callback kills the worker. | W05 |
| SJ-C-01 | P0 | CONFIRMED | DYN | The CLI calls the private `remote_signal` and exits 1 after 1.75 s without stopping the server: in-flight work is not drained and the node stays visible as alive until its hash expires (TTL 60 s). `stop` is not in an `ensure`; signals are trapped only after start. | CLI-1 |
| SJ-C-02 | P1 | CONFIRMED | DYN | Lazy backend failure after the Redis barrier released: `start` raises, yet orphan Engines execute jobs and the heartbeat keeps beating after `stop`. | L1 |
| SJ-C-03 | P1 | CONFIRMED | DYN | A dead Engine is not detected; `running?` stays true; `stop` raises `Ractor::ClosedError`; the heartbeat survives `stop`. | supervision |
| SJ-C-04 | P1 | CONFIRMED | DYN+STAT | `stop` always waits the full `shutdown_timeout` when a job is in flight (6.05 s for a 0.5 s job). Deadlines are applied per unit, sequentially and with re-sends. An abandoned unit is not reported: on 3.4.4, 1 of 6 hidden-test runs abandoned the heartbeat after 4 × 30 s and the process then could not exit. Phase 2: a busy processor was abandoned in 2 of 4 full runs on 3.3.12 and 1 of 2 on 3.4.4; a native sample shows the exit waiting for it (§2.6). | L3, §2.2, §2.6 |
| SJ-C-05 | — | CONFIRMED | DYN+STAT | No 3.4 warning in SolidEngine-only mode; CI covers 3.4/4.0 while the gemspec declares `>= 3.2`; 3.3 is untested; on 3.4.4 the hidden tests intermittently hit a stop/exit hang (1 of 6 runs). Phase 2: 3.3.12 is affected too (§2.6). | §2.2, §2.6 |
| SJ-B-01 | P1 | CONFIRMED | DYN | A named Redis configured by URL receives jobs that no Engine consumes; an unknown backend is detected lazily. | B01, L1 |
| SJ-B-02 | P1 | CONFIRMED | DYN | `CRC32 % 65535 + 1` collides (`queue_332`/`queue_360` → 60026); no boot validation; no channel/envelope check on claim. | P02 |
| SJ-B-03 | P1 | CONFIRMED | DYN | The Redis backend declares `:deduplication` and stores duplicates; README says "no". | B03 |
| SJ-B-04 | P1 | CONFIRMED | STAT | Redis and SolidEngine retry semantics diverge (retry_within base, attempt vs failure_count, archive/drop callbacks, retry_channel, non-finite delays). | P01, W05 |
| SJ-B-05 | P1 | CONFIRMED | DYN | `enqueue_many` returns `[]` and persists partially on failure; a lost publish reply is replayed, creating duplicates; `enqueued` is emitted for duplicates. | P04, RR2 |
| SJ-P-01 | P1 | CONFIRMED | DYN | A framing error leaves the socket open (desync); an unbounded body length is accepted; delays are not validated before `pack` (wrap/raise). | P01, P03, protocol_budget |
| SJ-P-02 | P1 | CONFIRMED | DYN | The timeout is re-armed per fragment: a 1.0 s timeout call took 6.99 s. `connect` and `write` have no deadline. | protocol_budget |
| SJ-P-03 | P1 | ALREADY_FIXED | STAT | Only PING, GET_JOB and GET_QUEUE_STATS are replayed after a lost connection. | — |
| SJ-P-04 | P1 | CONFIRMED | STAT | Any constant reachable by name is instantiated (`constantize(...).new`); warm sockets live in `/tmp`; `const_get` has no allowlist. | — |
| SJ-G-01 | P0 | CONFIRMED | DYN | `spec.files` excludes `app/` and `script/`, so the hybrid warm pool cannot work from an installed gem. | G01 |
| SJ-G-02 | P1 | CONFIRMED | STAT | Warm routing drops channel and options; `enqueue_many`, scheduling, `with_options` and Active Job bypass the detection. | — |
| SJ-G-03 | P1 | CONFIRMED | STAT | Unbounded `gets`; deadline only on the first byte; `/tmp` socket with a chmod race; deletes an active socket; `worker_count` 0 divides by zero. | — |
| SJ-G-04 | P1 | CONFIRMED (CLI) / NEEDS_VALIDATION (Rails) | DYN | `-e` is applied after `-r` loads the app (`RAILS_ENV=nil`); a real Rails app was not testable (no rails in the bundle). | CLI-2 |
| SJ-O-01 | P1 | CONFIRMED | DYN | False `acknowledged`, `retry_scheduled` and `dead` events; Lab capture emits `enqueued`/`journaled` without a mode; `enqueued` is emitted for duplicates. | W03, W04, O01, P04 |
| SJ-O-02 | P1 | CONFIRMED | STAT | `worker_id` is the local index (collides across groups); no backend, execution_mode or channel-backend attributes. | — |
| SJ-O-03 | P1 | CONFIRMED | DYN | Processed and failed counters reach Redis only when Engines stop; a dead Engine still looks healthy. | L2, supervision |
| SJ-O-04 | P2 | NEEDS_VALIDATION | — | No measurement made (no null-vs-active instrumenter benchmark). | — |
| SJ-F-01..04 | — | NOT_APPLICABLE (0.6.1) | — | 10-PERFORMANCE-ROADMAP (lots 0.7.0–1.0) is explicitly out of scope until qualification and separate approval. | — |
| SJ-R-05 (formerly N-01) | P0 | CONFIRMED | DYN | SolidRedis replays any command whose reply is lost, so non-idempotent SolidJobs mutations run twice. | RR1–RR3 |
| N-02 | P1 (proposed) | CONFIRMED | DYN | `RESTORE_ONE` re-encodes legacy payloads through cjson and alters data. | R04e, hidden two_recoverers |
| N-03 | P0 (release blocker) | CONFIRMED | DYN | Six integration tests never run; support-class nesting is broken; teardown errors are masked as skips. | §2.2 |
| N-04 | — | CONFIRMED | DYN | `.gemspec` `Dir["docs/**/*.md"]` packages any markdown under `docs/`, including the untracked specs. | §5 |
| N-05 | — | CONFIRMED | STAT | Documentation truth: README claims contradicted by code or CI; two different SolidTrace contacts. | §5 |
| N-06 | P0 (part of SJ-R-05) | CONFIRMED | STAT | A replayed or late planned `ZADD` after the timer promoted the member re-adds it, so the job runs twice. | C-19 (to be written in P0-C) |
| N-07 | P0 (part of SJ-R-05) | CONFIRMED | STAT | A command can run late on an abandoned connection, without any replay; a late publication after the barrier release duplicates the job, so a TTL-only deduplication record is not enough. | C-18 (to be written in P0-C) |

---

## 4. Detailed findings

### 4.1 Redis transitions (02)

#### SJ-R-01: promotion of due jobs (P0)

**Evidence.**
- `timer.rb:8-14`: `POP_DUE` does `zrange … limit 0 1` + `zrem` and returns the member.
- `timer.rb:21-30`: `enqueue_due` then calls `JSON.parse(raw)` and `@publisher.publish(...)` (25) in Ruby, in a separate step.
- `timer.rb:32-44`: `run` rescues only `SolidRedis::ConnectionError` (37).
- Publisher: interceptors in `publisher.rb:162-165`; `persist_redis` at 119-134 routes any envelope carrying `run_at`, even a past one, back to PLANNED (122-127).

**Mechanism.** The destructive ZREM is committed before the publication. Each
of the following loses a job:
- a malformed member (JSON error after ZREM);
- an interceptor that raises or suppresses;
- a `ConnectionError` during `publish`;
- a lost EVAL reply (N-01).

A malformed member also kills the scheduler thread, so no later due job is
promoted.

**Reproduced (3.4.4):**
- R01a: `raised=JSON::ParserError planned_left=0`.
- R01b: `timer_thread_alive=false died_with=JSON::ParserError valid_due_job_promoted=false`.
- R01c: `raised=SolidRedis::ConnectionError planned=0 ready=0 integrity_lost=[<id>]`.
- R01d: `enqueue_due_returned=1 planned=0 ready=0 integrity_lost=1`.
- RR3 (3.4.4 and 4.0.7), one dropped reply on `EVAL POP_DUE`: `enqueue_due=1 planned_left=0 ready=1 lost=["x(first due)"]`. SolidRedis re-sent the EVAL, which popped the *next* due job; the first was lost (QF02).

**Invariants violated:** INV-01, INV-05, INV-09.

#### SJ-R-02: retry and discard (P1)

**Evidence.**
- `engine.rb:66-72`: `FailurePolicy.call` and then `complete(claim)` as two separate operations.
- `failure_policy.rb:28-29`: `ZADD RETRIES` with a score computed from `decision || retry_delay`.
- `failure_policy.rb:72-80`: `retry_decision` accepts any `Numeric`, including NaN and Infinity (77).
- `failure_policy.rb:40-44` and `82-87`: `invoke_final_failure` runs before `archive`, and its exception propagates.
- Static, same pattern: `backends/redis.rb:51-56`. `Backends::Redis#retry_job` does `ZADD RETRIES` (54) and then `claim.complete` (55) as two separate commands. The runtime does not reach it: `BackendWorker` (`backends/worker.rb:96`) only serves the channels returned by `engine_channel_entries` (`blueprint.rb:99-105`, `conductor.rb:266-268`), and Redis channels are served by Engines. It is reachable through direct use of the adapter. The fix must cover it (plan, lot P1-A).

**Reproduced (3.4.4, `repro-redis-ruby344-rerun.log`):**
- R02a (NaN): `engine=DIED SolidRedis::CommandError: ERR value is not a valid float claimed_left=1`.
- R02b (Infinity): `retry_score="inf"`, parked forever.
- R02c (`max_failures=0`, raising callback): `engine=DIED RuntimeError … claimed_left=1 discarded=0 retries=0 ready=0`.
- R02d (crash between ZADD and complete, then Recovery): `duplicates=[["READY","RETRYING"]]`.

**Invariants violated:** INV-03, INV-09, INV-10. INV-01 is also affected: the
claim is retained while the Engine is dead.

#### SJ-R-03: manual requeue (P1)

**Evidence.** `catalog.rb:164-173` (`remove`: `ZREM`/`LREM`, result ignored)
and `catalog.rb:175-178` (`requeue` = `remove` + `Publisher.publish`).

**Reproduced:**
- R03a (stale requeue after Timer promotion): `copies_of_job_in_ready=2`.
- R03b (failure after remove): `raised=SolidRedis::ConnectionError discarded=0 ready=0`, i.e. the job is lost.

**Invariants violated:** INV-01, INV-03.

#### SJ-R-04: recovery and robustness (P1)

**Evidence.**
- `recovery.rb:9-29`: `RESTORE_ONE` does `rpop`, then `cjson.decode` (12), re-encodes when the publication field is missing (13-18), and `rpush`es to the channel (26).
- `recovery.rb:31-52`: `call`; `alive?` at 36; the loop releases the barrier (46) **before** `DEL key` (48) and `DEL claims` (49).
- `recovery.rb:65-71`: `alive?` returns dead when the beat is missing, even if the PID is alive.
- `claim.rb:10-35`: `RESERVE` = `rpop` + `cjson.decode` + `lpush` + `hset`, with no validation before the destructive `rpop`.

**Reproduced (3.4.4):**
- R04a, malformed claimed entry: `raised=SolidRedis::CommandError claimed_left=0 ready=0` (destroyed). The scheduler (which runs Recovery) dies.
- R04b, same host, absent PID, fresh beat: `restored=1 job_back_in_ready=true live_owner_ack_accepted=false`.
- R04c, live node without a first beat: `own_live_claim_restored=1 ack_accepted_after=false`.
- R04d, owner falsely judged dead re-reserves the restored job before the unconditional DEL: `lost_from_redis=["first"] claimed_list_len=0 ack accepted=false`. The job exists only in the owner's memory, so a crash now loses it.
  - This is exactly the "do not erase a new live reservation" clause of 02 SJ-R-04.
- R04e: see N-02.
- C02, malformed READY payload: `RESERVE` pops it, then errors (`ready_left=0 claimed=0`, destroyed).
- C03, payload without `id`: `claimed=1 claim_metadata=0` (partial state).
- C01, all channels paused: `Claim#next` returns `sleep`'s Integer, and the Engine dies with `NoMethodError: undefined method 'envelope' for an instance of Integer`.
- RR1, one dropped reply on `EVALSHA RESERVE`:
  - Output: `returned_claim=second claimed_list_len_after_one_next=2 ack=true left_in_live_claimed_list=["first"] recovery_restored=0`.
  - A detached reservation of a live node is never executed while the node lives (INV-07).
  - The `connection_failed!` / `@check_claimed` path (`claim.rb:175-196`) is bypassed because no error surfaces.

**Startup race.** The loop (4.0.7) ran 25 × 16 jobs at concurrency 4 and
15 × 32 jobs at concurrency 8: `duplicated_jobs: 0, missing_jobs: 0`. The race
was **not observed**, but the R04c mechanism shows that a claim made before the
first beat is unprotected. The ordering proof is NEEDS_VALIDATION within this
CONFIRMED requirement.

**Invariants violated:** INV-01, INV-02 (a live owner's ACK is rejected after
a false restore), INV-03, INV-07, INV-09.

### 4.2 SolidEngine settlement and leases (03): Ruby adapter only

| ID | Evidence | Reproduced |
|---|---|---|
| SJ-E-01 | `worker.rb:81-83`: `settle { ack }`, then `emit :acknowledged`, then `@processed += 1` unconditionally. `worker.rb:128-137`: `settle` swallows `stale_reservation` and IO/protocol errors. `worker.rb:96-97` and `101-102`: `retry_scheduled`/`dead` are emitted after a swallowed settle error. | W03: `Error`, `ECONNRESET` and `ProtocolError` each give `acknowledged_events=1 processed=1`. W04: `retry_scheduled=true dead=true (settlement raised EPIPE both times)`. |
| SJ-E-02 | `worker.rb:139-154`: the keepalive thread `rescue StandardError; break` (148-149) with no log, event or flag. `worker.rb:157-163`: `thread.join` without a bound (162). | W06: `extend_lease_calls=1 log_lines=0 acknowledged=true` (execution continued past lease loss). |
| SJ-E-03 | `worker.rb:46-58`: `next_claim` rescues only `SystemCallError, IOError, EOFError, ProtocolError` (54), so `Backends::SolidEngine::Error` and `JSON::ParserError` (`solid_engine.rb:122`) propagate out of `run`. | W01: `overloaded`, `shutting_down` and `internal` each give `DIED`. W02: `DIED JSON::ParserError`. |
| SJ-E-04 | `worker.rb:91`: `failure_count = claim.attempt` (server attempts include lease expiries). `worker.rb:107-114`: `retry_within` uses `created_ms`, whereas Redis uses `first_failed_ms` (`failure_policy.rb:54-58`). `worker.rb:100`: final-failure callback before `fail_job`, unguarded. | W05: `DIED RuntimeError … backend_calls=[:claim, :close]` (lease left to expire, job redelivered). |

### 4.3 Conductor, supervision and CLI (04)

**SJ-C-01 (P0)**

Evidence:
- `console.rb:14-29`:
  - order: `load_configuration` (16), `load_application` (17), `apply_options` (18), `start` (19), signal handlers (21), `wait_for_shutdown` (22), `server.stop` (23);
  - the `ensure` (25-28) restores handlers but never stops the server.
- `console.rb:99-108`: `server.remote_signal` (105) is private (`conductor.rb:406-408`). It is also a Redis `RPOP` every 0.5 s, even in SolidEngine-only mode.
- `console.rb:60-73`: YAML handles only concurrency, timeout, channels and the Redis URL.

Reproduction (`cli_repros.rb`, `repro-cli-ruby344.log`, throwaway Redis):
`bundle exec exe/solid-jobs -C <tmp>/solid_jobs.yml -r <tmp>/app.rb -e production`
exits 1 after 1.75 s with `NoMethodError: private method 'remote_signal'
called` at `console.rb:105` (`private` at `conductor.rb:262`). `server.stop`
is never called. Two keys remain in Redis after the exit:
- `solid_jobs:node:<identity>` (hash, TTL 58 s left; `Heartbeat::TTL = 60`, `heartbeat.rb:9`, 45-46);
- `solid_jobs:nodes` (set, no TTL). The stale member is pruned lazily by `Catalog::Nodes#each` once the hash has expired (`catalog.rb:316-323`).

The node therefore looks alive for up to 60 s after the crash. Work in flight
is not drained; it returns only through recovery once liveness expires.

**SJ-C-02**

Evidence: lazy backend construction inside the `StartupBarrier.boot` thread
(`blueprint.rb:135` via `worker.rb:16` and `conductor.rb:305`) after the Redis
components have been released.

Reproduction L1 (4.0.7), with `channel_backends={"fast"=>:missing_backend}`:
- `start raised="Ractor::RemoteError"` (cause: `ConfigurationError Unknown backend adapter`) and `running?=false`.
- A job published afterwards was **executed**: `executed="1"`.
- `stop=>[]`.
- `heartbeat … (ORPHAN HEARTBEAT STILL RUNNING)`.
- The orphans kept polling the deleted Redis, and `Ractor::ClosedError` was raised at `engine.rb:177` at process exit.
- This matches QF12.

**SJ-C-03**

Evidence:
- No supervision loop.
- `running?` is `@started` (`conductor.rb:258-260`).
- `stop` has no rescue (`conductor.rb:237-256`).

Reproduction (4.0.7), all channels paused (the C01 crash):
- `running?=true` with the Engine Ractor `terminated`; `7s after resume + publish: executed=nil ready=1`.
- `stop => RAISED Ractor::ClosedError`; `running? after stop=true`.
- The heartbeat was `STILL BEATING` 5.5 s after `stop`.

**SJ-C-04**

Evidence:
- `conductor.rb:165-175`: the per-Engine listener, on `:stop` while the processor is busy, runs `sleep shutdown_timeout` and then `interrupt_current`. It never wakes up early when the job finishes.
- `conductor.rb:179`: `listener.join` therefore waits for the full sleep.
- `conductor.rb:382-404`: `await_termination` applies `shutdown_timeout + stop_grace` per unit, with up to `STOP_RESENDS` re-sends, sequentially across processors, the scheduler, the heartbeat and backend workers (`stop_backend_workers` 353-365). Worst-case deadlines therefore multiply.
- `@started = false` is set even after a unit was abandoned.

Reproduction L3 (4.0.7, `shutdown_timeout=6.0`):
- `job(0.5s) in flight at stop … stop took 6.05s job_done="1"`.
- Idle stop took 0.08 s.
- With the default `shutdown_timeout = 25.0` (`blueprint.rb:32`), every deploy with a job in flight waits at least 25 s. That is close to platform kill windows (for example a 30 s SIGKILL).

Abandoned unit (Ruby 3.4.4, §2.2, 1 of 6 runs):
- The heartbeat ignored `:stop` and three re-sends and was abandoned after 4 × 30 s.
- `stop` then completed normally and `running?` turned false. The abandoned unit appears only in an `error` log line.
- The process then never exited and needed SIGKILL.

**SJ-C-05**

Evidence:
- `conductor.rb:33`: `start_backend_only` returns before `warn_ruby34_multi_ractor` (35, 372-376).
- `solid-jobs.gemspec:14`: `required_ruby_version ">= 3.2"`; `ci.yml:15` tests only 3.4 and 4.0.

Observed:
- `rake test` passes on 3.2.2 (not in CI).
- 3.3 is not tested anywhere.
- On Ruby 3.4.4, 1 of 6 hidden-test runs lost the heartbeat `:stop` wakeup, and the process then never exited (§2.2).

### 4.4 Backend contract and routing (05)

**SJ-B-01**

Reproduction B01, a named Redis with `url:`:
- `served_by_redis_engines=["default","other"] default_redis_ready=0 second_redis_ready=1 executed=nil`.
- The Publisher writes to the second Redis, but Engines, Timer, Recovery and Catalog use only `config.redis_pool`. Multi-Redis consumption is **not supported** on HEAD.

L1 shows that an unknown backend is detected lazily, after the barrier.

**SJ-B-02**

Evidence:
- `solid_engine.rb:183-185`: `@channel_ids.fetch(name) { Zlib.crc32(name) % 65_535 + 1 }`.
- No boot-time injectivity check.
- `claim` (112-123) does not compare the envelope channel with the requested channel.

Reproduction P02: `"queue_332" and "queue_360" both map to channel id 60026`.

**SJ-B-03**

Evidence:
- `backends/redis.rb:10`: `CAPABILITIES = %i[scheduling crash_recovery deduplication]`; `redis.rb:29` always returns `duplicate: false`.
- README:240 says "Deduplication by job id | no" for Redis.
- `base.rb:19-21` lists all capabilities.

Reproduction B03: `supports_dedup=true dup_flags=[false, false] copies=2`.

**SJ-B-04**

Static divergence table (current state):

| Aspect | Redis (`failure_policy.rb`) | SolidEngine worker (`worker.rb`) |
|---|---|---|
| failure counter | `failure_count` in the payload (12, 17) | `claim.attempt` = server claims, including lease expiries (91) |
| `retry_within` origin | first failure, `first_failed_ms` (56) | job creation, `created_ms` (109) |
| `:archive` decision | archive, **no** final callback (26) | final callback **called**, then `fail_job` (100-101) |
| `:drop` decision | `emit_dead`, removed, not archived (22-24) | no callback, `fail_job` (kept DEAD on the engine) |
| `retry_channel` | applied (18) | ignored |
| non-finite or negative delay | NaN breaks ZADD (R02a); Infinity parks forever (R02b) | `nack`: `(delay*1000).ceil` then `pack("CQ<")` (133-134). −0.001 s becomes `DELAY_FROM_POLICY`, −0.002 s becomes 2^64−2, NaN or Infinity raise `FloatDomainError`, 1e20 wraps to 200376420512301056 (P01). `enqueue` clamps negatives to 0 (89). |
| `max_failures` → server | — | `enqueue_many` maps it to `max_attempts = failures + 1` (101-108) |

**SJ-B-05**

Evidence:
- `solid_engine.rb:101-108`: `enqueue_many` loops over `enqueue`, returns `[]` and drops `duplicate` flags; a mid-batch error loses all per-envelope results.
- `publisher.rb:136-142`: `emit_persisted` emits for duplicates as well.

Reproduction:
- P04: `enqueue_many(first new, second duplicate)=[]`; on partial failure, `raised … after persisting 1 job(s) with no per-envelope result`.
- RR2, a dropped pipeline reply: `ready_entries=2 same_id=true`.

### 4.5 Protocol hardening (06)

**SJ-P-01**

Evidence:
- `solid_engine.rb:252-269`, `read_response`:
  - validates magic (255), version (256), CRC (260), request id (261) and response type (267);
  - flags are ignored (`_flags`, 254);
  - the body `length` is not bounded before `read_exact` (258);
  - the ERROR body is sliced without length checks (263-266).
- `solid_engine.rb:219-236`, `call`, closes the socket only for `EPIPE, ECONNRESET, EOFError, IOError` (227).

Reproduction:
- P03: `call1=ProtocolError: bad magic socket_after=OPEN call2(valid reply)=ProtocolError: bad magic` (desync).
- `protocol_budget_repro.rb`: a header announcing a body of `0xFFFFFFF0` bytes is accepted. On macOS `read_nonblock` then fails with `Errno::EINVAL` (an OS limit, not a validation). That error is not in `call`'s rescue list, so the socket stays open as well. Linux behaviour (a 4 GiB buffer) was not tested.
- P01: see the SJ-B-04 table.

**SJ-P-02**

Evidence:
- `solid_engine.rb:272-285`, `read_exact`: `socket.wait_readable(timeout)` (275) re-arms the full timeout for every fragment.
- `connect` (238-244) uses `TCPSocket.new` / `UNIXSocket.new` without a connect timeout.
- `socket.write` (249) has no deadline.
- `@mutex.synchronize` (220) waits without a bound.

Reproduction: a 24-byte PING reply trickled at 0.3 s per byte with
`timeout: 1.0` gave `call took 6.99s result=true`.

**SJ-P-03: ALREADY_FIXED.** `solid_engine.rb:227-233` replays only `PING,
GET_JOB, GET_QUEUE_STATS` after a lost connection. Mutations are not replayed
by the SolidEngine client. The SJ-P-T06 test requirement remains. This does
**not** cover the Redis path; see N-01.

**SJ-P-04**

Evidence:
- `executor.rb:27`: `Utilities.constantize(task_name).new`; `utilities.rb:38-40` resolves any constant reachable from `Object` without checking `SolidJobs::Task`. Instantiation happens before `execute_task` is even looked up.
- `script/warm_worker.rb:33` uses `Object.const_get` without an allowlist.
- Warm sockets live in `/tmp` (SJ-G-03).
- SolidEngine `unix://` endpoints are not permission-checked (`connect` 240).
- Logging: 19 `logger` call sites reviewed. None logs payloads, arguments or URLs. Exception messages are logged verbatim (for example host:port in connection errors).

### 4.6 Rails, packaging and CLI (07)

**SJ-G-01 (P0)**

Evidence:
- `solid-jobs.gemspec:16`: `spec.files = Dir["exe/*", "lib/**/*.rb", "docs/**/*.md", "README.md", "CHANGELOG.md", "LICENSE.txt"]`. It excludes `app/jobs/solid_jobs_generic_executor.rb` and `script/warm_worker.rb`.
- `task.rb:8-37` (WarmPoolRouting) routes to `SolidJobsGenericExecutor`.

Reproduction (`g01_run.sh`, `repro-g01-installed-gem-ruby344.log`):
- The gem was built from the working tree and installed in an isolated `GEM_HOME` with `--ignore-dependencies`; the sibling dependency checkouts were put on the load path with `-I`. The script then ran from a temp directory outside the checkout.
- `solid_jobs` was loaded from `<tmp>/gemhome/gems/solid-jobs-0.6.0/lib/solid_jobs.rb`.
- `PoolHoldingTask.enqueue` gave `LoadError: cannot load such file -- <tmp>/gemhome/gems/solid-jobs-0.6.0/app/jobs/solid_jobs_generic_executor`, raised by the `require_relative` at `task.rb:14`.
- The build had 50 entries, none under `app/` or `script/`.
- Corroboration: the pre-existing local artifact `pkg/solid-jobs-0.6.0.gem` (Oct 19, sha256 `da861166…`, 38 entries) has no `app/` or `script/` entries either. It was not compared with the RubyGems.org artifact.

**SJ-G-02**

Evidence:
- `task.rb:11-20`: `enqueue` reroutes to `SolidJobsGenericExecutor.enqueue(worker_id_for(name), name, JSON round-trip args)`. The channel and retry/task options are lost. Symbols become strings, and NaN raises.
- `task.rb:22-27`: the routing condition; `holds_blocking_state?` at 31-36.
- Paths **not** intercepted: `enqueue_many` (91-99), `enqueue_after`/`schedule_at` (101-108), `with_options` (140+).
- The Active Job adapter (`lib/active_job/queue_adapters/solid_jobs_adapter.rb:9-38`) calls `Publisher.publish` directly, and `rails_adapter.rb:8-10` executes `ActiveJob::Base.execute` inside the Engine.

**SJ-G-03**

`app/jobs/solid_jobs_generic_executor.rb`:
- Socket path `/tmp/solid_jobs_rails_%s.sock` (15); timeout 30 (16).
- `worker_count` 0 is accepted (19-21), so `% 0` raises `ZeroDivisionError` (24).
- `wait_readable` covers only the first byte; `socket.gets` is unbounded (40); there is no connect or write deadline.
- The roundtrip event is emitted in `ensure` (56-62), even on timeout or error.

`script/warm_worker.rb`:
- `/tmp` path (13).
- `File.delete(path) if File.exist?(path)` (14) deletes an active worker's socket.
- `chmod 0600` after `bind` (19-20) leaves a race window.
- Unbounded `gets` (32); `Object.const_get` (33).
- A single-threaded accept loop lets one slow client monopolise the worker.
- `rescue Exception` returns error messages to the client (38-39).

**SJ-G-04**

CLI-2 (`repro-cli-ruby344.log`): `exe/solid-jobs -e production -r <app.rb>`
printed `LOADED_APP RAILS_ENV=nil RACK_ENV=nil`, because `apply_options` (82)
runs after `load_application` (17). The same subprocess then hit CLI-1.

A real Rails/Active Job matrix is **NEEDS_VALIDATION**: there is no rails gem
in the bundle, and the supported Rails versions are undefined (decision D-10).

### 4.7 Observability (08)

**SJ-O-01**

- W03 and W04 above: false confirmation events.
- O01: Lab capture emits `["job.enqueued","job.journaled"]` with `payload_keys=[:job_id, :queue, :job_class, :node_id]` and `persisted_in_redis=0`. Nothing persisted, and no mode attribute is present.
- `enqueued` is emitted for duplicates (P04).

**SJ-O-02**

- `instrumentation.rb:53-57`: `worker_attributes` returns `{ractor_id: id, worker_id: id}`, where the id is the local index. Redis Engine #0 and SolidEngine backend worker #0 therefore share `worker_id: 0`.
- There is no `backend_name`, backend type or `execution_mode` attribute.
- `engine.rb:200-206` exposes the Redis `claim_token` as `reservation_id`. It is correlatable, but it is the token required by `ACK`. This is low risk, and must be documented.

**SJ-O-03**

- `engine.rb:88-89`: stats are sent only in the Engine's `ensure`, then `conductor.rb:94-96` and `heartbeat.rb:34-35` apply `INCRBY`.
- L2 (4.0.7): `metrics(processed,failed) 6s after completion=[nil, nil] after stop=["5", nil]`.
- The supervision repro shows a dead Engine still reported as running.

**SJ-O-04: NEEDS_VALIDATION.** No null-vs-active instrumenter measurement was
made. By static review, `Instrumentation.emit` isolates subscriber errors
(`instrumentation.rb:40-51`), which is compliant for error isolation.

---

## 5. Cross-cutting and new findings

### SJ-R-05 (formerly N-01): SolidRedis transparent replay of non-idempotent mutations (P0)

Approved as SJ-R-05, P0 (Q-a). The specification and tests are in
`IMPLEMENTATION-PLAN.md`, P0-C.

**Mechanism.**
- In `../solid-redis/lib/solid_redis/client.rb:92-110`, `with_reconnect` wraps write and read for `call_v` (22-27) and `pipelined` (55-69).
- On `ConnectionError`, `SystemCallError` or `IO::WaitReadable/WaitWritable` (including a **read timeout**) *after* the command was sent, it reconnects and **re-sends** while `attempts < reconnect_attempts`. The default is 1 (`config.rb:27`).
- Only `blocking_call` is exempt (comment at 34-35). The cluster client does the same (`cluster_client.rb:122-124`).
- Every SolidJobs Redis mutation (EVAL RESERVE/ACK/REQUEUE/POP_DUE/RESTORE_ONE, publish pipelines, INCRBY) is therefore replayed on a lost reply.
- This violates the master rule "no automatic retry of a mutation whose effect is unknown" (00 §3).

**Reproduced:** RR1 (claim, INV-07), RR2 (publish, SJ-B-05) and RR3 (promotion
loss, SJ-R-01/QF02), each on Ruby 3.4.4 and 4.0.7, with a proxy dropping
exactly one reply.

**Static implications:**
- An ACK replay returns `false` after a real ACK, so success is under-reported.
- A `RESTORE_ONE` replay restores a *second* job and leaves the first barrier unreleased until `TIMEOUT_MS`.
- A heartbeat `INCRBY` replay double counts.

**Spec coverage.** The symptoms are covered by SJ-R-01 (SJ-R-T03), SJ-R-04
("claim rejoué") and SJ-B-05. The root cause sits in a sibling gem and is not
named by the specs, so it needs a strategy decision (D-01).

### N-02: Recovery alters legacy payloads (proposed P1, part of SJ-R-04)

`recovery.rb:12-18` decodes and re-encodes, through cjson, any payload that
lacks `_solid_jobs_publication`.

R04e:
- before: `[12345678901234567, [], {"list"=>[]}, 0.30000000000000004]`
- after: `[1.2345678901235e+16, {}, {"list"=>{}}, 0.3]`

Precision is lost and empty arrays become objects. Key order also changes, as
the hidden `two_recoverers` test shows. In that test (`-rerun-sync` log), all
100 restored entries carry exactly the 100 expected ids with no duplicate, so
atomicity holds. The only difference is the content: all 100 gained
`_solid_jobs_publication` and were re-encoded.

Affected payloads are those produced by versions before the barrier, by
external producers, or written directly. Payloads produced by the current
Publisher always carry the field (`publisher.rb:174`), and `RESERVE` moves raw
strings, so they are unaffected.

### N-03: test-suite integrity (proposed P0, prerequisite)

See §2.2:
- six hidden tests;
- support-class nesting (`integration_test.rb:24-60`);
- `SolidEngineReliabilityTest#teardown` NoMethodError masked as skips (29);
- `cli_test.rb` tests only `parse`, with no subprocess test.

### N-04: gemspec documentation glob

`Dir["docs/**/*.md"]` is evaluated on the filesystem, not through
`git ls-files`, so it packages whatever Markdown sits under `docs/`, tracked
or not.
- The first audit build packaged all 11 untracked `docs/solid-jobs/*.md` files: 49 entries, against 38 for the Oct 19 build.
- The `g01_run.sh` build had 50 entries. The extra one is this file, `docs/specs/solidjobs-0.6.1/HEAD-AUDIT.md`, which is untracked.
- A local `rake build`/`rake release` from a working tree with stray documents would therefore ship them.
- `release.yml` builds from a clean CI checkout, so there only committed files count. Committing `docs/specs/**` would ship this audit material in the gem (decision D-15).

### N-05: documentation truth

- README:240 says Redis deduplication is "no", while `CAPABILITIES` declares it (SJ-B-03).
- README:281-286 states guarantees "verified by `test/solid_engine_reliability_test.rb`", but CI never runs that test (no binary) and its teardown errors are masked.
- README:284 says "a task is acknowledged only after it succeeds", while `job.acknowledged` is emitted without confirmation (W03).
- `docs/reliability.md:55` says "favors no task loss", which R01c, R03b, R04d and RR3 contradict.
- README:97 and README:480 document `bundle exec solid-jobs --require ./config/environment`, which CLI-1 breaks.
- The SolidTrace contact differs between README:47 (gmail) and README:562-566 (`licensing@solidtrace.io`). This is minor and cosmetic.
- A stale `solid-jobs-0.2.0.gem` is tracked at the repository root. This is cosmetic and not proposed for change.

### N-06: replayed planned publication after promotion (P0, part of SJ-R-05)

Found in Phase 2 while specifying SJ-R-05. Evidence: STAT (code path); the
dynamic red test is C-19 in P0-C.

**Mechanism.**
- `Publisher#persist_redis` sends `ZADD solid_jobs:planned <score> <member>`
  for every planned envelope inside a pipeline (`publisher.rb:119-131`, ZADD
  at 127).
- SolidRedis replays the whole pipeline when its reply is lost (SJ-R-05).
- Between the first execution and the replay, a timer tick can promote the
  member: `POP_DUE` removes it (`timer.rb:8-14`), and `enqueue_due`
  publishes it to READY.
- The replayed `ZADD` then re-adds the identical member with its past score,
  so the next tick promotes it again: the job runs twice.

**Correction to the Phase 1 inventory.** The plan's replay inventory listed
the planned `ZADD` as "none (idempotent)". That holds only while the member is
still in PLANNED. Affected jobs are those whose `run_at` falls before the
replay or the late execution (N-07). The planned `ZADD` now joins the fenced
publication script in P0-C.

### N-07: late execution of an abandoned command (P0, part of SJ-R-05)

Found in Phase 2. Evidence: STAT (protocol reasoning); the dynamic red test
is C-18 in P0-C, with a proxy that holds the first send.

**Mechanism.**
- A command already written to the socket can be executed by Redis after the
  client gave up on it. Example: the server is stalled by a long script or a
  persistence stall, so the command waits in the server's receive buffer,
  the client hits its read timeout (1 s by default) and reconnects, and
  Redis processes the buffered command later.
- This needs no replay: it also happens with `reconnect_attempts: 0`. Its
  delay is not bounded by any SolidJobs or SolidRedis setting.
- The order between the late original and the replay on the new connection
  is not guaranteed.

**Consequences.**
- On HEAD, a late publication pipeline pushes a second copy to READY.
- A deduplication record that is released early does not help. The barrier
  is deleted by `PublicationBarrier.release` right after the reply
  (`publication_barrier.rb:10-18`, `30-39`; `publisher.rb:136-142`). If it
  were used as the deduplication record, a late original arriving after the
  release would find no record and push again.
- Retention alone is not enough either: a late execution can arrive after
  any TTL.
- Hence the P0-C design: a guard where the mutation has a precondition, and
  otherwise a server-side deadline checked with `TIME` before any write, so
  that a late execution past the deadline writes nothing.

---

## 6. Invariant map (01 §2)

| Invariant | Violated on HEAD by |
|---|---|
| INV-01 no loss of confirmed job | R01a/c/d, RR3, R02a/c (stuck with a dead Engine), R03b, R04a, R04d, C02, B01 |
| INV-02 exact reservation | R04b, R04c, R04d (a live owner's ACK is rejected after a false restore) |
| INV-03 no contradictory active states | R02d, R03a, RR2, C03 |
| INV-04 redelivery allowed after effect | holds (hidden QF06 test passes once the class nesting is fixed) |
| INV-05 scheduler never loses | R01a–d, RR3 |
| INV-06 `acknowledged` only after positive confirmation | W03, W04 (SolidEngine path) |
| INV-07 reservations ≤ workers, detached ones documented | RR1 |
| INV-08 routing preserves backend and channel | B01, SJ-G-02 channel loss, P02 collision |
| INV-09 malformed job: no silent loss or crash loop | R01a/b, R04a, C01, C02, C03, W02 |
| INV-10 retry policy per contract | R02a/b, SJ-B-04 table, W05 |

---

## 7. Qualification gates on HEAD (09)

| Gate | Status on HEAD | Reason |
|---|---|---|
| Q01 Ruby 4.x + Redis | **FAIL / PARTIAL** | `rake test` and `rake stress` pass, but six integration tests never run, and once runnable, one fails (N-02). Long campaigns were not run. |
| Q02 SolidEngine strict | **BLOCKED** in Phase 1 | no pinned binary (§2.4). Phase 2: pinned `v1.2.1` binary available; HEAD baseline green with test defaults (§2.5); strict mode itself not yet run |
| Q03 SolidEngine balanced | **BLOCKED** in Phase 1 | same; balanced mode not yet run |
| Q04 SolidEngine memory | **BLOCKED** in Phase 1 | same; memory mode not yet run |
| Q05 mixed backends | NOT RUN as qualification | static and L1 evidence of defects |
| Q06 SolidEngine-only without Redis | **BLOCKED** in Phase 1 | no binary. Statically, the CLI requires Redis (`remote_signal`). Phase 2: unblocked by the pinned binary; covered by CLI-4 (P0-D) |
| Q07 installed gem | **FAIL** | SJ-G-01 |
| Q08 Ruby 3.4 and other declared Rubies | **PARTIAL** | 3.2.2 `rake test` only; 3.4 multi-Ractor skipped in stress; 3.4.4 intermittent stop/exit hang in the hidden tests (1 of 6 runs). Phase 2: 3.3.12 installed, full HEAD suite green (§2.5); with the hidden tests running, 3.3.12 and 3.4.4 intermittently abandon a processor on stop (§2.6) |
| Q09 fake server / proxy | PARTIAL (audit only) | W/P stubs and protocol_budget reproduce the defects; no committed suite |
| Q10 Redis transitions campaign | PARTIAL (audit only) | R/C/RR repros; no committed oracle campaign |
| Q11 long job + lease + stop | NOT RUN | needs a binary; W06 and L3 show the defects |
| Q12 A/B benchmark | NOT RUN | out of scope for Gate A |

| Fault | HEAD status |
|---|---|
| QF01 | not reproduced as such. R01 shows loss *after* ZREM; a scheduler killed *before* promotion leaves the source intact (POP_DUE is atomic). |
| QF02 | **reproduced: loss** (RR3) |
| QF03 | **reproduced: contradictory states** (R02d) |
| QF04 | atomicity holds (hidden `two_recoverers` lines 537-538 pass); payload alteration (N-02) |
| QF05 | passes (hidden `collective_process_crash`, existing killed-process test) |
| QF06 | passes once the test classes are fixed (hidden `crash_after_application_effect`) |
| QF07 | Redis: passes once fixed (hidden `ack_executed_but_response_lost`). SolidEngine: W03 emits a false ACK. |
| QF08 | Redis fencing works (stale ACK rejected), but R04b/R04c/R04d fence out *legitimate* owners |
| QF09 | **defect** W06 |
| QF10 | **defect** W01 |
| QF11 | **defect** P03, protocol_budget |
| QF12 | **reproduced** L1 |
| QF13 | not run (B01 is the related routing defect) |
| QF14 | static only (SJ-G-03: roundtrip event emitted in `ensure`) |
| QF15 | not run with a backend down; static: sequential deadlines (SJ-C-04) |

---

## 8. Spec adaptations to HEAD

No reliability requirement is dropped. Each item below records a difference
between the specs and HEAD, with its justification.

1. **SJ-P-03 is already compliant** on HEAD (§4.5). Keep only the SJ-P-T06
   regression test.
2. **New cross-cutting requirement proposed (N-01).** The master rule "no
   automatic retry of ambiguous mutations" must also hold on the Redis path,
   where the replay comes from SolidRedis. Proposed ID: `SJ-R-05` (to be
   confirmed by the maintainer). Fixing SJ-R-01 with a single-script promotion
   makes RR3 harmless, but RR1 and RR2 need their own treatment.
3. **SJ-R-04 acceptance extended (N-02).** Recovery must not alter payload
   content, which covers both byte-level and semantic alteration. The hidden
   `two_recoverers` test already encodes byte equality.
4. **SJ-R-04 startup race.** It was not observed in 40 iterations. The
   requirement stays: R04c proves the unprotected window, and the fix must make
   the first beat precede the first claim, or an equivalent proof.
5. **SJ-C-04 extended with a measurable criterion (L3):** stop latency with a
   short in-flight job must track the job's remaining time, not
   `shutdown_timeout`.
6. **SJ-B-01 premise.** HEAD does **not** support consuming from multiple
   Redis servers. Per spec, the expected 0.6.1 outcome is an explicit refusal
   of named Redis URLs that no worker consumes, with a 0.7.0 lot proposed
   (decision D-04).
7. **SJ-G-02.** The Active Job adapter bypasses WarmPoolRouting entirely. This
   is documented as an observed path, not a defect to change in 0.6.1 (the spec
   asks to keep current default behaviour).
8. **SJ-P-01 / P01.** On `nack`, negative delays wrap instead of raising, and
   1e20 wraps silently. `enqueue` clamps negatives to 0 but `nack` does not.
   Both must be validated before `pack`.
9. **09 §1 baseline.** The SolidEngine items (SHA/tag, protocol version,
   release binary, durability, data_dir, lease_ms) cannot be filled. The
   checkout is dirty and changing during the audit, so Q02–Q04 and Q06 stay
   BLOCKED until a pin is decided (D-02).
10. **09 §4 "replay existing tasks".** Existing tests include six tests that
    never run. Making them run is a test-only prerequisite of Gate B (lot
    P0-A). On Ruby 3.4 the newly running tests can hit the intermittent
    stop/exit hang (§2.2), so test jobs need a process-level timeout.

---

## 9. Decisions required from the maintainer

Alternatives, consequences and recommendations are detailed in
`IMPLEMENTATION-PLAN.md` §3. The maintainer's answers of 2026-12-23 are in
the plan's decision record; D-20 to D-23 remain open and will be detailed at
Gate B.

| ID | Topic |
|---|---|
| D-01 | strategy for N-01 (Redis replay) |
| D-02 | SolidEngine pin |
| D-03 | Ruby support policy (3.2/3.3) |
| D-04 | named multi-Redis |
| D-05 | promotion interceptors |
| D-06 | malformed-payload quarantine |
| D-07 | Lab `mode` attribute |
| D-08 | strict allowlist (opt-in) |
| D-09 | warm-pool packaging layout |
| D-10 | supported Rails versions |
| D-11 | new event names |
| D-12 | retry parity (protocol change → 0.7.0) |
| D-13 | liveness / epoch fencing scope |
| D-14 | supervision policy |
| D-15 | gemspec docs glob |
| D-16 | CLI control in SolidEngine-only mode |
| D-17 | performance thresholds |
| D-18 | legacy payload handling in Recovery |
| D-19 | due jobs whose channel now routes to another backend (QF13) |
| D-20 | warm routing: carrying the task channel and options (SJ-G-02) |
| D-21 | per-envelope publication outcomes (`enqueue_many`, SJ-B-05) |
| D-22 | default location of the warm-pool sockets (SJ-G-03) |
| D-23 | undeclared SolidEngine channels and claim channel mismatches (SJ-B-02) |

---

## 10. Artifacts, cleanup and limits of this audit

**Artifacts** (outside the repository):
- `~/.copilot/session-state/555cbdc4-29b4-4c2c-87f1-ce4ef351c6f3/files/repro/*.rb|*.sh`: scripts.
- `…/files/baseline/*.log|*.stdout|*.stderr|*.txt`: raw outputs, named by scenario and Ruby. `audit-gem-build-1-files.txt` keeps the 49-entry list of the first audit build (sha256 `371941ad…`).

**Cleanup:**
- The throwaway Redis servers, test processes and temporary directories (`/tmp/sj-audit-*`) were removed.
- The 3.4.4 run that could not exit was terminated with SIGKILL (§2.2).
- The developer Redis on port 6379 was not used. The `solid-engine` checkout was
  not modified by the audit: only read-only commands (`git log/status/diff`,
  `shasum`, `stat`, `--version`) and the exploratory runs of §2.4 were issued
  against it. Its rebuild at 15:03 and its source changes at 15:21 (§2.4) did
  not come from the audit.
- Two processes that predate the audit were found still running and left
  untouched. Their owner can stop them.

  | PID | Process | Started | Working directory | Parent |
  |---|---|---|---|---|
  | 1756 | `solid-engine-server` | 2026-12-08 | `solid-engine/crates/solid-engine-server` | — |
  | 22615 | Ruby 3.4.4 running `test/solid_engine_backend_test.rb` and `test/solid_engine_reliability_test.rb` | 2026-12-13 | this repository | orphaned (parent pid 1) |
- Repository state: unchanged except the untracked `docs/solid-jobs/` (provided specs) and `docs/specs/` (this audit).

**Limits:**
- macOS arm64 only; no Linux run.
- No Ruby 3.3.
- No real Rails.
- No pinned SolidEngine.
- Long torture and soak campaigns were not run.
- The Ruby 3.4.4 stop/exit hang was observed once in six runs; no stack sample was captured for it, so its exact blocking point is a hypothesis (§2.2).
- Several findings are STAT only (SJ-B-04, SJ-G-02, SJ-G-03, SJ-O-02, SJ-P-04). Their tests are specified in the plan and must be written, and shown red where the defect can be triggered, before the corresponding fix (Gate C).
