# SolidJobs 0.6.1 — Evidence per lot

Each lot section gives the changes, each regression test with its result
before the change (red) and after it (green), the exact commands, and the
full-suite runs. Raw logs stay outside the repository (session artifacts).
Every result can be regenerated with the command shown.

## Environment

| Item | Value |
|---|---|
| Base | `main` at `9da0654` (0.6.0) |
| Host | macOS, Apple Silicon (arm64). The machine is shared: other sessions kept it under heavy CPU load (load average up to 45 during P0-A). This affects timings and can make races more likely. |
| Rubies | 3.2.2, 3.3.12, 3.4.4 (+PRISM), 4.0.7 (rbenv); the local `Gemfile.lock` is unchanged |
| Minitest | 6.0.6 |
| Redis | `redis-server` 8.10.0. Each run starts its own server on a random port (`test/support/redis_test_server.rb`). |
| SolidEngine | pinned tag `v1.2.1` = `3d77b21`, release build, sha256 `bbb64e33dab1e707aa79423bb69096dca23dda38abbb6705a483074de30e83c0` (HEAD-AUDIT §2.5) |
| Timeouts | `SOLID_JOBS_TEST_WATCHDOG=180` (per test, P0-A) and `perl -e 'alarm N; exec @ARGV'` around each command (process level; macOS has no `timeout`) |

## P0-A — Test-suite integrity (N-03)

### Scope

Test files and documentation only. The following command prints nothing:

```sh
git diff --stat -- lib exe app script bin '*.gemspec' Gemfile Gemfile.lock Rakefile .github
```

| File | Change |
|---|---|
| `test/integration_test.rb` | The six tests defined inside `ensure` clauses now sit at class level. Whitespace-insensitive diff: one `end` added after each of the tests at 443 and 477, the two extra `end`s at the old 658-659 removed. The three job classes nested under `GracefulJob` are removed; the file requires `support/integration_jobs`. |
| `test/support/integration_jobs.rb` (new) | Top-level `AfterEffectCrashJob`, `AckWindowJob` and `AckWindowInterceptor`, shared by the test process and `crash_worker.rb` |
| `test/support/crash_worker.rb` | Requires `integration_jobs` instead of defining its own `AfterEffectCrashJob` |
| `test/solid_engine_reliability_test.rb` | Teardown iterates `Array(@pids)` |
| `test/support/watchdog.rb` (new) | Per-test watchdog (`SOLID_JOBS_TEST_WATCHDOG`), per-test Ractor accounting, end-of-run Ractor check |
| `test/support/run_summary.rb` (new) | End-of-run summary; fails the run when a skip hides an error |
| `test/test_helper.rb` | Loads both files and installs the watchdog |
| `test/support/cli_process.rb` (new) | CLI subprocess harness used by P0-D |
| `test/test_inventory_test.rb`, `test/watchdog_test.rb`, `test/cli_process_test.rb` (new) | Regression tests and self-tests (9 tests) |
| `test/support/watchdog_fixture.rb`, `test/support/ractor_leak_fixture.rb` (new) | Fixtures run in a child process by `watchdog_test.rb`; not collected by `rake test` |
| `README.md`, `CHANGELOG.md` | Test summary, `SOLID_JOBS_TEST_WATCHDOG`, the fixed test-suite defects |

### Regression tests: red, then green

| ID | Red (before the change) | Green (after the change) |
|---|---|---|
| A2 inventory | `ruby -Ilib -Itest test/test_inventory_test.rb` against the unchanged `integration_test.rb`: 5 runs, 1 failure. `test_no_test_method_is_defined_inside_another_method` lists the six nested definitions, `integration_test.rb:477, 519, 543, 581, 609, 635`. | 5 runs, 0 failures |
| A3 masked skips | SolidEngine files without `SOLID_ENGINE_BIN`: 16 skips, exit 0. A probe reporter shows that 7 skips carry a second failure: `NoMethodError: undefined method 'each' for nil` from the teardown. Minitest reports a result by its first failure, so these errors were invisible. | 16 plain skips; the summary reports no skip hiding an error. The summary fails a run if one appears again. |
| A1 un-nested tests | Tests moved, job classes still nested: 6 runs, 1 failure, 3 errors. `crash_after_application_effect`: `condition not reached in 5s` (the subprocess defined its own `AfterEffectCrashJob`, so the job class name differed). `ack_executed`: `NameError` `AckWindowJob`. `connection_lost`: `NameError` `AckWindowInterceptor`. `two_recoverers`: failure. | Ruby 3.4.4: 6 runs, 19 assertions, 1 failure, 0 errors. The failure is `two_recoverers` at `integration_test.rb:514` (N-02: Recovery re-encodes legacy bytes and adds `_solid_jobs_publication`). It stays enabled and visible until P0-C. |
| A4 watchdog | Negative control: the blocking fixture without the watchdog stayed blocked until the external 4 s alarm; no result was printed. | With `SOLID_JOBS_TEST_WATCHDOG=1.0`: exit 124, the test name, `Ractor.count=1` and the fixture line `watchdog_fixture.rb:10` in the backtrace. Self-test: `WatchdogTest#test_blocked_test_ends_the_run_with_status_124_and_a_diagnostic`. |
| A4b end-of-run Ractor check | Ruby 3.3.12, full run, seed 28326, before the check: every result was printed, then the process never exited. It was killed after about 330 s, and the end of the summary was lost in the stdout buffer. Native sample: main thread in `rb_ec_cleanup → rb_ractor_terminate_all → rb_vm_cond_timedwait`, every other native thread idle. | Same command and seed with the check: same results, then `[watchdog] 1 Ractor(s) still running after the run`, the Ractor (`conductor.rb:147`, a processor) and the test that left it (`test_backpressure_limits_reservations_to_processor_capacity`). The test process exits with 124 after 222 s. Self-test: `WatchdogTest#test_ractor_left_running_ends_the_run_with_status_124_instead_of_hanging_at_exit` (about 6 s). |
| A5 CLI harness | new, no red | `CliProcessTest`: `--version` output is captured; a deadline kills the process group, grandchild included. Start, readiness and TERM are covered by CLI-1 in P0-D (the CLI cannot be stopped on HEAD, SJ-C-01). |

Negative control for A4b: the leak fixture run without the variable prints
the same diagnostic and then exits normally after 8 s. A Ractor that only
waits in `Ractor.receive` is interrupted by Ruby at exit; this was also
checked on the four Rubies with a two-thread Ractor (main thread in
`Queue#pop`, `sleep` or a polling loop, second thread in `Ractor.receive`):
every variant exited within 2 s. The check therefore reports a leaked Ractor,
which can hang the exit (as with the abandoned processors) but does not
always.

### Full suite

Command, per Ruby:

```sh
RBENV_VERSION=<ruby> SOLID_JOBS_TEST_WATCHDOG=180 \
  perl -e 'alarm 900; exec @ARGV' bundle exec rake test
```

Final tree (136 runs = 121 on HEAD + 6 un-nested + 9 new):

| Ruby | Seed | Runs | Assertions | F | E | S | Test-process status | Wall | Note |
|---|---|---|---|---|---|---|---|---|---|
| 3.2.2 | 35962 | 136 | 435 | 1 | 0 | 16 | 1 | 94 s | |
| 3.3.12 | 7932 | 136 | 435 | 1 | 0 | 16 | 1 | 93 s | |
| 3.3.12 | 61783 | 136 | 435 | 1 | 0 | 16 | 1 | 95 s | |
| 3.3.12 | 28326 (`-v`) | 136 | 435 | 1 | 0 | 16 | **124** | 222 s | processor 3 abandoned in `backpressure` |
| 3.4.4 | 46157 | 136 | 435 | 1 | 0 | 16 | **124** | 317 s | processors abandoned in `backpressure` and in `test_worker_ractors_share_node_identity_and_use_distinct_integer_ids` |
| 4.0.7 | 12777 | 136 | 435 | 1 | 0 | 16 | 1 | 94 s | |
| 4.0.7 + pinned SolidEngine | 30239 | 136 | 555 | 1 | 0 | 0 | 1 | 104 s | `SOLID_ENGINE_BIN` set |

In every run the single failure is `two_recoverers` (N-02) and the only skips
are the 16 SolidEngine tests (without `SOLID_ENGINE_BIN`). Status 1 is the
expected failure. Status 124 is the end-of-run Ractor check (A4b).

First pass, before A4b (135 runs, same command): 3.2.2 seed 51465, 3.4.4
seed 36060 and 4.0.7 seed 37724 gave 135 runs, 425 assertions, 1 failure,
0 errors, 16 skips, about 89 s each. 3.3.12 seed 28326 printed the same
counts and then hung at exit (row A4b above).

SolidEngine tests with the pinned binary:

```sh
RBENV_VERSION=<ruby> SOLID_ENGINE_BIN=<pinned> SOLID_JOBS_TEST_WATCHDOG=180 \
  perl -e 'alarm 600; exec @ARGV' \
  bundle exec rake test TEST="test/solid_engine_*_test.rb" TESTOPTS="--seed=4242"
```

| Ruby | Result | Wall |
|---|---|---|
| 3.2.2 | 16 runs, 120 assertions, 0 F/E/S | 12 s |
| 3.3.12 | 16 runs, 120 assertions, 0 F/E/S | 11 s |
| 3.4.4 | 16 runs, 119 assertions, **1 failure**, status 124 | 137 s |
| 4.0.7 | 16 runs, 120 assertions, 0 F/E/S | 11 s |

The summary printed the binary's sha256 in every run. The 3.4.4 failure is
`SolidEngineBackendTest#test_ractor_workers_with_one_engine_client_each`
(`solid_engine_backend_test.rb:159`, expected 20 processed, got 19). A
SolidEngine worker Ractor (`conductor.rb:299`) ignored `:stop`, was abandoned
after 120 s, and was reported by the end-of-run check. The same mechanism as
below; see the A/B comparison for whether P0-A plays a part.

**A/B comparison, Ruby 3.4.4.** Six alternating runs of the SolidEngine tests
on an export of HEAD (`git archive 9da0654`) and on the P0-A tree, same
command and seed (4242) as above, without `SOLID_JOBS_TEST_WATCHDOG`, each
under a 400 s `perl` alarm (machine load average 26–136 during the runs).
Raw lines: `ab-3.4.4-engine.txt` and `ab-3.4.4-{head,p0a}-<n>.log` in the
session evidence.

| Tree | Clean runs (16 runs, 120 assertions, 0 F/E/S, 11–12 s) | Failing runs |
|---|---|---|
| HEAD | 1, 3, 4 | 2, 5, 6: one `F` at the 9th test, then a hang at exit; killed by the alarm after 400 s. Minitest's report was still in the stdout buffer and was lost. |
| P0-A | 1, 2, 4, 5, 6 | 3: `test_ractor_workers_with_one_engine_client_each` (expected 20, got 19), then the run summary and the watchdog line naming the Ractor left at `conductor.rb:299` by that test; Ruby then hung at exit (no watchdog deadline set), killed by the alarm. |

The failure and the exit hang exist on HEAD; P0-A does not cause them. It
makes them visible: the failing test, the leaked Ractor and its origin are
printed before the hang, and with `SOLID_JOBS_TEST_WATCHDOG` set the run
ends with status 124 instead of hanging. Six runs per tree are too few to
compare the failure rates (3 of 6 against 1 of 6).

Stress task, as in CI:

```sh
RBENV_VERSION=<ruby> STRESS_JOBS=2000 SOLID_JOBS_TEST_WATCHDOG=300 \
  perl -e 'alarm 1200; exec @ARGV' bundle exec rake stress
```

| Ruby | Result |
|---|---|
| 3.4.4 | 6 runs, 33 assertions, 0 F/E, 2 skips (multi-Ractor stress is skipped on 3.4 by design) |
| 4.0.7 | 6 runs, 47 assertions, 0 F/E/S |

### Findings surfaced by P0-A

1. **N-02** (`two_recoverers`) fails as expected on every Ruby. It stays
   enabled until P0-C.
2. **SJ-C-04, stop latency.** `backpressure` and `connection_lost` take about
   25 s each on every Ruby: `stop` waits the full `shutdown_timeout` while a
   job is in flight.
3. **SJ-C-04, abandoned unit, Ruby 3.3 and 3.4.** A busy processor or
   SolidEngine worker Ractor sometimes never receives `:stop`. `stop`
   re-sends it three times, waits 4 × 30 s, abandons the Ractor, and returns
   as if the shutdown had succeeded. Ruby then waits for that Ractor at exit,
   without a deadline (native sample above). Observed in Phase 2:
   - 3.3.12: 2 of 4 full runs, both with seed 28326; 0 of 3 isolated runs of
     the backpressure test.
   - 3.4.4: 1 of 2 full runs and 1 of 1 SolidEngine runs; in the A/B
     above, 3 of 6 SolidEngine runs on HEAD and 1 of 6 with P0-A. The audit
     had 1 of 6 on HEAD.
   - 3.2.2 and 4.0.7: none.
   - The affected tests include `test_worker_ractors_share_node_identity_and_use_distinct_integer_ids`
     and `test_ractor_workers_with_one_engine_client_each`, which already run
     on HEAD.

   With P0-A such a run ends with status 124 and names the test, instead of
   hanging. The fix belongs to P1-C. Until then, the 3.3 and 3.4 CI legs can
   fail intermittently; they are not skipped (decision rule "Do not skip
   failing tests").

### Deviations from the plan

Listed in IMPLEMENTATION-PLAN.md, P0-A, "Adjustments made during
implementation": no skip for `two_recoverers`, a summary that fails on hidden
errors, a watchdog that kills child processes and covers the `after_run`
hooks, A4 run in a child process, A4b added, A5 reduced to capture and
deadline until P0-D.

### Limits

- The watchdog is a Ruby thread: it cannot fire on a whole-VM deadlock (Ruby
  3.4 GC barrier) and does not run once Ruby terminates threads at exit. A
  process-level timeout is still required (CI job `timeout-minutes: 20`
  today; per-step timeouts in P0-F).
- The end-of-run check fails the run on any Ractor still running 5 s after
  the last `after_run` hook, even when Ruby might have exited. This is
  deliberate: a leaked Ractor is a defect, and it can hang the exit.
- Per-test attribution is approximate: a test's Ractor delta is measured
  after a 1 s settle. A Ractor that ends during a later test can hide that
  later test's own leak.
