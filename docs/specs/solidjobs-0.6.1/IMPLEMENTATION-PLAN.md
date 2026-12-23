# SolidJobs 0.6.1 — Implementation plan (Gates B, C and D)

Status: **APPROVED WITH AMENDMENTS on 2026-12-23** (decision record below).
Phase 2 is in progress: P0 lots, one local commit per validated lot, then a
stop at Gate B with `GATE-B-REPORT.md` before any P1 lot. Nothing is pushed,
tagged or released. 0.6.1 is a reliability release, not a feature release.

| Item | Value |
|---|---|
| Audited revision | `9da0654b6f0c46ba5917bd367a7d098bbb78fb17` (`main`, tag `v0.6.0`) |
| Companion document | `HEAD-AUDIT.md` (findings, evidence, reproduction IDs, gate status on HEAD) |
| Scope | The SolidJobs Ruby gem only: `lib/`, `app/`, `script/`, `exe/`, `test/`, `.github/workflows/`, gemspec, README, CHANGELOG and `docs/reliability.md`. SolidRedis, SolidEngine (Rust), SolidAI and SolidWorkflow are not modified. |
| Target | 0.6.1, a corrective release. Anything that needs a protocol change, a breaking API change or a new architecture is deferred to 0.7.0 (§7). |
| Identifiers | Finding IDs (SJ-*, N-*), reproduction IDs (R01a, RR1, W03, L1, CLI-1, G01, …) and decision IDs (D-01…D-23) are those of `HEAD-AUDIT.md`; D-23 was added while writing this plan and is listed in the audit §9 as well. Test IDs introduced here are prefixed by their lot (B1, C-4, D3, …). |

---

## Decision record (maintainer review of 2026-12-23)

| Item | Ruling | Effect on this plan |
|---|---|---|
| D-01 | Approved, with explicit guarantees | N-01 becomes SJ-R-05. P0-C carries a per-mutation replay specification (identifier, atomicity, retention, behaviour past the deduplication window, unknown outcome) and window-expiry tests (§2, P0-C). A warning on timeouts is not accepted as a safety measure. |
| D-02 | Double qualification | Campaign 1: SolidEngine `v1.2.1`. The tag resolves to `3d77b21176694a256ecc7979cdfb0cd188091e22` locally and on GitHub (`git ls-remote`). The binary is built from a fresh clone outside the maintainer's workspace with `cargo build --release --locked -p solid-engine-server` (rustc 1.97.1); sha256 `bbb64e33dab1e707aa79423bb69096dca23dda38abbb6705a483074de30e83c0`. Campaign 2: SolidEngine `4f4a151` (new architecture), only after its own qualification, again from a clean, pinned revision. |
| D-03 | Approved: Ruby 3.2 to 4.0 | Local runs on 3.2.2, 3.3.12 (installed for this phase), 3.4.4 and 4.0.7; CI matrix 3.2, 3.3, 3.4 and 4.0 (P0-F). |
| D-04, D-05, D-07, D-11, D-12, D-16 | Not ruled explicitly | **Assumption:** applied as recommended (option A, D-11 list as written). Flagged in each lot's evidence and in the Gate B report; any of them can still be overridden before the lot that applies it (D-05, D-11: P0-B and P0-C; D-16: P0-D; D-04, D-07, D-12: P1). |
| D-06, D-08, D-15, D-17, D-18 | Approved | D-17 thresholds: at most 5 % lower median throughput and 10 % higher p99, at least 6 repetitions per scenario, at 1, 2, 4 and 8 Ractors, with identical durability settings and load. |
| D-09 | Approved, with a minimal file list | P0-E allowlist (D-15). |
| D-10 | Rails 7.2, 8.0 and 8.1 | 7.2 is tested for backward compatibility only, because it is no longer maintained upstream; 8.0 and 8.1 are supported. Technical compatibility is documented separately from the production security recommendation, in a separate legacy-compatibility document (`docs/compatibility.md`, P0-F). |
| D-13 | Approved, subject to fencing tests | P1-A adds fencing tests: a node judged dead while alive can neither settle nor overwrite a claim restored by Recovery. |
| D-14 | Approved, with safe job recovery | P1-C proves that a fail-fast exit leaves every claim recoverable. |
| D-19 | Approved, with visibility of held jobs | P0-B: `job.promotion_blocked` with job ID, channel and target backend, plus the read-only `HeldTasks` listing and `Counters#held` (B12). |
| D-20, D-21, D-22, D-23 | **Pending** | Their options must be detailed to the maintainer before approval. They only gate P1-F (D-20, D-22) and P1-D (D-21, D-23). |
| Q-a | N-01 becomes SJ-R-05, P0 | |
| Q-b | C02, C03, R04a and N-02 move into P0-C | |
| Q-c | One local commit per validated lot, plus a separate documentation commit; no automatic push | Rule 8 below. |
| Q-d | Prefer `licensing@solidtrace.io`, if that address is operational | Not verifiable from this environment; Nicolas confirms before the README is changed. |
| N-03 | Release qualification blocker | Gate B cannot pass without P0-A. |
| N-06, N-07 | New findings while specifying SJ-R-05 (`HEAD-AUDIT.md` §5) | Covered by P0-C: the planned `ZADD` joins the fenced publication (C-19), and late executions are handled by guards and the deadline fence (C-15…C-18, C-22). |

---

## 0. Working rules for every lot

1. **Red before green.** For each confirmed defect, the regression test is
   written first and run against unchanged production code. The red run is
   recorded: command, Ruby version, seed, failing assertion excerpt and log
   path. The fix is then applied, and the same test is re-run green.
2. **Evidence labels.** Each test is labelled DYN (the defect is reproduced) or
   GUARD (expected green on HEAD; it protects a property that holds today). A
   STAT finding of `HEAD-AUDIT.md` becomes DYN once its test is red; if no red
   run can be produced, it stays STAT and this is reported, never claimed red.
3. **Lot validation.** A lot is green when all of the following pass:
   - the lot's new tests;
   - `bundle exec rake test TESTOPTS="-v --seed=4242"` on 3.4.4 and 4.0.7, plus
     3.2.2 (and 3.3 once installed, per D-03);
   - `STRESS_JOBS=2000 bundle exec rake stress` on 3.4.4 and 4.0.7;
   - the lot-specific runners listed below (packaging, faults, SolidEngine).

   Every run uses a process-level timeout and the watchdog from P0-A. Skipped
   and blocked tests are listed by name; they are never counted as passes.
4. **Tests.** Deterministic and bounded, with cleanup on failure. Fault windows
   are reached through explicit seams (fault proxy, FIFO, test-side `prepend`
   hooks, real subprocesses for SIGKILL), not through `sleep` guesses (09 §3).
   Assertions bear on states, counts and job IDs (IntegrityCheck where
   applicable), not on the mere absence of an exception.
5. **Incompatibilities first.** Any behaviour change listed in §4 is applied
   only under an approved decision. A newly discovered incompatibility stops
   the lot and is reported before any modification.
6. **Minimal changes.** No runtime rewrite, no Rust protocol change, no mass
   reformatting, no new runtime dependency. Existing conventions are kept
   (`Service::Base`, frozen string literals, Minitest 6).
7. **Documentation.** Each lot prepares its README, `docs/reliability.md` and
   CHANGELOG changes in the working tree and presents them with the lot's
   evidence. Public documentation is final only after the results are
   validated (00 §6). The CHANGELOG gets a `0.6.1 (unreleased)` entry with a
   **Behavior changes** section.
8. **Commits (Q-c).** One local commit per validated lot, plus a separate
   documentation commit. No push, tag or release without explicit approval.
   Failing tests are never skipped to obtain a pass, and no reliability
   guarantee is weakened without a recorded decision.
9. **Out of bounds:** 10-PERFORMANCE-ROADMAP optimisations, changes to
   SolidRedis or SolidEngine, any exactly-once claim, and any automatic retry
   of a mutation whose server-side effect is unknown.

---

## 1. Lots, order and dependencies

| Lot | Gate | Scope (findings) | Depends on | Decisions needed first | Relative size |
|---|---|---|---|---|---|
| P0-A | B | Test-suite integrity (N-03), watchdog, CLI process harness | — | — | S |
| P0-B | B | Atomic promotion of due jobs (SJ-R-01; SJ-R-T01…T06; QF01, QF02) and the quarantine primitive | P0-A | D-05, D-06, D-19 | M |
| P0-C | B | Redis replay safety (SJ-R-05, formerly N-01; includes N-06 and N-07): reservation, publication fence, settlement replays, `RESTORE_ONE`; pulls forward C02, C03, R04a and N-02 (Q-b) | P0-B | D-01, D-18 | L |
| P0-D | B | CLI control (SJ-C-01, CLI part of SJ-G-04) | P0-A | D-16 | M |
| P0-E | B | Packaging and installed-gem qualification (SJ-G-01, N-04) | P0-A | D-09, D-15 | M |
| P0-F | B | CI jobs and release gating (09 §5) | P0-A; extended as lots land | D-02, D-03, D-10 | M |
| P1-A | C | Redis retry/discard, manual requeue, recovery liveness (SJ-R-02, SJ-R-03, rest of SJ-R-04, C01) | P0-C | D-13 | L |
| P1-B | C | SolidEngine settlement, leases, server errors, retry decision (SJ-E-01…04) | P0-A | D-11, D-12; D-02 for integration | L |
| P1-C | C | Conductor start, supervision, quiet and stop; Ruby versions (SJ-C-02…05) | P0-D | D-14 | L |
| P1-D | C | Configuration validation, channel IDs, capabilities, retry semantics, publication outcomes (SJ-B-01…05) | P1-B, P1-C, P1-E (fake server) | D-04, D-19, D-21, D-23; D-02 for the SolidEngine rows | M |
| P1-E | C | Protocol hardening (SJ-P-01, SJ-P-02, SJ-P-04 task resolution; SJ-P-03 regression only) | P0-A | D-08; D-02 for the frame limit | M |
| P1-F | C | Hybrid routing, warm IPC, Active Job and Rails (SJ-G-02, SJ-G-03, Rails part of SJ-G-04, warm part of SJ-P-04) | P0-E | D-08, D-10, D-20, D-22 | L |
| P1-G | C | Observability (SJ-O-01…04) | P1-B | D-07, D-11 | M |
| Gate D | D | 09 matrix, fault campaign, A/B benchmark, `QUALIFICATION-REPORT.md` | all retained lots | D-02, D-03, D-10, D-17 | — |

Proposed execution order: P0-A → P0-B → P0-C → P0-D → P0-E → P0-F, then
P1-A → P1-C → P1-B → P1-E → P1-D → P1-F → P1-G, then Gate D.

```
P0-A ─┬─ P0-B ── P0-C ── P1-A
      ├─ P0-D ── P1-C ──┐
      ├─ P0-E ── P1-F   ├─ P1-D
      ├─ P1-B ──────────┤
      │     └─ P1-G     │
      ├─ P1-E ──────────┘
      └─ P0-F (CI; extended by every lot; SolidEngine jobs use the pinned v1.2.1 binary, D-02)
```

Approval checkpoints:
1. Before any lot that applies a behaviour change from §4, the change must be
   covered by an approved decision.
2. End of P0: Gate B summary (evidence per lot).
3. End of P1: Gate C summary.
4. Gate D: `QUALIFICATION-REPORT.md`, then the decision on commit, push and
   release.

---

## 2. Lots in detail

### P0-A — Test-suite integrity (N-03)

**Goal.** Every test in the repository actually runs, a hang becomes a
diagnosed failure, and later lots have a CLI subprocess harness.

**Changes (test-only).**
- `test/integration_test.rb`: move the six tests defined inside `ensure`
  clauses (lines 477, 519, 543, 581, 609 and 635) to class level, and close the
  `ensure` blocks of the tests at 443 and 477 properly (nesting closed at
  658-659 today).
- Move `AfterEffectCrashJob`, `AckWindowJob` and `AckWindowInterceptor`
  (nested at 24-60) to top level in a shared `test/support/integration_jobs.rb`.
  `test/support/crash_worker.rb:16` requires the same file instead of defining
  its own copy, so that the test process and the subprocess resolve the same
  class (root cause of the `crash_after_application_effect` failure, §2.2 of
  the audit).
- `test/solid_engine_reliability_test.rb:29`: guard the teardown (`@pids` may
  be nil when the test skips), so skips are no longer masked errors.
- `test/support/watchdog.rb`, loaded by `test_helper.rb`. If
  `SOLID_JOBS_TEST_WATCHDOG=<seconds>` is set, then on expiry it prints every
  thread backtrace, `Ractor.count` and the current test name, and calls
  `exit!(124)`. CI also wraps each job in a process-level `timeout`; local
  macOS runs use the `perl -e 'alarm N; exec @ARGV'` wrapper.
- `test/support/cli_process.rb`: spawns `exe/solid-jobs` with a throwaway
  Redis, waits for readiness (node key present), sends signals, waits with a
  deadline, SIGKILLs and cleans up on timeout, and returns exit status,
  stdout, stderr and timings.
- `test/test_inventory_test.rb`: every `def test_` found in `test/**/*_test.rb`
  (text scan) must be a runnable test method reported by Minitest. A nested
  definition then fails the suite. Dependency-free and Ruby-version-independent.
- The end-of-run summary prints the seed, Ruby, Redis and `SOLID_ENGINE_BIN`
  values and the list of skipped tests.

**Adjustments made during implementation** (Phase 2, recorded in
LOT-EVIDENCE.md):
- A1 no longer skips `two_recoverers`. The maintainer's rule "Do not skip
  failing tests" overrides the temporary skip planned here: the test stays
  enabled and fails visibly as the known failure N-02 until P0-C.
- The summary (`test/support/run_summary.rb`) also fails the run when a skip
  hides an error. Minitest reports a result by its first failure, so a skip
  followed by a teardown error counts as a plain skip (the A3 mechanism). It
  also prints the SHA-256 of `SOLID_ENGINE_BIN` and the number of Ractors
  still alive, which explains a later exit hang.
- The watchdog also kills the run's child processes before `exit!(124)`, and
  is re-armed after the last test to cover the `after_run` hooks. Being a
  Ruby thread, it cannot fire on a whole-VM deadlock or once Ruby terminates
  threads at exit; the process-level timeout covers those cases.
- A4 runs the blocking fixture (`test/support/watchdog_fixture.rb`, not
  collected by `rake test`) in a child process instead of behind an env flag.
  The fixture blocks on I/O: a single thread blocked on a queue is caught by
  Ruby's own deadlock detection, which real hangs (live Ractors, sockets)
  escape.
- End-of-run Ractor check (A4b), added after a full run on Ruby 3.3.12 hung
  at exit (LOT-EVIDENCE.md, P0-A). At exit Ruby first stops the main Ractor's
  threads, the watchdog included, then waits for every other Ractor without
  a deadline, so no in-process thread can see that hang. Each test now
  records whether it ends with more Ractors running than at its start (after
  a 1 s settle). When Ractors are still running 5 s after the last
  `after_run` hook, the live Ractors and the tests that left them are
  printed. With `SOLID_JOBS_TEST_WATCHDOG` set, the process then ends with
  exit 124 (`exit!` does not wait for Ractors); without it, the check only
  prints. A Ractor that only waits in `Ractor.receive` does not hang the exit
  (Ruby interrupts it; checked on the four Rubies), so the check reports a
  leaked Ractor, which can but does not always hang the exit. The summary is
  also flushed explicitly: the end of the report was lost in both observed
  hangs.
- A5 cannot start the CLI on HEAD (CLI-1). In P0-A the harness self-test
  covers output capture (`--version`) and the deadline (SIGKILL of the process
  group, grandchild included); start, readiness and TERM are covered by CLI-1
  in P0-D.

**Tests.**

| ID | Test | Expected on HEAD |
|---|---|---|
| A1 | The six un-nested tests run | 5 pass once the classes are fixed. `two_recoverers` fails (N-02) and stays enabled as a known failure until P0-C. |
| A2 | Inventory guard | red on HEAD (six nested definitions) |
| A3 | SolidEngine tests without a binary skip without `NoMethodError` | red on HEAD (7 masked errors) |
| A4 | Watchdog self-test: a fixture test that blocks on purpose, run in a child process, ends with exit 124 and a dump | new |
| A4b | Ractor-leak self-test: a fixture test that leaves a Ractor running, run in a child process with the watchdog, ends with exit 124 and names the Ractor and the test | new |
| A5 | CLI harness self-test: output capture and deadline kill; start, readiness and TERM in P0-D (CLI-1) | new |

**Acceptance.**
- `rake test` reports 136 runs (121 + 6 un-nested + 9 new) on Ruby 3.2, 3.3,
  3.4 and 4.0 with 0 errors and exactly one failure, `two_recoverers` (N-02),
  until P0-C.
- The skip list contains only SolidEngine tests (without `SOLID_ENGINE_BIN`).
- A stop/exit hang (audit §2.2, §2.6) ends as a diagnosed failure (exit 124
  naming the test and the leaked Ractor), not as a silent CI timeout. Until
  P1-C fixes SJ-C-04, this can happen intermittently on Ruby 3.3 and 3.4; it
  is reported, never skipped.

### P0-B — Atomic promotion of due jobs (SJ-R-01)

**Goal.** A due job leaves PLANNED or RETRIES only by an atomic transition to
READY (or to quarantine), and a lost reply never loses or duplicates it
(INV-01, INV-05, INV-09; QF01, QF02; SJ-R-T01…T06).

**Strategy.**
1. `Timer#enqueue_due` reads due members without removing them:
   `ZRANGE <set> -inf <now> BYSCORE LIMIT <offset> <batch>`. Redis ≥ 6.2 is
   already required by the current `POP_DUE` (`timer.rb:9`).
2. For each member, in score order:
   - **Parse.** Invalid JSON, a non-Hash value, or a missing or invalid `task`
     or `arguments` sends the exact bytes to quarantine (D-06) through a small
     conditional script. The script checks that the exact member is still in
     its set with a due score, then writes `solid_jobs:quarantine:raw`
     (quarantine ID → exact bytes) and `solid_jobs:quarantine:meta`
     (quarantine ID → source key, reason, time, and the job ID and channel
     when they can be read), then `ZREM`s the member. The quarantine ID is
     random and generated before the call. A replay that finds the member gone
     and its quarantine ID present returns 1. The timer goes on with the next
     member.
   - **Normalise, without interceptors (D-05).** This reuses the existing
     steps of `Publisher#normalize`: `default_task_options` merge, `task` and
     `channel` strings, `id ||= uuid`, `created_ms ||=`. `run_at` is not
     present in stored members (`publisher.rb:126`). Argument validation is
     kept; an invalid payload is quarantined. `queued_ms` and a fresh
     `_solid_jobs_publication` value are set as in `persist_ready`
     (`publisher.rb:173-174`).
   - **Routing check (D-19).** A channel is promoted locally when its backend
     is a Redis adapter without `url:`, or with a `url:` that names the same
     server and database as the primary configuration
     (`SolidRedis::Config#server_url`); HEAD moved such jobs through a derived
     pool to the same keys, so they keep being promoted. Otherwise the member
     stays in place and `job.promotion_blocked` is emitted with the job ID,
     the channel, the target backend and the source set, at most once per job
     per minute, and a warning is logged at most once per minute per set. The
     read offset is incremented, so held members never starve later due jobs.
     At most 1,000 members are skipped per set and tick (held, or failed with
     a command error); the next tick resumes after the last one skipped, so a
     large held backlog neither starves later jobs nor makes each tick
     unbounded. A due member inserted before the resume point waits until the
     scan reaches the end of the set and restarts from the beginning.
   - **Visibility of held jobs (D-19 amendment).** A read-only
     `SolidJobs::HeldTasks` catalog (`each`, `size`, bounded by `limit:`)
     lists the due members of PLANNED and RETRIES whose channel routes away
     from their Redis backend, with ID, channel, target backend and due time.
     It is computed on read from the current routing, so no new key is
     written. `Counters#held` returns the same count.
   - **`PROMOTE` script.** KEYS: source set, channel list, `CHANNELS` set,
     barrier key. ARGV: raw member, new payload, owner token, barrier TTL,
     channel name, due cutoff (the `now` used for the read).
     1. Check the type of every key before any write (Lua has no rollback). A
        wrong type returns an explicit error and nothing is written. Redis
        refuses a memory-growing command under `maxmemory` only before a
        script's first write, so an out-of-memory condition cannot stop the
        script half-way either (checked on Redis 8.10; Redis 6.2 has the same
        rule).
     2. If the exact member is in the set with a score ≤ the cutoff: `ZREM`,
        `SET barrier owner PX`, `SADD CHANNELS`, `LPUSH` the channel, return 1.
        The score check (P0-C design review of 2026-12-23, issue 6) stops a
        late execution from removing an identical member that was re-added
        with a later score.
     3. Otherwise, if `GET barrier == owner`, this is a SolidRedis replay of the
        call that already succeeded, so return 1. Otherwise another timer or an
        operator removed the member, or it is no longer due, so return 0.
   - **Result 1.** Emit `job.enqueued` and `job.journaled`, the events that
     HEAD emits at promotion through `publish`, then release the barrier.
   - **Result 0.** No event.
   - **Connection error, outcome UNKNOWN.** No event, and a warning is logged.
     The member is either still in the source set (it is retried next tick with
     a new owner) or already in READY behind the barrier. The barrier release
     is retried at the next tick; the release is conditional on the owner, so
     it is idempotent. No blind re-publication.
   - **Command error for one member** (for example a destination key of the
     wrong type). Nothing is written; the error is logged at most once per
     minute and per key, the member is skipped for this tick, and the other
     members are still promoted.
3. `Timer#run` rescues each phase separately (`Recovery.call`, then
   `enqueue_due`). A connection error keeps HEAD's warning ("Redis scheduler
   poll failed, retrying"). An unexpected `StandardError` is logged at most
   once per minute per phase and error class, and never kills the scheduler.
   The next tick runs at the normal interval: no backoff, because a backoff
   caused by one phase (for example Recovery) would delay the promotion of
   due jobs. Recovery-specific fixes are in P0-C and P1-A, and degraded-state
   visibility is in P1-C and P1-G.
4. FIFO is kept: members are promoted in score order and `LPUSH`ed one by one,
   as today. Scripts stay bounded: one member per call, with a batch size
   limit on reads.
5. **Quarantine catalog (D-06 A).** `SolidJobs::QuarantinedTasks` lists the
   entries (`each`, `size`; ID, exact bytes, source, reason, time, job ID and
   channel when known), deletes one entry (`delete`), and requeues one with a
   corrected envelope (`requeue(envelope)`): the envelope is validated and
   published first, and the entry is deleted only after the publication
   returned. `Counters#quarantined` counts the entries, and
   `IntegrityCheck` reports them in an additive `quarantined` member and
   counts their job IDs as present (state `QUARANTINED`), not lost.
   `Report#ok?` is false while the quarantine holds entries: on HEAD a
   malformed member already made `ok?` false (`malformed_payloads`), so
   moving it to the quarantine must not turn the report green.
   The reason is a fixed code (`invalid_json`, `not_an_object`,
   `invalid_task`, `invalid_arguments`, `invalid_envelope`, `unencodable`);
   parser messages are not stored, because they can quote payload bytes.
   `HeldTask#requeue` is the explicit migration of a held job: it publishes
   the job through the current routing, without interceptors (D-05), then
   removes the exact member from its set. If the removal fails after the
   publication, the job exists twice (never zero times).

**Tests** (new `test/redis_promotion_test.rb`, real Redis):

| ID | Scenario (spec) | Oracle | On HEAD |
|---|---|---|---|
| B1 | malformed member (R01a, SJ-R-T04) | member quarantined byte for byte; not in PLANNED or READY; `job.quarantined` | DYN red |
| B2 | malformed member before a valid one (R01b) | valid job promoted; timer alive | DYN red |
| B3 | connection cut before the script runs (R01c, SJ-R-T03a) | job still in source; promoted at the next tick | DYN red |
| B4 | interceptor raising or suppressing (R01d, D-05) | promotion unaffected; interceptor not called | DYN red |
| B5 | one reply dropped after `PROMOTE` ran (RR3, QF02, SJ-R-T03b) | each ID exactly once in READY; events once; nothing lost | DYN red |
| B6 | two timers on 500 due jobs (SJ-R-T01) | each ID exactly once | GUARD |
| B7 | subprocess timer SIGKILLed after selection, before transfer (QF01, SJ-R-T02) | job still in source, then promoted by another timer | DYN red |
| B8 | barrier left by a killed promoter (SJ-R-T05) | not reservable while the barrier lives; reserved after expiry (`PEXPIRE` shortened) | GUARD |
| B9 | due job whose channel now routes to another backend, with a stub adapter (SJ-R-T06, QF13) | held in source; `job.promotion_blocked`; other due jobs still promoted; adapter never called | DYN red (HEAD migrates through `adapter.enqueue_many`) |
| B10 | destination key of the wrong type | nothing written; source intact; timer alive | DYN red |
| B11 | promotion order | READY order follows score order | GUARD |
| B12 | held due jobs (D-19): two due jobs rerouted to a stub backend, then the routing restored | `HeldTasks` lists both with channel and target backend; `Counters#held` = 2; after the routing is restored, both are promoted and the count returns to 0 | red (API absent on HEAD) |
| B13 | `Recovery.call` raises an unexpected error during a tick | the due job is still promoted in the same tick; the timer keeps running; the error is logged once | DYN red (HEAD's loop rescues only connection errors) |
| B14 | late execution of a `PROMOTE` call after the job was promoted and an identical member re-added with a later score (P0-C design review, issue 6) | the re-added member stays in PLANNED with its score; READY holds one copy | GUARD (HEAD's destructive `POP_DUE` checks the score when it runs) |
| B15 | quarantine catalog: list, delete, requeue with a corrected envelope; `IntegrityCheck` | entry listed with exact bytes and reason; requeue publishes the corrected job, then removes the entry; the quarantined job ID is reported `QUARANTINED`, not lost | red (API absent on HEAD) |

B3, B7 and B14 pause at the transfer step through a test-side `prepend` on
the singleton class of one timer instance (after the fix, `Timer#promote`; on
HEAD, the timer's `Publisher#persist_redis`, which runs after the destructive
`POP_DUE`). A process-wide `prepend` is avoided: methods defined from a test
block cannot be called from other Ractors. B7 runs the timer in a subprocess
(`test/support/promotion_worker.rb`) that sets a Redis marker key at the
seam, then sleeps; the test SIGKILLs it once the marker is set. B3 cuts the
proxy at the seam. B5 drops the reply of the transfer call with a new proxy
helper that matches one exact, case-sensitive argument: on HEAD, the PLANNED
key of the `POP_DUE` call; after the fix, the SHA of `PROMOTE`, preloaded with
`SCRIPT LOAD` so that the dropped reply is the script's own. No production
test hook is needed.

**Compatibility.**
- D-05: interceptors are not re-run at promotion.
- D-19: rerouted due jobs are held instead of migrated, and are visible through `HeldTasks` and `Counters#held` (additive API).
- New quarantine keys (D-06), catalog `QuarantinedTasks`, `Counters#quarantined`, and an additive `quarantined` member in `IntegrityCheck::Report`.
- New events `job.quarantined` and `job.promotion_blocked` (D-11).
- Promotion no longer goes through `Publisher#publish`, so Lab mode
  (`testing!(:capture)` or `:execute`) no longer applies to it. The scheduler
  Ractor always ran with Lab disabled (Lab mode is Ractor-local), so only a
  direct `Timer#enqueue_due` call in a Lab-enabled Ractor sees the change: the
  job is now moved to READY in Redis instead of being captured.
- Rolling deploys: a 0.6.0 timer (destructive `POP_DUE`) and a 0.6.1 timer can
  coexist. If the old one wins, the new one gets 0 and emits nothing; the old
  node keeps its 0.6.0 risks until upgraded.

**Documentation.**
- `docs/reliability.md` (scheduler section and line 55).
- README: how to find and release held due jobs after a backend migration (D-19).
- CHANGELOG "Behavior changes" (D-05, D-19, quarantine).

**Acceptance.** B1–B15 green, with B6, B8, B11 and B14 also green before the
fix. IntegrityCheck reports no loss or duplicate after each scenario, and §0
rule 3 holds.

### P0-C — Redis replay safety (SJ-R-05, formerly N-01)

**Goal.** No SolidJobs Redis mutation is harmed when SolidRedis re-sends it
after a lost reply (`../solid-redis/lib/solid_redis/client.rb:92-110`), or
when Redis executes a command later than expected, without changing SolidRedis
or user configuration (D-01). The same scripts are hardened against malformed
data (C02, C03, R04a) and stop altering legacy payloads (N-02), so that each
script is rewritten only once. Every guarantee is stated per mutation in the
replay-safety specification below, and exactly-once execution is never
claimed.

**Strategy.**
- **`RESERVE`** (`claim.rb:10-35`):
  1. Check key types before any write.
  2. **Replay and late-execution check (adoption).** If `claims[executor]`
     exists and the executor's claimed list holds the job named by that
     claim's `task_id`, return that job and its metadata **without writing**,
     whatever the token. The same token means a replay of this call
     (the token is generated before the call, `claim.rb:317`, and re-sent
     unchanged). Another token means a claim left by an earlier call whose
     outcome was unknown, or a late execution; the executor adopts it instead
     of detaching it. Metadata whose job is not in the claimed list is stale:
     it is deleted, and the reservation proceeds. The scan is bounded: one
     claim per executor. Nothing is popped.
  3. Read `LINDEX <channel> -1`, the element `RPOP` would take, and decode it
     under `pcall`. Malformed JSON, a non-table value or a missing or invalid
     `id` is moved to quarantine by `RPOP` + `HSET` in the same script (C02,
     C03).
  4. Barrier check without popping: if the barrier exists, return nil and
     write nothing. HEAD pops and pushes back (`claim.rb:17-19`). For a legacy
     payload without the publication field, the barrier key is derived from
     `redis.sha1hex(payload)` (D-18 option A), so recovered legacy payloads
     keep the event ordering.
  5. Then the current `RPOP` / `LPUSH claimed` / `HINCRBY` / `HSET` sequence,
     unchanged.
- **Publication** (`publisher.rb:119-185`, ready and planned envelopes):
  - Each publication call (`publish`, `publish_many`,
    `Backends::Redis#enqueue_many`) becomes one fenced `PUBLISH` script per
    chunk of at most 500 envelopes, sent with `EVALSHA` (`EVAL` on
    `NOSCRIPT`) in a single round trip, as the pipeline is today.
  - The script writes the chunk's mutation record and all its effects
    atomically: `SADD CHANNELS`, the planned `ZADD`s, one visibility barrier
    per ready payload (`SET … PX`, as today) and the `LPUSH`es.
  - If the mutation record already exists, the script writes nothing and
    returns DUPLICATE.
  - The planned `ZADD` moves into the script, because a replay after the
    timer promoted the member re-adds it and duplicates the job (N-06).
  - The visibility barrier is still released after the reply, as today; the
    mutation record is never released early (N-07).
  - `Backends::Redis#enqueue_many` uses the same path.
- **Settlement replays** (`ACK`, `REQUEUE`): when the claim metadata is absent,
  the outcome is classified UNKNOWN instead of being reported as a stale
  rejection. There is no `job.acknowledged` event, no "fencing rejected stale
  completion" warning (`engine.rb:107-111`), and a diagnostic event is
  emitted (D-11). A token mismatch on existing metadata stays STALE. The
  scripts make no extra write (D-01 option A; tombstones are the A+
  alternative).
- **Unreliable requeue** (`claim.rb:146`, plain `RPUSH` when `reliable_fetch`
  is false): one fenced script that writes the call's mutation record and
  pushes only if the record was new, so neither a replay nor a late execution
  can duplicate the job.
- **`RESTORE_ONE`** (`recovery.rb:9-29`):
  - Ruby first reads `LINDEX <claimed> -1`. The script restores only if the
    tail still equals those bytes; otherwise, `GET barrier == owner` detects
    the replay of our own successful call. A replay therefore never restores
    a second job, and the first job's barrier is released at once instead of
    after 30 s.
  - The payload is moved **as raw bytes**, with no `cjson` decode or re-encode
    (N-02, D-18). It is decoded only under `pcall`, to read `channel` and the
    publication field; a malformed entry goes to quarantine (R04a).
- `POP_READY` (`reliable_fetch = false`, `claim.rb:36-48`) is at-most-once by
  design: a lost reply loses the popped job, with or without a replay (the
  replay pops and processes the next job). This is documented and covered by
  a characterisation test; it is not changed. It does receive the same
  `pcall` decoding and quarantine as `RESERVE`, because today a malformed
  payload is popped and then destroyed by the script error
  (`claim.rb:37-41`).

**Replay-safety specification (SJ-R-05).**

*Failure model.* Redis may execute one mutation call zero, one or several
times, at any time after its first send and in any order:
- **replay**: SolidRedis re-sends the same bytes after a connection error,
  including a read timeout, up to `reconnect_attempts` times (default 1);
- **late execution**: a command sent on a connection that the client then
  abandoned can still run later (buffered input of a stalled server, delayed
  TCP delivery). It exists without any replay, and its delay is unbounded on
  HEAD (N-07).

The call returns to SolidJobs either the reply of one of these executions or
a `SolidRedis::ConnectionError`.

*Two protection families.*
1. **Guarded mutations.** The script checks a precondition that its own first
   execution destroys: claim token present, exact member still in its set, or
   expected tail bytes. Any later execution of the same call, however late,
   writes nothing. No TTL is involved.
2. **Fenced mutations.** Used where no such precondition exists (publication,
   unreliable requeue). The call carries a mutation record and a deadline:
   - mutation identifier `m`: 128-bit random, generated before the first
     send, identical in every execution of the call;
   - record `solid_jobs:mutation:<m>`, written with `SET … NX PX T` by the
     same script as the effects, so that record and effects are applied
     together or not at all, including across a replica promotion (effects
     replication);
   - deadline `D` on the Redis server clock: the estimated server time at the
     first send, plus W. The script reads `TIME` before any write, and an
     execution after `D` writes nothing;
   - clock estimation: per thread and per Redis server, the client keeps an
     offset sampled with `TIME` (midpoint of the round trip) and refreshes it
     from the server time returned by every fenced script. Samples whose
     round trip exceeds 1 s are ignored, which bounds the sampling error to
     0.5 s. Between samples the offset advances with the client's monotonic
     clock, and a sample older than 60 s is renewed before use. The client's
     wall clock is not used, so client clock skew and clock steps have no
     effect;
   - parameters: W = 10 s, T = 30 s, E = 5 s (bound on the estimation error),
     with the invariant W + E < T. Tests shorten them through an internal
     setting; they are not user configuration in 0.6.1.

*Fenced outcomes.* Every fenced script returns its status and the server
time.

| Script status | Condition | Outcome reported |
|---|---|---|
| APPLIED | this execution wrote the record and the effects | CONFIRMED |
| DUPLICATE | record present: an earlier execution of the call applied | CONFIRMED |
| EXPIRED, record present | after `D`; an earlier execution applied | CONFIRMED |
| EXPIRED, record absent, server time < `D` + (T − W − E) | after `D`. No execution applied: an applied one would have left a record that cannot have expired yet. None can apply later: every later execution is also after `D`. | NOT_APPLIED (final) |
| EXPIRED, record absent, later | the record could have expired | UNKNOWN |
| no reply | `SolidRedis::ConnectionError` after SolidRedis' attempts | UNKNOWN |

**Guarantee for one fenced call.** Its effects are applied at most once, and
only by an execution that starts no later than `D`. Once the server clock
passes `D`, the outcome is final.

NOT_APPLIED and UNKNOWN are never retried automatically in 0.6.1:
- Publication raises `SolidJobs::PublicationUnknownError`. It is a subclass
  of `SolidRedis::ConnectionError`, so existing `rescue` clauses keep
  working, and it carries the outcome, the job IDs, `m` and `D`.
- `job.publish_unknown` is emitted per job (D-11).
- A caller that publishes again creates a new mutation. Redis has no job-ID
  deduplication, so after an UNKNOWN outcome the caller accepts a possible
  duplicate.

*Per-mutation specification.*

| Mutation | Identifier | Atomicity of mutation and record | Record and retention | Past the deduplication window | Unknown outcome |
|---|---|---|---|---|---|
| Publication, ready and planned (`PUBLISH`, per chunk) | `m` per chunk; per-job publication ID for the visibility barrier (unchanged) | one script: fence, record, `SADD`, `ZADD`s, barriers, `LPUSH`es | `mutation:<m>` with T = 30 s, never released early; the visibility barrier is released after the reply, as today | fence: no write after `D`; outcome per the table above | `PublicationUnknownError` (`:unknown` or `:not_applied`) and `job.publish_unknown`; no automatic retry |
| `RESERVE` | claim token (existing) | one script | claim metadata `claims[executor]`, kept until the claim is settled or Recovery reclaims it | no window: an execution that finds the executor's claim returns it without writing; one that runs after the claim was settled reserves a job that the executor's next `RESERVE` adopts | `connection_failed!` (existing), then adoption at the next `Claim#next`; the job stays at-least-once |
| `ACK`, reliable `REQUEUE` | claim token (existing) | one script (existing) | claim metadata, deleted by the settlement itself | no window: the token guard makes a later execution write nothing | absent metadata: UNKNOWN (no `job.acknowledged`, no stale warning, `job.settlement_unknown`); token mismatch: STALE; no reply: as HEAD (adoption, so the job may run again) |
| Unreliable requeue (`reliable_fetch = false`) | `m` per call | one script: fence, record, `RPUSH` | `mutation:<m>` with T = 30 s | fence, same outcomes | NOT_APPLIED or UNKNOWN: the job may be lost, because `reliable_fetch = false` is at-most-once; error log and `job.settlement_unknown` |
| `POP_READY` (`reliable_fetch = false`) | none | — | — | — | at-most-once by design: a lost reply loses the popped job, with or without a replay; documented and characterised (C-6) |
| `PROMOTE` (P0-B) | owner token and fresh publication ID | one script | guard: `ZREM` of the exact member; barrier owner, for classification only, kept until the timer releases it or 30 s | no window for the job: a later execution writes nothing. Once the barrier is gone it is classified "not ours", so that promotion's events are missing while the job is in READY once. | the member is still in its set (promoted at a later tick) or in READY behind its barrier (reservable within 30 s); no events |
| `RESTORE_ONE` | owner token and expected tail bytes | one script | guard: expected bytes; barrier owner for classification | no window: a later execution writes nothing | retried by the next Recovery pass; the guard prevents a second restoration |
| `REGISTER` (orphan re-registration) | claim token | one script | claim metadata | a late execution can recreate stale metadata; `RESERVE` deletes metadata whose job is absent | the attempt count may be one too high (telemetry only) |

P1 mutations (`FAIL_COMMIT`, conditional Catalog requeue, heartbeat counters,
control `LPUSH`) follow the guarded family; see the replay-safety inventory.

*Proof of the NOT_APPLIED row.*
- The first send happens at real server time `s`, and `D` was computed from
  an estimate of `s` within E, so `s ≥ D − W − E`.
- An execution that applied did so at a time `t_a` with `s ≤ t_a ≤ D`. Its
  record lives until `t_a + T ≥ D + (T − W − E)`.
- So a script that runs before `D + (T − W − E)` and finds no record proves
  that no execution applied.
- With W = 10 s, T = 30 s and E = 5 s, this proof holds for 15 s after `D`.

*Assumptions.* They are documented in `docs/reliability.md` and checked where
possible:
- Redis ≥ 6.2, already required by `POP_DUE` (`timer.rb:9`,
  `ZRANGE … BYSCORE`). Scripts replicate their effects, which is the default
  since Redis 5 and the only mode since Redis 7; `TIME` before writes needs
  it.
- No eviction of SolidJobs keys: `maxmemory-policy noeviction`, or no
  `maxmemory`. An evicted record or claim voids the guarantee. SolidJobs
  reads the policy once per Redis configuration and warns when keys can be
  evicted. When `CONFIG GET` is refused (managed Redis), it logs once, at
  info level, that the policy could not be verified.
- The Redis server clock is disciplined (NTP slewing). E covers the sampling
  error (≤ 0.5 s) plus any backward step of the server clock between a sample
  and its use (at most 60 s), so a backward step must stay under 4.5 s. A
  larger backward step voids the NOT_APPLIED proof. A forward step is safe;
  it only produces early EXPIRED outcomes until the next sample.
- Writes acknowledged by a primary and lost by an asynchronous failover are a
  Redis durability limit; the record and the effects are lost together.
- Identifiers are 128-bit random values.

*Advisory check (C-14).* SolidJobs warns once per Redis configuration when
the configured worst-case replay delay (timeouts, handshake, Sentinel
resolution, `reconnect_attempts`) exceeds W. The warning says that ambiguous
publications will then end NOT_APPLIED or UNKNOWN instead of being confirmed.
It concerns availability only; safety does not depend on it.

*Cost.* Each publication chunk and each unreliable requeue adds one `TIME`
call and one short-lived key. A record costs roughly 100–150 bytes of Redis
memory for T = 30 s, so about 30–45 MB at 10,000 publication calls per
second; batching with `publish_many` divides this by the chunk size. Nothing
is added to `RESERVE`, `ACK` or the reliable `REQUEUE` on the hot path. Both
costs are measured in Q12 against D-17. If memory becomes a problem, records
can be grouped into per-second hashes; this is not planned for 0.6.1.

*Possible follow-up (not in 0.6.1).* A read-only resolution helper could wait
until the server clock passes `D`, then read the record to turn an UNKNOWN
outcome into CONFIRMED or NOT_APPLIED, without re-sending the mutation.

**Tests** (new `test/redis_replay_test.rb`, reusing `test/support/redis_fault_proxy.rb`):

| ID | Scenario | Oracle | On HEAD |
|---|---|---|---|
| C-1 | `RESERVE` reply dropped (RR1) | returned claim is the first job; claimed list length 1; no detached reservation | DYN red |
| C-2 | publish reply dropped (RR2) | no duplicate in READY; outcome CONFIRMED, no error raised | DYN red |
| C-3 | same through `publish_many` and `Backends::Redis#enqueue_many` | no duplicate | DYN red |
| C-4 | `ACK` reply dropped | classified UNKNOWN; no `job.acknowledged`; no stale warning; job not in claimed; no duplicate | DYN red (stale warning on HEAD) |
| C-5 | `REQUEUE` reply dropped, reliable path and unreliable `RPUSH` path | job exactly once in READY; reliable path classified UNKNOWN | DYN red (classification); STAT red (unreliable duplicate) |
| C-6 | `POP_READY` reply dropped (`reliable_fetch = false`) | documented at-most-once behaviour asserted; documentation states it | characterisation, green |
| C-7 | malformed READY payload (C02), through `RESERVE` and through `POP_READY` | quarantined byte for byte; next job reserved | DYN red (`RESERVE`); STAT red (`POP_READY`) |
| C-8 | READY payload without `id` (C03) | quarantined; no partial claim state | DYN red |
| C-9 | malformed claimed entry during Recovery (R04a) | quarantined; scheduler alive | DYN red |
| C-10 | legacy payload restored by Recovery (R04e, N-02) and `two_recoverers` (known failure since P0-A) | bytes identical; each job restored once | DYN red |
| C-11 | `RESTORE_ONE` reply dropped | no second restoration in the same call; first job reservable promptly | DYN red |
| C-12 | claimed key of the wrong type | `RESERVE` writes nothing; job stays in READY | DYN red |
| C-13 | mixed versions: 0.6.0 (subprocess from tag `v0.6.0`) and 0.6.1 on the same Redis publish, reserve, ack and recover across versions | no loss, no duplicate | new |
| C-14 | advisory check: default SolidRedis configuration, then `read_timeout: 20` | no warning with defaults; exactly one warning with the long timeout, stating the availability impact; configuration unchanged | new |
| C-15 | publication reply dropped; the proxy delays the replay past `D` (shortened W, T, E) | one copy in READY; outcome CONFIRMED (EXPIRED with record present); no error | DYN red (duplicate) |
| C-16 | first execution delayed past `D` by a 0.5 s busy script on another connection (W = 0.2 s) | `PublicationUnknownError`, `outcome: :not_applied`; READY, planned, `CHANNELS` and barriers unchanged; `job.publish_unknown` emitted | red by oracle (HEAD publishes late, raises nothing) |
| C-17 | same, with the execution delayed beyond `D + (T − W − E)` | `outcome: :unknown`; nothing written | red by oracle |
| C-18 | the proxy holds the first send and forwards it after the replay's reply and the barrier release (N-07); variant: forwarded after T, once the record has expired | one copy in READY in both variants; the late execution writes nothing | DYN red (duplicate) |
| C-19 | planned publication reply dropped; the timer promotes the job before the replay (N-06) | one copy across planned and READY | DYN red (duplicate) |
| C-20 | unreliable requeue: replay after `D`; execution delayed past `D` | first case: one copy, CONFIRMED. Second case: nothing written, error log, `job.settlement_unknown` with `outcome: :not_applied` | red by oracle |
| C-21 | client wall clock skewed by ±1 h through the clock seam | publications APPLIED; no false EXPIRED | new mechanism |
| C-22 | the proxy holds a `RESERVE` and forwards it after the replay's job was settled | the executor's next `Claim#next` adopts the late reservation; nothing detached in claimed; each job processed once | DYN red (detached claim) |
| C-23 | `maxmemory-policy allkeys-lru` with `maxmemory` set; `noeviction`; `CONFIG` renamed away | one warning; nothing; one info line | new |

**Compatibility.**
- Script semantics change, but keys and payload formats do not, apart from two additive key families: quarantine keys and short-lived mutation records (`solid_jobs:mutation:<m>`, 30 s). C-13 proves mixed-version operation.
- Publication keeps its return values. A publication whose outcome is NOT_APPLIED or UNKNOWN now raises `SolidJobs::PublicationUnknownError`. It is a subclass of `SolidRedis::ConnectionError`, the error raised on HEAD when the reply is lost, so existing `rescue` clauses keep working.
- Legacy payloads keep their exact bytes. Under D-18 option A, the barrier of a payload without the publication field is keyed by `redis.sha1hex(payload)`.
- The `two_recoverers` skip from P0-A is removed.

**Documentation.**
- `docs/reliability.md`: replay model and the per-mutation specification (SJ-R-05); handling of `PublicationUnknownError` (NOT_APPLIED can be published again safely; UNKNOWN may duplicate); UNKNOWN settlements; `reliable_fetch = false` limits; Redis assumptions (version, eviction, clock); quarantine.
- README reliability section.

**Acceptance.** C-1…C-23 green. The proxy campaign shows zero lost and zero
duplicated IDs for every mutation marked "fixed in P0-C" in the replay-safety
inventory (end of §2).

### P0-D — CLI control (SJ-C-01; CLI part of SJ-G-04)

**Goal.** `bundle exec solid-jobs --require ./config/environment` starts,
honours local and remote signals, drains, stops cleanly and exits with a
meaningful status, with Redis or with SolidEngine only.

**Strategy.**
- Add a public, additive `Conductor#next_control_signal`. It returns the next
  remote signal from the existing Redis control list, or nil.
  - In SolidEngine-only mode it returns nil and never contacts Redis (D-16).
  - It rescues connection errors: warning, rate limit and backoff, then nil.
  - The private `remote_signal` (`conductor.rb:406-408`) is kept for
    compatibility.
- `Console#run` (`console.rb:14-29`):
  - Apply `-e` (`RAILS_ENV`/`RACK_ENV`) **before** `load_configuration` and
    `load_application`. The other overrides (concurrency, channels, timeout)
    stay after the load, as today (`console.rb:81-86`).
  - Install the signal handlers before `start`; the handlers only write to
    the pipe.
  - `wait_for_shutdown` (`console.rb:99-108`) calls `next_control_signal`.
  - `server.stop` runs in `ensure` when the server was started.
  - Exit status: 0 for a clean requested stop; non-zero for a start failure, a
    stop failure or (after P1-C) abandoned units.
  - A second INT/TERM shortens the remaining grace period; it never re-enters
    `stop` from the handler.
  - Only local signals escalate. A repeated remote TSTP or TERM is ignored,
    because a replayed `LPUSH` (`catalog.rb:294`) can deliver the same request
    twice (replay-safety inventory).

**Tests** (new `test/cli_process_test.rb`, real subprocess through the P0-A harness):

| ID | Scenario | Oracle | On HEAD |
|---|---|---|---|
| CLI-1 | start; wait longer than two polling intervals; enqueue a 0.5 s job; TSTP; TERM | exit 0; job completed; node key and `NODES` membership removed | DYN red (`NoMethodError` on the private `remote_signal`, exit 1 after about 1.75 s) |
| CLI-1b | remote TSTP and TERM through the node's Redis control list | same oracle | DYN red |
| CLI-1c | double TERM during a drain; the same remote TERM delivered twice | no crash; bounded exit; status per the rule above; the duplicate remote TERM does not shorten the grace period | DYN red |
| CLI-2 | `-e production -r app.rb`, where `app.rb` records the environment at load | `RAILS_ENV` and `RACK_ENV` equal `production` at load time | DYN red (CLI-2) |
| CLI-3 | TERM while the application loads (FIFO) and while `start` is booting (heartbeat PING delayed by the fault proxy) | bounded exit; no node registered; no orphan unit | DYN red |
| CLI-4 | SolidEngine-only with an unreachable Redis URL, against the pinned SolidEngine `v1.2.1` binary (D-02; durability mode recorded in the evidence) | jobs processed; TSTP and TERM work; no Redis connection attempted | to be recorded on HEAD with the pinned binary (expected red: the same `NoMethodError` as CLI-1). Repeated against `4f4a151` in the second campaign |
| CLI-5 | Redis control outage (proxy cut) while running | warning and backoff; local TERM still stops the process within the bound | DYN red |

**Compatibility.**
- `-e` now affects application loading. This is the documented intent, but
  it is a behaviour change.
- Signals are trapped earlier; exit statuses are defined.

**Documentation.**
- README:97 and README:480 (the commands work again).
- CLI section: exit codes, SolidEngine-only control.

**Acceptance.**
- CLI-1, CLI-1b, CLI-1c, CLI-2, CLI-3, CLI-4 and CLI-5 are green. CLI-4 runs
  against the pinned binary; without `SOLID_ENGINE_BIN` it fails instead of
  skipping when `SOLID_ENGINE_REQUIRED=1`.

### P0-E — Packaging and installed-gem qualification (SJ-G-01, N-04)

**Goal.** The built gem contains everything the runtime needs and nothing it
should not ship, and it works when installed outside the checkout.

**Strategy.**
- `solid-jobs.gemspec:16` becomes an explicit allowlist (D-15):
  - `exe/*` and `lib/**/*.rb`;
  - `app/jobs/solid_jobs_generic_executor.rb` and `script/warm_worker.rb`;
  - `docs/reliability.md`, `README.md`, `CHANGELOG.md` and `LICENSE.txt`.

  The `docs/**/*.md` glob goes away, so untracked specs and audit files are
  never packaged.
- Add an executable `exe/solid-jobs-warm-worker` that runs the packaged
  warm-worker code (D-09). `script/warm_worker.rb` stays for checkouts.
- Remove any runtime reference to checkout-relative paths.
- Fix README:478, which tells gem users to run `script/warm_worker.rb` from the
  Rails root, where that file does not exist.

**Tests** (new `rake packaging` task, run in its own CI job; not part of `rake test` because it builds and installs a gem):

| ID | Scenario | Oracle | On HEAD |
|---|---|---|---|
| G01 | `gem build`; install with its runtime dependencies into an isolated `GEM_HOME` (dependencies as resolved by the bundle: built from the sibling path checkouts locally, rubygems.org versions in CI; the report records which); run from a temp directory under `env -i` (PATH, HOME, GEM_HOME and GEM_PATH only; no RUBYLIB, no `-I`) | `require "solid_jobs"`; `solid-jobs --help`; Active Job adapter loads; warm worker starts and executes a job end to end through a throwaway Redis and a minimal `Rails` stub | DYN red (G01: executor file missing) |
| G02 | the manifest equals the allowlist; a copy of the repository with an extra `docs/stray.md` does not package it; required files are present | exact file list | DYN red (N-04: 49 entries in the first audit build) |
| G03 | `$LOADED_FEATURES` in the installed run contains no checkout path | no path under the repository | GUARD (red if G01's false-positive protection fails) |

**Compatibility.**
- Gem contents change: additions, plus the removal of stray docs.
- New executable.

**Documentation.**
- README warm-pool section (installed-gem commands).
- CHANGELOG.

**Acceptance.**
- G01–G03 are green on 3.4.4 and 4.0.7.
- The Rails part of Q07 waits for P1-F and D-10.

### P0-F — CI and qualification jobs (09 §5)

**Goal.** CI runs what qualification needs, with separate jobs, explicit
skips and no false PASS.

**Changes.**

| Job | Content | Depends on |
|---|---|---|
| `unit-redis` | `rake test`, Linux, Ruby matrix per D-03 (3.2, 3.3, 3.4, 4.0), real `redis-server`, process timeout, watchdog, artifacts (logs, seed, versions, skip list) | P0-A |
| `stress` | `STRESS_JOBS=2000 rake stress` on 3.4 and 4.0 | — |
| `faults-redis` | new `rake faults`: P0-B, P0-C and P1-A fault suites with randomised seeds, short campaign on every PR (Q10) | P0-B, P0-C |
| `packaging` | `rake packaging` (Q07) | P0-E |
| `solid-engine` | pinned binary built from tag `v1.2.1` (`3d77b21`, D-02) with `cargo build --release --locked`, sha256 verified, cached by tag; `SOLID_ENGINE_BIN` set; new `SOLID_ENGINE_REQUIRED=1` turns a missing binary into a failure instead of a skip; matrix strict, balanced and memory (Q02–Q04, Q11). A second campaign against `4f4a151` is added once that revision is qualified | — |
| `solid-engine-only` | CLI-4 and the observability tests without Redis (Q06) | P0-D |
| `mixed` | mixed-backend suite (Q05) | P1-C, P1-D |
| `rails` | Active Job and warm-pool tests with `BUNDLE_GEMFILE=gemfiles/rails_<version>.gemfile` for Rails 7.2 (backward compatibility), 8.0 and 8.1 (supported) (D-10); Rails is never added to the gemspec | P1-F |
| `macos` | UNIX-socket protocol tests and warm IPC on macOS | P1-E, P1-F |

`release.yml` currently runs only `rake test` on Ruby 3.4 before publishing
(lines 23-31). It would depend on the mandatory jobs above. **Flagged change**:
releasing then requires a green qualification CI.

**Compatibility policy** (new `docs/compatibility.md`, D-03 and D-10):
- Supported: Ruby 3.2 to 4.0, Rails 8.0 and 8.1, Redis ≥ 6.2, SolidEngine
  `v1.2.1`, plus `4f4a151` after its own qualification.
- Rails 7.2: backward compatibility only. It is tested in CI, but the
  document states that it is not a production recommendation once it is out
  of upstream security support, and Ruby versions are flagged the same way.
  End-of-life dates are taken from the upstream maintenance policies when the
  file is written, with the date of the check.
- Legacy compatibility is documented separately in the same file:
  - payloads written by 0.6.0 and earlier stay readable and keep their bytes
    (D-18);
  - mixed 0.6.0 and 0.6.1 nodes during a rolling deploy (C-13), with the
    risks that remain on 0.6.0 nodes until they are upgraded;
  - behaviour changes from CHANGELOG "Behavior changes".

**Acceptance.**
- Every job runs green on a branch, or is reported BLOCKED with its reason.
- No job counts a skip as a pass.
- `docs/compatibility.md` matches the CI matrix.

### P1-A — Redis retry/discard, manual requeue, recovery liveness (SJ-R-02, SJ-R-03, SJ-R-04, C01)

**Strategy.**
- **Atomic failure settlement (SJ-R-02).**
  - `FailurePolicy` (`failure_policy.rb:8-46`) first computes its decision in
    Ruby: payload updates, `retry_decision`, `final_failure_callback`.
  - Callbacks are guarded:
    - a raising `retry_delay_callback` falls back to the default backoff, with
      a warning;
    - a raising `final_failure_callback` is logged, and the job is still
      archived.
  - Delay validation, never silent:
    - NaN or ±Infinity falls back to the default backoff, with a warning;
    - a negative delay means an immediate retry;
    - an extreme finite value is kept and documented.
  - A single `FAIL_COMMIT` script then applies the decision. It replaces the
    two-step `ZADD` and `complete` sequence (`engine.rb:66-72`):
    1. check key types;
    2. check that the claim token matches;
    3. `LREM` the claimed entry, which must return exactly 1;
    4. apply the decision: `ZADD RETRIES`, or `ZADD DISCARDED` with the
       existing trims (`failure_policy.rb:95-109`), or drop;
    5. `HDEL` claims and attempts, with the same side effects as `ACK` today
       (`claim.rb:56-70`).
  - Outcomes:
    - CONFIRMED: `job.retry_scheduled` or `job.dead` is emitted;
    - STALE: no write, no event;
    - UNKNOWN: no event and no callback replay.
  - `Backends::Redis#retry_job` (`backends/redis.rb:51-56`) uses the same
    script.
- **Conditional requeue (SJ-R-03).**
  - `StoredTask#requeue` (`catalog.rb:164-178`) becomes one script: `ZREM` or
    `LREM` of the exact member must return 1 before the `LPUSH` to READY, with
    a fresh publication barrier. If the removal returns 0, `GET barrier ==
    owner` recognises the replay of our own successful call, as in `PROMOTE`.
    Otherwise the job had already moved: nothing is pushed and `requeue`
    returns nil, as it already does today when an interceptor suppresses the
    job.
  - Interceptors are not re-run (D-05).
  - `requeue_all` (`catalog.rb:232`, `242`) works in bounded batches.
  - A requeue to a channel served by another backend is refused (00 §3: no
    implicit migration).
  - The public return value (the job ID) is unchanged.
- **Recovery liveness (SJ-R-04).**
  - **First beat before the first claim (R04c).** The heartbeat boot block
    (`conductor.rb:45-55`, which only PINGs today) performs the first
    `heartbeat.beat` before the `StartupBarrier` releases any Engine. If the
    start is aborted, it calls `heartbeat.cleanup` (`heartbeat.rb:106-114`), so
    an aborted start leaves no live-looking node.
  - **No false "dead" verdict (R04b, D-13).** In `alive?` (`recovery.rb:65-71`),
    the same-host PID shortcut applies only when the beat is older than 3 ×
    `Heartbeat::INTERVAL` (15 s).
  - **No erasure of a new live reservation (R04d).**
    - The unconditional `DEL key` and `DEL claims` (`recovery.rb:48-49`) are
      removed.
    - `RESTORE_ONE` deletes the claim metadata only when its `task_id`
      matches the restored job.
    - A final cleanup script deletes an executor's claim field only if its
      claimed list is empty.
- **C01.** `Claim#next` (`claim.rb:185`) returns nil after its pause when every
  channel is paused, instead of returning the Integer from `sleep`.

**Tests** (new `test/redis_failure_test.rb`, `test/catalog_requeue_test.rb`, `test/recovery_test.rb`):

| ID | Scenario | On HEAD |
|---|---|---|
| R02a | NaN delay from `retry_delay_callback` | DYN red (Engine dies, `ERR value is not a valid float`) |
| R02b | Infinity delay | DYN red (parked forever, score `inf`) |
| R02c | `max_failures = 0` and a raising final-failure callback | DYN red (Engine dies, claim kept) |
| R02d | subprocess killed between the retry write and the settlement, then Recovery (QF03) | DYN red (READY and RETRIES duplicate) |
| R02e | same seam through `Backends::Redis#retry_job` (direct adapter use) | STAT red (`backends/redis.rb:54-55`, two separate commands) |
| R02f | stale claim token on failure settlement | new: nothing written, no `retry_scheduled`/`dead` event |
| R03a | stale requeue after a timer promotion | DYN red (two copies in READY) |
| R03b | connection lost after the removal | DYN red (job lost) |
| R03c | `requeue_all` over 1000 entries in bounded batches | GUARD: each ID exactly once |
| R03d | requeue to a channel routed to another backend | STAT red (`catalog.rb:177` publishes through the routed path, `publisher.rb:106-116`); expected: refused, nothing moved |
| R04b | same host, absent PID, fresh beat | DYN red (live claim restored) |
| R04c | claim before the first beat (deterministic seam plus the startup-race loop) | DYN red |
| R04d | owner falsely judged dead re-reserves before cleanup | DYN red (job only in memory) |
| R04f | start aborted after the boot beat (failing startup callback) | new: node key and `NODES` membership removed; no claim made |
| C01 | all channels paused | DYN red (Engine `NoMethodError`) |
| QF04 | two concurrent recoverers on 3.2, 3.4 and 4.0 | GUARD for atomicity; bytes covered by C-10 |

**Compatibility.**
- D-13: a crashed node on the same host is recovered after about 15 s instead
  of at once.
- D-05 applies to requeue.
- Cross-backend requeue is refused.
- Non-finite delays fall back to the default backoff.

**Documentation.**
- `docs/reliability.md`: retry, requeue and recovery sections; liveness
  timing.

**Acceptance.** All rows green. IntegrityCheck shows no duplicate or loss
after every scenario.

### P1-B — SolidEngine settlement, leases and server errors (SJ-E-01…04)

**Strategy** (Ruby adapter and `backends/worker.rb` only; no protocol change):
- **Settlement outcomes.**
  - Internal outcome, one of CONFIRMED, STALE, REJECTED or UNKNOWN:
    - STALE and REJECTED come from the pinned server's error codes, mapped
      per operation (D-02);
    - UNKNOWN covers timeouts, connection loss and protocol errors after the
      request may have been sent.
  - `job.acknowledged`, `job.retry_scheduled`, `job.dead` and the processed
    counters are emitted only on CONFIRMED; the other outcomes get diagnostic
    events (D-11).
  - Public `ack`, `retry_job` and `fail_job` keep their return-or-raise
    contract.
- **Claim errors.**
  - Classified by code: `overloaded`, `shutting_down` and `internal` get a
    bounded backoff with jitter; `bad_request` and `payload_too_large` are
    configuration or data errors, never retried forever.
  - A claim is never replayed after an ambiguous failure: the possible
    reservation is left to the lease.
  - The worker thread never dies silently (W01, W02).
- **Keepalive.**
  - Monotonic deadlines; a margin derived from the granted lease; network
    timeouts shorter than the margin.
  - Bounded extension retries while the lease is still valid.
  - `job.lease_lost` or an UNCERTAIN diagnostic with job, reservation,
    backend and worker.
  - No extension after a confirmed settlement; `join` is bounded; the client
    mutex is never held while joining.
- **Retry decision (SJ-E-04, SJ-B-04, D-12).**
  - Ruby-side changes only, following 05 SJ-B-04: the historical Redis
    semantics are the reference.
    - **Aligned with the Redis reference** (flagged behaviour changes):
      - a raising `retry_delay_callback` or `final_failure_callback` no longer
        kills the worker (`worker.rb:93`, `100`);
      - an `:archive` decision no longer calls the final-failure callback, as
        in `failure_policy.rb:26`;
      - delays are validated before `nack`, with the same rules as P1-A.
    - **Kept as is, then declared and tested** (needs the wire protocol):
      - `claim.attempt` (`worker.rb:91`) stays the only counter available.
        It counts deliveries, including lease expiries, so it is not a
        business `failure_count`; the plan does not invent one.
      - `retry_within` is measured from `created_ms` (`worker.rb:109`), because
        the engine does not store a `first_failed_ms`.
      - `retry_channel` is ignored.
      - `:drop` leaves the job DEAD on the engine.
    - These divergences are documented in a tested table and announced by a
      one-time warning per task class when such an option is used on a
      SolidEngine channel.
  - Parity (failure counter, first-failure time, payload update on NACK) is a
    protocol evolution, proposed for 0.7.0 and not started without approval
    (03 SJ-E-04).

**Tests.**
- Binary-free, new `test/backend_worker_test.rb` with a scripted fake backend:
  W01–W06 (DYN red on HEAD). Also covered: stop during backoff, no hot spin,
  another channel progressing during an overload, and budget limits.
- With the pinned binary (D-02):
  - confirmed ACK; stale refusal; cut before ACK;
  - ACK applied with the reply lost (QF07, through a TCP proxy);
  - NACK and DEAD confirmed or unknown;
  - job longer than two leases (Q11); transient error before the margin, then
    resume; lasting partition;
  - stale token after reclaim (QF08); ACK concurrent with an extension;
  - server disappearance; clean stop under a blocked network; no thread or
    socket leak.

  Each test checks the engine state **and** the Ruby events.

**Compatibility.**
- Fewer events: false acknowledgements disappear.
- New diagnostic events.

**Documentation.**
- README:284 (acknowledgement wording).
- SolidEngine reliability section.

**Acceptance.**
- W01–W06 are green.
- The binary tests are green on strict, balanced and memory, or reported BLOCKED until D-02.

### P1-C — Conductor start, supervision, quiet and stop (SJ-C-02…05)

**Strategy.**
- **Transactional start (L1, QF12).**
  - Every backend adapter is built eagerly and PINGed **before** the startup
    barrier releases any unit.
  - Any failure aborts every created unit within a bound and reports the
    cause, with no new reservation after the failure.
  - A second `start` is refused while a unit from a previous start is still
    alive.
- **Supervision (D-14, fail-fast).**
  - An unexpected death of an Engine, a BackendWorker, the timer or the
    heartbeat is detected.
  - It emits `worker.degraded` and triggers a controlled stop of the whole
    conductor; the CLI exits non-zero.
  - `running?` becomes truthful. An additive `ready?` means "started and
    every backend usable".
- **Stop (L3, SJ-C-04).**
  - The listener wakes on job completion, so a 0.5 s in-flight job no longer
    costs the full `shutdown_timeout`.
  - A global deadline covers all units, applied in parallel rather than per
    unit with re-sends (`conductor.rb:382-404`).
  - Abandoned units are reported in the result of `stop` and logged; the CLI
    exits non-zero.
  - The heartbeat is always stopped, or reported as abandoned.
- **Ruby versions (SJ-C-05).**
  - The 3.4 multi-Ractor warning (`conductor.rb:35`) is also emitted in
    SolidEngine-only mode.
  - The intermittent 3.4.4 stop/exit hang is diagnosed with the P0-A
    watchdog (thread dump, then a native stack sample when available). If it
    is a Ruby runtime defect, it is documented, and the process exit stays
    guaranteed by the abandoned-unit handling.

**Tests** (new `test/conductor_lifecycle_test.rb`):

| Scenario | Source |
|---|---|
| Unknown endpoint; invalid group after a valid one | L1 (DYN red) |
| Boot delay; startup callback error; cancellation; start/stop/start | — |
| Engine death while channels are paused | supervision repro (DYN red) |
| Timer death; heartbeat death; thread and Ractor modes; failure budget | — |
| Stop latency with a 0.5 s job, which must track the job's remaining time | L3 (DYN red: 6.05 s on HEAD) |
| Stop with an idle server, a long job, a slow ACK, or an unreachable backend | QF15 |
| Double signal; quiet during a claim; mixed stop; repeated start/stop cycles | — |
| Abandoned unit reported, and second start refused | — |

**Compatibility.**
- `stop` reports abandonment.
- `running?` becomes truthful.
- The process exits when a unit dies (D-14).

**Documentation.**
- README lifecycle and supervision sections.
- Ruby support notes.

**Acceptance.**
- All rows green on 3.4.4 and 4.0.7, plus 3.2.2.
- The 3.4.4 hang is either diagnosed, or reported as an open runtime reservation with its exit guarantee.

### P1-D — Backend contract and routing (SJ-B-01…05)

**Goal.**
- Configurations that cannot be honoured are refused before anything is
  published or consumed.
- No job is executed from the wrong channel.
- Declared capabilities are true.
- Retry divergences and publication outcomes are explicit.

**Strategy.**
- **Configuration validation (SJ-B-01).**
  - One validator runs in `Conductor#start` (before `Recovery.call` and the
    barrier) and on the producer's first publication (result cached).
  - It checks:
    - the default backend and every referenced backend name exist;
    - adapter types are known and URLs parse;
    - weights, concurrency and worker counts are positive integers;
    - durations are finite and non-negative;
    - `execution_mode` values are known.
  - There is no implicit Redis fallback for a missing backend.
- **Named Redis (B01, D-04 A).**
  - On HEAD, only `config.redis_pool` is consumed (Engines, Timer, Recovery,
    Catalog). `Conductor#start` therefore refuses to serve a channel routed
    to another Redis instance, with an explicit error.
  - Publishing to a named Redis stays allowed: it is consumed by processes
    whose primary Redis is that instance. This topology is documented.
  - Real multi-Redis consumption is proposed for 0.7.0.
- **SolidEngine channel IDs (SJ-B-02, D-23 A).**
  - At boot, the declared channels and the explicit `channel_ids` of each
    SolidEngine instance must map to distinct IDs in 1..65535.
  - An undeclared channel (dynamic CRC32 ID, `solid_engine.rb:184`) is still
    accepted, unless its ID collides with a declared or explicit ID of the
    same instance; that publication is then refused with `InvalidJobError`.
  - No automatic remapping of queues that already hold jobs.
- **Claim mismatch (SJ-B-02, D-23 A).**
  - A claimed envelope whose `channel` differs from the channel requested
    is not executed.
  - It is settled with `fail_job`, so it stays inspectable in the engine's
    DEAD state; there is no nack loop and no attempt burn.
  - A `job.quarantined` event is emitted, with backend, channel IDs and job
    ID.
- **Capabilities (SJ-B-03).**
  - Remove `:deduplication` from `backends/redis.rb:10`; README:240 already
    says "no" for Redis.
  - Qualify the SolidEngine "yes" against the pinned server (D-02):
    deduplication window, behaviour after ACK and after a restart in
    `memory` mode. Reword README:240 to what is proven.
  - Conformance tests, positive and negative, for each capability in
    `base.rb:19-22`; unsupported operations raise `NotSupported`.
- **Retry semantics (SJ-B-04).**
  - A current/target table covering every 05 SJ-B-04 aspect, in
    `docs/reliability.md` and as tests (see P1-B).
  - For a job on a Redis channel, a `retry_channel` that resolves to another
    backend is refused at publication (`InvalidJobError`). Payloads already
    stored with such a channel are held at promotion (D-19). On SolidEngine
    channels, `retry_channel` stays ignored and declared (P1-B).
- **Publication outcomes (SJ-B-05, D-21 A).**
  - `SolidEngine#enqueue_many` (`solid_engine.rb:101-108`) collects a result
    for each envelope: accepted, duplicate, rejected or unknown, up to the
    failure point.
  - `job.enqueued` is emitted only for accepted envelopes.
  - On a mid-batch error, the original exception is re-raised with its class
    unchanged (existing `rescue` clauses keep working), carrying the
    per-envelope results through an additive accessor.
    `job.publish_unknown` is emitted for envelopes in doubt.
  - The public return value is unchanged in 0.6.1 (05: no return-type change
    in a patch without a decision).

**Tests** (new `test/backend_contract_test.rb`, `test/routing_test.rb`):

| ID | Scenario | On HEAD |
|---|---|---|
| D1 | named Redis with `url:` served by a conductor (B01) | DYN red (jobs written, never consumed) |
| D2 | unknown backend name, unknown adapter, invalid numbers | DYN red (lazy failure, L1) |
| D3 | `queue_332` and `queue_360` declared on one instance (P02); explicit IDs valid, invalid, duplicate; two instances isolated | DYN red |
| D4 | undeclared channel colliding with a declared one | red expected |
| D5 | claim whose envelope channel differs from the requested one | red expected (executed on HEAD) |
| D6 | capability conformance for both adapters (B03) | DYN red (`:deduplication`) |
| D7 | SJ-B-04 common and specific cases: job planned long before its first failure, crash recovered without business error, `max_failures` 0 and 1, delay callback, drop and archive, `retry_channel` to another backend, raising final callback, negative, NaN and extreme delays | mixed: red where a defect is confirmed (P01, W05, R02a/b), otherwise characterisation of the documented divergence |
| D8 | `enqueue_many` with a duplicate and with a mid-batch failure (P04) | DYN red |
| D9 | routing matrix: Redis only, SolidEngine only (no Redis connection), Redis + SolidEngine on distinct channels | GUARD with Redis; SolidEngine rows BLOCKED until D-02 |

D3–D5 and D8 use the P1-E fake server; D9 and the SolidEngine rows of D6–D7
need the pinned binary.

**Compatibility.**
- Boot refusals (D-04, D-23).
- `retry_channel` refusal.
- Capability list change.
- Fewer `job.enqueued` events for SolidEngine duplicates.

**Documentation.**
- README capability table (236-243) and switching-channel section (251-257).
- `docs/reliability.md` retry table.

**Acceptance.** D1–D8 green; D9 green, or BLOCKED for the SolidEngine rows
until D-02.

### P1-E — Binary protocol client hardening (SJ-P-01, SJ-P-02, SJ-P-04)

**Strategy** (`backends/solid_engine.rb` only; no wire change):
- **Frame validation (SJ-P-01).** `read_response` (252-269):
  - reads the whole fixed header, then validates magic, version, flags
    (ignored today, 254), request ID and opcode;
  - checks the body length against a maximum **before** reading, and
    validates the nested lengths (ERROR body 263-266, CLAIM, PUSH, GET_JOB,
    STATS).
  - Any framing error closes and discards the socket before the next
    request. `call` (219-236) closes today only on `EPIPE`, `ECONNRESET`,
    `EOFError` and `IOError`.
  - The maximum frame size comes from the pinned server's documented limit
    (D-02). If it is not documented, propose a bounded parameter whose
    default is compatible with valid payloads, never an arbitrary constant.
- **Global deadline (SJ-P-02).**
  - One `CLOCK_MONOTONIC` deadline per call covers mutex wait, connect, write
    and every read.
  - Implementation: `connect_timeout` for TCP, non-blocking UNIX connect,
    `write_nonblock` and `wait_readable` with the remaining time; no
    `Timeout.timeout`.
  - Claim `wait_ms` is added to the budget with a documented margin.
- **Argument validation.** Before `pack`: integer domains, UUIDs, channel
  IDs, priority, `max_attempts` and delays. Delays must be finite,
  non-negative and within the field (P01); out-of-range values raise
  `ArgumentError` instead of wrapping.
- **Trust boundary (SJ-P-04, D-08).**
  - Opt-in strict mode: `config.allowed_tasks` (an explicit registry) or
    `SolidJobs::Task` membership, checked **before** instantiation
    (`executor.rb:27`). Active Job stays functional.
  - Off by default in 0.6.1, with a documented migration.
  - `unix://` endpoints are checked before connecting (`connect`, 240):
    the path must be a socket, its owner is compared with the current user,
    and its parent directory must not be writable by others (06). A failed
    check warns by default and is refused in strict mode, so existing
    deployments keep working (D-08).
  - Exception messages that contain URLs are redacted (userinfo and
    password).
  - The README states that TCP transport is unauthenticated and
    unencrypted.

**Tests** (new `test/support/fake_solid_engine.rb`, a scripted TCP and UNIX
server; new `test/solid_engine_protocol_test.rb`):

| Scenario | Source | On HEAD |
|---|---|---|
| bad magic, version, flags, ID, opcode or CRC; oversized length | SJ-P-T01, P03 | DYN red (desync) |
| truncated bodies, inconsistent lengths, malformed ERROR, invalid JSON, empty reply | SJ-P-T02 | — |
| slow fragmented reply, blocked read and write, interrupted connection; total time ≤ budget + ε | SJ-P-T03, protocol_budget | DYN red (6.99 s for 1.0 s) |
| new request after a protocol error uses a fresh connection; no stale reply attributed | SJ-P-T04 | DYN red |
| deterministic fuzz of small frames and size boundaries (fixed seeds): no unbounded allocation, no hang | SJ-P-T05 | — |
| valid operations against the real server over TCP and UNIX; no mutation replay | SJ-P-T06 | BLOCKED until D-02; the replay part is GUARD (SJ-P-03 ALREADY_FIXED) |
| invalid arguments (P01), unknown or unauthorised target in strict mode, redacted diagnostics | SJ-P-T07 | DYN red (P01) |

**Compatibility.**
- Invalid delays and arguments raise instead of being silently wrapped.
- Strict mode is opt-in.

**Documentation.**
- README SolidEngine section: timeouts, frame limit, TCP trust, strict mode.

**Acceptance.**
- All fake-server tests green on 3.4.4, 4.0.7 and 3.2.2, plus macOS for
  UNIX sockets.
- SJ-P-T06 green, or BLOCKED until D-02.

### P1-F — Warm pool, hybrid routing and Rails (SJ-G-02…04)

**Strategy.**
- **Warm IPC (SJ-G-03).**
  - Client side, `app/jobs/solid_jobs_generic_executor.rb`:
    - `worker_count > 0` is validated (19-21, 24);
    - a total connect, write and read deadline replaces the first-byte-only
      wait;
    - a maximum line length replaces the unbounded `gets` (40);
    - the roundtrip event is emitted with the actual outcome (56-62);
    - a timeout after the request was sent is classified **indeterminate**
      (QF14): no ACK-like event, no automatic re-send.
  - Worker side, `script/warm_worker.rb` and the new executable:
    - socket in a private directory (D-22 A), created with a restrictive
      umask before `bind`, so the chmod race (19-20) disappears;
    - an existing socket is probed with a connect before any unlink (14);
    - per-connection deadline and maximum request size;
    - unknown targets are refused when strict mode is on (D-08);
    - error replies contain the class name and a filtered message
      (`rescue Exception` at 38-39).
  - Warm-worker supervision stays documented only: there is no hidden
    restart (07).
- **Hybrid routing (SJ-G-02, D-20 A).**
  - `WarmPoolRouting` (`task.rb:11-20`) carries the task channel and options
    (ID, retry options, scheduling) to the executor job, instead of dropping
    them.
  - Options that cannot be carried are refused explicitly.
  - Detection stays as today (default unchanged in 0.6.1). Paths that bypass
    it (`enqueue_many`, `enqueue_after`/`schedule_at`, `with_options`,
    Active Job) are documented and tested as such.
  - No fallback after an execution failure.
- **Rails (SJ-G-04, D-10).**
  - `gemfiles/rails_<version>.gemfile` for the versions Nicolas selects.
  - A minimal Rails application under `test/rails_app/`.
  - Tests: `perform_later`, `set(wait:)`/`enqueue_at`, `perform_all_later`,
    `provider_job_id`, serialisation, failure with and without Active Job
    `retry_on`, `queue_name`.
  - The interaction between Active Job retries and SolidJobs retries is
    documented. No silent policy change.

**Tests:**
- 07 SJ-G-03 list: missing path, worker down, busy socket, `worker_count` 0,
  oversized request or response, timeout, clean stop, response isolation,
  unregistered target in strict mode, effect then timeout (QF14).
- JSON edge cases: non-finite values, cyclic references, namespaced target.
- Mutable and shareable arguments; Lab capture and execute.

On HEAD, the `worker_count` 0, socket deletion and unbounded line cases are
STAT red and become DYN red tests. Rails tests are NEEDS_VALIDATION until
D-10.

**Compatibility.**
- D-20: warm jobs keep their channel; they used the executor default
  before.
- D-22: socket path change, needing a rolling-deploy note (old and new
  processes must agree on the directory).
- Strict mode is opt-in.

**Documentation.**
- README warm-pool section; Rails section with the supported versions.

**Acceptance.**
- All warm-pool tests green, from the checkout and from the installed gem
  (G01 extended).
- Rails matrix green for the D-10 versions.

### P1-G — Observability truthfulness (SJ-O-01…03, SJ-O-04 measurement)

**Strategy.**
- **Lab mode (O01, D-07 A).** Events emitted in Lab capture or execute carry
  an additive `mode` attribute (`:capture`, `:execute`), and production
  events carry `mode: :persisted`. Event names are unchanged.
- **Correlation (SJ-O-02).**
  - `worker_attributes` (`instrumentation.rb:53-57`) keeps `ractor_id` and
    `worker_id`.
  - It adds `worker_key` (`<backend>:<group>:<index>`, unique per
    conductor), `backend_name`, `backend_type` and `execution_mode`
    (thread or process modes are not called Ractors).
  - The attribute schema is documented and versioned; no job IDs are used
    as metric labels.
- **Counters (SJ-O-03).**
  - Engines and backend workers send stats deltas periodically, about once
    per heartbeat interval, instead of only in `ensure`
    (`engine.rb:88-89`).
  - The heartbeat applies them with a per-node, sequence-guarded script, so
    a replayed `INCRBY` (`heartbeat.rb:34-35`) is not double-counted.
  - Additive counters where they are measurable (acked, retry committed,
    dead committed, settlement unknown, stale); otherwise "unavailable".
  - Node health includes dead or abandoned units (P1-C).
  - Redis-only limits of Catalog and Observations are stated, and
    SolidEngine-only mode needs no Redis.
- **SJ-O-04.** Measurement of the null versus the active instrumenter on
  the hot path (`benchmark:hot_path`, N ≥ 6), reported against D-17. A
  regression beyond the threshold is reported, not optimised here.

**Tests:**
- Event order per job and reservation, with attributes present.
- Subscriber error and timeout isolation.
- ACK STALE and UNKNOWN, NACK UNKNOWN, confirmed retry.
- Duplicate publication; Lab capture (O01, DYN red).
- Two backend groups with the same index: no collision (STAT red).
- Counters visible during a long run (L2, DYN red), and not double-counted
  after a replayed beat.
- SolidEngine-only mode without Redis (BLOCKED until D-02).

**Compatibility.** Additive attributes and events only; counter cadence
changes (deltas arrive earlier).

**Documentation.** README "Observability and SolidTrace" section: event
contract, attributes, counter semantics.

**Acceptance.**
- Tests green.
- The SolidTrace-facing contract can tell a successful execution from a
  confirmed ACK (08 acceptance).

### Replay-safety inventory (SJ-R-05)

Every SolidJobs Redis mutation, with its behaviour when SolidRedis re-sends
it after a lost reply (formerly N-01) or when Redis executes it late (N-07),
and its treatment:

| Mutation (location) | Replay or late-execution effect on HEAD | Treatment | Lot |
|---|---|---|---|
| `POP_DUE` (`timer.rb:8-14`) | a second job is popped; the first is lost (RR3) | replaced by `PROMOTE` with owner check | P0-B |
| `RESERVE` (`claim.rb:10-35`) | a second job is reserved; the first is detached (RR1). A late execution after the claim was settled also detaches a job | adoption of the executor's existing claim, no write | P0-C |
| ready `LPUSH` (`publisher.rb:184`), `enqueue_many` | duplicate in READY (RR2). A late original after a successful replay and the barrier release also duplicates (N-07) | fenced `PUBLISH` script (mutation record + deadline) | P0-C |
| planned `ZADD` (`publisher.rb:127`) | none while the member is in PLANNED; a replay or late execution after the timer promoted it re-adds it, and the job runs twice (N-06) | inside the fenced `PUBLISH` script | P0-C |
| `SADD CHANNELS` | none (idempotent) | inside the fenced script | P0-C |
| barrier `SET PX` / `RELEASE` (`publication_barrier.rb:10-39`) | none (owner-conditional) | — | — |
| `ACK` / `REQUEUE` scripts (`claim.rb:56-85`) | second run finds no metadata, so a false "stale" | UNKNOWN classification (tombstones optional, D-01 A+) | P0-C |
| unreliable requeue `RPUSH` (`claim.rb:146`) | duplicate in READY | fenced script (mutation record + deadline) | P0-C |
| `POP_READY` (`claim.rb:36-48`) | a second job is popped; the first is lost | none: at-most-once by design; documented and tested (C-6) | P0-C |
| `REGISTER` (`claim.rb:49-55`, unreliable path) | the `attempt` attribute is inflated by one (telemetry only) | documented | — |
| `RESTORE_ONE` (`recovery.rb:9-29`) | a second job is restored; the first keeps its barrier for 30 s | expected-bytes + owner check | P0-C |
| Recovery `DEL` claimed/claims (`recovery.rb:48-49`) | none from the replay; the defect is R04d | removed | P1-A |
| retry/archive writes (`failure_policy.rb:29`, `95-110`; `backends/redis.rb:54`) | none alone (same bytes); defect is non-atomicity with `ACK` | `FAIL_COMMIT` (token + UNKNOWN) | P1-A |
| catalog `remove` + `publish` (`catalog.rb:164-178`) | duplicate (via the ready push) | conditional requeue script | P1-A |
| heartbeat `INCRBY` (`heartbeat.rb:34-35`) | counters double-counted | sequence-guarded script | P1-G |
| heartbeat `HSET`/`SADD`/`EXPIRE`/`DEL`, cleanup (`heartbeat.rb:33-50`, `106-114`) | none (same final state) | — | — |
| control `LPUSH` (`catalog.rb:294`) | signal delivered twice | remote signals handled idempotently | P0-D |
| control `RPOP` (`conductor.rb:406-408`) | one signal lost | documented; the operator re-sends; local signals unaffected | — |
| catalog `DEL`/`SADD`/`SREM`, stats reset (`catalog.rb:46`, `100`, `111`, `211`) | none (idempotent) | — | — |

Guarded mutations rely on 128-bit random tokens and need no time window.
Fenced mutations also rely on the deadline and record parameters and the
assumptions of the P0-C specification (Redis version, no eviction,
disciplined server clock). Past the window, a fenced mutation never writes,
and its outcome is reported as CONFIRMED, NOT_APPLIED or UNKNOWN. Limits are
in §6.

---

## 3. Decisions for Nicolas

Each decision lists the alternatives, their consequences and a
recommendation. The recommendations are consistent with one another and can
be approved as a set; any of them can be overridden individually. Lots wait
only for the decisions listed against them in §1.

### D-01 — Strategy for Redis replays (N-01)

SolidRedis re-sends a command after a connection error, including when the
first send was applied and only the reply was lost (`with_reconnect`,
`../solid-redis/lib/solid_redis/client.rb:92-110`; default
`reconnect_attempts: 1`, `config.rb:27`).

| Option | Description | Consequences |
|---|---|---|
| **A** | Make each SolidJobs mutation replay-safe and late-execution-safe: guards (owner tokens, expected bytes, claim adoption) where a precondition exists, a server-side fence (mutation record + deadline) for publication and the unreliable requeue, and an explicit outcome (CONFIRMED, NOT_APPLIED, UNKNOWN) for every residual ambiguity (P0-C specification). | No change to SolidRedis or user configuration; more Lua; one `TIME` call and one short-lived key per publication chunk; relies on random tokens and on the documented Redis assumptions. |
| A+ | A, plus short-lived settlement tombstones (`solid_jobs:settled:<token>`, PX ≈ 10 s), so that a replayed `ACK` is recognised as CONFIRMED instead of UNKNOWN. | One extra key and write per settlement; memory ≈ throughput × 10 s × ~100 B; tombstones must stay out of the claims hash (`integrity_check.rb:147-163` parses every field as JSON). |
| B | Force `reconnect_attempts: 0` on the SolidJobs pool. | Replays disappear, but every transient blip becomes an error in the caller, and a user setting is overridden. Late executions remain. Rejected. |
| B′ | Send SolidJobs mutations through SolidRedis' public `Pool#blocking_call`, which does not re-send after a read timeout (`with_reconnect` only wraps the connection). | Same availability loss as B: stale pooled connections after a Redis restart surface as errors. Its read timeout is `timeout + read_timeout`, and nil or 0 waits forever. Late executions remain. Rejected. |
| C | Per-command replay policy in SolidRedis (replay only idempotent commands). | Right long-term fix, but it changes SolidRedis, which is out of scope. To be proposed separately. Late executions remain, so the fence of option A is still needed. |

**Recommendation:** A in 0.6.1; A+ only if confirmed `job.acknowledged` events
after a replay are required; C proposed to SolidRedis separately.

### D-02 — SolidEngine revision used for qualification

`SOLID_ENGINE_BIN` is unset. `../solid-engine` is dirty and changed during the
audit (not by the audit). Tag `v1.2.1` is commit `3d77b21`.

| Option | Description | Consequences |
|---|---|---|
| **A** | Tag `v1.2.1` (`3d77b21`), built from a clean checkout with `cargo build --release --locked`; sha256 of the binary recorded. The harness fixes the server options: durability `strict`/`balanced`/`memory`, `data_dir`, `lease_ms`. | Reproducible; requires Rust in CI (cached by tag). |
| B | A new tag or release asset published by Nicolas, downloaded and verified by sha256. | Needed if 0.6.1 must target a revision other than `v1.2.1`. |
| C | The local working tree. | Not reproducible. Rejected (09 §1). |

Without a pin, Q02–Q04, Q06, Q11, SJ-P-T06 and every binary row stay
BLOCKED, and the qualification is incomplete. **Recommendation:** A, unless
Nicolas names another revision (B). Nicolas also confirms the revision's
documented maximum frame size and error codes (P1-B, P1-E).

### D-03 — Ruby support policy

| Option | Consequences |
|---|---|
| **A** — keep `required_ruby_version ">= 3.2"`; CI on 3.2, 3.3, 3.4 and 4.0 | More CI time; 3.3 is exercised only in CI (not installed locally). |
| B — raise to `>= 3.4` | Breaks 3.2 and 3.3 users in a patch release. |

**Recommendation:** A.

### D-04 — Named Redis backends (multi-Redis)

| Option | Consequences |
|---|---|
| **A** — `Conductor#start` refuses to serve a channel routed to a non-primary Redis; producers may still publish to it (consumed by processes whose primary Redis is that instance); topology documented | No silent unconsumed writes from a misconfigured worker; producer topology preserved. |
| B — also refuse at producers | Breaks the legitimate topology above. |
| C — real per-instance consumption (Engines, Timer, Recovery, Catalog, control) | Architecture change: 0.7.0. |

**Recommendation:** A now, C in 0.7.0.

### D-05 — Publish interceptors at promotion and requeue

HEAD re-runs publish interceptors when a due job is promoted
(`timer.rb:21-30` → `publish`) and when the Catalog requeues it
(`catalog.rb:177`); a raising or suppressing interceptor loses the job (R01d).

| Option | Consequences |
|---|---|
| **A** — do not re-run them (they ran at the original publication) | Interceptors that act at promotion time (tracing, enrichment) no longer see promoted jobs. Behaviour change, in the CHANGELOG. |
| B — keep re-running them, made safe: a raise leaves the job in place with a diagnostic; a suppression moves it to a defined destination (DISCARDED with a reason) | Preserves interceptor semantics; more complexity; a deterministically failing interceptor blocks the job forever. |

**Recommendation:** A; B is the compatibility alternative.

### D-06 — Malformed-payload quarantine

| Option | Consequences |
|---|---|
| **A** — HASHes `solid_jobs:quarantine:raw` (id → exact bytes) and `solid_jobs:quarantine:meta` (id → source, reason, time); `job.quarantined` event; Catalog listing, deletion and validated requeue | Nothing destroyed, inspectable; two new keys; unbounded if a producer floods malformed data, so documented, counted, and checked by IntegrityCheck. |
| B — leave the member in place and skip it | Re-parsed every tick; a malformed READY tail cannot be skipped without moving it (head-of-line blocking). |
| C — DISCARDED | Trimmed by retention and limit (later silent loss); the Catalog assumes JSON there. |

**Recommendation:** A.

### D-07 — Lab mode in events (O01)

| Option | Consequences |
|---|---|
| **A** — additive `mode` attribute (`:capture`, `:execute`, `:persisted`) | Compatible; subscribers can filter. |
| B — no events in Lab capture | Breaks users who test their event subscribers. |
| C — new event names for Lab | Duplicates the event contract. |

**Recommendation:** A.

### D-08 — Task allowlist (SJ-P-04, warm IPC)

| Option | Consequences |
|---|---|
| **A** — opt-in strict mode (`config.allowed_tasks` registry, or `SolidJobs::Task` membership), checked before instantiation; off by default in 0.6.1; migration documented. Strict mode also turns a failed `unix://` endpoint check into a refusal (P1-E). | Compatible; protection only for users who enable it. Not a sandbox. |
| B — on by default | Breaks plain classes and some Active Job setups in a patch release. |

**Recommendation:** A, and consider default-on in 0.7.0.

### D-09 — Warm-pool packaging layout

| Option | Consequences |
|---|---|
| **A** — ship `app/jobs/solid_jobs_generic_executor.rb` and `script/warm_worker.rb` in the gem, plus `exe/solid-jobs-warm-worker` | Minimal change; installed gems work. |
| B — move the code under `lib/` now | Cleaner, but changes load paths and Rails autoloading of `app/jobs` in a patch release. |

**Recommendation:** A; B in 0.7.0.

### D-10 — Supported Rails versions

Nicolas names the Rails versions that 0.6.1 supports. Each gets a separate
`gemfiles/rails_<version>.gemfile` in CI; Rails never becomes a runtime
dependency. Until then, the Rails part of SJ-G-04 and Q07 stays
NEEDS_VALIDATION. **Recommendation:** the Rails series that are still
maintained when 0.6.1 is released, checked at that time.

### D-11 — New event names

Proposed, all additive and following the existing `job.*` naming
(`instrumentation.rb`):
- `job.settlement_unknown`, `job.settlement_rejected`, `job.lease_lost`;
- `job.quarantined`, `job.promotion_blocked`, `job.publish_unknown`;
- `worker.degraded`, `backend.unavailable`.

`worker.restarted` (08) is not needed while D-14 is fail-fast. Existing names
and payloads are unchanged. **Recommendation:** approve the list as written.

### D-12 — Retry parity between Redis and SolidEngine

| Option | Consequences |
|---|---|
| **A** — Ruby-side alignment where possible, documented and tested divergences, one-time warnings (P1-B, P1-D) | No protocol change; divergences stay (delivery count versus failure count, `retry_within` base, `retry_channel`, `:drop`). |
| B — protocol extension now (failure counter, first-failure time, payload update on NACK) | Forbidden in this release (Rust protocol). |

**Recommendation:** A; B proposed for 0.7.0 with SolidEngine.

### D-13 — Recovery liveness

| Option | Consequences |
|---|---|
| A — status quo | A live claim is restored while its owner still runs (R04b). Rejected. |
| **B** — same-host dead-PID shortcut only when the last beat is older than 3 × `Heartbeat::INTERVAL` (15 s); first beat before the first claim | A crashed node on the same host is recovered after about 15 s instead of at once. |
| C — epoch fencing (node epoch in claims, bumped by recovery) | Larger change: 0.7.0. |

**Recommendation:** B now, C later.

### D-14 — Supervision policy

| Option | Consequences |
|---|---|
| **A** — fail-fast: an unexpected unit death stops the conductor, `worker.degraded` is emitted, the CLI exits non-zero, and the process supervisor restarts it | Simple, visible; a single bad job class can restart the process repeatedly (observable). |
| B — in-process restart of dead units | Hidden supervision (07 asks for a decision); crash loops and Ractor restart complexity. |
| C — keep running degraded | Silent capacity loss. |

**Recommendation:** A.

### D-15 — Gem file list

| Option | Consequences |
|---|---|
| **A** — static allowlist in the gemspec | Explicit and testable (G02); new files must be added deliberately. |
| B — `git ls-files` | Excludes untracked files automatically, but needs git at build time and still packages every tracked file unless filtered. |

**Recommendation:** A.

### D-16 — CLI control in SolidEngine-only mode

| Option | Consequences |
|---|---|
| **A** — local signals only; no Redis connection at all | Matches 05/07 (SolidEngine alone needs no Redis); no remote control without Redis. |
| B — optional Redis control channel when a URL is configured | Reintroduces a Redis dependency in SolidEngine-only mode. |

**Recommendation:** A.

### D-17 — Performance thresholds (Q12)

09 §6 proposes: no regression above 5 % of median throughput and 10 % of p99
in steady state, at least 6 repetitions, same machine and settings, HEAD
against the candidate. **Recommendation:** confirm these values. A breach is
reported with its cause and the reliability trade-off, never hidden.

### D-18 — Legacy payloads in Recovery (N-02)

| Option | Consequences |
|---|---|
| **A** — move raw bytes; for payloads without the publication field, a barrier keyed by `redis.sha1hex(payload)`, checked by `RESERVE` only for such payloads | Bytes preserved and event order kept; slightly more script logic. |
| A-simple — raw bytes, no barrier for legacy payloads | Bytes preserved; a recovered legacy job may be reserved before `job.recovered` is emitted (ordering only, no loss or duplicate). |
| B — keep re-encoding | Alters data (N-02). Rejected. |

**Recommendation:** A, or A-simple if less script logic is preferred.

### D-19 — Due jobs whose channel now routes to another backend (QF13)

| Option | Consequences |
|---|---|
| **A** — hold them in their source set, with read paging and a rate-limited `job.promotion_blocked`; Recovery keeps restoring claimed jobs to their source list, with a diagnostic; for jobs on Redis channels, a `retry_channel` to another backend is refused at publication | No silent transfer (09 QF13, README:253-257); held jobs wait for an operator (drain with the old routing, or an explicit migration). |
| B — migrate through the target adapter (HEAD) | Silent cross-backend transfer; the outcome of a failed migration is ambiguous. |
| C — quarantine them | Not malformed data; mixes two different problems. |

**Recommendation:** A.

### D-20 — Warm routing and task options (SJ-G-02)

| Option | Consequences |
|---|---|
| **A** — the executor job carries the task's channel and options | Options are honoured; **flag**: warm jobs move from the executor's default channel to their task's channel, so workers must serve those channels. |
| B — keep the executor channel, carry only retry and ID options | No routing change; the channel option stays ignored (documented). |
| C — refuse warm routing for tasks with a non-default channel or options | Explicit, but disables the warm pool for those tasks. |

**Recommendation:** A, with a CHANGELOG flag; B if no routing change is
acceptable in a patch release.

### D-21 — Per-envelope publication outcomes (SJ-B-05)

| Option | Consequences |
|---|---|
| **A** — internal outcomes (accepted, duplicate, rejected, unknown); events from them; results attached to the original exception on partial failure; return value unchanged | Compatible. |
| B — `enqueue_many` returns per-envelope results | Public API change: 0.7.0. |
| C — a new error class for partial failures | Breaks existing `rescue` clauses. |

**Recommendation:** A.

### D-22 — Warm-pool socket location (SJ-G-03)

| Option | Consequences |
|---|---|
| **A** — private directory (0700, owned by the user) under `$XDG_RUNTIME_DIR` or `Dir.tmpdir`, configurable | Removes squatting and the chmod race; **flag**: application and warm workers must be upgraded together (rolling-deploy note). |
| B — keep `/tmp`, fix the race (umask) and the deletion of active sockets | Path compatible; predictable path in a shared directory remains. |

**Recommendation:** A.

### D-23 — Undeclared SolidEngine channels and claim mismatches (SJ-B-02)

| Option | Consequences |
|---|---|
| **A** — keep dynamic CRC32 channels; refuse a publication whose ID collides with a declared or explicit ID of the same instance; a claim whose envelope channel differs from the requested one is not executed, but failed to the engine's DEAD state (inspectable) with `job.quarantined` | Compatible for non-colliding dynamic channels; collisions fail visibly. |
| B — refuse undeclared channels (strict registry) | Breaks dynamic channel users: 0.7.0. |
| Mismatch alternatives: nack with delay, or let the lease expire | Redelivery loops; nack also consumes attempts until DEAD anyway. |

**Recommendation:** A.

### Questions

- **Q-a.** N-01 (Redis replays) is a new requirement. Should it become
  SJ-R-05 in 02-REDIS-ATOMIC-TRANSITIONS, or stay N-01?
  **Answered:** SJ-R-05, P0.
- **Q-b.** Should C02, C03, R04a and N-02 move into P0-C? Recommended: they
  touch the same scripts, which would otherwise be rewritten twice.
  **Answered:** yes, grouped in P0-C.
- **Q-c.** Commits: one commit per approved lot (recommended), or one at the
  end? Should `docs/solid-jobs/` (the specs) and `docs/specs/` (audit, plan,
  report) be committed? They are excluded from the gem only after P0-E;
  before that, `gem build` packages them (N-04).
  **Answered:** one commit per lot and a separate documentation commit; no
  automatic push. No gem is built before P0-E, so committing the specs early
  has no effect on a release.
- **Q-d.** Which SolidTrace contact is correct: README:47
  (`nicolas.vandenbogaerde@gmail.com`) or README:565-566
  (`licensing@solidtrace.io`)? (N-05)
  **Answered:** `licensing@solidtrace.io`, if that address is operational.
  Whether it is operational cannot be checked from this repository, so
  Nicolas confirms it before the README is changed.

---

## 4. Compatibility flags

Each change below needs the listed decision (or this plan's approval) before
the corresponding lot applies it. Every one goes in the CHANGELOG under
**Behavior changes**.

| # | Change | Lot | Decision | Who is affected | Mitigation |
|---|---|---|---|---|---|
| 1 | Publish interceptors no longer re-run at promotion and Catalog requeue | P0-B, P1-A | D-05 | interceptors that act on promoted jobs | CHANGELOG; option B available |
| 2 | Malformed payloads are quarantined (new keys) instead of crashing the scheduler or being destroyed | P0-B, P0-C | D-06 | operators, tooling reading the keyspace | Catalog access; docs |
| 3 | Due jobs whose channel now routes elsewhere are held; on Redis channels, a `retry_channel` that resolves to another backend is refused at publication | P0-B, P1-D | D-19 | users switching a channel's backend with a backlog; tasks combining a Redis channel with a `retry_channel` on another backend | README "Switching a channel" |
| 4 | New Lua scripts; 0.6.0 and 0.6.1 nodes on one Redis | P0-B, P0-C, P1-A | D-01 | rolling deploys | C-13 proves coexistence; 0.6.0 nodes keep their known defects until upgraded |
| 5 | Ambiguous settlements are UNKNOWN: fewer `job.acknowledged`, `job.retry_scheduled` and `job.dead` events, no false stale warning | P0-C, P1-A, P1-B | D-01, D-11 | subscribers and dashboards counting these events | new diagnostic events |
| 6 | SolidEngine publication and claims: `job.enqueued` only for accepted envelopes; a mid-batch error keeps its class and carries per-envelope results; a claimed job from another channel is not executed and ends DEAD | P1-D | D-21, D-23 | subscribers counting `job.enqueued`; existing `rescue` clauses keep working | `job.publish_unknown`, `job.quarantined` |
| 7 | Same-host crash recovery waits about 15 s | P1-A | D-13 | operators | documented timing |
| 8 | Retry delays: NaN or ±Infinity falls back to the default backoff; a negative delay means an immediate retry on both backends; invalid SolidEngine delays and arguments raise `ArgumentError` instead of wrapping | P1-A, P1-B, P1-E | — | callbacks returning such values (on HEAD with Redis, NaN kills the Engine and Infinity parks the job forever; with SolidEngine, NaN or Infinity raise `FloatDomainError` and a negative delay wraps to a huge one) | warning on each fallback |
| 9 | Catalog requeue is conditional and batched; it returns nil when the job had already moved; cross-backend requeue is refused | P1-A | D-05, D-19 | admin scripts | job ID still returned on success |
| 10 | CLI: `-e` applied before loading the app; signals trapped before start; defined exit codes; duplicate remote signals ignored | P0-D | D-16 | deployment scripts relying on the old order or exit status | README CLI section |
| 11 | Boot refusals: named Redis served by a conductor, unknown backends, invalid numbers, channel ID collisions | P1-C, P1-D | D-04, D-23 | configurations that failed silently before | explicit error messages |
| 12 | `:deduplication` removed from the Redis capabilities | P1-D | — | callers of `supports?(:deduplication)` on Redis | README table already says "no" |
| 13 | `stop` reports abandoned units; `running?` truthful; `ready?` added; a second `start` is refused while a unit is alive; the process exits when a unit dies | P1-C | D-14 | process supervisors and health checks | restart policy documented |
| 14 | SolidEngine worker: guarded callbacks; `:archive` no longer calls the final-failure callback | P1-B | D-12 | tasks relying on that callback under SolidEngine | aligned with the Redis reference; documented |
| 15 | `unix://` SolidEngine endpoints checked before connecting (warning, refusal in strict mode); URLs redacted in error messages | P1-E | D-08 | deployments with a shared or foreign-owned socket | warning only unless strict mode is enabled |
| 16 | Gem contents: `app/` and `script/` added, stray docs no longer packaged, new executable | P0-E | D-09, D-15 | packagers | G02 manifest test |
| 17 | Warm routing keeps the task channel and options; private socket directory | P1-F | D-20, D-22 | warm-pool users | upgrade the application and warm workers together |
| 18 | New events and attributes (`mode`, `worker_key`, `backend_name`, `backend_type`, `execution_mode`) | P1-B, P1-D, P1-G | D-07, D-11 | subscribers with strict schemas | additive only |
| 19 | Counters reach Redis periodically instead of at Engine stop | P1-G | — | dashboards | documented cadence |
| 20 | Releases require green qualification CI jobs (Ruby 3.2 to 4.0, SolidEngine, packaging, Rails) | P0-F | D-02, D-03, D-10 | maintainers | `release.yml` documented |
| 21 | Redis publication: a lost reply whose outcome cannot be proven raises `SolidJobs::PublicationUnknownError` (outcome `:not_applied` or `:unknown`) instead of being silently re-sent; short-lived `solid_jobs:mutation:<m>` keys; `RESERVE` adopts an existing claim of the executor | P0-C | D-01 | callers of `publish`, `publish_many`, `perform_later` on Redis channels; operators inspecting the keyspace | subclass of `SolidRedis::ConnectionError` (existing `rescue` clauses keep working); `job.publish_unknown`; `docs/reliability.md` |
| 22 | `maxmemory-policy` check at boot (warning when SolidJobs keys can be evicted) | P0-C | D-01 | deployments with an evicting policy | warning only; documented assumption |
| 23 | Held due jobs listed by `HeldTasks` and `Counters#held` | P0-B | D-19 | operators migrating a channel to another backend | additive API |

---

## 5. Gate D: qualification mapping

Gate D runs after the retained lots, on the candidate commit, with the
pinned SolidEngine (D-02). Results follow 09 §7. A gate that is not run is
reported as BLOCKED or NOT RUN, and the overall verdict cannot then be PASS.

| Gate (09 §2) | Covered by | Runner / CI job | Prerequisites |
|---|---|---|---|
| Q01 Ruby 4.x + Redis | P0-A, P0-B, P0-C, P1-A, P1-C | `unit-redis`, `stress` | — |
| Q02 SolidEngine strict | P1-B, P1-D, P1-E (SJ-P-T06) | `solid-engine` (strict) | D-02 |
| Q03 SolidEngine balanced | same | `solid-engine` (balanced) | D-02 |
| Q04 SolidEngine memory | same, without restart-survival claims | `solid-engine` (memory) | D-02 |
| Q05 mixed backends | P1-C, P1-D | `mixed` | D-02 |
| Q06 SolidEngine-only, no Redis | CLI-4, P1-G | `solid-engine-only` | D-02 |
| Q07 installed gem | G01–G03, P1-F warm and Rails | `packaging`, `rails` | D-10 for Rails |
| Q08 Ruby versions | full suite | `unit-redis` matrix | D-03 |
| Q09 fake server / proxy | P1-E, W01–W06, D3–D5, D8 | `unit-redis` (binary-free) | — |
| Q10 Redis transition campaign | B-, C- and R0x fault suites | `faults-redis` (short on every PR, long run at Gate D) | — |
| Q11 long job + lease + stop | P1-B, P1-C | `solid-engine` | D-02 |
| Q12 A/B benchmark | `benchmark:hot_path`, stress throughput, SJ-O-04 | dedicated runs, N ≥ 6 | D-17 |

| Fault (09 §3) | Covered by |
|---|---|
| QF01 scheduler killed before promotion | B7 |
| QF02 promotion reply lost | B5 |
| QF03 retry/discard interrupted | R02d, R02e, R02f |
| QF04 two recoverers | `two_recoverers` (un-skipped), C-10, C-11, R04b–d |
| QF05 worker killed during execution | `job_reserved_by_killed_process_is_recovered`, `collective_process_crash_recovers_all_reserved_jobs` (un-nested), binary `worker_sigkill_mid_job_is_redelivered` |
| QF06 effect done, ACK missing | `crash_after_application_effect` (un-nested) |
| QF07 ACK applied, reply lost | `ack_executed_but_response_lost` (un-nested), C-4, P1-B binary proxy test |
| QF08 stale token after reclaim | R02f, R04b–d, P1-B binary stale token |
| QF09 keepalive loss | W06, P1-B binary partition tests |
| QF10 overloaded / shutting_down / internal | W01 |
| QF11 malformed frame, slow read | SJ-P-T01–T05 |
| QF12 crash while a second group starts | L1 |
| QF13 channel rerouted with a backlog | B9, D7 (`retry_channel`), D9 |
| QF14 warm IPC timeout after the effect | P1-F |
| QF15 stop with an unreachable backend | P1-C |

Historical tests (09 §4): `rake test`, `rake stress`, and targeted
`torture`, `startup_torture` and `soak` runs, with seeds and durations
recorded. Oracles: IntegrityCheck for Redis states (QF03, QF04); for
SolidEngine, engine state plus Ruby events, without claiming that
IntegrityCheck supports the engine. Confirmed job IDs are reported
separately from IDs whose publication is indeterminate (09 §3).

---

## 6. Risks

| Risk | Effect | Mitigation |
|---|---|---|
| Intermittent Ruby 3.4.4 stop/exit hang (1 of 6 runs) | CI timeouts; a process that cannot exit | watchdog diagnosis (P0-A), abandoned-unit reporting and bounded stop (P1-C); if it is a runtime defect, documented as a reservation |
| No SolidEngine pin | Q02–Q04, Q06, Q11 and binary rows BLOCKED | resolved by D-02: `v1.2.1` (`3d77b21`) built from a clean clone, sha256 recorded; the `4f4a151` campaign waits for that revision's own qualification |
| No local Linux or Rails | those results only from CI | CI jobs must run before Gate D; local runs labelled as such. Ruby 3.3.12 is now installed locally |
| Guarded mutations rely on 128-bit random tokens; fenced mutations (publication, unreliable requeue) also rely on the Redis assumptions of SJ-R-05 (no eviction, server clock not stepping back by 4.5 s or more, effects replication) | if an assumption is broken: a duplicate publication, or a NOT_APPLIED outcome that is wrong. When the replay or execution arrives after the deadline, the mutation is not applied and the caller gets NOT_APPLIED or UNKNOWN (an availability cost, not a duplicate) | fence and record in one script; C-15…C-23; `maxmemory-policy` check (C-23); advisory warning when the configured replay delay exceeds W (C-14); promotion, reservation, ACK, reliable requeue, failure settlement, Catalog requeue and restoration are guarded and never duplicate a job, whatever the delay |
| Publication errors after a lost reply (`PublicationUnknownError`) | callers that relied on SolidRedis' silent replay now get an error when the outcome cannot be proven | the error subclasses `SolidRedis::ConnectionError` (same `rescue` as HEAD); NOT_APPLIED is safe to publish again; documented in `docs/reliability.md` |
| Lua cost on the hot path (`RESERVE` adoption check, `TIME` and record per publication chunk) | throughput regression | bounded scripts, chunking, `EVALSHA`; measured in Q12 against D-17; any breach reported with its cause |
| Single Redis keyspace; multi-key scripts | Redis Cluster unsupported (unchanged) | documented |
| Mixed-version fleets during upgrade | 0.6.0 nodes keep their defects | C-13; upgrade notes recommend upgrading all nodes promptly |
| Dirty `../solid-engine` checkout | non-reproducible results | never used for qualification (D-02) |
| Large lots (P0-C, P1-A, P1-B) | harder review | red/green evidence per script or mechanism inside the lot; commit granularity per Q-c |
| Quarantine growth (D-06 A) | memory use if a producer keeps writing malformed payloads | `job.quarantined` events, a counter, IntegrityCheck reporting, Catalog deletion; documented |
| Timing-sensitive tests (startup race, stress) | flakiness | explicit seams, fixed seeds, bounded loops; reruns are reported, never hidden |
| Oversized frame header on Linux (4 GiB allocation, untested locally) | memory exhaustion | length checked before reading (P1-E); Linux CI job |

---

## 7. Out of scope for 0.6.1

- 10-PERFORMANCE-ROADMAP (SJ-F-01…04), until qualification and a separate
  approval.
- Any SolidEngine or wire-protocol change, including retry parity (D-12 B);
  any SolidRedis change (D-01 C); any dependency on SolidAI or SolidWorkflow.
- Multi-Redis consumption (D-04 C), epoch fencing (D-13 C), strict channel
  registry (D-23 B), new `enqueue_many` return type (D-21 B), move of the warm
  pool under `lib/` (D-09 B), default-on allowlist (D-08 B), per-task
  execution mode (07, proposed for 0.7/0.8), in-process unit restart (D-14 B).
- Redis Cluster support.
- Exactly-once execution, which is never claimed. Delivery stays
  at-least-once, and business effects need idempotent jobs.
- Power-loss testing and restart survival in SolidEngine `memory` mode.
- Version bump, tag, push or release before `QUALIFICATION-REPORT.md` and
  explicit approval.

---

## 8. Reporting

- **Per lot**, an evidence record in
  `docs/specs/solidjobs-0.6.1/LOT-EVIDENCE.md` containing:
  - for each test: the red run (command, Ruby, seed, failing excerpt, log
    reference), then the green run;
  - full-suite and stress runs on each Ruby, with skipped and blocked tests
    by name;
  - documentation changes;
  - compatibility notes and open reservations.
- **Raw logs** stay outside the repository (session workspace or CI
  artifacts) and are referenced by path and sha256.
- **Gate summaries**: Gate B at the end of P0, Gate C at the end of P1, each
  presented for approval before the next phase.
- **`QUALIFICATION-REPORT.md`** follows 09 §7:
  - overall verdict PASS, FAIL, BLOCKED or PARTIAL, with SHA and status;
  - requirement matrix (ID, tests, observed result, log reference, limits);
  - Q01–Q12, QF01–QF15 and historical tests as actually run;
  - residual defects and out-of-scope scenarios;
  - performance comparison and method;
  - release checklist.
- **Final hand-off**: the list of changes, evidence, reservations and next
  steps, then a wait for approval before any commit, push or release.
