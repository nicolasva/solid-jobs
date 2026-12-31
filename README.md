# SolidJobs

[![Build Status](https://github.com/nicolasva/solid-jobs/actions/workflows/ci.yml/badge.svg)](https://github.com/nicolasva/solid-jobs/actions/workflows/ci.yml)
[![Gem Version](https://badge.fury.io/rb/solid-jobs.svg)](https://rubygems.org/gems/solid-jobs)
[![Downloads](https://img.shields.io/gem/dt/solid-jobs?style=flat)](https://rubygems.org/gems/solid-jobs)
[![Documentation Status](https://img.shields.io/badge/docs-RubyDoc.info-blue.svg)](https://www.rubydoc.info/gems/solid-jobs)

SolidJobs is a Ractor-oriented Redis task runner for Ruby. It provides its own
task API, Redis envelope, keyspace, interceptor model, failure policy, and
inspection API.

SolidJobs is **not compatible with Sidekiq**. It does not read Sidekiq queues,
does not write Sidekiq payloads, and does not expose Sidekiq's job API. Existing
applications and queued work must be migrated explicitly.

## SolidTrace observability

SolidJobs and SolidTrace have separate, complementary roles:

- **SolidJobs** is the job runner. It enqueues and executes background tasks,
  manages channels, retries, recovery, and worker Ractors.
- **SolidTrace** is the observability dashboard. It consumes structured
  lifecycle and operational telemetry emitted by SolidJobs and presents a
  read-only view of job activity and system health.

With SolidTrace, operators can inspect recent job executions and their
observed lifecycle, monitor queues and worker Ractors, and review process
resource usage, Redis health, telemetry freshness, and gaps that require
resynchronization. SolidTrace does not enqueue, execute, retry, or control
SolidJobs tasks; SolidJobs remains responsible for processing them. The
dashboard is a separate Sinatra/Rack component that can be mounted in a Rails
application, with host authentication and access protection supplied by that
application.

SolidTrace uses structured telemetry rather than job arguments or business
payloads. Its trace views show retained lifecycle events and calculable
durations, and identify missing or unavailable information instead of
guessing. See the [SolidTrace project](https://github.com/nicolasva/SolidTrace)
for more information.

### SolidTrace dashboard

![SolidTrace dashboard overview](https://github.com/nicolasva/SolidTrace/blob/main/file_00000000708882108cd8ae9a1106f601.jpg)

![SolidTrace dashboard pages](https://github.com/nicolasva/SolidTrace/blob/main/SolidTrace%20Futuristic%20Dashboard%20Showcase.png)

For access to SolidTrace, contact me at [nicolas.vandenbogaerde@gmail.com](mailto:nicolas.vandenbogaerde@gmail.com).

## Installation

```ruby
gem "solid-jobs"
```

Then run `bundle install`. In a Rails application, name the file, so that
`Bundler.require` loads it:

```ruby
gem "solid-jobs", require: "solid_jobs"
```

## Defining and submitting tasks

```ruby
class RecalculateAccount
  include SolidJobs::Task

  task_options channel: "critical", max_failures: 10

  def execute_task(account_id)
    Account.find(account_id).recalculate!
  end
end

RecalculateAccount.enqueue(42)
RecalculateAccount.enqueue_after(30, 42)
RecalculateAccount.schedule_at(Time.now + 300, 42)
RecalculateAccount.enqueue_many([[42], [43], [44]])
```

The persisted envelope is specific to SolidJobs:

```json
{
  "id": "7ec33ed5-1b77-4bde-8960-bd77231f10ef",
  "task": "RecalculateAccount",
  "arguments": [42],
  "channel": "critical",
  "max_failures": 10,
  "created_ms": 1790981000000,
  "queued_ms": 1790981000001
}
```

All internal Redis keys use the `solid_jobs:` namespace. Ready work is stored
under `solid_jobs:channel:<name>`; planned, retrying, discarded, node, claim,
attempt, crash, and metric data use separate namespaced keys.

Run executors:

```sh
bundle exec solid-jobs --require ./config/environment \
  --concurrency 8 --channel critical,3 --channel default
```

`TERM` and `INT` stop it. It ends with status 0 once its jobs have ended, or with
1 if it could not start or if a part of it did not stop. `--environment production`
sets `RAILS_ENV` and `RACK_ENV` before the application is loaded.

Run it under a supervisor that starts it again after a failure, such as systemd with
`Restart=on-failure` and `RestartSec=5`. When a part of it ends by itself, for example
an Engine, it lets the other jobs end, then stops with status 1. See "When a part of a
server ends by itself" in [docs/reliability.md](docs/reliability.md).

Prefer Ruby 4.0.7 or later: on 3.3 and 3.4, a job that starts threads or waits for
the network can freeze its Engine, or the whole server. See "Ruby versions and
Ractors" in [docs/reliability.md](docs/reliability.md).

## Configuration

```ruby
SolidJobs.configure do |config|
  config.channels = [["critical", 3], "default"]
  config.channel_order = :weighted
  config.concurrency = 8
  config.shutdown_timeout = 25
  config.max_crashes = 3
  config.default_task_options = {
    channel: "default",
    max_failures: 25,
  }
end
```

`channel_order` accepts `:weighted` for bounded weighted round-robin,
`:priority` for declaration-order priority, and `:shuffle` for random
selection from the weighted channel list.

`max_crashes` is how many times a task comes back after its server has crashed while
running it, 3 by default. See "Tasks that end their server" below.

## Interceptors

Publication and execution use SolidJobs interceptors. An interceptor implements
`around(context)` and yields to continue:

```ruby
class TraceExecution
  def around(context)
    Telemetry.start(context.envelope.fetch("id"))
    yield
  ensure
    Telemetry.finish
  end
end

SolidJobs.configure do |config|
  config.execute_interceptors.use(TraceExecution)
end
```

Publication interceptors receive `SolidJobs::Publisher::Publication`; execution
interceptors receive `SolidJobs::Executor::Execution`.

Publication interceptors run once, when a task is published. The scheduler
does not run them again when a planned or retrying task becomes due and moves
to its channel.

## Failure handling

Tasks default to 25 failures. A task can customize the delay or final action:

```ruby
class ImportCatalog
  include SolidJobs::Task

  task_options max_failures: 8, retry_within: 3_600

  retry_delay do |failure_count, error, envelope|
    :drop if error.is_a?(InvalidCatalog)
  end

  after_final_failure do |envelope, error|
    Alerts.catalog_import_failed(envelope.fetch("id"), error)
  end
end
```

`retry_delay` may return a delay in seconds, `:drop`, or `:archive`. Without an
override, or if it raises or returns a delay that is not finite, SolidJobs uses
capped exponential backoff with equal jitter. If `after_final_failure` raises, the
error is logged and the task is discarded as usual.

**Each attempt receives the arguments that were published**, also when the attempt before has
changed them, nested values included. `retry_delay`, `after_final_failure` and the discarded task
have them too. The other fields that an interceptor adds to the envelope are kept. To remember how
far a task has come, write it to your database. With Active Job, `retry_on` is different: Rails
publishes a new job, with the arguments as the job has left them.

Whatever a task raises only makes this task fail, also `NotImplementedError`, an
endless recursion or `exit`. Do not call `Thread.exit` in a task: it ends its Engine,
and with it the server.

Both blocks run in a Ractor, like the task itself. They can use their parameters,
frozen constants and the methods of the class, but no local variable whose value can
change: SolidJobs then logs a warning when it loads the class, and only a server that runs
its jobs in threads uses the block (see [Execution mode](#execution-mode-independent-of-the-backend)).

### Tasks that end their server

A task that takes all the memory, or that makes Ruby crash, ends its server each time that it
runs. It comes back `config.max_crashes` times, 3 by default, then goes to the discarded tasks.
The tasks that were running next to it do not pay for it: a task is only discarded if it was
running alone at its last crash. A stop, also one that is too slow, is no crash.

```ruby
SolidJobs::DiscardedTasks.new.locate("7ec33ed5-1b77-4bde-8960-bd77231f10ef").each do |task|
  task.envelope["exception_message"] # "its server has ended 4 times while it was running"
  task.requeue                       # its crashes are forgotten
end
```

With `nil`, a task comes back each time, as up to 0.11.0. "When a task ends its server each time"
in [docs/reliability.md](docs/reliability.md) says what counts as a crash, what cannot be told
from one, and how SolidEngine counts.

### Quarantined tasks

An entry that cannot be read as a task is moved byte for byte to a quarantine
instead of being run or dropped, and `job.quarantined` is emitted. The other tasks
go on. This concerns:

- a planned or retrying entry: invalid JSON, not an object, invalid `task` or
  `arguments`, or an envelope that cannot be encoded again;
- an entry of a channel, or of the claims of a crashed server: invalid JSON, not
  an object, or no `id`.

```ruby
quarantine = SolidJobs::QuarantinedTasks.new
quarantine.size
quarantine.each do |entry|
  entry.id      # quarantine ID
  entry.raw     # exact stored bytes
  entry.reason  # "invalid_json", "not_an_object", "invalid_task", "missing_id", ...
  entry.source  # where it was: "solid_jobs:planned", "solid_jobs:channel:default", ...
  entry.job_id  # when it could be read
end

entry = quarantine["<quarantine id>"]
entry.requeue(corrected_envelope) # publishes it like a new task, then deletes the entry
entry.delete
```

`requeue` runs publication interceptors and deletes the entry only after the
publication returned a task ID. `SolidJobs::Counters.new.quarantined` counts
the entries. `SolidJobs::IntegrityCheck` reports them in
`report.quarantined`, and `report.ok?` stays false while the quarantine is not
empty.

## Delivery semantics

SolidJobs provides **at-least-once** delivery. An executor atomically claims a
task before execution and completes the claim only after `execute_task` returns.
If Redis is away at that moment, the executor completes the claim once Redis is
back, without running the task again. Graceful shutdown requeues unfinished
tasks. The tasks of a server that has crashed go back to their channels after 10
to 25 seconds if another server runs on the same host, or as soon as one starts
there later, and after about a minute otherwise. Give each container its own host
name: a server cannot tell whether a process of another container is still alive.

A process can still crash after an application side effect and before claim
completion. The recovered task then runs again. Tasks must be idempotent or use
application-level deduplication when duplicate effects are unsafe.

See [docs/reliability.md](docs/reliability.md) for the state machine, claim
fencing, when a server is taken for a dead one, and Ruby Ractor caveats.

## SolidEngine backend (SolidRedis or SolidEngine)

SolidJobs is the job API; the storage and execution engine sits behind a
backend adapter. Two adapters ship with the gem and your tasks do not change:

```
Application → SolidJobs → Backend adapter ─┬─ Backends::Redis       → SolidRedis → Redis
                                           └─ Backends::SolidEngine → Rust server (Unix socket / TCP)
```

```ruby
SolidJobs.configure do |config|
  config.backend = :redis                    # default for every channel

  config.backends = {
    redis:  {adapter: :solid_redis},         # the Redis of config.redis
    engine: {adapter: :solid_engine, url: "unix:///var/run/solidengine.sock"},
    # TCP also works: url: "tcp://127.0.0.1:7777", auth_token: ENV["SOLID_ENGINE_AUTH_TOKEN"]
    # Other options: lease_ms: 30_000, timeout: 5.0 (seconds for a whole request)
  }

  # Per-channel routing: run both engines side by side and migrate gradually.
  config.channel_backends = {"critical" => :redis, "default" => :engine, "bulk" => :engine}
  config.channels = %w[critical default bulk]
end
```

Setting only `config.backend = :solid_engine` and `config.url = "unix://..."`
routes every channel to SolidEngine. Without these options nothing changes:
the Redis path is the unchanged default.

```ruby
class SendEmail
  include SolidJobs::Task
  task_options channel: "critical"
  def execute_task(user_id) = # ...
end
SendEmail.enqueue(42)   # Redis or SolidEngine, decided by the channel
```

`Conductor` starts Ractor processors for channels served by Redis and, in
the same process, `concurrency` workers per non-Redis backend (one connection
each, lease keep-alive while a task runs). If every channel is
routed to SolidEngine, no Ractor, heartbeat or Redis scheduler is started and
Redis is not required.

### A second Redis

A Redis backend can have its own `url:`, to publish to another Redis. A server
only runs the jobs of its own, the one of `config.redis`: the other Redis needs
its own servers.

```ruby
# The web application publishes the reports to the second Redis.
config.backends = {reports: {adapter: :solid_redis, url: ENV.fetch("REPORTS_REDIS_URL")}}
config.channel_backends = {"reports" => :reports}

# The server that runs them.
config.redis = SolidRedis.config(url: ENV.fetch("REPORTS_REDIS_URL"))
config.channels = %w[reports]
```

A server does not start when one of its `channels` is in another Redis than its
own: it raises `SolidJobs::ConfigurationError`, instead of leaving these jobs to
wait for ever. If it cannot compare the two (that Redis does not answer, or an
ACL refuses `solid_jobs:probe:*`), it logs a warning and starts.

With the address and the user of `config.redis`, a backend uses its connections.
With another address it has its own, with the default options of `solid-redis`.
The catalog, the counters and the scheduler only look at `config.redis`.

### Backend contract

`SolidJobs::Backends::Base` defines `enqueue`, `schedule(at:)`, `claim(channel)`,
`ack(claim)`, `retry_job(claim, delay:)`, `fail_job`, `get_job`, `recover`,
`capabilities` and `supports?`. A *claim* is the object returned by `claim`; it
carries the reservation and fencing tokens, so `ack` and `retry_job` take the
claim rather than a bare job id. Delivery is at-least-once on both adapters.

Guarantees are not hidden. Operations a backend cannot honor raise
`SolidJobs::Backends::NotSupported`; check `backend.supports?(:capability)`:

| Capability | SolidRedis | SolidEngine |
|---|---|---|
| At-least-once, claim/ack, retries, scheduling | yes | yes |
| Crash recovery | yes (node heartbeat scan) | yes (server-side lease expiry) |
| Limit of the crashes | `max_crashes`, only for the task that ends its server | `max_failures + 1` attempts, crashes and failures together |
| Deduplication by job id | no | yes (`push` of an existing id is idempotent) |
| Fencing tokens, lease extension | claim-token check only | yes (stale `ack`/`nack` is rejected) |
| `get_job` by id, `cancel` | no | yes |
| Durability | Redis persistence settings | `memory`, `balanced` or `strict` (server config) |

Job ids must be UUIDs on SolidEngine (the default). Channel names map to
engine channel ids by CRC32 unless `channel_ids:` is set in the backend spec:
pin the mapping in production. Retry/discard follows the task options
(`max_failures`, `retry_within`, `retry_delay`, `after_final_failure`);
`discarded` archives stay Redis-only, SolidEngine keeps dead jobs itself.

### Switching a channel

Changing a channel's backend **does not migrate jobs already queued** in the
old engine. Drain the old queue first (keep a worker on it until empty), then
switch producers, then workers. To roll back, keep a worker on the SolidEngine
channel until `stats` shows it is empty. Jobs must be idempotent in both
directions.

Planned and retrying jobs stored in Redis are not migrated either. When one
becomes due and its channel now routes outside the primary Redis keyspace,
the scheduler leaves it in its set (it is *held*), emits
`job.promotion_blocked` at most once per job per minute, logs a warning at
most once per minute, and keeps promoting the other due jobs. A Redis backend
with its own `url:` counts as the primary keyspace when its `server_url` is
the same, or when a short-lived probe key written through the primary
connection can be read through it; the result is cached for 30 seconds.

```ruby
held = SolidJobs::HeldTasks.new          # `limit:` defaults to 10_000; nil lists all
held.each { |task| [task.id, task.channel, task.backend, task.due_at] }
SolidJobs::Counters.new.held

held.first.requeue  # explicit migration through the current routing
```

Restoring the previous routing lets the scheduler promote held jobs again.
`HeldTask#requeue` publishes the job through the current routing without
publication interceptors, then removes it from its set: if the removal fails,
the job exists twice, never zero times.

### Execution mode (independent of the backend)

```ruby
SolidJobs.configure do |config|
  config.backend = :solid_engine
  config.execution_mode = :ractor   # default; or :thread
  config.concurrency = 4
end
```

- `:ractor` (default): each worker is a Ractor that builds **its own**
  SolidEngine client (own socket, no shared state, no central relay), so CPU
  tasks run in parallel exactly as with Redis.
- `:thread`: workers are threads of the main Ractor, bound by the GVL. Use it as
  an explicit fallback when a task depends on code that is not Ractor-compatible
  (non-shareable globals, unsupported native extensions, closures as callbacks).

The channels of Redis have a setting of their own, `:ractor` by default:

```ruby
config.redis_execution_mode = :thread # or --redis-execution-mode thread, or redis_execution_mode: in the YAML file
```

The server then has no Ractor for them. Use it for Active Job, and for tasks whose code does
not run in a Ractor. Interceptors, instrumenter, logger and the blocks of a task are the
objects of the application, and need not be shareable. `SolidJobs.config` is that of the
application. As with Sidekiq, threads help the jobs that wait for a database or for the network,
not those that compute: for these, use [several processes](#several-processes). To move one
channel at a time, start one more server with `--channel` and `--redis-execution-mode`. The code
must be thread-safe, and the pool of Active Record needs at least `concurrency` connections: a
server that starts with a smaller pool logs a warning.
[docs/reliability.md](docs/reliability.md#redis-channels-in-threads) says what changes.

In a Rails application, each job in a thread, and each task, runs inside the executor and the
reloader of Rails: `CurrentAttributes` start empty, the connections go back to their pool, and
in development the code that has changed is loaded again. This holds for the channels of
SolidEngine in threads too.

### Several processes

```sh
bundle exec solid-jobs --processes 4 --concurrency 10 --redis-execution-mode thread
```

(or `processes: 4` in the YAML file.) The application is loaded once, then copied with `fork`
into four processes. Each one is an ordinary server with ten threads, which takes its jobs from
Redis itself: this example runs 40 jobs at the same time. The first process runs no job. It
passes the signals on, replaces a process that has ended and gives its jobs back at once, and
kills one that has been frozen for `config.frozen_process_timeout` seconds (600 by default,
`nil` for never). Threads are needed: with Ractors, one process already uses all the processors.

A connection must not be shared between processes. SolidJobs closes its own and those of Active
Record before each `fork`. For the others:

```ruby
SolidJobs.configure do |config|
  config.on(:before_fork) { SEARCH.close }   # in the first process, before each fork
  config.on(:after_fork) { SEARCH.connect }  # in each new process, before its first job
end
```

A thread that the application starts while it loads does not exist in the new processes either:
start it in `after_fork`. On macOS, some libraries do not work after `fork`; for development,
one process without this option is safer.
[docs/reliability.md](docs/reliability.md#several-processes) describes what happens when a
process ends, freezes, or loses its first process.

### Reliability of the SolidEngine backend

Guarantees (verified by `test/solid_engine_reliability_test.rb`, which uses real
`solid-engine-server` and worker processes, and by `test/solid_engine_worker_test.rb`,
whose engine gives wrong answers on demand):

- **At-least-once.** A task is acknowledged only after it succeeds. A worker that
  dies (SIGKILL) mid-job loses its lease; the job is claimed again after
  `lease_ms` and may run more than once. Exactly-once is **not** provided.
- **Fencing.** A late ACK from a reservation that was reclaimed is rejected
  (`stale_reservation`) and ignored by the worker.
- **A worker goes on.** Neither an error of the engine nor the network ends it, and a
  task almost never does (see "When a part of a server ends by itself" in
  `docs/reliability.md`). It pauses after a failure, at most a second, and claims again.
- **Lease.** The lease of a running job is extended every third of its length. A
  renewal that fails is tried again until the lease has ended. If the engine says
  that the reservation is over, the log names the job: another worker may run it
  too, and its result is not sent any more.
- **Settlement.** `job.acknowledged`, `job.retry_scheduled` and `job.dead` mean that
  the engine has confirmed them. What the engine refuses for now (`overloaded`,
  `shutting_down`), or what could not be sent, is asked again while the lease lasts.
  What may have been done already (`internal`, a lost answer) is not asked again: if
  it was not done, the job is delivered again at the end of its lease.
- **Publication.** The error of a push tells whether the job may exist all the same.
  Pushed again under the same identifier, it exists once, as long as the engine
  remembers it: a job that has finished is forgotten after `jobs.completed_retention_ms`
  (60 seconds by default), and would then be stored and run again.

  ```ruby
  begin
    SendEmail.enqueue(42)
  rescue SolidJobs::Backends::SolidEngine::Outcome => error
    error.outcome_unknown? # false: the job does not exist
    SendEmail.with_options(id: error.job_id).enqueue(42)
  end
  ```

  For a list, choose the identifiers (UUIDs) before, and publish the whole list again
  within this time:
  `SendEmail.enqueue_many([[42], [43]], ids: ids)`.

- **Clean stop.** `stop` claims nothing new and lets the active job finish, with its
  lease. One that needs more than `shutdown_timeout` + 5 seconds is cut, and delivered
  again once its lease has expired.
- **Durability is a server setting.** With `durability = "memory"` (default) a
  server restart loses every job. With `"strict"` or `"balanced"` and a
  `data_dir`, confirmed jobs survive a SIGKILL of the server. The 60 s
  retention of completed jobs is not a persistence guarantee.
- **Recovery delay** is roughly `lease_ms` (default 30 s) after a worker crash.
- **Each crash costs an attempt** to every task that the process had claimed. With
  `max_failures: 0`, the first one ends them all.

### Limits of this release

`Catalog`, `Observations` and `IntegrityCheck` still read Redis only. A server without
a Redis channel is not in `SolidJobs::Nodes`: it obeys the signals sent to its process,
and never connects to Redis.
The Python (`solid-jobs-py`) and Node.js (`solid-jobs-node`) packages have this
routing layer from their version 0.3.0 on.

### SolidEngine benchmark

Run `bundle exec rake comparison` in `benchmark_sidekiq_solid-jobs` with
`SOLID_ENGINE_BIN` pointing at `solid-engine-server`; the `process-*`
scenarios then add a `solid-jobs-engine` client (jobs through SolidEngine in
`memory` durability, matching Redis without persistence; Redis only holds the
benchmark counters). Results: see [Performance](#performance-solidjobs-vs-sidekiq)
and [SolidEngine A/B on CPU tasks](#solidengine-ab-on-cpu-tasks-process-cpu).

## Node control

```ruby
node = SolidJobs::Nodes.new.first
node.request_control(:pause)
node.request_control(:backtraces)
node.request_control(:shutdown)
```

Control requests are asynchronous and use the selected node's namespaced Redis
mailbox. Unknown actions raise `KeyError` without writing a request.

## Lab

```ruby
SolidJobs.testing!(:capture) do
  RecalculateAccount.enqueue(42)
  RecalculateAccount.captured
end

SolidJobs.testing!(:execute) do
  RecalculateAccount.enqueue(42)
end
```

Run the project suites:

```sh
bundle exec rake test
STRESS_JOBS=10000 bundle exec rake stress
SOLID_JOBS_TORTURE=1 STRESS_JOBS=100000 bundle exec rake torture
SOLID_JOBS_SOAK=1 SOLID_JOBS_SOAK_SECONDS=86400 bundle exec rake soak
```

The SolidEngine tests skip unless `SOLID_ENGINE_BIN` points at a
`solid-engine-server` binary. Each run ends with a summary: seed, Ruby, Redis
and `SOLID_ENGINE_BIN` (with its SHA-256), Ractors still running and every
skipped test with its reason. With `SOLID_JOBS_TEST_NO_SKIP=1`, a skipped test
fails the run. GitHub runs `test` and `stress` this way for each change, on Ruby
3.2, 3.3, 3.4 and 4.0 with SolidEngine 1.2.1 and 1.3.0.

With `SOLID_JOBS_TEST_WATCHDOG=<seconds>`, a test that runs longer than that
ends the run with exit status 124 after printing every thread backtrace. A run
that still has Ractors running after the last test also ends with exit status
124, and names the tests that left them, instead of waiting for them forever at
exit.

## Migrating from Sidekiq

**If all your jobs use Active Job** (`class MyJob < ApplicationJob`), their code does not change.
[The whole procedure](docs/migrating-from-sidekiq.md), with the return, moves a queue at a time. In
short:

1. `config.active_job.queue_adapter = :solid_jobs`.
2. `config.redis_execution_mode = :thread` in `SolidJobs.configure`.
3. Start `solid-jobs` with one `--channel` for each queue, and `--processes N` in the place of N
   processes of Sidekiq.
4. Let Sidekiq end its queues, its retries and its scheduled jobs before you stop it: SolidJobs
   does not read them.

A job whose error goes beyond `retry_on` is tried up to 25 times more, as with Sidekiq.

This does not cover what such an application takes from Sidekiq itself: `sidekiq_options` in a
job of Active Job, middleware, periodic jobs, batches, unique jobs, limits of rate, and the
libraries that extend Sidekiq.

**For the jobs that include `Sidekiq::Job`**, there is no transparent migration path because
compatibility is intentionally absent:

1. Replace `include Sidekiq::Job` with `include SolidJobs::Task`.
2. Replace `sidekiq_options` with `task_options`.
3. Replace `perform_async`, `perform_in`, and `perform_bulk` with `enqueue`,
   `enqueue_after`, and `enqueue_many`.
4. Replace middleware with SolidJobs interceptors.
5. Drain or export existing Sidekiq queues before switching. SolidJobs will not
   consume them.
6. Start SolidJobs with `--channel`; `--queue` is not accepted.

[This comparison](docs/specs/active-job-redis/COMPARISON.md) gives the speed, the memory and the
behaviour after a crash of both, with the same jobs of Active Job.

The Active Job adapter remains available as
`ActiveJob::QueueAdapters::SolidJobsAdapter`, but it writes only SolidJobs
envelopes and keys. Choose it with `config.active_job.queue_adapter = :solid_jobs`.

**Active Job jobs need threads**, because Rails does not run in a Ractor:
`config.redis_execution_mode = :thread` for the channels of Redis,
`config.execution_mode = :thread` for those of SolidEngine. Without it, such a job is
published, then fails at each attempt with an error that names the setting. A server with
Ractors on Redis logs a warning when it starts, if `:solid_jobs` is the adapter of the
application.

## Instrumentation

SolidJobs exposes an optional Ractor-local instrumenter and defaults to a
no-op. Any configured instrumenter must respond to `instrument(name, payload)`
and be Ractor-shareable before a conductor starts, except with
`redis_execution_mode = :thread`. Ordinary instrumentation
failures are logged when possible and never change publication, execution,
retry, acknowledgement, recovery, or shutdown behavior. Process-control
interruptions still propagate, so shutdown can end a slow instrumenter.

SolidJobs emits the v1 lifecycle events `job.enqueued`, `job.journaled`,
`job.reserved`, `job.started`, `job.completed`, `job.failed`,
`job.retry_scheduled`, `job.dead`, `job.acknowledged`, `job.crashed` and
`job.recovered`.
Ready jobs are not reservable until `job.enqueued` and `job.journaled` have
been emitted; an expiring Redis publication barrier preserves this order
without stranding work if a publisher exits or cannot confirm the publication.
Meanwhile, the next jobs of the channel go first.
The scheduler also emits `job.quarantined` (`quarantine_id`, `reason`,
`source`) and, for held due jobs, `job.promotion_blocked` (`backend`, `source`,
`due_at`). Both carry the usual `job_id`, `queue` and `job_class` when they can
be read.
When a part of a server ends by itself, it emits `worker.degraded` (`component`,
`error_class`, `error_message`, and the identifiers of the job that it was running).
The server that takes back a job whose server has crashed emits `job.crashed` (`crashes`,
`max_crashes`, `jobs_in_progress`, `abandoned`, with the `node_id` and the `reservation_id`
of the crash), then `job.recovered` or `job.dead`.
They carry correlation identifiers and structured errors, but never task
arguments, business payloads, secrets, or textual logs. `node_id` is shared by
all Ractors in a conductor; `ractor_id` and `worker_id` are integer processor
identities. `reservation_id` is the reliable claim token.

The heartbeat Ractor also samples and emits `process.observed`, one
`ractor.observed` per logical processor, and one `redis.observed` per processor
every five seconds. Process observations are limited to process CPU time, RSS,
GC count/time, and total Ruby allocations. Sources are local Ruby/OS reads made
outside worker Ractors. A source that has never succeeded is `unavailable`; a
later failure preserves the last value as `stale` with its increasing age.
SolidJobs never estimates CPU, memory, GC, or allocations per Ractor.

Ractor observations expose only state, activity, integer
`ractor_id`/`worker_id`/`executor_id`, and current job IDs. Quiet workers report
`waiting`; shutdown reports `stopping` then `stopped` without inventing work.
Redis connection state comes from worker operations already being performed:
successful operations report `connected` and `SolidRedis::ConnectionError`
reports `disconnected`. No monitoring-only Redis command is added. Redis
latency, command, memory, and connection-count metrics remain explicitly
`unavailable` until a reliable source exists.

## Transparent Ractor-Safe Hybrid Execution Architecture

Ractors enforce a strict shared-nothing model. Referencing mutable global
state, legacy connection pools, or thread-based dependencies (**ActiveRecord**,
**ActionMailer**, or gems built on `Mutex`, `Thread` and `Fiber`) inside a
Ractor raises `ArgumentError: can't share mutable object`.

SolidJobs handles this with an **adaptive router** in `enqueue`: tasks that are
safe stay Ractor-native, and tasks that hold non-shareable state are
transparently forwarded to a persistent **warm worker** process. You do not
have to rewrite your gem stack.

### How it works

![SolidJobs hybrid execution: heuristic Ractor-compatibility detection routes to a Ractor worker (native) or a warm worker (fallback), communicating over a Unix socket with JSON](docs/images/hybrid-execution.svg)

```text
Task.enqueue(*args)
   │
   ├─ requires_warm_pool? = false ─► Ractor-native path (Redis → worker Ractors)
   │
   └─ requires_warm_pool? = true ──► JSON payload ─► SolidJobsGenericExecutor
                                      ─► UNIXSocket ─► script/warm_worker.rb
                                         (booted Rails process, runs the task)
```

| Context | Path | Typical tasks |
|---|---|---|
| Pure / stateless | Ractor-native, runs on all cores | CPU work, stateless I/O |
| Holds a `Mutex`, `Thread`, `Fiber` or pool in class-level state | Warm worker over a Unix socket | Legacy gems, shared connection pools |

The warm worker boots your application once and stays resident, so a routed job
pays no per-job boot cost, only a local socket round trip. The latency has not
been benchmarked.

### How routing is decided

`requires_warm_pool?(arguments)` returns `true` only when **all** of these hold:

1. `defined?(Rails)` is truthy.
2. At least one argument is not `Ractor.shareable?`.
3. The task class holds, in a class-level instance variable, a `Mutex`,
   `Thread` or `Fiber`, or an object whose class name contains `Pool`.

Otherwise `enqueue` runs the normal Ractor-native path. When routed, the
arguments are converted to plain JSON data (deep-copied and frozen) and enqueued
as a `SolidJobsGenericExecutor` task, which forwards them over a Unix socket.

> Detection is heuristic and inspects only class-level instance variables. It
> does not detect constants such as `ActiveRecord::Base` referenced inside
> `execute_task`. Arguments must be JSON-serializable, and a task with
> shareable arguments always stays Ractor-native.

### Components

- `app/jobs/solid_jobs_generic_executor.rb` — `SolidJobsGenericExecutor`
  connects to `/tmp/solid_jobs_rails_<worker_id>.sock`, sends
  `{"target_class": ..., "arguments": [...]}` as one JSON line, and returns the
  result or raises `SolidJobsGenericExecutor::RemoteError`. The worker is chosen
  as `crc32(task name) % SOLID_JOBS_WARM_WORKERS` (default `1`, stable across processes). It is loaded
  automatically on first routing, but the server runs it without having routed anything: require it in your
  application (see below).
- `script/warm_worker.rb` — a standalone process, run outside any Ractor, that
  loads `config/environment.rb` from its working directory once, listens on the
  socket, resolves the class with `Object.const_get`, runs `execute_task` (or
  `perform`), and replies with `{"status":"ok","result":...}` or
  `{"status":"error","error_class":...,"message":...}`. Requests are handled one
  at a time per worker. The socket is created with mode `0600` and removed on
  `INT`/`TERM`.

### Running warm workers

Warm workers are **not** spawned by `solid-jobs`; start and supervise them
yourself (systemd, foreman, Procfile, ...), one per worker id, from the Rails
root:

```bash
warm_worker="$(bundle info solid-jobs --path)/script/warm_worker.rb"
SOLID_JOBS_WARM_WORKERS=2 bundle exec ruby "$warm_worker" 0 &
SOLID_JOBS_WARM_WORKERS=2 bundle exec ruby "$warm_worker" 1 &
bundle exec solid-jobs --require ./config/environment --concurrency 8 --channel critical
```

The application has to know the executor, for example in
`config/initializers/solid_jobs.rb`:

```ruby
require File.join(Gem.loaded_specs.fetch("solid-jobs").full_gem_path, "app/jobs/solid_jobs_generic_executor")
```

The worker count used by the runner must match the number of workers started.
The boot cost is paid once per worker; the process then stays warm. Memory is
reclaimed only when a worker is restarted, so supervise and recycle them as you
would any long-lived Rails process.

### Usage

Include the task module as usual; the only requirement is that the class-level
state that makes the task unsafe is visible to the detector, and that your
arguments are JSON-serializable:

```ruby
class SyncAccounts
  include SolidJobs::Task
  @lock = Mutex.new # class-level non-shareable state => warm worker routing

  def execute_task(account_ids)
    Account.where(id: account_ids).find_each(&:sync!)
  end
end

SyncAccounts.enqueue([1, 2, 3]) # routed to the warm worker
```

Tests live in `test/warm_pool_test.rb` and spawn a real worker process.

### Hybrid architecture benchmark: Ractor vs Unix-socket IPC

Run with `bundle exec rake hybrid` in `benchmark_sidekiq_solid-jobs`
(Ruby 4.0.7, 4 Conductor Ractors, 4 warm workers, 10,000 mutable tasks per
mode, all routed to the warm pool). Each latency series is stored as its own
microsecond array and histogram, in JSON and Markdown under `results/`.

- **Ractor pure:** time inside a Conductor Ractor between the `job.reserved`
  event (payload returned by Redis) and `job.started` (just before the task
  runs). SolidJobs reserves with an atomic Lua `RPOP`, not `BLPOP`, so this is
  the closest equivalent.
- **IPC roundtrip:** `UNIXSocket` open → status line read, reported by the
  `warm_pool.roundtrip` instrumentation event of `SolidJobsGenericExecutor`.
- `transport` uses zero-work warm tasks to isolate the pure socket cost;
  `sustained` paces the 10,000 tasks linearly over 30 s; `burst` enqueues them
  at once. In `sustained` and `burst`, each warm task sleeps 5 ms to simulate
  service time, so their IPC roundtrip is dominated by that work (macOS timer
  granularity makes it ≈6.4 ms).

| Mode | Series | p50 (µs) | p95 (µs) | p99 (µs) |
|---|---|---:|---:|---:|
| Transport | Ractor pure | 9 | 21 | 39 |
| Transport | IPC roundtrip (no work) | 43 | 77 | 192 |
| Sustained 30 s (≈333 jobs/s) | Ractor pure | 25 | 51 | 119 |
| Sustained 30 s (≈333 jobs/s) | IPC roundtrip (5 ms work) | 6,355 | 11,713 | 12,680 |
| Burst | Ractor pure | 23 | 58 | 249 |
| Burst | IPC roundtrip (5 ms work) | 6,426 | 12,522 | 13,183 |

All 30,000 tasks completed with zero failures and **zero warm pool exhaustion
events**: the 4 Conductor Ractors never have more requests in flight than there
are warm workers. The pure socket overhead is tens of microseconds (p50 43 µs,
p99 192 µs); the rest of the IPC latency is the task's own work in the warm
worker.

**Saturation (oversubscribed pool).** With 8 Ractors on a single warm worker, a
30 ms timeout and 1,000 burst tasks, the pool is exhausted: 432 timeouts and 563
refused connections (the worker's Unix socket listen backlog is full), only 5
tasks completed on the first attempt, and the rest failed and went through
SolidJobs retries. Exhaustion is counted as `timeout` + `refused` + `ok`
roundtrips above `HYBRID_EXHAUSTION_MS`. Size the number of warm workers at
least equal to the Conductor concurrency, and set `SOLID_JOBS_WARM_TIMEOUT`
(default 30 s) accordingly. A timed-out request is not cancelled in the worker,
so make routed tasks idempotent.

*Environment: Ruby 4.0.7 (arm64-darwin27); SolidJobs 0.5.0; local loopback,
synthetic work, single run per mode.*

## Commercial licensing & observability

`SolidJobs` is open source under the **LGPL-3.0-or-later** license.

Running multi-core clusters blind in staging or production makes monitoring
hard. For visual insight into Ractor memory allocation, CPU thresholds, and live
queue states, pair this gem with **SolidTrace** (commercial licenses available
from $50 to $200 / month).

For commercial keys, custom architecture audits, or enterprise support, contact
**licensing@solidtrace.io**.

## Performance: SolidJobs vs Sidekiq

SolidJobs uses Ruby Ractors for parallel execution across real CPU cores, while
Sidekiq uses threads within a single Ruby process subject to the Global VM
Lock (GVL).

The benchmark suite (`benchmark_sidekiq_solid-jobs`) measures throughput and
resource usage under identical workloads against an isolated Redis server.

### CPU Workload (`process-cpu`)

Sidekiq remains capped by Ruby's GVL near 1 core (~100% CPU), whereas SolidJobs
scales linearly across cores:

| Concurrency | Sidekiq (jobs/s) | SolidJobs (jobs/s) | SolidJobs Scaling | Sidekiq CPU | SolidJobs CPU |
|---:|---:|---:|---:|---:|---:|
| 1 | 290 | 282 | 100.0% | 95.9% | 94.6% |
| 2 | 299 | 556 | 98.5% | 100.3% | 190.7% |
| 4 | 303 | 1,094 | 96.9% | 100.3% | 378.2% |
| 8 | 302 | **2,170** | **96.2%** | 100.1% | **761.0%** |

*At 8 concurrency, SolidJobs delivers **7.2× the throughput** of a single Sidekiq process on pure CPU workloads
(one process, N threads; see the multi-process comparison below).
This table comes from the Ruby 4.x campaign (see the environment line at the end
of this section); it predates the A/B campaign below and is not directly comparable with it.*

### SolidEngine A/B on CPU tasks (`process-cpu`)

Same tasks and repetitions for every client; median of 6 runs (min–max), jobs/s.
Sidekiq is one process with N threads. Machine: 12 cores (8 performance).

**Ruby 4.0.7** (separate campaign: `ruby-4.0.7-process-cpu-procs.md`)

"Sidekiq (N procs)" is N Sidekiq processes with one thread each, i.e. the same
number of cores as SolidJobs' N Ractors.

| Concurrency | Sidekiq (1 proc, N threads) | Sidekiq (N procs) | SolidJobs + Redis (Ractors) | SolidJobs + SolidEngine (Ractors) |
|---:|---:|---:|---:|---:|
| 1 | 287 (283–288) | 286 (278–288) | 269 (260–271) | 286 (284–289) |
| 2 | 297 (296–298) | 563 (561–564) | 516 (510–517) | **568** (566–570) |
| 4 | 298 (295–300) | **1,107** (1,104–1,127) | 953 (947–964) | 1,103 (1,100–1,117) |
| 8 | 299 (298–301) | **2,156** (2,145–2,161) | 1,667 (1,644–1,691) | 2,058 (2,049–2,086) |

Ruby-worker CPU-seconds per 1,000 jobs: 3.4–3.6 for every client at every concurrency.

Whole-infrastructure memory and CPU (separate run of the same workload,
`ruby-4.0.7-process-cpu-memory.md`; peak physical footprint measured with macOS
`footprint` during the run, workers + Redis + SolidEngine server):

| Concurrency | Client | jobs/s | Workers MiB | Redis MiB | SolidEngine MiB | Total MiB | MiB per 1,000 jobs/s | Total CPU-s/1,000 jobs |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 4 | Sidekiq (N procs) | 1,090 | 138.0 | 5.8 | – | **143.9** | 132 | 3.55 |
| 4 | SolidJobs + Redis | 954 | 32.3 | 5.8 | – | **38.1** | 40 | 3.55 |
| 4 | SolidJobs + SolidEngine | 1,101 | 54.7 | 5.8 | 6.0 | **66.6** | 61 | 3.51 |
| 8 | Sidekiq (N procs) | 2,025 | 243.7 | 6.1 | – | **249.8** | 123 | 3.83 |
| 8 | SolidJobs + Redis | 1,663 | 32.4 | 6.1 | – | **38.6** | 23 | 3.65 |
| 8 | SolidJobs + SolidEngine | 1,968 | 55.0 | 6.1 | 6.4 | **67.6** | 34 | 3.71 |

At 8 workers SolidJobs + SolidEngine uses about 73% less physical memory than 8
Sidekiq processes (68 vs 250 MiB) for 3% less throughput in this run, with a
similar total CPU per job. Redis holds only the benchmark counters here (about
2,000 queued jobs), so its footprint is small; a real backlog would grow it.

**Ruby 3.4.4**

| Concurrency | Sidekiq (threads) | SolidJobs + Redis (Ractors) | SolidJobs + SolidEngine (Ractors) | SolidJobs + SolidEngine (threads) |
|---:|---:|---:|---:|---:|
| 1 | 202 (200–207) | 196 (192–199) | 209 (196–210) | 206 (205–208) |
| 2 | 211 (209–213) | 296 (277–319) | **327** (310–337) | 205 (202–209) |
| 4 | 210 (204–213) | **464** (281–497) | 401 (376–446) | 208 (203–209) |
| 8 | 214 (211–216) | **313** (290–317) | 303 (299–329) | 209 (207–211) |

CPU-seconds per 1,000 jobs on Ruby 3.4.4: 4.7–4.8 at concurrency 1; at concurrency 8
Redis Ractors 24.3, Engine Ractors 25.8, Engine threads 4.8, Sidekiq 4.7.

CPU covers the Ruby worker process only, not Redis or the SolidEngine server.

Separate conclusions:

1. **Execution model** (same SolidEngine backend): Ractors reach 2,058 jobs/s at
   concurrency 8 on Ruby 4.0.7 against about 290 for threads (about 7×). The earlier
   plateau was the GVL, not the server.
2. **Backend** (both in Ractors, Ruby 4.0.7): SolidEngine leads Redis at every
   concurrency with non-overlapping ranges (+10% at 2, +16% at 4, +23% at 8). On
   Ruby 3.4.4 the two are comparable and ranges overlap.
3. **SolidJobs vs Sidekiq:** against one Sidekiq process with N threads SolidJobs is
   about 6.9× faster at concurrency 8, but that comparison uses one core for Sidekiq.
   Against N Sidekiq processes (same cores) throughput is **on par**: Sidekiq is
   within ±5% of SolidJobs + SolidEngine and ahead of SolidJobs + Redis at
   concurrency 4–8. SolidJobs' measured advantage on this workload is memory
   (one process with Ractors instead of N processes), not throughput.
4. **Ruby 3.4.4:** throughput drops and CPU per job rises sharply at concurrency 8 for
   both backends (Ractor coordination cost in the runtime); use Ruby 4.

Not covered: Linux PSS (macOS `footprint` is used instead), memory under large
backlogs, more than 8 performance cores, Ruby 3.4.4 with multi-process Sidekiq.
Reports: `benchmark_sidekiq_solid-jobs/results/ruby-3.4.4-process-cpu-ab.md` and
`ruby-4.0.7-process-cpu-procs.md`.

### SolidEngine re-run (Ruby 4.0.7, all processing scenarios)

Re-run with the Rust `solid-engine-server` (release build, `memory` durability):
`process-cpu`, `process-io` and `process-mixed`, median of 6 runs, jobs/s, 0 errors
everywhere. Sidekiq is one process with N threads; "Engine (threads)" is SolidJobs +
SolidEngine with threads instead of Ractors.

| Scenario | Concurrency | Sidekiq | SolidJobs + Redis | SolidJobs + SolidEngine | Engine (threads) |
|---|---:|---:|---:|---:|---:|
| `process-cpu` | 1 | 280 | 268 | **285** | 283 |
| `process-cpu` | 2 | 292 | 516 | **565** | 288 |
| `process-cpu` | 4 | 296 | 956 | **1,109** | 291 |
| `process-cpu` | 8 | 292 | 1,635 | **2,021** | 286 |
| `process-io` | 1 | 156 | 160 | **166** | 153 |
| `process-io` | 2 | 308 | 300 | **322** | 300 |
| `process-io` | 4 | 625 | 594 | **653** | 616 |
| `process-io` | 8 | 1,221 | 1,076 | **1,242** | 1,200 |
| `process-mixed` | 1 | 189 | 194 | **204** | 192 |
| `process-mixed` | 2 | 402 | 396 | **426** | 398 |
| `process-mixed` | 4 | 568 | 752 | **874** | 554 |
| `process-mixed` | 8 | 572 | 1,471 | **1,763** | 552 |

- CPU and mixed work: Ractors scale with SolidEngine (about 6.9× Sidekiq on
  `process-cpu` and 3.1× on `process-mixed` at concurrency 8), while threads stay
  GVL-bound at the Sidekiq level. SolidEngine is +20% to +24% ahead of Redis at
  concurrency 8.
- I/O work: all clients are within about 15% of each other because the wait
  dominates; SolidEngine is on par with or slightly ahead of Sidekiq.
- Footprint at `process-cpu`, concurrency 8 (workers / Redis / SolidEngine MiB):
  Sidekiq 28.8 / 6.0 / –; SolidJobs + Redis 32.4 / 6.0 / –; SolidJobs + SolidEngine
  54.8 / 6.0 / 7.3. Single process, N Ractors: the Sidekiq column is one process, not N.
- Reports: `benchmark_sidekiq_solid-jobs/results/ruby-4.0.7-solid-engine.md` and
  `.csv`. Command: `RBENV_VERSION=4.0.7 BENCHMARK_SCENARIOS=process-cpu,process-io,process-mixed bundle exec rake comparison`.

### SolidRedis backend re-run (solid-redis 1.0.13, Ruby 4.0.7)

Second run with the local `solid-redis` 1.0.13 checkout wired into the benchmark
bundle (`SOLID_REDIS_PATH`, default `../solid-redis`; the previous run resolved
1.0.12 from rubygems). Only Sidekiq and SolidJobs + SolidRedis (Ractors) were run
(144 cases, median of 6, 0 errors). The SolidEngine column is the run above, for
comparison.

| Scenario | Concurrency | Sidekiq | SolidJobs + SolidRedis | SolidJobs + SolidEngine |
|---|---:|---:|---:|---:|
| `process-cpu` | 1 | 282 | 266 | **285** |
| `process-cpu` | 2 | 281 | 490 | **565** |
| `process-cpu` | 4 | 292 | 946 | **1,109** |
| `process-cpu` | 8 | 291 | 1,603 | **2,021** |
| `process-io` | 1 | 154 | 160 | **166** |
| `process-io` | 2 | 307 | 302 | **322** |
| `process-io` | 4 | 604 | 566 | **653** |
| `process-io` | 8 | 1,172 | 998 | **1,242** |
| `process-mixed` | 1 | 185 | 192 | **204** |
| `process-mixed` | 2 | 400 | 397 | **426** |
| `process-mixed` | 4 | 566 | 746 | **874** |
| `process-mixed` | 8 | 573 | 1,468 | **1,763** |

- SolidRedis scales like SolidEngine but stays 10–20% below it on CPU and mixed work
  (concurrency 8: 1,603 vs 2,021 on `process-cpu`, 1,468 vs 1,763 on `process-mixed`),
  and is still 5.5× Sidekiq (threads) on `process-cpu` and 2.6× on `process-mixed`.
- On `process-io` SolidRedis is within about 15% of Sidekiq and below it at
  concurrency 4–8 (998 vs 1,172 at 8); SolidEngine matches or beats Sidekiq.
- The SolidEngine column comes from a separate run on the same machine, so
  differences of a few percent are within run-to-run noise.
- Reports: `benchmark_sidekiq_solid-jobs/results/ruby-4.0.7-solid-redis-1.0.13.md`
  and `.csv`. Command:
  `RBENV_VERSION=4.0.7 BENCHMARK_CLIENTS=sidekiq,solid-jobs BENCHMARK_SCENARIOS=process-cpu,process-io,process-mixed bundle exec rake comparison`.

### Mixed Workload (`process-mixed` — CPU + I/O)

| Concurrency | Sidekiq (jobs/s) | SolidJobs (jobs/s) | SolidJobs Scaling |
|---:|---:|---:|---:|
| 1 | 178 | 195 | 100.0% |
| 2 | 402 | 419 | 107.4% |
| 4 | 567 | 822 | 105.4% |
| 8 | 578 | **1,816** | **116.3%** |

*At 8 concurrency, SolidJobs delivers **3.1× the throughput** of Sidekiq on mixed workloads.*

### I/O Workload (`process-io`)

| Concurrency | Sidekiq (jobs/s) | SolidJobs (jobs/s) | SolidJobs Allocations/job |
|---:|---:|---:|---:|
| 1 | 151 | **158** | 58 |
| 2 | 302 | **311** | 54 |
| 4 | 593 | **604** | 50 |
| 8 | 1,121 | **1,133** | 52 |

### Stress test: concurrency 4, 8 and 16

Run with `bundle exec rake stress` (5,000 pre-seeded jobs per case, medians of
3 runs; `STRESS_CONCURRENCY`, `STRESS_REPETITIONS` and `STRESS_JOBS` override
the defaults). It writes a Markdown report and a CSV for plotting curves.

| Workload | Concurrency | Sidekiq (jobs/s) | SolidJobs (jobs/s) | Ratio | Sidekiq CPU | SolidJobs CPU |
|---|---:|---:|---:|---:|---:|---:|
| `process-cpu` | 4 | 295 | 1,021 | 3.5× | 100% | 358% |
| `process-cpu` | 8 | 288 | 1,916 | 6.7× | 100% | 683% |
| `process-cpu` | 16 | 293 | 2,117 | 7.2× | 100% | 875% |
| `process-mixed` | 4 | 557 | 792 | 1.4× | 99% | 144% |
| `process-mixed` | 8 | 567 | 1,656 | 2.9× | 101% | 305% |
| `process-mixed` | 16 | 568 | 3,073 | 5.4× | 101% | 590% |
| `process-io` | 4 | 595 | 574 | 0.96× | 21% | 28% |
| `process-io` | 8 | 1,177 | 1,053 | 0.89× | 31% | 43% |
| `process-io` | 16 | 2,295 | 1,932 | 0.84× | 48% | 75% |

- Sidekiq stays flat near one core on CPU and mixed work at every level, while
  SolidJobs keeps scaling; CPU gains flatten past 8 because the machine runs out
  of cores.
- On pure I/O (sleep) work, Sidekiq's threads are slightly faster at these
  levels and use less CPU. SolidJobs is not faster on I/O-bound jobs.
- Latencies in the report measure the drain of the pre-seeded backlog, not
  steady-state latency. Per-job execution p99 stayed under 10 ms for both.
- Zero errors in all 54 measurements.

*Environment: Ruby 4.0.7 (arm64-darwin27); Sidekiq 8.1.7; SolidJobs 0.5.0.*

### Client Enqueue Throughput

| Concurrency | Sidekiq Enqueue (jobs/s) | SolidJobs Enqueue (jobs/s) | Sidekiq Bulk (jobs/s) | SolidJobs Bulk (jobs/s) |
|---:|---:|---:|---:|---:|
| 1 | 22,497 | 24,125 | 249,694 | 204,206 |
| 2 | 24,691 | 43,201 | 286,079 | 354,652 |
| 4 | 24,137 | 66,750 | 291,407 | 617,298 |
| 8 | 23,462 | **90,956** | 285,176 | **852,909** |

Compared with SolidJobs 0.4.0 on the same benchmark matrix, individual
enqueue throughput improved by 2.2–4.3%. Bulk throughput at 8 concurrency
improved by 3.5%. CPU scaling efficiency at 8 Ractors improved from 94.0% to
96.2%.

### Memory & Allocations

- **Peak RSS:** Comparable processing footprint at 8 concurrency (42.5 MiB for
  SolidJobs and 41.9 MiB for Sidekiq on CPU tasks).
- **Allocations:** SolidJobs produces fewer object allocations per task (48 vs
  108 allocations/job on CPU tasks, 41 vs 60 on individual enqueue), reducing
  GC pressure. CPU-task allocations fell by 36% from SolidJobs 0.4.0.

*Environment: Ruby 4.0.1 (arm64-darwin25); Sidekiq 8.1.7; SolidJobs 0.4.1.
Fresh process per measurement; medians of six runs; zero benchmark errors.*
