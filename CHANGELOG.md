# Changelog

All notable changes to this project will be documented in this file.

## [0.13.0] - 2027-01-02

The jobs of Active Job can run on the channels of Redis. Upgrade if some of your channels are on
SolidEngine, or if a task changes its arguments while it runs: read "Changed" first.

### Fixed

- **A task whose result SolidEngine refuses for now no longer runs a second time.** When the
  engine answers `overloaded` or `shutting_down`, for example while the server restarts, or
  when it cannot be reached, the worker asks again while the lease lasts. It gave up at the
  first refusal. When the answer is lost, the request is not sent again: the engine decides,
  as before. `job.acknowledged`, `job.retry_scheduled` and `job.dead` are only sent once the
  engine has confirmed them, and only such jobs are counted as processed.
- **One lost renewal no longer costs a running job its lease.** The worker gave up at the
  first failure of any kind, a cut connection included: the job then ran a second time
  somewhere else when it was longer than its lease. The renewal is now tried again until the
  lease has ended or the engine says that the reservation is over, and the log names the job.
- After a refusal or a failure, a worker waits longer each time, at most a second, and the log
  gets one line in 30 seconds. A channel that is refused does not keep the others waiting.
- A job that another program has pushed, whose payload is not one of ours, is kept as dead by
  the engine at once. It came back at the end of each lease, up to its last attempt.
- The first request after a restart of the server no longer fails: the client sees that its
  connection has been closed before it uses it.
- A connection attempt has a time limit. An address that does not answer kept a worker or a
  publication waiting for more than a minute.
- An answer that is cut short is refused. A push could be reported as a duplicate for it.
- **SolidJobs can be loaded after Active Job or Rails.** `require "solid_jobs"` failed there with
  ``undefined method `config'``: a Rails application whose Gemfile loads it did not start.
- **Each attempt starts from the arguments that were published**, nested arrays, hashes and strings
  included. On the channels of Redis, a task that changed its arguments and then failed was stored
  with the changed ones: the next attempt received them, and so did `RetryTasks` and
  `DiscardedTasks`. An amount could be added twice. A job of Active Job could be discarded too
  soon, because Active Job counts its errors there. See "Changed" below.
- **A task in a thread that raises `Interrupt` or another signal itself only fails**, as in a
  Ractor. It ended its server. The signals of the system still stop the server: Ruby raises them in
  the main thread, where no task runs.
- `config.active_job.queue_adapter = :solid_jobs` is found by Rails, in the application and in the
  `solid-jobs` program. It was registered after Rails had looked for it. The README now says where
  the jobs of Active Job can run: in threads.

### Added

- **Active Job runs on the channels of Redis**, with `config.redis_execution_mode = :thread`
  (`--redis-execution-mode thread`, or `redis_execution_mode:` in the YAML file). The server then
  uses threads instead of Ractors for these channels, also for tasks whose code cannot run in a
  Ractor. Nothing changes without this setting, nor does `execution_mode` change its meaning. A
  server with Ractors now warns at its start that the jobs of Active Job will fail there, and
  their error names the setting.
- **`solid-jobs --processes N`** (or `processes:` in the YAML file): N servers in threads, forked
  from one application that is loaded once. The first process replaces one that has ended, gives
  its jobs back at once, and kills one that is frozen (`config.frozen_process_timeout`, 600
  seconds). The hooks `before_fork` and `after_fork` are for the connections of the application.
- In a Rails application, a job or a task in a thread runs inside the reloader of Rails: its code
  is loaded again in development, and `CurrentAttributes` of the task before do not stay. This
  also changes the channels of SolidEngine with `execution_mode = :thread`.
- A job of Active Job with steps sees the stop of its server, in threads: `stopping?` always
  answered false.
- A server in threads warns when a pool of Active Record is smaller than its concurrency.
- `gem "solid-jobs"` in a Gemfile is enough: Bundler did not find the file to load, and
  `require: "solid_jobs"` was needed. It still works.
- `auth_token:` in the definition of a SolidEngine backend, for a server that asks for a token
  on TCP.
- Every error of the SolidEngine client answers `outcome_unknown?`: true if the engine may
  have done what was asked. After a push, `job_id` names the job: pushed again under this
  `id`, it exists once, as long as the engine remembers it (`jobs.completed_retention_ms`
  after its end, 60 seconds by default).
- `enqueue_many(..., ids:)`: the application can choose the identifiers. On SolidEngine, a list
  whose publication has failed can be published again without a second job, within the same time.

### Changed

- **What a task, an interceptor or a callback writes into `envelope["arguments"]` is no longer kept
  for the next attempt**, on Redis. A task that used it to remember how far it had come must write
  that somewhere else, for example in its database. The number of failures, the last error, the
  times, `retry_channel` and the other fields that an interceptor adds to the envelope are kept as
  before. An interceptor that decrypts the arguments in place no longer leaves them decrypted in
  Redis. Tasks that already wait for a retry start from what is stored now.
- `retry_delay` and `after_final_failure` receive the published arguments, on both backends. They
  received what the task had left. The jobs on SolidEngine were already run again as published.
- `retry_on` and `retry_job` of Active Job do not change: Rails publishes a new job there, with the
  arguments as the job has left them, like with every other adapter.
- `timeout:` of a SolidEngine backend (5 seconds by default) is the limit of a whole request,
  connection included. It was the longest silence between two parts of an answer.
- A SolidEngine backend with a wrong address scheme is refused when it is built, no longer at
  its first request.
- The error `has ended by itself` also names a program that ends without `Conductor#stop` as a
  possible reason. It only spoke of `Thread.exit`, although each part of the server logs it then.

## [0.12.0] - 2026-12-29

Before you upgrade, if the Redis user of your servers is restricted: allow it the new keys
`solid_jobs:crashes:*`. If its commands are allowed one by one, it also needs `HGETALL`, `HLEN`,
`HVALS`, `HEXISTS` and `PEXPIRE`: without them, the tasks of crashed servers do not come back.

### Added

- **A task that ends its server each time no longer comes back for ever.** A task that took all
  the memory, or that made Ruby crash, ended one server after the other, and the long tasks that
  ran next to it never ended. In Redis, it now comes back `config.max_crashes` times, 3 by
  default, then goes to the discarded tasks, with the reason and the number of its crashes.
  `config.max_crashes = nil` keeps the former behavior.
  - The crashes are counted in Redis, once each, in the script that gives the task back. A
    restart of all the servers does not reset them.
  - The other tasks do not pay for it. A task is only discarded if it was running alone at its
    last crash: from its third one on, if others were running too, the server runs it alone.
  - A stop is no crash, even if the process is killed before its tasks have ended. A server that
    was only cut off from Redis withdraws the crash.
  - See "When a task ends its server each time" in `docs/reliability.md`, also for what cannot be
    told from a crash, and for SolidEngine, which counts by itself.
- The event `job.crashed`, for each crash of a task in Redis. `job.dead` also comes for a task that
  is discarded because of them. `after_final_failure` is not called in this case.

### Changed

- The next task of a server can wait: while a task that may have ended several servers has to run
  alone, for 60 seconds or, after more crashes, longer. A warning in the log names it.

## [0.11.0] - 2026-12-29

Before you upgrade, make sure that something starts `solid-jobs` again when it ends with
status 1, such as systemd with `Restart=on-failure` and `RestartSec=5`.

### Changed

- **A server no longer goes on without a part that has ended by itself.** When an Engine, the
  scheduler, the heartbeat or a worker of SolidEngine ended because of a defect, or because a
  task had ended its thread, the server went on and still said that it was running. Without an
  Engine, it ran nothing more. Now, this part logs an error with its name, the reason and the
  task that it was running. The command `solid-jobs` lets the other tasks end, then ends with
  status 1. The task comes back like one of a server that has crashed. See "When a part of a
  server ends by itself" in `docs/reliability.md`.
- **For a program that runs a `Conductor` itself**, `running?` becomes false as soon as a part
  has ended by itself. The other parts still work until the program calls `stop`, so
  `conductor.stop if conductor.running?` stops nothing in this case: call `stop` without
  asking. `abandoned` then names this part too, and this `Conductor` refuses to start again.
- A task that raises `Interrupt` or another signal itself now fails, as with any other error.
  With SolidEngine and `execution_mode = :thread`, it still ends its worker, and now the server.

### Added

- The event `worker.degraded`, which a part of the server emits when it ends by itself.

### Fixed

- **On Ruby 4.0, a wrong "deadlock; recursive locking".** Because of a defect of Ruby, a `Mutex`
  could take another thread of an Engine for its first one, and raise this error instead of
  waiting. A worker of SolidEngine ended so when a task ended while its lease was being extended,
  every ten seconds by default, and the server went on without it. And a task that shares a
  `Mutex` with threads that it starts could fail, once in each Engine.

These also ended an Engine or a worker of SolidEngine, and no longer do:

- **SolidEngine refuses a request**, for example because it has too much to do or because it
  stops, its host name cannot be found for a while, or it delivers something that another
  program has published and that is not a task. The worker logs a warning and goes on.
- **A task whose retry options cannot be read**, because another program has written them. It is
  discarded when it fails, with a warning. A `failure_count` that cannot be read counts as zero.
- A task that has put into its own arguments what JSON refuses, such as `Float::NAN` or bytes
  that are no text, and then fails. It is stored with the arguments that it was published with.
- A task whose arguments are nested 98 levels deep.
- The end of the heartbeat: each Engine ended at its next task.

With `execution_mode = :thread`, a worker that had ended with an `Interrupt` cut the stop of the
server. And when the application itself stops the server that its `:startup` hook has received,
the command `solid-jobs` now ends. It stayed, without a server.

### Known limit

- A task that ends its server each time, for example with `Thread.exit` or because it takes all
  the memory, comes back at each start. `docs/reliability.md` tells how to take it out.

## [0.10.3] - 2026-12-28

Upgrade if your servers run on Ruby 3 and your jobs load libraries or use Ractors.

### Fixed

- **On Ruby 3, an Engine hears the stop again after a job has waited for another Ractor.** On
  3.4, `require` in a job does that too, and so does a constant that is only loaded when it is
  used. Such an Engine went on with the next jobs, although the server had to stop. The server
  gave it up after `shutdown_timeout` and five seconds more, and ended with status 1. The job in
  progress was cut, and ran again later. The same goes for the workers of SolidEngine in
  Ractors, for the order to take no more jobs (`TSTP`), and for the scheduler when an
  instrumenter waits for a Ractor.
- On Ruby 3.2, a job that waits for another Ractor no longer stands still for ever.
- On Ruby 3, a server with an Engine for Redis and `execution_mode = :thread` for SolidEngine
  never ended when a job of SolidEngine waited for a Ractor during the stop.
- The order to take no more jobs (`TSTP`) stopped the whole server when one of its Engines had
  already ended.

## [0.10.2] - 2026-12-28

Upgrade if a task of yours can raise something else than a `StandardError`, such as
`NotImplementedError`.

### Changed

- With SolidEngine and `execution_mode = :thread`, a task that calls `exit` or `abort` no
  longer ends the whole server: the task fails, as with any other error. Send `TERM` to the
  server to stop it.

### Fixed

- **What a task raises no longer ends the Engine that runs it.** Something else than a
  `StandardError` still did: `NotImplementedError`, an endless recursion, `exit`, a file that
  cannot be loaded. The server went on without this Engine, and once it had none left, it ran
  nothing more and still said that it was running. After its restart, the task came back and
  did the same again. The task now fails: it is retried or discarded, and its error is
  stored. The same goes for a `retry_delay`, for an `after_final_failure` and for the workers
  of SolidEngine. Only a task that raises `Interrupt` or another signal itself, or that calls
  `Thread.exit`, still ends its Engine.
- An error whose method `message` raises ended the Engine as well. It is now stored with the
  message "(its message cannot be read)".
- **A process that a task forks without a block ends where the task ends.** When it raised an
  error in the task, or simply returned from it, it came back to the server as a second one:
  it took the next jobs, through the same connections and under the same identity, while the
  task waited for its end. The same goes for a `retry_delay` and an `after_final_failure`.

### Known limit

- Before Ruby 4.0, an Engine no longer hears the stop once a job has waited for another
  Ractor. On Ruby 3.4, `require` in a job does that too: load the libraries when the
  application starts. On Ruby 3.2, a job that waits for another Ractor sometimes never ends.
  Older versions of SolidJobs have this limit as well, see "Ruby versions and Ractors" in
  `docs/reliability.md`. This section now also tells why a job should use `spawn` rather
  than `fork`.

## [0.10.1] - 2026-12-28

Upgrade if one of your tasks has a `retry_delay` or an `after_final_failure`.

### Fixed

- **A `retry_delay` or an `after_final_failure` that is written as a block, like in the
  README, no longer ends the Engine that calls it.** Ruby refuses such a block in a Ractor.
  The first failure of the task ended its Engine, or its worker with SolidEngine. The server
  went on without it, and once it had none left, it ran nothing more and still said that it
  was running. After its restart, the task came back and did the same again. Only the workers
  of SolidEngine with `execution_mode = :thread` could use the blocks.
- A `retry_delay` or an `after_final_failure` that raises no longer ends the Engine or the
  worker either. The error is logged; the task gets the default delay, or is discarded as
  usual.
- With SolidEngine, a `retry_delay` that is not finite ended the worker, and with a negative
  one the task never came back. They now give the default delay and an immediate retry, as
  with Redis.

### Added

- SolidJobs logs a warning when it loads a class with such a block that cannot run in a
  Ractor, because it uses a local variable whose value can change. The server then does
  without the block. See "Failure handling" in the README.

## [0.10.0] - 2026-12-27

If you start servers with `--environment`, read the first point before you upgrade.

### Changed

- **`solid-jobs --environment production` now loads the application in this environment.**
  It set `RAILS_ENV` and `RACK_ENV` only once the application was loaded. When they were
  not set elsewhere, Rails was loaded in development, with the database of development.
- The command `solid-jobs` installs its signal handlers before the `:startup` hooks run. A
  hook that installs its own one for `INT`, `TERM`, `TSTP`, `TTIN` or `INFO` now replaces
  that of the command.

### Fixed

- **A server that is stopped while it starts no longer cuts jobs.** Its Engines work before
  its `:startup` hooks have ended, but until then `TERM` ended the process at once. The jobs
  came back later and ran again. The server now ends its start, then stops as usual.
- **A server whose start fails no longer cuts jobs.** A hook that raised or called `exit`,
  or an unknown second backend, ended the process while its Engines were working. Their
  jobs now end first, and the node is removed.
- When the start had failed and a component did not stop, the process stayed for ever. It
  ends with status 1.
- A second `Conductor#start` is refused, as before, but no longer makes the server forget
  its components. `#stop` returned at once, and they went on working.
- The messages of the command itself are in the log at once. A buffer held them back, on
  Linux often until the end.

## [0.9.1] - 2026-12-27

Upgrade if several servers share a Redis.

### Fixed

- **A quick restart of Redis on an old copy no longer makes servers run their current jobs
  twice.** When the copy was more than a minute old, all beats were gone, and the server
  whose own beat came back first took the others for dead. The same happened when the
  clock of Redis jumped by more than a minute, when Redis evicted the beats, or when
  suspended servers woke up together. A scheduler now gives a beat that has vanished 15
  seconds to come back. An older server still does it: this only holds once all of them
  have this version.

### Changed

- When a server starts and another host has been gone for a long time, the jobs of that
  host come back after 30 to 45 seconds, no longer 15 to 25. After a crash that running
  servers have seen, nothing changes.

## [0.9.0] - 2026-12-27

Upgrade if several servers share a Redis: after an outage of Redis of more than a
minute, versions up to 0.8.0 run their current jobs a second time. Read the first point
before you upgrade.

### Changed

- **The jobs of a crashed server come back after 10 to 25 seconds on the same host, no
  longer at once.** A server is gone when it has missed three beats and its process is no
  longer there. Until now the second condition was enough, and a server in another
  container with the same host name could lose its jobs while it was running them. For the other
  hosts, nothing changes: about a minute. See "When a server is gone" in
  `docs/reliability.md`.
- A server that starts takes back the jobs of the crashed servers of its own host only.
  Its scheduler does the same for the other hosts, once its own beats have reached Redis
  for 15 seconds.
- `SolidJobs::QuarantinedTasks` also lists entries of channels and of crashed servers, with
  two new reasons, `missing_id` and `missing_channel`. Their `source` is the name of the
  list.
- A Redis user whose commands are allowed one by one also needs `PTTL` and `LLEN`. Without
  them, a server runs, but the jobs of the crashed ones do not come back; its log says so.
- `SolidJobs::Backends::Redis#claim` returns `nil` until the previous job that it has given
  for this channel is settled. It gave a second one, and the first could no longer be
  completed.

### Fixed

- **An outage of Redis of more than a minute no longer makes servers run their current jobs
  twice.** No beat was left, so each server took all the others for dead, and gave the jobs
  that they were running back to their channels. An older server still does it: this only
  holds once all of them have this version.
- A server whose clock is more than a minute late no longer loses its current jobs to the
  others. Only Redis measures how long a server has been silent.
- **A job without an `id` no longer ends the Engine that takes it.** Two such jobs were
  enough to stop a server with two Engines. It goes to the quarantine.
- An entry of a channel that is not valid JSON is no longer deleted, but goes to the
  quarantine. If Redis refuses that, for example to a user without the right to
  `solid_jobs:quarantine:*`, it stays in the channel, behind the jobs.
- An entry that is not a job, in the list of a crashed server, no longer keeps the jobs of
  all crashed servers from coming back. It goes to the quarantine; it was deleted.
- A job that Redis refuses to give back to its channel, because this key is not a list, is
  no longer deleted. The other jobs come back, and the server starts.
- **A server whose channels are all paused no longer loses its Engines.** Nothing ran after
  the resume until it was started again.
- Jobs no longer stay behind when Redis runs a reservation after the Engine has given up
  waiting for it. They only ran once the server had ended.
- A server that was taken for dead by mistake keeps the jobs that it reserves meanwhile.
- A job of a crashed server no longer waits for another 30 seconds when the reply of Redis
  is lost.

## [0.8.0] - 2026-12-27

Read the first two points before you upgrade if `config.backends` names a Redis with
its own `url:`. For every other configuration nothing changes.

### Changed

- **The `url:` of the default backend is no longer ignored.** With
  `config.backend = :main` and `main: {adapter: :solid_redis, url: "..."}`, and no
  `channel_backends`, the jobs went to the Redis of `config.redis`, without a word. They
  now go to the Redis of the `url:`. To keep them where they are, remove the `url:`.
- **A server does not start when one of its channels is in another Redis than its own.**
  It raises `SolidJobs::ConfigurationError` with the names of the channels and both
  addresses. An Engine only reads the Redis of `config.redis`: until now, these jobs
  waited for ever, without a message. Give both the same address, or remove the `url:`, or
  take the channel out of `config.channels` and run it with a server of that Redis. Jobs
  do not move from one Redis to the other: let the old servers finish them first. If the
  two cannot be compared, the server logs a warning and starts.
- A named Redis with the address and the user of `config.redis` uses its connections, and
  with them its options, such as timeouts and the parameters of TLS. It opened others, with
  the default options.

### Fixed

- A job published to a named Redis can no longer start before its events `job.enqueued`
  and `job.journaled` are out, as in the main Redis.
- `enqueue` to a named Redis no longer raises an error when the job is stored and only the
  release of its barrier has failed. An application that tried again stored it twice.

## [0.7.0] - 2026-12-26

Read the first point before you upgrade: when the reply of Redis is lost, `enqueue`
now raises an error, although the job may be stored.

### Changed

- **Require `solid-redis` 2.0, which no longer sends a write again when its reply is
  lost.** Redis may already have run it. The call raises `SolidRedis::ConnectionError`,
  or its subclass `TimeoutError`, and the `outcome_unknown?` of this error is true. This
  concerns `enqueue` and its variants, and the writes of your own code through
  `SolidJobs.redis` and `SolidJobs.redis_pool`. Send a write that may run twice with
  `idempotent_call`. See "When the reply of Redis is lost" in `docs/reliability.md`.
- If your application uses `solid-redis` directly, or another gem that requires 1.x,
  they have to accept 2.0 as well.

### Fixed

- A job is no longer stored twice, and then run twice, when the reply to its
  publication is lost.
- A job no longer stays behind when the reply to its reservation is lost. The Engine
  took another one, and the first only ran once the server had ended.

## [0.6.2] - 2026-12-26

Upgrade servers that run on Ruby 3.3 or 3.4 without delay: with 0.5.0 to 0.6.1,
they can run jobs twice in normal operation. On Ruby 3.4 and 4.0, servers can also
lose Engines when Redis restarts.

Ruby 4.0.7 or later remains the recommended version for servers: on 3.3 and 3.4,
some jobs can still freeze their Engine, or the whole server. See "Ruby versions
and Ractors" in `docs/reliability.md`.

### Fixed

- **The heartbeat no longer freezes on Ruby 3.3 and 3.4.** On these versions, a
  thread that ends can freeze its Ractor, and the heartbeat started three of them
  for each beat. After some minutes of work it stood still, without an error. A
  minute later, the other servers took this server for dead and ran its current
  jobs a second time: about 500 of 50,000 jobs, in a test of eight minutes with
  two servers. None with this version, in the same test. Ruby 3.2 and 4.0 were
  not concerned (SJ-C-04).
- **A whole server no longer freezes on Ruby 3.3** because of the way in which its
  Ractors waited for the replies of Redis, SolidEngine and the warm workers. Its
  jobs were also run a second time by the other servers. This needs
  `solid-resp-ractor` 0.1.7, which SolidJobs now requires (SJ-C-04).
- A server that works ends when it is told to, on Ruby 3.3 and 3.4 as well. An
  Engine could miss the signal, for the same reason as the heartbeat, and the
  process stayed until it was killed.
- A restart of Redis no longer freezes Engines on Ruby 3.4 and 4.0 when Redis is
  reached by a host name. Ruby then starts threads for each connection; the
  server turns that off for its whole process (`Socket.tcp_fast_fallback`), except
  on macOS. See "Ruby versions and Ractors" in `docs/reliability.md`.
- Channels of SolidEngine: a single thread extends the leases of all jobs of a
  worker. There was one for each job, which could freeze workers on Ruby 3.3 and
  3.4.
- `stop` returns when the last job has ended. As soon as a job was running, it
  used to wait for the whole `shutdown_timeout`.
- All components share one deadline when a server stops: `shutdown_timeout` plus
  5 seconds. Each of them used to have four times this delay for itself.
- `stop` also ends the other components when one of them had failed. It raised
  `Ractor::ClosedError` before, and the heartbeat went on.
- The heartbeat also beats when it receives more events than it can handle, for
  example with a slow instrumenter.

### Added

- `Conductor#abandoned` contains the names of the components that did not end.

### Changed

- When a component does not end, the command `solid-jobs` ends all the same, at
  once and with status 1. The process used to stay, or to end with status 0.
- A `Conductor` whose components did not all end refuses to start again.
- `Conductor::STOP_RESENDS` and `Engine#busy?`, which nothing uses any more, are
  gone.
- A server needs less processor time for each job. With SolidEngine on Ruby 3.3
  and 3.4, it is also much faster: about 1,200 jobs per second instead of 155 and
  315, with eight workers and jobs of 5 ms.

## [0.6.1] - 2026-12-26

### Security

- Require `solid-redis` 1.0.14, which fixes a security defect
  ([GHSA-g8f7-hq5f-c2vh](https://github.com/nicolasva/solid-redis/security/advisories/GHSA-g8f7-hq5f-c2vh)).
  Upgrade both gems together.

### Fixed

- The command `solid-jobs` runs until a signal ends it, then exits with status 0.
  Since 0.4.0, it ended by itself about a second after its start (`private method
  'remote_signal'`, or `unsupported signal 'SIGINFO'` on Linux), without waiting
  for its jobs. It also stays up while Redis is away, obeys the signals sent to
  its node, and always stops its server (SJ-C-01). On Ruby 3.3 and 3.4, a server
  that was working can stay blocked once it is stopped, as any `Conductor` did
  before: see "Bounded shutdown" in `docs/reliability.md`.
- The gem contains the two files of the warm pool. Since 0.5.0, a job routed to
  a warm worker raised `LoadError` when it was enqueued from an installed gem.
  The README shows how to start the workers from there (SJ-G-01).
- A server no longer runs a job twice just after its start. Its node has a beat
  before an Engine can claim a job, and its scheduler never takes back the jobs
  of its own node (SJ-R-04). A start that is aborted removes its node.
- Once a job has run, its Engine repeats the write that settles it (retry,
  discarded job, completion or requeue) until Redis confirms it, and takes no
  other job meanwhile. Up to 0.6.0, a connection lost at that moment made the
  job run again, or ended the Engine while the server still looked healthy.
- An error reply of Redis (`LOADING` after a restart, `READONLY`, `NOREPLICAS`,
  a missing ACL permission) no longer ends an Engine or the heartbeat.
- The interruption at the end of `shutdown_timeout` only reaches the code of
  the application: the job, its callbacks and the instrumenter. It no longer
  cuts a call to Redis, and a job that has finished, or whose retry is stored,
  no longer goes back to its channel as well.
- A `retry_delay` of `NaN` ended the Engine, and an infinite one parked the job
  for ever. Both are replaced by the default delay, with a warning.
- `requeue` on a planned, retrying, discarded or ready job publishes the job
  before it removes it: a failure in between no longer loses it.
- The publisher checks that the replies of Redis fit its commands, and raises
  `SolidRedis::ProtocolError` otherwise. An error while the publication barrier
  is released is only logged: the job is published by then.
- A call to SolidEngine that is interrupted (`Timeout.timeout`, `Thread#raise`,
  `Thread#kill`) closes its connection. The next calls no longer fail with
  `unexpected request id` although the engine had run them.
- An error whose message is not valid UTF-8 no longer ends the Engine that runs
  the job, then the one of the next server. The bytes that cannot be read are
  replaced when the retry or the discarded job is stored.
- The log lines of the Engines, the scheduler and the heartbeat are written at
  once when the output of the server is a file or a pipe. They stayed in memory
  until the process ended, and were lost if it was killed. The same holds for
  what a job prints in an Engine.
- Recovery gives a job back exactly as it was written. A job without a
  publication field (enqueued by a version before 0.5.0, or written by another
  program) was rewritten by Redis: its numbers were rounded to 14 digits, and
  its empty lists became empty objects.
- A job whose publication was not finished (its publisher died, or Redis refused
  the last step) no longer stops its channel for 30 seconds: the next jobs go
  first, and it keeps its place. A batch of 20 jobs or more in this state is
  moved behind the other jobs once it is 5 seconds old.
- Due planned and retrying jobs are promoted to their channel by one atomic
  Redis script that reads before it removes. A lost reply, a cut connection or
  a killed scheduler no longer loses a job, a replayed command no longer
  pushes it twice, and a malformed entry no longer kills the scheduler
  (SJ-R-01). A call whose reply is lost, or whose replay gets an error reply,
  is checked at the next tick, so its events (`job.enqueued` and
  `job.journaled`, or `job.quarantined`) are still emitted when it ran. If
  Redis answers that check with an error (for example an ACL that refuses the
  key), the scheduler logs `outcome unknown` at most once per minute and set,
  does not check the call again, and keeps promoting the other due jobs. See
  "Scheduled and retrying tasks" in `docs/reliability.md`.
- The scheduler runs Recovery and promotion as separate phases: an unexpected
  error in one no longer stops the other or ends the scheduler loop. Errors
  are logged at most once per minute per phase and error class.
- Six integration tests defined inside `ensure` blocks were never run. They
  now run, and a test inventory fails the suite if a test method is nested
  again.
- Without `SOLID_ENGINE_BIN`, the SolidEngine reliability tests no longer hide
  a teardown `NoMethodError` behind their skip.

### Added

- Quarantine for planned and retrying entries that cannot be read as a job:
  `solid_jobs:quarantine:raw` and `solid_jobs:quarantine:meta`,
  `SolidJobs::QuarantinedTasks` (`each`, `size`, `[]`, `delete`, and
  `QuarantinedTask#requeue(envelope)`), `Counters#quarantined`, and the
  `job.quarantined` event.
- `SolidJobs::HeldTasks`, `Counters#held` and the `job.promotion_blocked` event
  for due jobs whose channel routes outside the primary Redis keyspace;
  `HeldTask#requeue` migrates one explicitly.
- `IntegrityCheck::Report#quarantined` (new last member). Quarantined job IDs
  are reported with the state `QUARANTINED`, not as lost.
- Test runs end with a summary (seed, Ruby, Redis, `SOLID_ENGINE_BIN` and its
  SHA-256, Ractors still running, skipped tests). `SOLID_JOBS_TEST_WATCHDOG`
  ends a blocked test, or a run that leaves Ractors running, with exit status
  124 and a diagnostic.

### Changed

- Without an instrumenter, the events of a job are no longer built: 5 to 8 %
  less processor time for a job that does nothing.
- `rake benchmark:hot_path` and `rake benchmark:cpu_scaling` start a Redis of
  their own for each run. They no longer use `REDIS_URL` nor a server on the
  default port, and no longer run `FLUSHDB`.
- The gem only contains `docs/reliability.md` from `docs/`, instead of every
  Markdown file.

### Behavior changes

- A server that cannot write its first beat does not start. Its node appears in
  `solid_jobs:nodes` shortly before the start is complete.
- While Redis refuses the write that settles a job, its Engine waits and logs
  `could not settle job`, at the first refusal and then at every 100th. An
  Engine that is asked to stop gives up and leaves the claim to Recovery, so
  that job runs again.
- With `reliable_fetch = false`, a job that an Engine cannot give back is
  reported by an error log, and no longer ends the Engine.
- `requeue` on a stored job leaves the job where it is when a publication
  interceptor suppresses it. It deleted the job before.
- Publication interceptors are no longer run again when a planned or retrying
  job becomes due. They run once, when the job is published.
- A due job whose channel now routes outside the primary Redis keyspace stays
  in its set (held) instead of being migrated through the other backend. A
  Redis backend with its own `url:` is the primary keyspace when its
  `server_url` matches or a probe key written through the primary connection
  can be read through it.
- A malformed planned or retrying entry is quarantined instead of stopping the
  scheduler. `IntegrityCheck::Report#ok?` is false while the quarantine holds
  entries, as it was for these entries before (`malformed_payloads`).
- Promotion no longer goes through `Publisher#publish`, so the
  `SolidJobs.testing!` modes (`:capture`, `:execute`) no longer apply to it.
  Only a direct `Timer#enqueue_due` call in a Ractor in test mode sees the
  change (the job now moves to READY in Redis); the scheduler Ractor never ran
  in test mode.
- A Redis user restricted by ACL needs access to the new keys
  `solid_jobs:quarantine:*` and, when a Redis backend has its own `url:`,
  `solid_jobs:probe:*`. Without the first, malformed entries stay in their set.
  Without the second, the due jobs of that backend are held and a warning names
  the keys to allow. The other due jobs are promoted in both cases.
- A 0.6.0 scheduler can run next to this version, but keeps its own risks
  until it is upgraded.

## [0.6.0] - 2026-10-19

### Added

- Real-process reliability tests for SolidEngine (worker SIGKILL, lost ACK, server
  restart, clean stop); `Backends::Worker` now survives connection errors while
  settling a job and lets the lease expire for redelivery.
- Backend adapters: `Backends::Base` contract, `Backends::Redis` and
  `Backends::SolidEngine`; `config.backends`, `config.channel_backends` and
  per-channel routing in `Publisher` and `Conductor`.
- `config.execution_mode` (`:ractor` default, or `:thread`): non-Redis backend
  workers run in Ractors, each with its own client, so the backend no longer
  determines CPU parallelism. Ruby 4 is recommended: on 3.4.4 Ractor CPU cost per
  job rises sharply beyond 4 workers.

## [0.5.0] - 2026-10-12

### Added

- Warm worker routing: `enqueue` reroutes tasks holding non Ractor-safe state
  (`Mutex`, `Thread`, `Fiber`, pools) to persistent Unix-socket workers
  (`SolidJobsGenericExecutor`, `script/warm_worker.rb`).

## [0.4.2] - 2026-10-05

### Changed

- Relicense the project from MIT to LGPL-3.0-or-later.

## [0.4.1] - 2026-10-04

### Changed

- Reduce allocations in reliable claims and task dispatch.
- Require SolidRedis 1.0.12 or newer.

## [0.4.0] - 2026-10-03

### Changed

- Keep the independent SolidJobs runtime, envelope, `solid_jobs:` keyspace,
  interceptors, claims, and renamed component vocabulary from 0.3.0.
- Remaining shared names with other Ruby job libraries are limited to
  `version.rb`, Rails Active Job adapter contracts (`ActiveJob`,
  `QueueAdapters`, `enqueue_at`), and generic Ruby methods.

## [0.3.0] - 2026-10-03

### Breaking

- Rename the runtime components to SolidJobs-specific names:
  `Config` to `Blueprint`, `Server` to `Conductor`, `Processor` to `Engine`,
  `CLI` to `Console`, `Testing` to `Lab`, and `Metrics` to `Counters`.
- Rename the task execution callback from `perform` to `execute_task`.
- Rename `Task.enqueue_at` to `Task.schedule_at`. The Active Job adapter keeps
  its Rails-required `enqueue_at` method.
- Rename the Active Job execution task from `ActiveJob::Wrapper` to
  `RailsAdapter::AdapterTask`.
- Rename generic implementation files to match the new component vocabulary.
  `version.rb` remains unchanged as the standard Ruby gem version entry point.
- Remove the remaining generic internal constants `ClassMethods`,
  `EmptyQueueError`, and `Shutdown` in favor of `TaskMethods`,
  `NoCapturedTask`, and `ExecutionHalt`.
- Replace `Node#quiet`, `Node#stop`, and `Node#dump_threads` with
  `Node#request_control(:pause)`, `:shutdown`, or `:backtraces`.

### Changed

- Update the executable, Rails adapter, documentation, benchmarks, and test
  suite to use the new vocabulary consistently.
- Keep the SolidJobs task API, envelope, `solid_jobs:` Redis keyspace, claims,
  interceptors, and failure model introduced in 0.2.0.
- Convert configuration keys using Ruby hash transformations, preserving
  nested values and leaving the original input unchanged.

## [0.2.0] - 2026-10-03

### Breaking

- Replace the previous job API with the independent `SolidJobs::Task` API:
  `enqueue`, `enqueue_after`, `schedule_at`, `enqueue_many`, `execute`, and
  `with_options`.
- Replace the previous payload with a SolidJobs envelope using `id`, `task`,
  `arguments`, `channel`, `run_at`, `created_ms`, and `queued_ms`.
- Move all Redis data into the `solid_jobs:` keyspace. Existing queued data is
  not read or migrated automatically.
- Replace middleware chains with `publish_interceptors` and
  `execute_interceptors`, whose interceptors implement `around(context)`.
- Replace the administrative API with `Counters`, `Channel`, `StoredTask`,
  `PlannedTasks`, `RetryingTasks`, `DiscardedTasks`, `Node`, `Nodes`,
  `Execution`, and `Claims`.
- Replace queue configuration with channels and the `:weighted`, `:priority`,
  and `:shuffle` ordering modes.
- Remove all Sidekiq compatibility aliases and wire-format compatibility.

### Changed

- Claims use UUID task IDs and claim tokens, with generation-fenced completion
  and requeue operations.
- Failure handling uses `max_failures`, `retry_within`, `retry_delay`, and
  `after_final_failure`.
- Lab modes are now `:capture` and `:execute`.

## [0.1.3] - 2026-10-01

### Changed

- Require `solid-redis` 1.0.11 and rely on its `solid-resp-ractor` dependency
  instead of declaring and loading the RESP codec directly.

## [0.1.2] - 2026-10-01

### Added

- `Conductor#start` logs a warning on Ruby < 4 when `concurrency > 1`, pointing
  to the Ruby 3.4 Ractor GC-barrier deadlock and the recommended setups.
- `Conductor#stop` is bounded: components get `shutdown_timeout + STOP_GRACE`
  to return, `:stop` is re-sent up to `STOP_RESENDS` times, then the
  component is abandoned with an error log instead of hanging shutdown.
- `test/support/ractor_barrier_repro.rb`: standalone reproducer of the Ruby
  3.4 Ractor GC-barrier deadlock (no SolidJobs, no Redis).

### Changed

- Conductor-based stress tests are skipped on Ruby < 4: Ruby 3.4's Ractor
  scheduler deadlocks the VM on a GC barrier under cross-Ractor `move:`
  traffic. Multi-Ractor servers are recommended on Ruby ≥ 4.0 (see
  `docs/reliability.md`). CI jobs now time out after 20 minutes.

## [0.1.1] - 2026-10-01

### Fixed

- `SolidJobs.config` and the testing mode are now Ractor-local instead of
  thread-local. Jobs enqueued from threads spawned after configuration (Puma
  workers, Rails request threads) no longer fall back to a default
  `localhost:6379` Redis.

### Changed

- `rake stress` no longer runs the Ruby 3.4 concurrent-startup crash
  reproducer; use `rake startup_torture` explicitly.

## [0.1.0] - 2026-09-30

### Added

- Ractor-oriented client, Engine, Scheduler, Heartbeat, and Conductor runtime.
- Sidekiq-compatible Redis queue keys and open-source job payload format.
- Immediate, scheduled, retry, and dead-job handling.
- At-least-once reservations with atomic journaling, generation-fenced ACK
  and requeue operations, and crashed-process recovery.
- `SolidJobs::IntegrityCheck` for lost jobs, orphaned references, invalid
  reservations, dangling indexes, and impossible duplicate states.
- `SolidJobs::StartupBarrier`, which preconnects every component before
  releasing Processors into their fetch loops.
- Graceful quiet and shutdown handling with requeue of interrupted work.
- Minitest unit, Redis integration, bounded stress, torture, startup-torture,
  and soak suites.
- Reliable-hot-path and CPU-scaling profilers plus the independent Sidekiq
  comparison benchmark.

[0.3.0]: https://github.com/nicolasva/solid-jobs/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/nicolasva/solid-jobs/compare/v0.1.3...v0.2.0
[0.1.3]: https://github.com/nicolasva/solid-jobs/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/nicolasva/solid-jobs/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/nicolasva/solid-jobs/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/nicolasva/solid-jobs/releases/tag/v0.1.0
