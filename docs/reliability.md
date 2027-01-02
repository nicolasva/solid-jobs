# Reliability model

SolidJobs uses a namespaced Redis-backed at-least-once state machine:

```text
READY
  |
  | atomic claim
  v
CLAIMED ---- fenced completion ----> removed
  |
  +---- application error ----> RETRYING or DISCARDED, then completion
  +---- graceful timeout -----> READY
  +---- node crash -----------> claim retained
                                  |
                                  +---- recovery ----> READY, or DISCARDED after
                                                       too many crashes
```

Ready tasks live in `solid_jobs:channel:<name>`. Each executor owns at most one
claimed-task list and one claim journal entry:

```text
task_id      stable across replay
claim_token  unique per execution attempt
node_id      owning server identity
executor_id  owning Executor Ractor
channel      destination used by recovery
attempt      monotonically increasing execution count
claimed_at   wall-clock claim time
```

A ready payload has a short-lived publication barrier while its
`job.enqueued` and `job.journaled` events are emitted. Executors leave marked
payloads in READY until the publisher removes the marker. Markers expire after
30 seconds, so a publisher crash can delay a task but cannot strand it.
Meanwhile, executors take the next tasks of the channel, up to the 20th. A longer
row of marked payloads, such as a batch whose publisher crashed, stops the
channel for 5 seconds. Then each attempt to claim a task moves 20 of them behind
the others.

Completion and requeue are fenced by `claim_token`. Their Lua scripts verify
that the executor still owns the current journal generation before changing
state. A delayed or revived executor cannot complete or requeue a newer claim.

The envelope retains its canonical `channel`, allowing another node to restore
it, byte for byte, after its owner dies. Recovery uses node liveness and
heartbeat, never claim age alone, so a legitimate long-running task is not
stolen. See "When a server is gone" below.

## Failure boundaries

- Planned or retrying, once due: the task stays in its sorted set until one
  atomic script moves it to READY or to the quarantine (see below).
- Before claim: the task remains in `solid_jobs:channel:<name>`.
- After claim or during `execute_task`: the task remains claimed.
- After the application effect but before completion: recovery replays it.
- Redis unavailable, or refusing the write, once the task has run: see "Settling
  a task" below.
- Whatever the code of the application raises, also `exit`, it ends the task, never
  its Engine. The task is retried or discarded even if its `retry_delay` raises, which
  gives it the default delay, or its final-failure callback. Both are logged.
- A process that a task forks without a block ends where the task ends, with the status
  of `exit`, or with 1 after an error. It never comes back to the server.
- Graceful shutdown: the active task may finish within the configured timeout;
  otherwise it is interrupted and requeued.
- `SIGKILL`: recovery relies exclusively on Redis state.

This design favors no task loss over duplicate suppression. Exactly-once side
effects require application-level idempotency.

Known gaps, which older versions have as well, to be closed by later versions:

- a catalog `requeue` of a task that has moved meanwhile, or whose publication
  gets no reply, can leave the task twice (R03a).

An Engine only reads the Redis of `config.redis`. A server therefore refuses to
start when one of its channels is in another one (B01, since 0.8.0): its tasks
would wait there for ever. A program that only publishes is not checked, and the
other Redis needs its own servers. See "A second Redis" in the README.

## When a server is gone

Each server writes a beat every 5 seconds, and Redis forgets it after 60. The
schedulers of the other servers read how long a server has been silent, and give
the tasks that it had taken back to their channels when:

- it has been silent for 60 seconds, or
- it has been silent for 15 seconds, that is three beats, and its process is no
  longer on this host.

So the tasks of a server that has crashed come back after 10 to 25 seconds if
another server runs on the same host, and after about a minute otherwise. A
clean stop does not have to wait: it gives its tasks back itself.

- **Only Redis measures the silence.** The clocks of the hosts do not matter.
- **A server first makes sure that beats arrive.** It only judges the others once
  its own beats have reached Redis for 15 seconds without an interruption. After
  an outage of Redis, all servers look dead, and those that live need a moment to
  beat again.
- **A beat that has vanished has 15 seconds to come back.** Redis can lose all beats
  at once while the servers go on: it starts again on a copy that is more than a
  minute old, its clock jumps, or it evicts its keys. A scheduler only believes that
  a beat has expired once it has found the server silent for 15 seconds. This does
  not delay the tasks of a server that has crashed, because its beat is old long
  before it expires.
- **A server that starts** takes back the tasks of the servers of its own host
  that are gone. It leaves the other hosts to its scheduler, for the same reasons:
  if they have been gone for a long time, their tasks come back 30 to 45 seconds
  after the start.
- **`SolidJobs.recovery!` judges at once**, without these precautions. Do not call it
  right after an outage of Redis.
- **One task is moved at a time**, by a script that checks that it is still there.
  Two servers that recover the same node never give a task back twice, and a
  reservation that this node makes meanwhile stays.
- **A task that Redis refuses to move stays claimed**, for example when the key of
  its channel is not a list. An error is logged at most once per minute, the
  other tasks come back, and this one is tried again at each tick.

Silence is no proof of death. A server that still works is taken for a dead one,
and the tasks that it is running start a second time, when:

- it alone cannot reach Redis for more than 60 seconds, while the others can;
- its machine is suspended for more than 60 seconds, and goes on afterwards;
- it shares its host name with another container, which does not see its process,
  and is silent for more than 15 seconds; an outage of Redis of 15 seconds is
  enough if the other container starts right after it. Give each container its own
  host name, as Docker and Kubernetes do unless they are told otherwise.

When such a server ends one of these tasks, its claim token is out of date: it
cannot complete the new claim, and logs `Claim fencing rejected stale completion`.
No timeout can exclude this second run, so tasks have to be idempotent.

Up to 0.8.0, an outage of Redis of more than a minute was enough: each server
took back the tasks that all the others were running. So was a clock one minute
late. And a server whose process was not visible was taken for dead at once. Up to
0.9.0, so was a quick restart of Redis on a copy more than a minute old.

## When a part of a server ends by itself

A server has a heartbeat, a scheduler, an Engine per unit of `concurrency`, and the workers
of SolidEngine. Each works until the server is told to stop. One that ends before has met a
defect of SolidJobs, or a task has ended its thread, and the server cannot replace it. Since
0.11.0, the server no longer goes on without it:

- This part logs `has ended by itself`, with its name, the reason and the task that it was
  running, and emits `worker.degraded`.
- The command `solid-jobs` then stops as after `TERM`: the other tasks in progress have
  their `shutdown_timeout`. It ends with status 1.
- The task of the part that has ended comes back like one of a server that has crashed, for
  example when the next server starts on the same host. With SolidEngine, it comes back once
  its lease has ended.

**Run the command under a supervisor that starts it again.** With systemd,
`Restart=on-failure` and `RestartSec=5`: without this pause, systemd gives up after five
starts within ten seconds. With Docker, a restart policy such as `on-failure`. Kubernetes
does it unless it is told otherwise.

**A program that runs a `Conductor` itself** has to look at `running?` now and then. It
becomes false as soon as a part has ended, but the other parts still work until the
program calls `stop`. So do not write `conductor.stop if conductor.running?`: `stop` does
nothing when there is nothing to stop. `abandoned` then names the part that has ended, and
this `Conductor` refuses to start again: create another one.

Up to 0.10.3, the server went on with the parts that were left and still said that it was
running. Without an Engine, it ran nothing more. Once the heartbeat had ended, each Engine
ended at its next task.

**Almost nothing that a task does ends its Engine**, but these do:

- it calls `Thread.exit`;
- it fails, and another program has published it with a number that Ruby reads but cannot
  write, such as `1e400`;
- it takes all the memory, or makes Ruby itself crash. The whole process ends at once.

A task that raises `Interrupt` or another `SignalException` itself only fails, like one that
calls `exit`. Ruby raises the signals of the system in the main thread of the process, where no
server runs a task: `TERM` still stops the server. Up to 0.12.0, such a task ended its server if it
ran in a thread, on SolidEngine.

The log names the task, except in the last case. If it does this each time, it goes to the
discarded tasks, as follows.

## When a task ends its server each time

A task can take all the memory, or make Ruby itself crash. Its server ends, another one takes
the task back, and it happens again. Up to 0.11.0, this had no limit, and a long task that ran
next to it could never end. Since 0.12.0, a task in Redis comes back `max_crashes` times, 3 by
default. After one crash more, it goes to the discarded tasks.

```ruby
SolidJobs.configure do |config|
  config.max_crashes = 3 # nil: it comes back each time, as up to 0.11.0
end
```

**A crash is the end of a server, or of one of its Engines, while it was running the task.** A
server that ends so cannot say it. The one that takes the task back counts the crash, in the
same script that moves the task:

- The crashes of a task are in `solid_jobs:crashes:<id>`, one field for each, with the claim
  token as its name. A call that is sent again, or two servers that take back the same task,
  count one crash. A restart of all the servers changes nothing.
- Redis forgets them 72 hours after the last one, and when the task is discarded.
- The limit is the one of the server that ran the task. It is in the claim.

**A task is only discarded if it was running alone at its last crash.** Redis does not know
which of the tasks in progress has ended the server. Once a task has reached the limit, and
others were running at one of its crashes, it runs alone the next time:

- The server that finds it takes no other task, gives those that it already runs 60 seconds to
  end, then runs it. The log says `lets job … run alone`.
- If it ends well, that was all. If its server ends, it is discarded.
- After 60 seconds, the other Engines go on. If the server ends later than that, next to other
  tasks, nothing is decided, and the task is alone for twice as long the next time, up to 68
  hours.
- Two such tasks never run together on a server: the second one goes behind the others of its
  channel. The other servers go on as usual.

So the tasks that ran next to the guilty one are not discarded with it. They run alone once,
and end.

**What is not counted**

| What has happened | What becomes of the task |
|---|---|
| The server was told to stop, then its process was killed before the task had ended | It comes back. The server had marked its claims (`stopping`) |
| Another Engine has ended by itself, and the server stops because of that | It comes back. Only the task of that Engine counts, as if it were alone |
| A start has failed after the task had begun | It comes back |
| The task was only reserved, behind another one (`--prefetch` of Node.js) | It comes back |
| The server was cut off from Redis or suspended, and goes on | The crash counts when another server takes the task back. Once this server ends its run, it withdraws the crash |
| A program takes tasks itself, with `backend.claim` | It comes back. Such a program has no beat, and looks dead while it works |

**What Redis cannot tell from a crash of the task.** These count for the tasks in progress. A
task of which this is the last crash, and which was alone, is discarded by mistake. Its data are
kept: publish it again.

| What has happened | Remark |
|---|---|
| The host is lost, somebody sends `SIGKILL`, or the system ends the server because another process takes the memory | A long task needs four of them within 72 hours of each other |
| A server ends again and again for a reason of its own, for example a faulty release | Repair it, then publish the tasks again. `max_crashes = nil` avoids it, but then nothing is counted at all |
| An earlier task has left a thread or memory behind, and this ends the server | The tasks in progress pay for it |
| The server was told to stop while Redis did not answer | It cannot mark its claims. The log says `could not tell Redis that this server stops` |
| The server has taken the task in the very moment of the stop | The mark can come too early |
| The server is cut off from Redis for more than 60 seconds while it runs, alone, a task that has already reached the limit | The task is discarded although it goes on. Its completion is then refused, and logged |
| Redis starts again on an old copy | The crashes since then are forgotten, like everything else |

**What is kept.** The task is in `SolidJobs::DiscardedTasks` as it was published, with
`exception_type` (`SolidJobs::TooManyCrashes`), `exception_message` and `crash_count`. `requeue`
publishes it again, and its count starts at zero. An error in the log names it.
`after_final_failure` is not called: the code of the application may be what ends the servers.

**The events.** `job.crashed` comes for each crash, with `crashes`, `max_crashes`,
`jobs_in_progress` (how many tasks may have been the cause) and `abandoned`. `node_id` is the
server that has ended, `reservation_id` and `attempt` are those of the claim. Then comes
`job.recovered`, or `job.dead` with `error_class` and `error_message`.

**With SolidEngine**, the engine counts, and differently. Each claim is an attempt, whether it
ends with a failure or with a crash, and a task is dead after `max_failures + 1` attempts, 26 by
default. The engine does not know which task was the cause: a crash costs an attempt to all the
tasks that the server had claimed. With `max_failures: 0`, the first crash ends them all. It
emits no `job.dead` in these cases. On a server that runs tasks of both, one of SolidEngine may
have ended it: a task in Redis needs seven crashes more to be discarded.

**Several versions at the same time.** They understand each other. Servers up to 0.11.0 count
nothing and let no task run alone, so the limit only has its full effect once all servers have
0.12.0. And when an old server takes back a part of the tasks of a new one that has crashed, the
others look as if they had been alone.

## When the reply of Redis is lost

A connection can break, or a timeout end, once a write has left. Nobody can then
tell whether Redis has run it. Since 0.7.0, which requires `solid-redis` 2.0, it
is not sent again unless it is safe to repeat. It raises
`SolidRedis::ConnectionError`, or its subclass `TimeoutError`, and the
`outcome_unknown?` of this error is true.

- **`enqueue` and its variants**: the task may be stored. Enqueuing it again can
  run it twice, giving up can lose it: only the application knows which is worse.
- **The writes of the application**, through `SolidJobs.redis` or
  `SolidJobs.redis_pool`: inside a task, the error is a failure like any other,
  and the task is retried according to its options. Send a write that may run
  twice with `idempotent_call`: it is sent again, as all of them were before.
- **SolidJobs itself** only sends again what it can repeat without harm: the
  completion of a task, its requeue, its retry, its promotion, its recovery. It
  never repeats a reservation. The Engine looks at its own claimed list instead,
  and finds the task that Redis has reserved for it. Redis can also run the
  reservation later, once the Engine has asked again: it then reserves nothing if
  the Engine already has a task, and the Engine finds this one next otherwise.

Up to 0.6.2, every write was sent again. A task could be stored twice without an
error, and an Engine could reserve two tasks and forget the first one until its
node ended.

## Settling a task

Once a task has run, one or two writes settle it: the retry or the discarded
task if it failed, then the completion. A paused Engine gives its task back
with a requeue.

- **Redis is away, or refuses the write** (`LOADING`, `READONLY`, `NOREPLICAS`,
  a missing ACL permission): the Engine repeats the same write every 0.1 s until
  Redis confirms it. The task does not run again meanwhile, and the Engine takes
  no other one. It logs `could not settle job` at the first failure, then at
  every 100th. These writes are safe to repeat: completion and requeue only act
  for their `claim_token`, and a retry is the same sorted-set member each time.
- **The Engine has to stop meanwhile**: it gives up, and the claim stays.
  Recovery puts the task back into its channel once this node is gone, so the
  task runs again.
- **The shutdown timeout ends**: the interruption only reaches the code of the
  application, that is the task, its callbacks and the instrumenter. It never
  cuts a call to Redis, whose outcome would then be unknown. The task goes back
  to its channel if it has neither finished nor been stored as a retry or as a
  discarded task.
- **`reliable_fetch = false`**: Redis knows nothing of the claim, so a requeue
  is sent only once. If it fails, the task may be lost, and an error is logged.

Delivery stays at-least-once. After a long outage, a task can still run again:
- the outage only concerned this server and was longer than the heartbeat TTL
  (60 s), so another node judged this one dead;
- Redis had stored the retry but its reply was lost, and the outage was longer than
  the retry delay: the retry may already have been promoted when it is stored again.

## What the next attempt receives

The arguments of a task are ordinary objects, and a task can change them. When it fails, SolidJobs
reads `arguments` again from the exact text that was reserved, before it decides and after each
callback. The task that is stored, retried or discarded therefore has the arguments that were
published, also in nested values. All other fields are those of the envelope at that moment:
`failure_count`, `first_failed_ms`, `last_failed_ms`, the error, the channel, and what an
interceptor has added.

A task that succeeds pays nothing for it. SolidEngine keeps the published bytes itself. When a
server crashes, or when Redis does not answer at the end of an attempt, the claim still holds the
published text: the task runs again from there too.

`retry_on` of Active Job publishes a new job. Rails writes the arguments then, as they are now.

## Scheduled and retrying tasks

Planned (`solid_jobs:planned`) and retrying (`solid_jobs:retries`) tasks are
sorted-set members scored by their due time. On each tick the scheduler reads
the due members in score order **without removing them**, and moves each one
with a single Redis script:

```text
PLANNED / RETRIES --- PROMOTE (one script) -----> READY, behind a publication barrier
        |
        +------------ QUARANTINE (one script) --> solid_jobs:quarantine:raw / :meta
        +------------ held: the channel routes outside this Redis keyspace; stays in place
```

`PROMOTE` checks the type of every key before its first write, because Lua
has no rollback. It then moves the exact member only if it is still in its set
with a due score: `ZREM`, publication barrier, `SADD` of the channel name and
`LPUSH` of the new payload happen in the same script. A task therefore never
leaves its set without reaching READY, and a late call cannot move an
identical member that was scheduled again for later. Publication interceptors
are not run again (they ran when the task was first published).

**Lost replies and replays.** SolidRedis sends a promotion again after a
connection error, because SolidJobs declares it safe to repeat, and a reply can
be lost after the script ran. Promotion handles both without a blind retry:

- Each call carries a random owner token, stored in the task's publication
  barrier (`solid_jobs:publication:<id>`) by the same script that moves the
  task. The barrier lasts 30 seconds, or less once the scheduler releases it.
- A replay that finds the member gone and its own token in place returns
  success without writing anything.
- A replay after those 30 seconds finds neither the member nor its token, and
  writes nothing. The member itself is the guard: a lost reply never pushes a
  task to READY twice, whatever the delay.
- When the scheduler sees a connection error, or an error reply (which can
  also answer SolidRedis's replay of a call that already ran), the next tick
  settles the call, however long Redis was unreachable in between:
  - its token in place: the call succeeded; `job.enqueued` and
    `job.journaled` are emitted and the barrier is released;
  - the member still in its set: the call has not moved it, and the member is
    promoted again with a new token. If the first call still runs later, only
    one of the two moves the task;
  - otherwise the outcome stays unknown: the scheduler logs
    `SolidJobs promotion outcome unknown` with the job ID and never publishes
    the task again.

  In the last two cases the task can reach READY without its two events, and
  is then reservable once its barrier expires.
- A quarantine call is settled the same way: if its entry exists in
  `solid_jobs:quarantine:raw`, the call ran and `job.quarantined` is emitted;
  otherwise it did not, and a member that is still due is quarantined again.
- The check itself can fail:
  - after a connection or protocol error, the call is checked again at the
    next tick;
  - after an error reply (for example an ACL that refuses the key, or a server
    that is still loading), it is not checked again, because the refusal can
    last and must not stop the other tasks. Its outcome stays unknown: the
    scheduler logs `outcome unknown` at most once per minute and set, then
    goes on with the other calls and due tasks.

  No task is lost in either case. If the call ran, the task is in READY once
  and is reservable once its barrier expires, but its two events are missing
  (for a quarantine, the entry is listed without its `job.quarantined`
  event). If it did not run, the member is still in its set and is tried
  again.

Promotion moves each scheduled entry to READY at most once and never loses
it; execution stays at-least-once. Nothing here makes task execution
exactly-once.

**Malformed entries** (invalid JSON, not an object, invalid `task` or
`arguments`, or not encodable again) are moved byte for byte to
`solid_jobs:quarantine:raw`, with the source set, a fixed reason code, the
time, and the job ID and channel when they can be read in
`solid_jobs:quarantine:meta`. Parser messages are not stored, because they can
quote payload bytes. `SolidJobs::QuarantinedTasks` lists, deletes and
requeues the entries; `IntegrityCheck` reports them as `QUARANTINED`.

The same quarantine receives what the Engines find in a channel, and Recovery in
a claimed list, that is not a task: invalid JSON, not an object, or no `id` (and
for Recovery no `channel`). Redis and Ruby both have to be able to read a task,
and they do not refuse the same JSON: Ruby stops at 100 nested levels, and Redis
does not read half of a surrogate pair. An entry with an invalid `task` or
`arguments` is taken as a task there, and fails like any other. With
`reliable_fetch = false`, an entry that only Ruby refuses is lost if the server
ends before it has written it to the quarantine, or if Redis refuses to store it.

**Held entries.** A due task whose channel now routes to a backend outside the
primary Redis keyspace is not migrated: it stays in its set, the read offset
moves past it, and `job.promotion_blocked` is emitted at most once per task per
minute. At most 1,000 entries per set and tick are skipped (held, or refused by
Redis); the next tick resumes after the last one. `SolidJobs::HeldTasks` lists
them. See "Switching a channel" in the README. The tasks of a Redis backend
with its own `url:` are also held while the scheduler cannot compare its
keyspace with the primary one (see "Redis ACLs"); the other tasks are promoted.

**Errors.** Recovery and promotion run as separate phases of each tick, so an
error in one does not stop the other. A connection error is logged once per
tick, other errors at most once per minute per phase and error class, and the
scheduler keeps running at its normal interval. An error reply on one entry
(for example a channel key of the wrong type) does not stop the tick: the
other entries are still promoted, and the next tick settles the call as
above. A call refused before it wrote anything leaves the entry due, and a job
behind it can wait one more tick.

**Redis ACLs.** A restricted Redis user needs two key families that 0.6.0 did
not use: `solid_jobs:quarantine:*` and, when a Redis backend has its own
`url:`, `solid_jobs:probe:*`. Without the first, malformed entries stay in
their set or, behind the tasks, in their channel; the other tasks are still
promoted and run, and the log names the refusal. Without the second, the
due tasks of that backend are held, and the other ones are promoted. A warning
names the backend and the keys to allow. The scheduler compares the keyspaces
again after 30 seconds, so the held tasks leave their set once the ACL is
corrected. A server that starts makes the same comparison: without an answer it
starts, with this warning. A user whose commands are allowed one by one also
needs `PTTL` and `LLEN`: without them, the tasks of crashed servers do not come
back, and the log names the command. Since 0.12.0, this also holds for `HGETALL`,
`HLEN`, `HVALS`, `HEXISTS` and `PEXPIRE`, and the key family `solid_jobs:crashes:*` is
new. Without it, the tasks come back and no crash is counted: a warning says so.

**Rolling upgrades.** A 0.6.0 scheduler still removes due entries before
publishing them. Both versions can run side by side: when a 0.6.0 node wins a
race, the 0.6.1 call writes nothing. The 0.6.0 node keeps its own risks (a lost
reply or a crash can lose the task) until it is upgraded.

## Startup isolation

The server does not claim work while components are booting. Heartbeat,
Engine, and Timer Ractors initialize their local configuration and Redis
pool, report `READY` exactly once, and wait behind
`SolidJobs::StartupBarrier`:

```text
BOOTING -> ALL_READY -> RUNNING
    \-------> BOOT_FAILED -> cleanup
```

Boot failure is terminal. Already-ready components receive `:abort`, close
their local resources, and never enter their claim loops. Cleanup is
idempotent.

The heartbeat writes the first beat of the node before it reports `READY`.
Recovery takes back the tasks of a node without a beat, so no Engine may claim
one earlier. A server that cannot write this beat does not start, and a start
that is aborted removes its node. The scheduler of a running server never takes
back the tasks of its own node, even if its last beat has expired (a suspended
process, a long outage of Redis). When every channel of a server is paused, its
Engines wait, and look again every 5 seconds.

The Engines work as soon as the barrier is open, before the `:startup` hooks of the
application have ended. If a hook or another backend then makes the start fail, the
server stops as described in "Bounded shutdown" before `Conductor#start` raises the
error: its jobs end, and its node is removed. Its `:shutdown` hooks are not called.

## Ruby versions and Ractors

Run servers on Ruby 4.0.7 or later. Ruby 3.3 and 3.4 have three defects that stop
a Ractor, or the whole process, without any error. Ruby 4.0 no longer has them:

- **A thread that ends can freeze its Ractor.** When another thread of the same
  Ractor is ready at that moment, Ruby can mark it as running although nothing
  runs it ([correction](https://github.com/ruby/ruby/commit/ef2bb61018)).
- **A thread that waits for a socket can freeze the whole process.** When the
  answer comes at the very moment when this thread falls asleep, Ruby can count
  it as running twice
  ([correction](https://github.com/ruby/ruby/commit/8d8159e7d8)). On 3.3, this
  concerns `IO#wait_readable` and `IO#wait_writable`; on 3.4, a read that waits
  without a time limit, such as `IO#gets`. `IO.select` does not have this risk.
- **A message sent with `move: true` can freeze the whole process.**
  `test/support/ractor_barrier_repro.rb` shows this without SolidJobs or Redis.

Up to 0.6.1, servers ran into the first two. The heartbeat could stand still after
some minutes of work, since 0.5.0; on 3.3, the whole server could too. A minute
later its node looked dead, and the other servers ran its current jobs a second
time: about one job out of a hundred, in a test of eight minutes with two servers.
An Engine could miss the end of the server in the same way.

Since 0.6.2, no Ractor of a server starts or ends a thread while it works, and
each has a single thread at work (with SolidEngine, a second one wakes up now and
then to extend the lease of a long job). They wait for the replies of Redis,
SolidEngine and the warm workers in a way that is safe on each Ruby, which needs
`solid-resp-ractor` 0.1.7. One dangerous wait is left on 3.3, when a connection is
opened.

**The code of the application can still freeze an Engine, or the whole server**,
on 3.3 and 3.4: a job or an instrumenter that starts threads (`Thread.new`,
`Open3`, `Process.detach`), or that waits for the network in a dangerous way, as
`Net::HTTP` does on 3.3. The node of a frozen Engine still looks alive, so its job
only runs again once the server is gone. `Conductor#start` warns when several
Engines run on such a Ruby.

**Before Ruby 4.0, a Ractor only has room for one waiting thread.** When two threads of
the same Ractor wait for other Ractors, one of them never wakes up again. On 3.4, `require`
waits for the main Ractor in this way, and so does a constant that is only loaded when it
is used (`autoload`). Up to 0.10.2, the stop was a message that a second thread of each
Engine waited for. Once a job had waited for another Ractor, the Engine no longer heard
it, and went on with the next jobs until the server gave it up, which cut the last one.
On 3.2, it was sometimes the job that never woke up again. Since 0.10.3, the orders of
the server come through a pipe. Two threads of the same job can still disturb each other
in this way. With `execution_mode = :thread`, two jobs of SolidEngine can too, because
they share the main Ractor.

**Ruby 4.0 can take two threads of a Ractor for one.** It numbers the threads and fibers of
each Ractor from 1, but the number of the first thread comes from the Ractor that creates it
([correction](https://github.com/ruby/ruby/commit/bde63b65b7), in Ruby 4.1). When another
thread gets this number too, a `Mutex` that both use raises `deadlock; recursive locking`
instead of waiting. Up to 0.10.3, a server that only has channels of SolidEngine could lose a
worker in this way, when a job ended while its lease was being extended. And a job that shares
a `Mutex` with threads that it starts could fail, once in each Engine. Since 0.11.0, each
Ractor of a server uses this number up when it starts. Only in an application that has started
more than a thousand threads and fibers before its server, such a job can still fail once. A
Ractor that a job creates has the same defect.

**A job should not use `fork`.** Ruby 4.0 refuses it in a Ractor. Ruby 3 allows it, but in
a process with several Ractors, the new process can stay inside `fork` for ever, with or
without a block, and the job waits for it. `spawn` and `system` are safe on each version.
A server can fork safely if all its jobs run in threads (`redis_execution_mode` and
`execution_mode`): it then has a single Ractor.

**Redis behind a host name.** Since Ruby 3.4, `Socket.tcp` starts threads to look
up a host name. When Redis restarted, some Engines of 0.6.1 then stood still for
good, on 3.4 and on 4.0. A server now sets `Socket.tcp_fast_fallback = false`
when it starts. This holds for its whole process: a connection tries the
addresses of a host one after the other, as it did before Ruby 3.4. It is not
done on macOS, where some versions of Ruby could then not connect
([bug 22223](https://bugs.ruby-lang.org/issues/22223)): use `127.0.0.1` rather
than `localhost` there.

## Redis channels in threads

With `config.redis_execution_mode = :thread`, the Engines, the heartbeat and the scheduler are
threads of the main Ractor. Claims, retries, recovery and the stop follow the same code and the
same rules, and `rake test:threads` runs the tests of the server in this mode. The defects of
Ruby 3.3 and 3.4 with several Ractors do not concern such a server. What changes:

- **The jobs share the lock of Ruby with the heartbeat.** Measured with 25 threads that all
  compute, the longest silence of a server was 7 seconds, and 12 with 50 threads. Another
  server takes its jobs after 60 seconds, or after 15 when its process has gone. Only a single
  call in C that keeps the lock for about a minute could cause that: the job would then run
  twice. Ractors are not safe from it either, because Ruby stops them all for its garbage
  collector: a sort of 40 million numbers gave a silence of 13 seconds in a thread, and of 27
  in a Ractor.
- **A job that refuses to stop is cut.** `shutdown_timeout` seconds after the stop, a job gets
  `ExecutionHalt`, and goes back to its channel. If it rescues this and goes on, its thread is
  ended `STOP_GRACE` seconds later, its server names it, and the next server runs the job again.
- **A crash of Ruby takes all the jobs in progress of the process**, as with Ractors. With
  [several processes](#several-processes), those of the others go on.
- **A job of Active Job with steps** (`ActiveJob::Continuable`, Rails 8.1) sees the stop of its
  server at its next step, and goes on from there later.

## Memory on Linux

The memory of a server grows during its first hours, then stays level: Ruby collects its dead
objects rarely, and the allocator of glibc keeps what is free in pieces. In runs of 8 and 24 hours
with a small Rails application, a process of `--processes 3` stayed near 120 MB on Ruby 4.0, a
server of one process near 170 MB, and no leak was found
([figures](https://github.com/nicolasva/solid-jobs/blob/main/docs/specs/active-job-redis/COMPARISON.md#memory)).
Measure yours over several hours before you set a limit.

`MALLOC_ARENA_MAX=2` in the environment of the server makes this smaller. SolidJobs does not set it:

- with the channels in threads, it took 6 to 10 % less memory, with no clear effect on the speed;
- with Ractors, 28 to 38 % less, but jobs that allocate much were 15 to 22 % fewer a second, and
  took about 40 % longer. Use it there only if memory matters more than speed.

## Several processes

With `solid-jobs --processes N`, each process is a server of its own for Redis, with its own
identity, beat and claims. All that this document says of a server holds for each of them. The
first process watches them:

| What happens | What follows |
|---|---|
| A process ends, by a crash of Ruby, `SIGKILL` or `exit!` | Its jobs go back at once, and another process starts. The crash counts for [`max_crashes`](#when-a-task-ends-its-server-each-time) |
| Its successors end within a minute too | Each one starts later than the last: after 1, 2, 4 seconds, up to 30 |
| None of the processes could start at all | The whole server ends with status 1 |
| A job keeps the lock of Ruby for long, in one call in C | The first process keeps its claims alive in Redis: no other server takes its jobs |
| A process gives no sign of life for `frozen_process_timeout` seconds (600) | It is killed, and its jobs go back. A job of a single call in C that is longer needs a higher value |
| The first process is killed | The others see it at once and stop, as after `TERM`. The supervisor starts everything again |
| `TERM` or `INT` | Each process stops within `--timeout`, as below. One that is still there more than 15 seconds after this time is killed |
| `TSTP` | No process takes a new job, and one that ends is not replaced |
| The server is told to stop from the web page or by `Node` | Only this process stops, and is not replaced. The first process ends with the last one |
| Redis does not answer | The first process tries again. Should it end before, another server takes the jobs back, as after any crash |

A supervisor must watch the first process, and give it 20 seconds more than `--timeout` before it
kills it. With Docker and Kubernetes, one process for each container stays the simplest;
`--processes` then shares the memory of one application.

**A job can run more than once**, with this option as without: a process that is killed after
the work and before the acknowledgement leaves a job that runs again. In the trials that kill
processes at random (`docs/specs/active-job-redis/chaos.rb`), no job was lost, and up to 6 in a
thousand ran more than once.

## Bounded shutdown

`Conductor#stop` tells all components to end at once, and returns when the last
job has ended. A job has `shutdown_timeout` seconds; then it is interrupted and
goes back to its channel. (With SolidEngine it is not interrupted: once the
process is gone, its lease expires and it is delivered again.) The heartbeat
ends last, so that no other server takes a job that still runs here.

A component that has not ended `Conductor::STOP_GRACE` (5) seconds after
`shutdown_timeout` is abandoned: an error is logged, and `Conductor#abandoned`
contains its name, as well as the name of one that had ended by itself. All
components share this deadline; only the heartbeat may need up to five seconds
more. Such a `Conductor` refuses to start again.

The command `solid-jobs` then ends at once with status 1, after the `at_exit`
handlers of the application. A program that runs a `Conductor` itself has to call
`exit!` in this case: Ruby waits for all its Ractors before a process ends.

The command obeys a signal as follows:

- While the application is loaded, `TERM` and `INT` end the process at once. Nothing
  has started yet.
- While the server starts, they wait until it has started, then stop it. A start
  that fails still ends with status 1.
- During the stop, another `TERM` or `INT` is ignored. The jobs in progress keep the
  time of `--timeout`: some supervisors send each signal twice.

If Ruby blocks the whole process, nothing in it can end it. Let a supervisor
kill a process that outlives its timeout, as systemd, Docker and Kubernetes do.

## Configuration scope

`SolidJobs.config` and the testing mode are Ractor-local, not thread-local.
Every thread and fiber inside a Ractor shares its configuration, while each
Ractor owns isolated mutable state and Redis connections.

The command `solid-jobs` and the Ractors of a server write their log to `$stdout`
line by line. A program that runs a `Conductor` itself keeps its own setting: call
`$stdout.sync = true` there to see its lines at once too when the output is a file
or a pipe.

## Integrity auditing

Fault tests can reconcile known task IDs against every Redis-backed state:

```ruby
report = SolidJobs::IntegrityCheck.call(
  expected_job_ids: submitted_task_ids,
  acked_key: "test:completed",
)

raise report.inspect unless report.ok?
```

The report separates lost tasks, unexpected tasks, inconsistent claim
journals, dangling attempt indexes, duplicate active states, and malformed
envelopes. Completion removes the task's attempt index atomically; requeue
retains it so recovery increments the same attempt sequence.

## Backpressure and channels

Each Engine owns at most one claim and claims only immediately before
execution. A node with concurrency `N` therefore holds at most `N` active
claims, regardless of channel depth.

Channel order defaults to `:weighted`:

- `:weighted` uses bounded weighted round-robin;
- `:priority` checks channels in declaration order;
- `:shuffle` samples the configured weighted channel list.

Paused channels are excluded before claiming.

## Retry storms

Retries use capped exponential backoff with equal jitter. For failure `n`, the
ceiling is `min(retry_base_delay * 2**(n - 1), retry_max_delay)` and the delay
is distributed between half and all of that ceiling. Defaults are 15 seconds
and one hour. A `retry_delay` callback that raises, or returns `NaN` or an
infinite delay, gets this delay too, and the reason is logged.
