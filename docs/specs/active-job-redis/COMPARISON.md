# Active Job on Redis: threads, processes, warm workers

2026-12-31. After the audit, which is on the local branch `audit-active-job-redis`. The owner asked for threads first, then for a comparison with warm processes.
**Threads are written** (`config.redis_execution_mode = :thread`). **Processes are a prototype**, in this folder only. Nothing is published.

| | What it is | State |
|---|---|---|
| threads | one server, its Engines are threads | written, with tests |
| processes | the application is loaded once, then forked; each process is a server in threads and takes its jobs from Redis itself; the first process runs no job and watches | [prototype](processes.rb), 67 lines |
| warm workers | what SolidJobs has today for tasks: a Ractor takes the job and sends it through a socket to a process that is ready | [adapted](warm.rb) for the trial |

## Results

[Script](compare.rb), [output](compare.txt). Real Active Job 8.1 and Active Record, throwaway PostgreSQL and Redis. Each solution is started again one second after its end, as by systemd. The machine was loaded: orders of magnitude.

| Ruby 4.0.7, macOS | Threads, 1 x 10 | Processes, 4 x 10 | Warm workers, 12 |
|---|---:|---:|---:|
| jobs that wait 20 ms for PostgreSQL | 425 /s | 1,662 /s | 307 /s |
| jobs that compute | 37 /s | 141 /s | 79 /s |
| memory | 63 MB | 259 MB | 733 MB |
| the same, Linux | 63 MB | 138 MB | 644 MB |
| a job makes Ruby crash: it runs again after | 18 to 19 s | **0.4 to 0.5 s** | 10 to 14 s |
| the other jobs in progress | all cut, then run again | only those of this process | go on |
| one call in C of 11 to 17 s: longest silence of the server | 20 s | **1 s** | 5 s |
| five jobs cut by the stop inside a transaction of Active Record | no row, 5 jobs given back | no row, 5 jobs given back | not tried |
| stop, jobs of 30 s, limit of 5 s | 5 s, jobs given back | 5 s, jobs given back | **20 s, both counted as failures** |

For the same number of jobs at the same time (12), threads and processes give the same for jobs that wait: 509 and 483 /s. Processes only win for jobs that compute (37 and 91 /s), with a crash, and with a call in C that is long.

## Warm workers: not for Active Job

- **A job that is longer than the limit (30 s) counts as failed while it still runs**, and runs again later: shown with a limit of 2 s and a job of 5 s, which ended and was also waiting for a retry.
- The stop of the server does not reach the job. One worker only runs one job at a time, and each one loads the application by itself.
- A worker that has gone makes the jobs fail until somebody starts it again.

They stay what they are for the tasks that use them today.

## Proposal

1. Threads as they are: the whole need of an application that comes from Sidekiq, with one process.
2. Then processes, as an option of the program (`--processes N`), built on threads. Without it, several ordinary servers should give the same speed (not measured); what it adds is a shared memory, the jobs of a dead process at once, and a life signal that no job can delay.

To be written for it, none of which the prototype proves: a process that is frozen but alive (its jobs would never be taken back, so it needs a limit); a process that ends at each start; the hooks before and after the fork for the connections of the application; signals and `quiet`; the end of the first process; macOS, where a library can refuse to work after `fork` (`gssencmode: "disable"` was needed as a precaution for `pg`); the limit of crashes of a job when the first process gives it back.

## Life signal of a server in threads

[Script](beat.rb), [output](beat.txt). 25 threads that all compute: 6.6 s at most without a beat; 50 threads: 11.8 s. Another server takes the jobs after 60 s, or after 15 s when the process has gone. One sort of 40 million numbers: 13 s in a thread, 27 s in a Ractor.

## Not done

Rails itself with its reloader, 8.0, `CurrentAttributes`, continuations (`stopping?` still answers false), several databases, mailers; `perform_all_later` in one request; a warning when the pool of Active Record is too small; faults of Redis with Active Job; long runs; comparison with Sidekiq. A job that raises `Interrupt` itself ends its server, as with SolidEngine in threads.
