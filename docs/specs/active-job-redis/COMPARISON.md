# Active Job on Redis: threads, processes, warm workers, Sidekiq

2026-12-31. After the audit, which is on the local branch `audit-active-job-redis`. Nothing here is published.

| | What it is | State |
|---|---|---|
| threads | `redis_execution_mode = :thread`: one server, its Engines are threads | written, qualified with Rails |
| processes | `--processes N`: the application is loaded once, then forked; each process is a server in threads and takes its jobs from Redis itself; the first one runs no job and watches | written, qualified with Rails |
| warm workers | what SolidJobs has today for tasks: a Ractor takes the job and sends it through a socket to a process that is ready | [adapted](warm.rb) for the trial only |

## Beside Sidekiq

[Script](compare.rb), [output](compare.txt). The same jobs, with Active Job 8.1 and Active Record, a throwaway PostgreSQL and Redis; Sidekiq 8.1.8, the free version. Ruby 4.0.7 on macOS, two runs on a loaded machine: orders of magnitude.

| | SolidJobs, 1 x 10 threads | Sidekiq, 1 x 10 | SolidJobs, `--processes 4`, 4 x 10 | Sidekiq, 4 processes x 10 |
|---|---:|---:|---:|---:|
| jobs that wait 20 ms for PostgreSQL | 422 to 434 /s | 317 to 439 /s | 1,714 to 1,743 /s | 1,400 to 1,750 /s |
| jobs that compute | 66 to 71 /s | 76 to 78 /s | 249 to 281 /s | 230 to 344 /s |
| jobs that do nothing | 4,358 to 4,726 /s | 1,008 to 2,635 /s | 4,655 to 8,902 /s | 9,883 to 13,468 /s |
| memory | 70 MB | 60 to 67 MB | 300 MB | 258 to 266 MB |
| a job kills its process: it runs again after | 17 s | never | **0.4 s** | never |
| the two other jobs of this process | run again | lost | run again | not tried |
| stop with jobs of 30 s, limit of 5 s | 5 s, jobs given back | 5 s, jobs given back | 5 s, jobs given back | not tried |

- **About the same speed for real jobs on macOS**: the differences are within those of two runs of the same program.
- **SolidJobs itself costs a little more.** The machine was too loaded for reliable speeds on Linux, where most of them were in favour of Sidekiq. The processor time of each job depends less on the load:

| Processor time for each job, 1 x 10 | SolidJobs, macOS | Sidekiq, macOS | SolidJobs, Linux | Sidekiq, Linux |
|---|---:|---:|---:|---:|
| does nothing | 0.58 to 0.61 ms | 0.49 to 0.51 ms | 1.56 to 1.65 ms | 1.04 to 1.15 ms |
| waits 20 ms for PostgreSQL | 0.94 to 0.99 ms | 0.75 to 0.90 ms | 1.95 to 2.27 ms | 1.75 to 1.76 ms |

  It counts for an application with thousands of very short jobs in a second, not for one whose jobs last some milliseconds. The speed on Linux has to be measured again on a quiet machine before anything is announced.
- **No job lost with its process.** The free version of Sidekiq takes a job out of Redis before it runs it. SolidJobs keeps it until its end. The price is that it can run twice.
- Memory of four processes on Linux: 151 to 157 MB with `--processes 4`, 220 to 222 MB with four processes of Sidekiq. On macOS, `--processes` saves none.

## Qualified with a real Rails application

`rake test:rails` starts Rails 8.0 or 8.1 with its own Redis and PostgreSQL: reloader, `CurrentAttributes`, `retry_on` and `discard_on`, mailers, planned jobs, `perform_all_later`, two databases, jobs with steps, the size of the pool, the stop. `SERVER="--processes 2"` runs the same tests with processes. It showed defects, now corrected: a task kept the `CurrentAttributes` of the job before it, tasks were not loaded again after a change, jobs with steps did not see the stop, and `gem "solid-jobs"` alone did not load.

[chaos.rb](chaos.rb) publishes jobs while it kills, freezes and stops the processes, the first ones included, and silences Redis: two servers of three processes.

| Ruby | 4.0.7 | 4.0.7 | 3.4.4 | 3.3.12 | 3.2.2 |
|---|---:|---:|---:|---:|---:|
| Jobs | 3,794 | 7,727 | 7,397 | 8,229 | 7,314 |
| Missing | 0 | 0 | 0 | 0 | 0 |

In each run, 2 to 43 jobs ran more than once: this is what happens after a crash.

The control, with `reliable_fetch = false`, lost 26 jobs, and the script saw it.

## Warm workers: not for Active Job

- **A job that is longer than the limit (30 s) counts as failed while it still runs**, and runs again later: shown with a limit of 2 s and a job of 5 s, which ended and was also waiting for a retry.
- The stop of the server does not reach the job. One worker only runs one job at a time, and each one loads the application by itself: 733 MB for 12.
- A worker that has gone makes the jobs fail until somebody starts it again.

They stay what they are for the tasks that use them today.

## Life signal of a server in threads

[Script](beat.rb), [output](beat.txt). 25 threads that all compute: 6.6 s at most without a beat; 50 threads: 11.8 s. Another server takes the jobs after 60 s, or after 15 s when the process has gone. One sort of 40 million numbers: 13 s in a thread, 27 s in a Ractor. With `--processes`, the first process prolongs the claims of a silent one.

## Not done

Runs of several hours; Linux on x86-64; the speed on a quiet Linux machine; the checks on GitHub; a publication of `perform_all_later` in one request; `--processes` with Ractors. A job that raises `Interrupt` itself ends its server, as with SolidEngine in threads.
