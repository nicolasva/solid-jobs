# Active Job on Redis: threads, processes, warm workers, Sidekiq

2026-12-31, campaigns added on 2027-01-02. Published in 0.13.0.

| | What it is | State |
|---|---|---|
| threads | `redis_execution_mode = :thread`: one server, its Engines are threads | written, qualified with Rails |
| processes | `--processes N`: the application is loaded once, then forked; each process is a server in threads and takes its jobs from Redis itself; the first one runs no job and watches | written, qualified with Rails |
| warm workers | what SolidJobs has today for tasks: a Ractor takes the job and sends it through a socket to a process that is ready | [adapted](warm.rb) for the trial only |

## Beside Sidekiq

[Script](compare.rb), [output](compare_x86_64.txt). The same jobs, with Active Job 8.1 and Active Record, a throwaway PostgreSQL and Redis 8.0; Sidekiq 8.1.8, the free version, whose four processes are started one by one. Ruby 4.0.10, a virtual machine of GitHub with four x86-64 processors and nothing else to do. Medians of five runs.

| | SolidJobs, 1 x 10 threads | Sidekiq, 1 x 10 | SolidJobs, `--processes 4`, 4 x 10 | Sidekiq, 4 processes x 10 |
|---|---:|---:|---:|---:|
| jobs that wait 20 ms for PostgreSQL | 480 /s | 481 /s | 1,879 /s | 1,895 /s |
| jobs that compute | 75 /s | 76 /s | 149 /s | 150 /s |
| jobs that do nothing | 2,606 /s | 2,988 /s | 7,038 /s | 9,438 /s |
| processor time of one that does nothing | 0.39 ms | 0.34 ms | 0.42 ms | 0.35 ms |
| memory, PSS: what it really takes | 67 MB | 60 MB | **150 MB** | 222 MB |
| memory, USS: not shared with another process | 63 MB | 55 MB | **112 MB** | 213 MB |

**When a job kills its process**, with two other jobs in progress, five runs of each:

| | It runs again after | Jobs lost |
|---|---:|---:|
| SolidJobs, `--processes 4` | **0.4 s** | 0 of 15 |
| SolidJobs, one process | 17.1 to 17.6 s | 0 of 15 |
| Sidekiq, four processes | never | 12 of 15 |
| SolidJobs with `reliable_fetch = false` | never | 15 of 15 |

- **The same speed for real jobs.**
- **For jobs that do nothing, SolidJobs takes 15 to 20 % more processor time**, and runs 13 to 25 % fewer of them. This is the price of the guarantee: SolidJobs makes a second exchange with Redis to confirm the end of each job. Without it (`reliable_fetch = false`), which is what the free version of Sidekiq offers, SolidJobs takes 0.29 and 0.34 ms and runs 3,516 and 9,616 /s: a little better than Sidekiq.
- The price of a job that runs again is that it can run twice.
- This says nothing of Sidekiq Pro or Enterprise, which have other ways to keep the jobs and to share the memory.
- Earlier figures, on a loaded computer with macOS and in a container with Linux on arm64: [output](compare.txt).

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

## Runs of 8 and 24 hours

[soak.rb](soak.rb), with a real Rails 8.1 application on Linux arm64, all on commit `f293a41`. Two servers share the jobs: a calm one, whose memory is followed, and one that is killed, frozen, stopped and started again, while Redis falls silent now and then. Every ten minutes, the publication stops until nothing waits, and each job must have written its row.

| | Jobs | Lost | Arguments changed | Ran more than once |
|---|---:|---:|---:|---:|
| 8 h, Ruby 3.4, one process | 3,383,678 | 0 | 0 | 642 |
| 8 h, Ruby 4.0, one process | 3,382,745 | 0 | 0 | 962 |
| 24 h, Ruby 4.0, three processes, 10,163 faults | 1,699,008 | 0 | 0 | 182 |
| memory, four runs of 8 h, Ruby 3.4 and 4.0 | 6,772,401 | 0 | 0 | 1,018 |

- A publication that Redis did not answer may or may not have been stored: 348 in the second run and 1,243 in the third are counted apart, not as lost.
- About half of the jobs went to the calm server.
- One of the memory runs was cut when the machine ran out of memory. It does not count, and was done again from its start. Another one raised a false alarm: the script read the lists one after the other and missed a job that was moving. It now reads them at one moment.

## Memory

No leak was found, on 3.4 or on 4.0. 320,000 jobs that do nothing, with a forced garbage collection: 31.6 MB before and after on 3.4, 32.4 and 32.6 MB on 4.0. After three to four hours of the Rails application, a single collection brings a process back to the live objects of a short trial.

What grows at first is dead objects that Ruby collects rarely, pages that it keeps, and fragmentation. A process of `--processes 3` then stays near 116 MB on 4.0, flat for the last three hours of the 24, and a server of one process near 168 MB; on 3.4 it goes up and down between 81 and 101 MB.

`MALLOC_ARENA_MAX=2`, against the default value, medians:

| | Memory, PSS | Jobs that allocate much | Their median duration |
|---|---:|---:|---:|
| threads, Ruby 4.0 | -10 % | no clear effect | no clear effect |
| threads, Ruby 3.4 | -6 % | -4 %, within the noise | +6 %, within the noise |
| Ractors, Ruby 4.0 | -38 % | -15 % | +44 % |
| Ractors, Ruby 3.4 | -28 % | -22 % | +38 % |

## Not done

The start of a job on an idle server: it looks at Redis every 0.25 s, so a job waits 127 ms (median) and 250 ms (p99) there. Also a publication of `perform_all_later` in one request; `--processes` with Ractors.
