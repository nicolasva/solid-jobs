# Moving a Rails application from Sidekiq to SolidJobs

For the jobs that use Active Job (`class MyJob < ApplicationJob`), on the same Redis. Their code
does not change. Both can work side by side in one application, so a queue can move at a time.

## 1. See what the application takes from Sidekiq itself

```sh
grep -rnE "Sidekiq|sidekiq_options|perform_async|perform_in|perform_bulk" app lib config
```

| What you find | What to do |
|---|---|
| Nothing but the adapter and the initializer | Go on with step 2 |
| `include Sidekiq::Job`, `perform_async` | Rewrite it with Active Job, or with `SolidJobs::Task`, see the README. Or leave it on Sidekiq |
| `sidekiq_options` in a job of Active Job | SolidJobs ignores it. `queue:` becomes `queue_as`, `retry:` becomes `retry_on` and `discard_on` |
| Middleware | Callbacks of Active Job (`around_perform`), or interceptors of SolidJobs |
| `sidekiq-cron`, `sidekiq-scheduler`, periodic jobs | SolidJobs has none: let `cron` or another scheduler call `perform_later` |
| Batches, unique jobs, limits of rate, encryption | SolidJobs has none: these jobs stay on Sidekiq |

**Each job must bear to run twice**, with SolidJobs as with Sidekiq: a server that dies after the
work and before the acknowledgement leaves a job that runs again. With the free version of
Sidekiq, a job that was running in a process that is killed is lost. With SolidJobs it comes back:
jobs that have never run twice before can do so.

## 2. Add SolidJobs, without giving it a job

```ruby
# Gemfile, next to sidekiq
gem "solid-jobs"

# config/initializers/solid_jobs.rb
SolidJobs.configure do |config|
  config.redis = SolidRedis::Config.new(url: ENV.fetch("REDIS_URL"))
  config.redis_execution_mode = :thread # Rails does not run in a Ractor
  config.concurrency = 10
end
```

- The keys of SolidJobs start with `solid_jobs:`, and do not meet those of Sidekiq.
- `pool:` in `config/database.yml` must be at least `concurrency`. The server warns otherwise.
- With `--processes N`, close in `config.on(:before_fork)` what the application opens while it
  loads, and open it again in `config.on(:after_fork)`. SolidJobs does it for its own connections
  and for those of Active Record.

Start the server next to that of Sidekiq, under systemd, Docker or Kubernetes, with a grace time
that is at least 20 seconds longer than `--timeout`:

```sh
bundle exec solid-jobs --require config/environment.rb \
  --channel default --channel mailers --processes 4 --concurrency 10 --timeout 25
```

A channel is a queue of Active Job. `sidekiq -c 10` in four processes becomes `--processes 4
--concurrency 10`. A weight is written `--channel critical,3`. **A queue that no server names is
never read**: compare the list with your `queue_as` and with the queues of Action Mailer and
Active Storage.

## 3. Move one job, then the others

```ruby
class ReportJob < ApplicationJob
  self.queue_adapter = :solid_jobs # the others are still on Sidekiq
end
```

Watch it for a day: `SolidJobs::Counters.new.ready`, `.failed`, `.retrying`, `.discarded`, and
`SolidJobs::Channel.new("default").waiting_time`. Then move all of them, and remove the line
from the jobs:

```ruby
config.active_job.queue_adapter = :solid_jobs
```

## 4. Let Sidekiq end what it has

SolidJobs never reads the queues of Sidekiq. Leave its server running until its queues, its
retries and its scheduled jobs are empty. Those that are planned for much later can be published
again by the application, then removed from Sidekiq. Then remove its server and its gem.

## 5. Go back, if you have to

Set the adapter to `:sidekiq` again and deploy. Leave the server of SolidJobs running until its
channels, its retries and its planned jobs are empty: Sidekiq does not read them either.

## What is different afterwards

| | Sidekiq, free version | SolidJobs in threads |
|---|---|---|
| A process is killed during a job | the job is lost | it runs again: at once with `--processes`, after some 15 to 60 seconds without it |
| A job that kills its process each time | lost at the first time | set aside after `max_crashes` (3) returns |
| An error that `retry_on` does not catch | 25 more attempts | 25 more attempts, `config.default_task_options = {max_failures: 25}` |
| Arguments of the next attempt | those that were published; with `retry_on`, those that the job has now | the same |
| After the last attempt | dead set | `SolidJobs::DiscardedTasks`, for 180 days and at most 10,000 jobs |
| Processor time of the program itself | one exchange with Redis for each job | two, because the end of the job is confirmed |
| `priority` of Active Job | not used | not used |

[The comparison](specs/active-job-redis/COMPARISON.md) has the figures.
[The reliability model](reliability.md) says what happens in each case of failure.
