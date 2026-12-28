# frozen_string_literal: true

# Tasks shared by the integration tests and the crash_worker.rb subprocess.
# Both processes must resolve the same top-level constants by name.

class AfterEffectCrashJob
  include SolidJobs::Task

  def execute_task
    SolidJobs.config.redis_pool.pipelined do |pipeline|
      pipeline.call("INCR", "solid-jobs:effect-count")
      pipeline.call("HINCRBY", "solid-jobs:effect-attempts", task_id, 1)
    end
  end
end

class AckWindowJob
  include SolidJobs::Task

  def execute_task
    SolidJobs.config.redis_pool.call("INCR", "solid-jobs:ack-effect")
  end
end

class AckWindowInterceptor
  def around(_context)
    result = yield
    SolidJobs.config.redis_pool.call("SET", "solid-jobs:ack-window", "1")
    sleep 0.2
    result
  end
end

# What a task can raise besides an ordinary error.
class HostileTaskJob
  include SolidJobs::Task

  def execute_task(what)
    case what
    when "missing method" then raise NotImplementedError, "not written"
    when "endless" then recurse
    when "exit" then exit
    end
  end

  def recurse = recurse
end

# The two callbacks of the README, written as blocks. They use what a block can
# use in a Ractor: a frozen constant, a local variable whose value cannot
# change, a method of the class.
class CallbackBlocksJob
  include SolidJobs::Task

  DELAY = 0
  factor = 1

  task_options max_failures: 1

  retry_delay do |failure_count, error, envelope|
    record("retry_delay", failure_count, error.message, envelope.fetch("id"))
    DELAY * factor
  end

  after_final_failure do |envelope, error|
    record("after_final_failure", envelope.fetch("failure_count"), error.message, envelope.fetch("id"))
  end

  def self.record(*call)
    SolidJobs.config.redis_pool.call("RPUSH", "solid-jobs:callbacks", JSON.generate(call))
  end

  def execute_task
    raise ArgumentError, "expected failure"
  end
end
