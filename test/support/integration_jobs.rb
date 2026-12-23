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
