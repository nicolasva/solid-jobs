# frozen_string_literal: true

# The application that conductor_lifecycle_test.rb gives to exe/solid-jobs.

# Its server beats more often.
SolidJobs::Heartbeat.send(:remove_const, :INTERVAL)
SolidJobs::Heartbeat.const_set(:INTERVAL, Float(ENV.fetch("BEAT_INTERVAL")))

class LifecycleJob
  include SolidJobs::Task

  def execute_task(duration)
    SolidJobs.config.redis_pool.call("INCR", "solid-jobs:lifecycle")
    sleep duration
  end
end
