# frozen_string_literal: true

# The application that conductor_lifecycle_test.rb gives to exe/solid-jobs.

# Its server beats more often, and gives a component up sooner.
[
  [SolidJobs::Heartbeat, :INTERVAL, ENV["BEAT_INTERVAL"]],
  [SolidJobs::Conductor, :STOP_GRACE, ENV["STOP_GRACE"]],
].each do |owner, name, value|
  next unless value

  owner.send(:remove_const, name)
  owner.const_set(name, Float(value))
end

if ENV["BROKEN_HOOK"]
  SolidJobs.config.on(:startup) do
    sleep 0.01 until SolidJobs.config.redis_pool.call("GET", "solid-jobs:lifecycle")
    raise "broken hook"
  end
end

# Stays in the buffer of Ruby until it is flushed.
at_exit { print "the application has said goodbye" }

class LifecycleJob
  include SolidJobs::Task

  def execute_task(duration)
    SolidJobs.config.redis_pool.call("INCR", "solid-jobs:lifecycle")
    sleep duration
  end
end

# Nothing ends this job, not even the end of the process: its Ractor behaves
# like one that Ruby has frozen.
class EndlessJob
  include SolidJobs::Task

  def execute_task
    SolidJobs.config.redis_pool.call("INCR", "solid-jobs:lifecycle")
    stay
  end

  private

  def stay
    sleep
  ensure
    stay
  end
end
