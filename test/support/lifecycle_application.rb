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

# Waits for another Ractor in one of these ways. To load a library is one since Ruby 3.4:
# before, a Ractor loads it itself, or is refused.
module Waiting
  autoload :LateLibrary, File.join(__dir__, "late_library.rb")

  def self.for(what)
    case what
    when "a Ractor" then SolidJobs::RactorSupport.value(Ractor.new { sleep 0.1; 42 })
    when "a library" then require(File.join(__dir__, "late_library.rb")) && 42
    when "a constant" then Waiting::LateLibrary::ANSWER
    when "the end of time" then SolidJobs::RactorSupport.value(Ractor.new { sleep })
    end
  end
end

class WaitingJob
  include SolidJobs::Task

  def execute_task(what)
    SolidJobs.config.redis_pool.call("INCR", "solid-jobs:waiting")
    Waiting.for(what)
  end
end

# Needs a library at its end.
class LateJob < WaitingJob
  def execute_task(duration)
    SolidJobs.config.redis_pool.call("INCR", "solid-jobs:lifecycle")
    sleep duration
    Waiting.for("a library")
  end
end

# The scheduler emits this event when it gives a planned job to its channel.
module WaitingInstrumenter
  def self.instrument(name, _payload = nil)
    return unless name == "job.enqueued"

    Waiting.for("a Ractor")
    SolidJobs.config.redis_pool.call("INCR", "solid-jobs:waiting")
  end
end
SolidJobs.config.instrumenter = WaitingInstrumenter if ENV["WAITING_INSTRUMENTER"]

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
