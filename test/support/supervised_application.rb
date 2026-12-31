# frozen_string_literal: true

# The application that supervision_test.rb gives to exe/solid-jobs. It counts what
# happens in the Redis of REDIS_URL. With ENGINE_URL, the jobs come from SolidEngine.
if ENV["ENGINE_URL"]
  SolidJobs.config.backend = :solid_engine
  SolidJobs.config.backends = {solid_engine: {url: ENV["ENGINE_URL"], lease_ms: Integer(ENV.fetch("LEASE_MS", 30_000))}}
  SolidJobs.config.execution_mode = ENV["EXECUTION_MODE"].to_sym
end
SolidJobs.config.poll_interval_average = 0.1

module Counting
  def self.redis = SolidJobs.config.redis_pool
  def self.count(event) = redis.call("INCR", "solid-jobs:supervised:#{event}")
  def self.asked?(event) = redis.call("GET", "solid-jobs:supervised:#{event}")
end

class LastingJob
  include SolidJobs::Task

  def execute_task(duration)
    Counting.count("started")
    sleep duration
    Counting.count("ended")
  end
end

# Ends the thread that runs it, the first time.
class QuittingJob
  include SolidJobs::Task

  def execute_task
    Thread.exit if Counting.count("quitting") == 1
    Counting.count("ended")
  end
end

class InterruptingJob
  include SolidJobs::Task

  def execute_task = raise(Interrupt, "from the job")
end

class TerminatingJob
  include SolidJobs::Task

  def execute_task = raise(SignalException, "TERM")
end

# The new process ends where the job ends.
class ForkingJob
  include SolidJobs::Task

  def execute_task
    pid = fork or return
    Process.wait(pid)
    Counting.count("ended")
  end
end

# Ends the part of the server that emits this event, once the test asks for it.
module DeadlyInstrumenter
  EVENT, WAY = ENV["DEADLY"].to_s.split(",").map(&:freeze)

  def self.instrument(name, _payload = nil)
    return unless name == EVENT && Counting.asked?("death")

    WAY == "exit" ? Thread.exit : raise(Interrupt, "from the instrumenter")
  end
end
SolidJobs.config.instrumenter = DeadlyInstrumenter if ENV["DEADLY"]

# A defect of SolidJobs, once the test asks for it.
module BrokenClaims
  def next
    raise KeyError, "a defect" if Counting.asked?("death")

    super
  end
end
SolidJobs::Claim.prepend(BrokenClaims) if ENV["BROKEN_CLAIMS"]

if ENV["STOPS_THE_SERVER"]
  SolidJobs.config.on(:startup) do |server|
    Thread.new do
      sleep 0.5
      server.stop
    end
  end
end

# The server beats more often.
if ENV["BEAT_INTERVAL"]
  SolidJobs::Heartbeat.send(:remove_const, :INTERVAL)
  SolidJobs::Heartbeat.const_set(:INTERVAL, Float(ENV["BEAT_INTERVAL"]))
end
