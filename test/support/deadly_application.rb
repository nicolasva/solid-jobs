# frozen_string_literal: true

# The application that deadly_job_test.rb gives to exe/solid-jobs. It counts what
# happens in the Redis of REDIS_URL.
SolidJobs.config.poll_interval_average = 0.1

module Counting
  RUNNING = "solid-jobs:deadly:running"

  def self.redis = SolidJobs.config.redis_pool
  def self.count(event) = redis.call("INCR", "solid-jobs:deadly:#{event}")

  # Whether a LongJob is in progress on this server. It has a second to start.
  def self.long_job?
    100.times do
      return true if redis.call("GET", RUNNING) == Process.pid.to_s

      sleep 0.01
    end
    false
  end
end

# Ends its server, or only the Engine that runs it.
class DeadlyJob
  include SolidJobs::Task

  def execute_task(way)
    Counting.count(Counting.long_job? ? "together" : "alone")
    way == "server" ? Process.kill("KILL", Process.pid) : Thread.exit
    sleep
  end
end

class LongJob
  include SolidJobs::Task

  def execute_task(duration)
    Counting.redis.call("SET", Counting::RUNNING, Process.pid)
    Counting.count("started")
    sleep duration
    Counting.redis.call("DEL", Counting::RUNNING)
    Counting.count("ended")
  end
end
