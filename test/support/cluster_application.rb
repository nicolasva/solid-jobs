# frozen_string_literal: true

# The application that cluster_test.rb gives to exe/solid-jobs. It says what happens in
# lists of the Redis of REDIS_URL.
SolidJobs.config.poll_interval_average = 0.1
SolidJobs.config.frozen_process_timeout = Float(ENV["FROZEN"]) if ENV["FROZEN"]

module Saying
  def self.redis = SolidJobs.config.redis_pool
  def self.say(event, value = Process.pid) = redis.call("RPUSH", "said:#{event}", value)
  def self.said?(event) = redis.call("EXISTS", "said:#{event}") == 1
end

if ENV["BROKEN_START"]
  # The first +n+ starts work.
  SolidJobs.config.on(:startup) { raise "broken start" if Saying.redis.call("INCR", "starts") > Integer(ENV["BROKEN_START"]) }
end
LOADED = Process.pid
SolidJobs.config.on(:before_fork) { $forks = $forks.to_i + 1 }
SolidJobs.config.on(:after_fork) { Saying.say("forked", "#{LOADED} #{$forks}") }
Saying.say("loaded") # leaves an open connection to the first process

class WhereJob
  include SolidJobs::Task

  def execute_task(seconds = 0)
    Saying.say("started")
    sleep seconds
    Saying.say("ended")
  end
end

class DeadlyJob
  include SolidJobs::Task

  def execute_task(times = 1)
    Saying.say("deadly")
    Process.kill("KILL", Process.pid) if Saying.redis.call("LLEN", "said:deadly") <= times
    Saying.say("survived")
  end
end

# Its process does nothing more, as in a call in C that never gives the lock of Ruby back.
class FreezingJob
  include SolidJobs::Task

  def execute_task
    first = !Saying.said?("frozen")
    Saying.say("frozen")
    if first
      Process.kill("STOP", Process.pid)
      sleep # on Linux, this thread can go on for a moment
    end
    Saying.say("thawed")
  end
end
