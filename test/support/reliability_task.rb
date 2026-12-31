# frozen_string_literal: true

# Task shared by the reliability tests and the worker subprocess. Every phase is
# appended to RELIABILITY_LOG so a test can reconstruct what happened per job. With
# RELIABILITY_THREADS, also by which worker of the process.
class ReliabilityTask
  include SolidJobs::Task
  task_options channel: "rel", max_failures: 0

  def execute_task(index)
    log("start #{index}")
    sleep(Float(ENV.fetch("RELIABILITY_SLOW", "0"))) if index == Integer(ENV.fetch("RELIABILITY_SLOW_INDEX", "-1"))
    sleep(Float(ENV.fetch("RELIABILITY_EACH", "0.01")))
    log("done #{index}")
  end

  private

  def log(line)
    File.open(ENV.fetch("RELIABILITY_LOG"), "a") do |file|
      file.flock(File::LOCK_EX)
      file.puts("#{Process.pid}#{"/#{Thread.current.object_id}" if ENV.key?("RELIABILITY_THREADS")} #{line}")
    end
  end
end

# Its own file is there, the one that it needs is not.
class MissingFileTask < ReliabilityTask
  def execute_task(*) = require("a_file_that_does_not_exist")
end

# Changes its arguments and fails, twice. Says what it and its callbacks have received.
class ChangingTask < ReliabilityTask
  retry_delay { |attempt, _error, envelope| say("delay #{attempt}", envelope["arguments"]) && 0.05 }
  after_final_failure { |envelope, _error| say("final", envelope["arguments"]) }

  def self.say(place, arguments)
    new.send(:log, "#{place} #{JSON.generate(arguments)}")
    arguments.first["list"] << "more"
    arguments.first["text"] << "!"
  end

  def execute_task(*arguments)
    self.class.say("run", arguments)
    raise "a failure"
  end
end

# Forks without a block. The new process leaves the task in one of three ways, and
# the task waits for its end.
class ForkingTask < ReliabilityTask
  def execute_task(way)
    child = fork
    if child
      log("child #{child}")
      Process.wait(child)
      log("way #{way}, status #{$?.exitstatus}")
    else
      exit 3 if way == 0
      raise "error of the child" if way == 1
    end
  end
end

class ForkingCallbackTask < ReliabilityTask
  def execute_task(*) = raise("a failure")

  def self.final_failure_callback(*) = ForkingTask.new.execute_task(0)
end

autoload :UnloadableTask, File.join(__dir__, "a_file_that_does_not_exist")
