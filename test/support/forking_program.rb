# frozen_string_literal: true

# Gives jobs that fork to an Engine, which is a thread here, or to a Ractor each. Its
# output tells how the new processes end, and which process goes on behind the jobs.
require "solid_jobs"

# Forks without a block. The new process leaves the task in this way, and the task
# waits for its end.
class ForkingJob
  include SolidJobs::Task

  def execute_task(way)
    child = fork_until_it_works
    if child
      Process.wait(child)
      $stdout.write("#{way}: #{$?.exitstatus}\n")
    else
      $stdout.write("left with #{way}\n") # stays in a buffer
      exit 3 if way == "exit"
      [$stdout, $stderr].each(&:close) if way == "raise in silence"
      raise "error of the child" unless way == "return"
    end
  end

  # On Ruby 3, a process that a Ractor forks can stay inside `fork` for ever. Such a
  # one says nothing: it is ended, and the next one is forked.
  def fork_until_it_works
    loop do
      reader, writer = IO.pipe
      child = fork
      writer.write("it works") unless child
      return child if child.nil? || IO.select([reader], nil, nil, 2)

      Process.kill("KILL", child)
      Process.wait(child)
    end
  end
end

class ForkingCallbackJob
  include SolidJobs::Task

  def execute_task = raise("a failure")

  def self.final_failure_callback(*) = ForkingJob.new.execute_task("exit")
end

class LastJob
  include SolidJobs::Task

  def execute_task
    $stdout.write("last job in #{Process.pid}\n")
    Process.kill("TERM", Process.pid)
  end
end

at_exit { $stdout.write("goodbye\n") }

if ARGV.first == "engine"
  config = SolidJobs::Blueprint.new(redis: SolidRedis::Config.new(url: ENV.fetch("REDIS_URL")))
  SolidJobs.use_config(config)
  control = Queue.new
  Signal.trap("TERM") { control << :stop }
  Thread.new { SolidJobs::Engine.new(config).run(control: control) }.join
else
  ARGV.drop(1).each do |way|
    ractor = Ractor.new(way) do |argument|
      SolidJobs::Executor.new(redis_config: SolidRedis::Config.new).execute(
        "task" => "ForkingJob", "arguments" => [argument], "channel" => "default",
      )
      $stdout.write("back in #{Process.pid}\n")
    rescue SolidJobs::ApplicationFailure => error
      $stdout.write("back in #{Process.pid} with #{error.class}\n")
    end
    SolidJobs::RactorSupport.value(ractor)
  end
end
