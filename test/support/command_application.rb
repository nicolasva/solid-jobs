# frozen_string_literal: true

# The application that command_test.rb gives to exe/solid-jobs. It counts what
# happens in the Redis of REDIS_URL.
COUNTS = "solid-jobs:command"

SolidJobs.configure do |config|
  config.on(:startup) { config.redis_pool.call("HINCRBY", COUNTS, "starts", 1) }
end

class CommandJob
  include SolidJobs::Task

  def execute_task(duration)
    count("started")
    sleep duration
    count("completed")
  end

  private

  def count(event)
    SolidJobs.config.redis_pool.call("HINCRBY", COUNTS, event, 1)
  end
end
