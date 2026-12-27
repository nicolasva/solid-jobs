# frozen_string_literal: true

# The application that command_test.rb gives to exe/solid-jobs. It counts what
# happens in the Redis of REDIS_URL.
COUNTS = "solid-jobs:command"
ENVIRONMENT = ENV.values_at("RAILS_ENV", "RACK_ENV").join(" ")

# A real application needs some time to load.
SolidJobs.config.redis_pool.call("HINCRBY", COUNTS, "loads", 1)
sleep Float(ENV.fetch("LOAD_SECONDS", 0))

SolidJobs.configure do |config|
  config.on(:startup) do
    config.redis_pool.call("HSET", COUNTS, "environment", ENVIRONMENT)
    config.redis_pool.call("HINCRBY", COUNTS, "starts", 1)
    sleep Float(ENV.fetch("HOOK_SECONDS", 0))
  end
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
