# frozen_string_literal: true

# The application that redis_threads_test.rb gives to exe/solid-jobs.
class WhereJob
  include SolidJobs::Task

  def execute_task
    SolidJobs.config.redis_pool.call("SET", "solid-jobs:where", Ractor.current.equal?(Ractor.main) ? "main" : "Ractor")
  end
end
