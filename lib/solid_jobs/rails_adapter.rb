# frozen_string_literal: true

module SolidJobs
  module RailsAdapter
    class AdapterTask
      include SolidJobs::Task

      ONLY_THREADS = "Active Job does not run in a Ractor. For the channels of Redis, start the server with " \
        "config.redis_execution_mode = :thread; for those of SolidEngine, with config.execution_mode = :thread"

      def execute_task(job_data)
        raise ConfigurationError, ONLY_THREADS unless Ractor.current.equal?(Ractor.main)

        # Active Job counts the errors in what it receives, and a job can change its arguments.
        # SolidJobs stores the envelope again when the job fails: they get a copy.
        ::ActiveJob::Base.execute(Marshal.load(Marshal.dump(job_data)).merge("provider_job_id" => task_id))
      end
    end
  end
end
