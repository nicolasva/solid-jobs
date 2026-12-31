# frozen_string_literal: true

# warm.rb: Active Job through the warm workers of today. A Ractor takes the job, and hands it to script/warm_worker.rb.
# Loaded by both. Only the choice of the worker is new: today it depends on the class, and one class would only have one.
require File.join(ENV.fetch("SOLID_JOBS_ROOT"), "app/jobs/solid_jobs_generic_executor")
class WarmActiveJob
  def execute_task(data) = (ActiveJob::Base.execute(data); nil)
end
module ThroughWarmWorkers
  WORKERS = Integer(ENV.fetch("SOLID_JOBS_WARM_WORKERS", "1"))
  def execute_task(data)
    return super if Ractor.current.equal?(Ractor.main)

    SolidJobsGenericExecutor.new.execute_task(rand(WORKERS), "WarmActiveJob", [data.merge("provider_job_id" => task_id)])
  end
end
SolidJobs::RailsAdapter::AdapterTask.prepend(ThroughWarmWorkers)
