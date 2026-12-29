# frozen_string_literal: true

module SolidJobs
  # Runs a part of the server: an Engine, the scheduler, the heartbeat or a worker
  # of a backend. Each of them works until the server tells it to stop. One that
  # ends before has met a defect, or a job has ended its thread. The others would go
  # on as if nothing had happened. So it says that it ends: to the server, see
  # Conductor#running?, in the log, and with the event worker.degraded.
  module Supervision
    # +job+ returns the envelope of the job in progress, if there is one.
    def self.call(orders, config, name, processor_id: nil, job: -> {})
      yield
    rescue Exception => error # whatever ends this part
      raise
    ensure
      report(config, name, processor_id, job.call, error) if Orders.give_alarm(orders, name)
    end

    def self.report(config, name, processor_id, job, error)
      message = Utilities.readable_text(Utilities.error_message(error)) if error
      reason = error ? [error.class, message, error.backtrace&.first].compact.join(": ") : "no error, as after Thread.exit"
      work = " while it was handling job #{job["id"]} (#{job["task"]})" if job
      config.logger.error("SolidJobs #{name} has ended by itself#{work}: #{reason}")
      Instrumentation.emit(
        config, :degraded, job || {}, component: name, **Instrumentation.worker_attributes(processor_id),
        error_class: error&.class&.name, error_message: message,
      )
    end
    private_class_method :report
  end
end
