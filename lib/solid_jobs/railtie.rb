# frozen_string_literal: true

require_relative "rails_adapter"

if defined?(Rails::Railtie)
  module SolidJobs
    class Railtie < Rails::Railtie
      initializer "solid_jobs.active_job", before: "active_job.set_configs" do
        ActiveSupport.on_load(:active_job) do
          require "active_job/queue_adapters/solid_jobs_adapter"
        end
      end

      initializer "solid_jobs.reloader" do |app|
        Executor.surroundings = ->(work) { app.reloader.wrap(&work) }
      end
    end
  end
end
