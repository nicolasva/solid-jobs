# frozen_string_literal: true

# The application of rails_application_test.rb. As in any Rails application, the gems come first.
require "rails"
require "active_record/railtie"
require "active_job/railtie"
require "action_mailer/railtie"
require "solid_jobs"

class TrialApplication < Rails::Application
  config.root = File.expand_path("..", __dir__)
  config.load_defaults Rails::VERSION::STRING.to_f
  config.eager_load = Rails.env.production?
  config.enable_reloading = Rails.env.development?
  config.secret_key_base = "0" * 64
  config.logger = Logger.new(File.join(ENV.fetch("TRIAL_PLACE"), "rails.log"))
  config.active_job.queue_adapter = :solid_jobs
  config.action_mailer.delivery_method = :file
  config.action_mailer.file_settings = {location: File.join(ENV.fetch("TRIAL_PLACE"), "mails")}
  config.paths["config/database"] = [File.join(__dir__, "database.yml")]
end

SolidJobs.configure do |config|
  config.redis_execution_mode = :thread
  config.concurrency = Integer(ENV.fetch("CONCURRENCY", 4))
  config.channels = %w[default mailers]
  config.poll_interval_average = 0.2
  config.shutdown_timeout = Float(ENV.fetch("SHUTDOWN", 5))
end

Rails.application.initialize!

# A process that has connections before it forks.
if ENV["USES_CONNECTIONS"]
  Note.write("first process", SessionJob.sessions)
  SolidJobs.config.on(:before_fork) { Note.write("before") }
end
