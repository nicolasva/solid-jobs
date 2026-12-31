# frozen_string_literal: true

require_relative "test_helper"

module ActiveJob
  class Base
    def self.execute(data)
      data
    end
  end

  module QueueAdapters
  end
end

require "active_job/queue_adapters/solid_jobs_adapter"

class ExampleActiveJob
  attr_accessor :provider_job_id
  attr_reader :queue_name, :scheduled_at

  def initialize(queue_name: "mailers", scheduled_at: nil)
    @queue_name = queue_name
    @scheduled_at = scheduled_at
  end

  def serialize
    {"job_class" => self.class.name, "arguments" => [42]}
  end
end

class ActiveJobTest < Minitest::Test
  def test_adapter_enqueues_wrapper
    job = ExampleActiveJob.new
    adapter = ActiveJob::QueueAdapters::SolidJobsAdapter.new

    adapter.enqueue(job)
    payload = SolidJobs::RailsAdapter::AdapterTask.captured.last

    assert_equal job.provider_job_id, payload["id"]
    assert_equal "SolidJobs::RailsAdapter::AdapterTask", payload["task"]
    assert_equal "ExampleActiveJob", payload["wrapped"]
    assert_equal "mailers", payload["channel"]
  end

  def test_adapter_schedules_wrapper
    job = ExampleActiveJob.new
    adapter = ActiveJob::QueueAdapters::SolidJobsAdapter.new
    timestamp = Time.now.to_f + 60

    adapter.enqueue_at(job, timestamp)

    assert_in_delta timestamp, SolidJobs::RailsAdapter::AdapterTask.captured.last["run_at"], 0.001
  end

  # `config.active_job.queue_adapter = :solid_jobs` is read by this initializer of Rails.
  def test_rails_knows_the_adapter_before_it_looks_for_it
    program = "module Rails; class Railtie; def self.initializer(name, **options) = puts(name + ' ' + options[:before].to_s); end; end; require 'solid_jobs'"
    output = IO.popen([RbConfig.ruby, "-W0", *$LOAD_PATH.map { |path| "-I#{path}" }, "-e", program], err: %i[child out], &:read)

    assert_equal "solid_jobs.active_job active_job.set_configs", output.lines(chomp: true).first
  end

  # A Rails application loads Active Job before the gems of its Gemfile.
  def test_the_gem_can_be_loaded_after_active_job
    {
      "Active Job" => "module ActiveJob; class Base; end; end",
      "Rails" => "module Rails; class Railtie; def self.initializer(*) = nil; end; end",
    }.each do |name, code|
      program = "#{code}; require 'solid_jobs'; print SolidJobs::RailsAdapter::AdapterTask.task_options.class"
      output = IO.popen([RbConfig.ruby, "-W0", *$LOAD_PATH.map { |path| "-I#{path}" }, "-e", program], err: %i[child out], &:read)

      assert_equal "Hash", output, name
    end
  end
end
