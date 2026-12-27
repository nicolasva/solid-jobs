# frozen_string_literal: true

require "minitest/autorun"
require "securerandom"
require "timeout"
require "solid_jobs"

module SolidJobsStressHelpers
  # Real-Redis stress tests must not inherit a `:capture` testing mode left in the
  # Ractor by unit tests loaded into the same process.
  def use_real_redis!(config)
    SolidJobs.testing!(:disable)
    SolidJobs.use_config(config)
  end

  # The objects that exist. GC.stat(:heap_live_slots) does not tell before Ruby
  # 4.0: it loses what a Ractor has allocated, falls below zero, and is then read
  # as a number close to 2**64.
  def live_objects
    counts = ObjectSpace.count_objects
    counts.fetch(:TOTAL) - counts.fetch(:FREE)
  end

  def eventually(timeout: 10, interval: 0.01)
    deadline = ::Process.clock_gettime(::Process::CLOCK_MONOTONIC) + timeout

    loop do
      return true if yield

      if ::Process.clock_gettime(::Process::CLOCK_MONOTONIC) >= deadline
        flunk "condition not reached within #{timeout}s"
      end

      sleep interval
    end
  end
end

