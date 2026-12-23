# frozen_string_literal: true

require "minitest/autorun"
require "solid_jobs"
require_relative "support/watchdog"
require_relative "support/run_summary"

SolidJobsTestWatchdog.install

class Minitest::Test
  def setup
    SolidJobs.reset!
    SolidJobs::Lab.clear_all
    SolidJobs.testing!(:capture)
  end
end

