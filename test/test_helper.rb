# frozen_string_literal: true

require "minitest/autorun"
require "solid_jobs"
require_relative "support/watchdog"
require_relative "support/run_summary"

SolidJobsTestWatchdog.install
Minitest::Test.singleton_class.prepend(RedisThreads::Selection) if defined?(RedisThreads)

# A test that forgets to name its Redis must fail, not use the one of the
# developer. Nothing listens on port 1.
ENV["REDIS_URL"] = "redis://127.0.0.1:1/0"

class Minitest::Test
  def setup
    SolidJobs.reset!
    SolidJobs::Lab.clear_all
    SolidJobs.testing!(:capture)
  end
end

