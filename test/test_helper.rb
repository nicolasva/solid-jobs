# frozen_string_literal: true

require "minitest/autorun"
require "solid_jobs"
require_relative "support/watchdog"
require_relative "support/run_summary"

SolidJobsTestWatchdog.install

# SOLID_JOBS_RETRY_RULES=next: this process, and the workers that it starts,
# use the retry rules of the next SolidRedis version.
if ENV["SOLID_JOBS_RETRY_RULES"] == "next"
  require_relative "support/next_retry_rules"
  ENV["RUBYOPT"] = "#{ENV["RUBYOPT"]} -r#{File.expand_path("support/next_retry_rules", __dir__)}".strip
end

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

