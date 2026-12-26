# frozen_string_literal: true

require_relative "test_helper"
require_relative "support/cli_process"

# N-11: each Ractor has its own $stdout. Its buffer must not hold the warnings
# of a running server back when the output is a file or a pipe.
class RactorLoggerTest < Minitest::Test
  SCRIPT = <<~RUBY
    require "solid_jobs"
    snapshot = SolidJobs::Utilities.shareable_copy(SolidJobs::Blueprint.new.ractor_snapshot)
    ractor = Ractor.new(snapshot) do |settings|
      SolidJobs::Blueprint.from_ractor_snapshot(settings).logger.warn("a warning of an Engine")
      Ractor.receive
    end
    sleep 30
  RUBY

  def test_a_warning_of_a_ractor_is_in_the_log_while_the_server_runs
    process = CliProcess.ruby("-W0", "-I", CliProcess::LIB, "-e", SCRIPT).start

    assert process.wait_for(timeout: 10) { process.result.stdout.include?("a warning of an Engine") }, process.result.stderr
  ensure
    process&.cleanup
  end
end
