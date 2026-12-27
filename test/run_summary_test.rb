# frozen_string_literal: true

require_relative "test_helper"
require_relative "support/cli_process"

class RunSummaryTest < Minitest::Test
  FIXTURE = File.expand_path("support/skipped_fixture.rb", __dir__)

  def test_a_skipped_test_is_named_and_the_run_passes
    result = run_fixture(nil)

    assert_equal 0, result.exitstatus, result.stdout + result.stderr
    assert_match "  skipped tests: 1\n    SkippedFixtureTest#test_needs_something_that_is_missing: it is missing\n", result.stdout
  end

  def test_a_skipped_test_fails_the_run_where_none_may_be_skipped
    result = run_fixture("1")

    assert_equal 1, result.exitstatus, result.stdout + result.stderr
    assert_match "  skipped tests: 1 (run failed: SOLID_JOBS_TEST_NO_SKIP)\n    SkippedFixtureTest#", result.stdout
  end

  private

  def run_fixture(no_skip)
    process = CliProcess.ruby("-I", CliProcess::LIB, FIXTURE, env: {"SOLID_JOBS_TEST_NO_SKIP" => no_skip}).start
    process.wait(timeout: 30)
  ensure
    process&.cleanup
  end
end
