# frozen_string_literal: true

require_relative "test_helper"
require_relative "support/cli_process"

class WatchdogTest < Minitest::Test
  FIXTURE = File.expand_path("support/watchdog_fixture.rb", __dir__)
  RACTOR_LEAK_FIXTURE = File.expand_path("support/ractor_leak_fixture.rb", __dir__)

  def test_blocked_test_ends_the_run_with_status_124_and_a_diagnostic
    process = CliProcess.ruby(
      "-I", CliProcess::LIB, FIXTURE,
      env: {"SOLID_JOBS_TEST_WATCHDOG" => "0.5"},
    ).start
    result = process.wait(timeout: 30)

    refute result.timed_out, "the watchdog did not end the blocked run"
    assert_equal 124, result.exitstatus, result.stdout + result.stderr
    assert_match "[watchdog] WatchdogFixtureTest#test_blocks_forever still running", result.stderr
    assert_match "[watchdog] Ractor.count=1", result.stderr
    assert_match(/watchdog_fixture\.rb:10:in /, result.stderr)
  ensure
    process&.cleanup
  end

  def test_ractor_left_running_ends_the_run_with_status_124_instead_of_hanging_at_exit
    process = CliProcess.ruby(
      "-I", CliProcess::LIB, RACTOR_LEAK_FIXTURE,
      env: {"SOLID_JOBS_TEST_WATCHDOG" => "30"},
    ).start
    result = process.wait(timeout: 60)

    refute result.timed_out, "the run hung at exit"
    assert_equal 124, result.exitstatus, result.stdout + result.stderr
    assert_match "1 runs, 1 assertions, 0 failures, 0 errors, 0 skips", result.stdout
    assert_match "[watchdog] 1 Ractor(s) still running after the run", result.stderr
    assert_match(/\[watchdog\]   #<Ractor:#\d+ \S*ractor_leak_fixture\.rb:9 /, result.stderr)
    assert_match "[watchdog]   left running by RactorLeakFixtureTest#test_leaves_a_ractor_running (+1)", result.stderr
  ensure
    process&.cleanup
  end
end
