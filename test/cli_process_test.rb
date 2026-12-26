# frozen_string_literal: true

require_relative "test_helper"
require_relative "support/cli_process"

class CliProcessTest < Minitest::Test
  def test_harness_runs_the_cli_and_captures_its_output
    process = CliProcess.solid_jobs("--version").start
    result = process.wait(timeout: 30)

    refute result.timed_out
    assert_equal 0, result.exitstatus, result.stderr
    assert_equal "solid-jobs #{SolidJobs::VERSION}\n", result.stdout
  ensure
    process&.cleanup
  end

  def test_harness_kills_the_process_group_at_the_deadline
    script = <<~RUBY
      child = Process.spawn("sleep", "600")
      $stdout.puts child
      $stdout.flush
      sleep
    RUBY
    process = CliProcess.ruby("-e", script).start
    grandchild = process.wait_for(timeout: 10) { Integer(process.result.stdout, exception: false) }
    refute_nil grandchild, "the child did not report its own child"

    result = process.wait(timeout: 0.5)

    assert result.timed_out
    assert_equal "KILL", result.signal
    assert_operator result.elapsed, :>=, 0.5
    assert_operator result.elapsed, :<, 10
    assert ends_soon?(grandchild), "the grandchild outlived the deadline"
  ensure
    process&.cleanup
  end

  private

  # A killed process exists until init has buried it.
  def ends_soon?(pid)
    100.times do
      return true unless alive?(pid)

      sleep 0.05
    end
    false
  end

  def alive?(pid)
    Process.kill(0, pid)
    true
  rescue Errno::ESRCH
    false
  rescue Errno::EPERM
    true
  end
end
