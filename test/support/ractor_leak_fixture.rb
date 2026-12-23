# frozen_string_literal: true

# Run only by WatchdogTest, in a child process: a test that passes but leaves
# a Ractor waiting for a message. Ruby waits for that Ractor at exit.
require_relative "../test_helper"

class RactorLeakFixtureTest < Minitest::Test
  def test_leaves_a_ractor_running
    Ractor.new { Ractor.receive }
    pass
  end
end
