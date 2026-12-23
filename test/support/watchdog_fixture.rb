# frozen_string_literal: true

# Run only by WatchdogTest, in a child process: a test that never finishes.
# It blocks on I/O, which Ruby's deadlock detection does not report.
require_relative "../test_helper"

class WatchdogFixtureTest < Minitest::Test
  def test_blocks_forever
    reader, _writer = IO.pipe
    reader.read
  end
end
