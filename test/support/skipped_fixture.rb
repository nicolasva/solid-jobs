# frozen_string_literal: true

# Run only by RunSummaryTest, in a child process: a test that is skipped.
require_relative "../test_helper"

class SkippedFixtureTest < Minitest::Test
  def test_needs_something_that_is_missing
    skip "it is missing"
  end
end
