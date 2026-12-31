# frozen_string_literal: true

# `rake test:threads` loads this file before everything else, in the tests and in the programs
# that they start: each server then has config.redis_execution_mode = :thread, unless it chooses.
module RedisThreads
  # These only concern Ractors, or a difference that docs/reliability.md explains.
  LEFT_OUT = /
    start_that_is_interrupted_ends_at_once | start_no_thread_and_wait_with_select | # the barrier and the waits of Ractors
    quiet_although_an_engine_has_ended | aborted_start_leaves_no_node | # the same is in redis_threads_test.rb
    works_can_be_stopped_again_and_again | # it counts the connections that its jobs open here
    lost_an_engine_says_so | that_loses_nothing_gives_no_alarm | # their jobs read SolidJobs.config, here that of the test
    signal_that_a_job_raises_only_ends_this_job | # it ends the server, as with execution_mode = :thread
    what_cannot_be_forked_is_refused | # with Ractors
    RedisThreadsTest | # it chooses the mode itself
    collect_every_scanned_method # it misses the tests above
  /x

  # For the tests themselves: takes these out.
  module Selection
    def runnable_methods = super.reject { |test| "#{name}##{test}".match?(LEFT_OUT) }
  end

  def initialize(...)
    super
    @redis_execution_mode = :thread if Ractor.current.equal?(Ractor.main)
  end

  TracePoint.new(:end) do |point|
    if point.self.name == "SolidJobs::Blueprint"
      point.self.prepend(self)
      point.disable
    end
  end.tap { |trace| trace.enable(target_thread: Thread.current) }
end
