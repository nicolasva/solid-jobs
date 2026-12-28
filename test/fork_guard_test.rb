# frozen_string_literal: true

require_relative "test_helper"
require_relative "support/cli_process"
require_relative "support/redis_test_server"

# A process that the code of the application forks without a block has the identity
# and the connections of the server. When it came back from that code, it was a
# second server, and the job waited for its end.
class ForkGuardTest < Minitest::Test
  PROGRAM = File.expand_path("support/forking_program.rb", __dir__)

  # The ways to leave the task, and the status of the process that ends so.
  STATUSES = {"exit" => 3, "raise" => 1, "return" => 0, "raise in silence" => 1}.freeze
  ENDS = STATUSES.map { |way, status| "#{way}: #{status}" }.freeze

  def setup
    super
    SolidJobs.testing!(:disable)
    @config = SolidJobs::Blueprint.new(redis: RedisTestServer.config)
    @config.redis_pool.call("FLUSHDB")
  end

  def teardown
    @program&.cleanup
    @config.close
    super
  end

  # Here, it ends as Ruby ends any process: its at_exit handlers run.
  def test_a_process_that_is_forked_by_a_job_or_a_callback_does_not_come_back_to_the_engine
    STATUSES.each_key { |way| publish("ForkingJob", way) }
    publish("ForkingCallbackJob")
    publish("LastJob")
    result = run_program("engine")

    assert_equal 0, result.exitstatus, result.stderr
    assert_equal [*ENDS, "exit: 3", "last job in #{@program.pid}"], lines(result, /: |last/)
    assert_equal 5, lines(result, /goodbye/).size, "one for each process that can still write"
    assert_match(/forking_program\.rb:\d+:in .*: error of the child \(RuntimeError\)$/, result.stderr)
  end

  # Since Ruby 4.0, a Ractor cannot fork.
  def test_a_process_that_is_forked_in_a_ractor_does_not_come_back
    result = run_program("ractor", *STATUSES.keys)

    assert_equal 0, result.exitstatus, result.stderr
    if RUBY_VERSION >= "4"
      assert_equal ["back in #{@program.pid} with Ractor::IsolationError"] * 4, lines(result, /back/)
    else
      assert_equal ["back in #{@program.pid}"] * 4, lines(result, /back/)
      # Each Ractor has its own buffer, which Ruby empties when it wants.
      assert_equal ENDS.sort, lines(result, /: /).sort
      assert_equal STATUSES.keys.map { |way| "left with #{way}" }.sort, lines(result, /left/).sort
      assert_match(/error of the child \(RuntimeError\)$/, result.stderr)
    end
  end

  private

  def run_program(*arguments)
    @program = CliProcess.ruby(
      "-W0", "-I", CliProcess::LIB, PROGRAM, *arguments, env: {"REDIS_URL" => @config.redis_config.server_url},
    ).start
    result = @program.wait(timeout: 15)
    refute result.timed_out, -> { "it stands still after: #{result.stdout}#{result.stderr}" }
    result
  end

  def lines(result, pattern) = result.stdout.lines(chomp: true).grep(pattern)

  def publish(task, *arguments)
    SolidJobs::Publisher.new(config: @config).publish(
      "task" => task, "arguments" => arguments, "channel" => "default", "max_failures" => 0,
    )
  end
end
