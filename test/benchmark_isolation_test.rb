# frozen_string_literal: true

require "open3"
require "rbconfig"
require_relative "test_helper"
require_relative "support/redis_test_server"

# A benchmark must not touch a Redis that it has not started.
class BenchmarkIsolationTest < Minitest::Test
  ROOT = File.expand_path("..", __dir__)
  BENCHMARKS = Dir[File.join(ROOT, "benchmark/**/*.rb")].freeze

  # The server stands for the Redis of a developer, with something to lose.
  def setup
    super
    @config = RedisTestServer.config
    @client = @config.new_client
    @client.call("FLUSHDB")
    @client.call("SET", "precious", "data")
    @client.call("CONFIG", "RESETSTAT")
  end

  def teardown
    @client.call("DEL", "precious")
    @client.close
  end

  def test_the_hot_path_benchmark_only_uses_its_own_redis
    output, status = run_benchmark("hot_path.rb", "HOT_PATH_JOBS" => "20", "HOT_PATH_WARMUP" => "5", "HOT_PATH_REDIS_URL" => url)

    assert status.success?, output
    assert_match(/Total framework path/, output)
    assert_untouched
  end

  def test_the_cpu_benchmark_only_uses_its_own_redis
    options = { "MODES" => "protocol", "CONCURRENCY" => "1", "JOBS" => "20", "REPETITIONS" => "1", "REDIS_URL" => url }
    output, status = run_benchmark("cpu_scaling.rb", options.transform_keys { |name| "CPU_SCALING_#{name}" })

    assert status.success?, output
    assert_match(/`protocol` \| 1 \|/, output)
    assert_untouched
  end

  def test_the_cpu_worker_refuses_a_redis_that_is_in_use
    options = { "MODE" => "protocol", "CONCURRENCY" => "1", "JOBS" => "20", "REDIS_URL" => url }
    output, status = run_benchmark("cpu_scaling_worker.rb", options.transform_keys { |name| "CPU_SCALING_#{name}" })

    refute status.success?
    assert_match(/must be an empty, disposable Redis/, output)
    assert_equal ["precious"], @client.call("KEYS", "*")
    assert_equal "data", @client.call("GET", "precious")
  end

  def test_no_benchmark_erases_a_database_or_falls_back_to_a_default_redis
    refute_empty BENCHMARKS
    BENCHMARKS.each do |path|
      refute_match(/FLUSH(DB|ALL)|6379|"REDIS_URL"/i, File.read(path), path)
    end
  end

  private

  def url
    "redis://127.0.0.1:#{@config.port}/0"
  end

  def run_benchmark(name, options)
    libraries = $LOAD_PATH.flat_map { |path| ["-I", path.to_s] }
    environment = { "REDIS_URL" => url, **options }
    Open3.capture2e(environment, RbConfig.ruby, "-W0", *libraries, File.join(ROOT, "benchmark", name))
  end

  # Nothing was read either: the only commands are those of this test.
  def assert_untouched
    commands = @client.call("INFO", "commandstats").scan(/^cmdstat_([^:]+):/).flatten
    assert_empty commands - ["config|resetstat", "config", "info"]
    assert_equal "data", @client.call("GET", "precious")
  end
end
