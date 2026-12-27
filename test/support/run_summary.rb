# frozen_string_literal: true

require "digest"
require "minitest"

module Minitest
  # End-of-run summary: what is needed to reproduce the run and every skipped
  # test with its reason. Minitest reports a result by its first failure, so a
  # skip followed by an error (for example in teardown) looks like a plain
  # skip; such a hidden error fails the run here. With SOLID_JOBS_TEST_NO_SKIP=1,
  # as on GitHub, every skipped test does.
  class SolidJobsRunSummary < AbstractReporter
    NO_SKIP = "SOLID_JOBS_TEST_NO_SKIP"

    def initialize(io, options)
      super()
      @io = io
      @seed = options[:seed]
      @skipped = []
      @hidden = []
    end

    def record(result)
      return unless result.skipped?

      test = "#{result.class_name}##{result.name}"
      @skipped << "#{test}: #{result.failure.message}"
      hidden = result.failures.drop(1)
      @hidden << "#{test}: #{hidden.map { |failure| describe(failure) }.join("; ")}" unless hidden.empty?
    end

    def passed?
      @hidden.empty? && !forbidden_skip?
    end

    def report
      @io.puts
      @io.puts "Run summary"
      @io.puts "  seed: #{@seed}"
      @io.puts "  ruby: #{RUBY_DESCRIPTION}"
      @io.puts "  redis-server: #{redis_server}"
      @io.puts "  solid-redis: #{SolidRedis::VERSION}"
      @io.puts "  SOLID_ENGINE_BIN: #{solid_engine_bin}"
      @io.puts "  Ractors still alive: #{Ractor.count - 1}"
      @io.puts "  skipped tests: #{@skipped.size}#{" (run failed: #{NO_SKIP})" if forbidden_skip?}"
      @skipped.each { |line| @io.puts "    #{line}" }
      unless @hidden.empty?
        @io.puts "  skips hiding an error: #{@hidden.size} (run failed)"
        @hidden.each { |line| @io.puts "    #{line}" }
      end
      @io.flush
      SolidJobsTestWatchdog.arm("end of run (after_run hooks)") if defined?(SolidJobsTestWatchdog)
    end

    private

    def forbidden_skip?
      ENV[NO_SKIP] == "1" && !@skipped.empty?
    end

    def describe(failure)
      return "#{failure.error.class}: #{failure.error.message}" if failure.is_a?(UnexpectedError)

      "#{failure.class}: #{failure.message}"
    end

    def redis_server
      version = IO.popen(["redis-server", "--version"], err: File::NULL, &:read)[/v=(\S+)/, 1]
      version || "unknown version"
    rescue SystemCallError
      "not found"
    end

    def solid_engine_bin
      path = ENV["SOLID_ENGINE_BIN"]
      return "unset" if path.nil? || path.empty?
      return "#{path} (not an executable file)" unless File.file?(path) && File.executable?(path)

      "#{path} (sha256 #{Digest::SHA256.file(path).hexdigest})"
    end
  end

  def self.plugin_solid_jobs_run_summary_init(options)
    reporter << SolidJobsRunSummary.new(options.fetch(:io, $stdout), options)
  end
end

Minitest.extensions << "solid_jobs_run_summary" unless Minitest.extensions.include?("solid_jobs_run_summary")
