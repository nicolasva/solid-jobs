# frozen_string_literal: true

# Per-test watchdog. With SOLID_JOBS_TEST_WATCHDOG=<seconds>, a test whose
# setup, body and teardown last longer than that ends the process with exit
# status 124, after printing the test name, Ractor.count and every thread
# backtrace, and killing the child processes the run started.
#
# Ruby waits for every Ractor at exit, so a Ractor left running by a test can
# hang the process after the last test (audit §2.2). Each test that leaves
# Ractors running is recorded; after the run, live Ractors are listed and,
# with the watchdog enabled, the run ends with exit status 124 instead of
# hanging.
#
# The watchdog is a Ruby thread: it cannot fire when the whole VM is blocked
# (for example the Ruby 3.4 Ractor GC-barrier deadlock). A process-level
# timeout covers that case.
module SolidJobsTestWatchdog
  VARIABLE = "SOLID_JOBS_TEST_WATCHDOG"
  EXIT_STATUS = 124
  RACTOR_SETTLE = 1
  RACTOR_EXIT_WAIT = 5

  module Hooks
    def before_setup
      @ractors_before_test = Ractor.count
      SolidJobsTestWatchdog.arm("#{self.class}##{name}")
      super
    end

    def after_teardown
      super
    ensure
      SolidJobsTestWatchdog.disarm
      SolidJobsTestWatchdog.record_ractors("#{self.class}##{name}", @ractors_before_test)
    end
  end

  class << self
    attr_reader :seconds

    def install(value = ENV[VARIABLE])
      return if @installed

      @installed = true
      @seconds = parse(value)
      @ractor_leaks = []
      Minitest::Test.prepend(Hooks)
      Minitest.after_run { check_ractors_after_run }
      return unless @seconds

      @lock = Mutex.new
      @wakeup = ConditionVariable.new
      @thread = Thread.new { watch }
      @thread.name = "solid-jobs-test-watchdog"
    end

    def enabled?
      !@thread.nil?
    end

    def arm(label)
      return unless enabled?

      @lock.synchronize do
        @label = label
        @armed_at = monotonic
        @deadline = @armed_at + @seconds
        @wakeup.signal
      end
    end

    def disarm
      return unless enabled?

      @lock.synchronize do
        @deadline = nil
        @wakeup.signal
      end
    end

    def record_ractors(label, before)
      deadline = monotonic + RACTOR_SETTLE
      sleep 0.01 while Ractor.count > before && monotonic < deadline
      count = Ractor.count - before
      @ractor_leaks << "#{label} (+#{count})" if count.positive?
    end

    def ractor_leaks
      @ractor_leaks.dup
    end

    private

    def parse(value)
      return if value.nil? || value.strip.empty?

      seconds = Float(value)
      raise ArgumentError, "#{VARIABLE} must be a positive number of seconds" unless seconds.positive?

      seconds
    end

    def watch
      @lock.synchronize do
        loop do
          if @deadline.nil?
            @wakeup.wait(@lock)
          elsif (remaining = @deadline - monotonic).positive?
            @wakeup.wait(@lock, remaining)
          else
            expire
          end
        end
      end
    end

    def expire
      io = $stderr
      io.puts "[watchdog] #{@label} still running after #{format("%.1f", monotonic - @armed_at)} s " \
              "(#{VARIABLE}=#{@seconds})"
      io.puts "[watchdog] Ractor.count=#{Ractor.count}"
      Thread.list.each do |thread|
        next if thread == Thread.current

        io.puts "[watchdog] #{thread.inspect}"
        Array(thread.backtrace).each { |line| io.puts "    #{line}" }
      end
      terminate(io)
    end

    def check_ractors_after_run
      deadline = monotonic + RACTOR_EXIT_WAIT
      sleep 0.05 while Ractor.count > 1 && monotonic < deadline
      return if Ractor.count == 1

      io = $stderr
      io.puts "[watchdog] #{Ractor.count - 1} Ractor(s) still running after the run; " \
              "Ruby waits for them at exit and may never return (audit §2.2)"
      ObjectSpace.each_object(Ractor) do |ractor|
        description = ractor.inspect
        io.puts "[watchdog]   #{description}" unless ractor == Ractor.main || description.end_with?("terminated>")
      end
      @ractor_leaks.each { |leak| io.puts "[watchdog]   left running by #{leak}" }
      return io.puts("[watchdog] set #{VARIABLE} to end such a run with exit status #{EXIT_STATUS}") unless enabled?

      terminate(io)
    end

    def terminate(io)
      kill_children(io)
      $stdout.flush
      io.flush
      exit!(EXIT_STATUS)
    end

    def kill_children(io)
      children = IO.popen(["pgrep", "-P", Process.pid.to_s], err: File::NULL, &:read).split.map(&:to_i)
      children.each do |pid|
        Process.kill("KILL", pid)
      rescue Errno::ESRCH
        nil
      end
      io.puts "[watchdog] killed child processes: #{children.join(" ")}" unless children.empty?
    rescue SystemCallError => error
      io.puts "[watchdog] could not list child processes: #{error.message}"
    end

    def monotonic
      Process.clock_gettime(Process::CLOCK_MONOTONIC)
    end
  end
end
