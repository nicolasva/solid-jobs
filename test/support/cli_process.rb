# frozen_string_literal: true

require "fileutils"
require "rbconfig"
require "socket"
require "tmpdir"

# Runs a command (by default exe/solid-jobs) in its own process group with
# captured output and a hard deadline. On timeout the whole group is killed
# and reaped, so a hung child never outlives the test.
class CliProcess
  ROOT = File.expand_path("../..", __dir__)
  EXE = File.join(ROOT, "exe", "solid-jobs")
  LIB = File.join(ROOT, "lib")

  Result = Struct.new(:status, :stdout, :stderr, :elapsed, :timed_out, keyword_init: true) do
    def exitstatus
      status.exitstatus
    end

    def signal
      status.termsig && Signal.signame(status.termsig)
    end
  end

  attr_reader :pid

  def self.solid_jobs(*arguments, **options)
    new(RbConfig.ruby, "-I", LIB, EXE, *arguments, **options)
  end

  def self.ruby(*arguments, **options)
    new(RbConfig.ruby, *arguments, **options)
  end

  def initialize(*command, env: {}, chdir: ROOT)
    @command = command
    @env = env
    @chdir = chdir
    @directory = Dir.mktmpdir("solid-jobs-process-")
  end

  def start
    @started_at = monotonic
    @pid = Process.spawn(
      @env, *@command,
      chdir: @chdir, pgroup: true, in: File::NULL,
      out: output_path("stdout"), err: output_path("stderr"),
    )
    self
  end

  # The node that exe/solid-jobs has registered: its identity carries this
  # process id. It appears while the server still starts, before a signal
  # handler is installed.
  def node_identity(redis_pool)
    prefix = "#{Socket.gethostname}:#{@pid}:"
    Array(redis_pool.call("SMEMBERS", SolidJobs::Keyspace::NODES)).find { |identity| identity.start_with?(prefix) }
  end

  # Polls the block until it returns a truthy value, the process exits or the
  # timeout expires. Returns the value or nil.
  def wait_for(timeout:, interval: 0.02)
    deadline = monotonic + timeout
    loop do
      value = yield
      return value if value
      return nil if exited? || monotonic >= deadline

      sleep interval
    end
  end

  def signal(name)
    Process.kill(name, @pid)
  end

  def exited?
    return true if @status

    _, status = Process.wait2(@pid, Process::WNOHANG)
    finish(status) if status
    !@status.nil?
  end

  def wait(timeout:)
    deadline = monotonic + timeout
    until exited?
      if monotonic >= deadline
        @timed_out = true
        kill_group
        finish(Process.wait2(@pid).last)
        break
      end
      sleep 0.01
    end
    result
  end

  def result
    Result.new(
      status: @status,
      stdout: File.read(output_path("stdout")),
      stderr: File.read(output_path("stderr")),
      elapsed: @elapsed,
      timed_out: @timed_out == true,
    )
  end

  def cleanup
    if @pid
      kill_group
      wait(timeout: 5) unless @status
    end
  ensure
    FileUtils.remove_entry(@directory) if File.directory?(@directory)
  end

  private

  def finish(status)
    @status = status
    @elapsed = monotonic - @started_at
  end

  def kill_group
    Process.kill("KILL", -@pid)
  rescue Errno::ESRCH, Errno::EPERM
    nil
  end

  def output_path(name)
    File.join(@directory, name)
  end

  def monotonic
    Process.clock_gettime(Process::CLOCK_MONOTONIC)
  end
end
