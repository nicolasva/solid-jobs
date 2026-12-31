# frozen_string_literal: true

require "io/wait"
require "securerandom"
require "socket"

module SolidJobs
  # `solid-jobs --processes N`: the application is loaded once, then forked. Each worker
  # process is an ordinary server, which takes its jobs from Redis itself. The first
  # process runs no job. It replaces a worker that has ended, and gives its jobs back at
  # once. It speaks to Redis for a worker whose jobs keep the lock of Ruby for long, so that
  # no other server takes them, and kills one that has given no sign of life for
  # Blueprint#frozen_process_timeout seconds.
  #
  # Two pipes for each worker: it writes a byte into the pulse every second, and it stops
  # when the lifeline closes, because the first process has gone.
  class Cluster
    PULSE = 1.0
    # A worker that has been silent for so long needs somebody who beats for it.
    SILENT = 2.0
    BEAT_EVERY = 5.0
    # One that ends sooner than that after its start is replaced later each time.
    SHORT_LIFE = 60.0
    LONGEST_PAUSE = 30.0
    # Beyond the time that a server gives itself to stop.
    LAST_GRACE = 5.0

    Worker = Struct.new(:number, :pid, :identity, :pulse, :lifeline, :born, :silence, :ready, keyword_init: true)

    # +signals+: where the names of the signals arrive. The block serves in a worker, with the
    # lifeline and with what it has to call once the server works. It returns the status.
    def initialize(config, processes:, signals:, &serve)
      @config = config
      @processes = processes
      @signals = signals
      @serve = serve
      @workers = []
      @places = {} # when each place without a worker gets one
      @failures = Hash.new(0)
      @orphans = [] # the identities whose jobs have to be given back
      @status = 0
      refuse_what_cannot_be_forked
    end

    def run
      ::Process.warmup if ::Process.respond_to?(:warmup)
      @processes.times { |number| start(number) }
      @config.logger.info("SolidJobs #{::Process.pid} watches #{@processes} processes: #{@workers.map(&:pid).join(", ")}")
      @tick = monotonic
      watch until @workers.empty? && @places.empty?
      give_jobs_back
      @status
    ensure
      @workers.each { |worker| worker.lifeline.close } # they stop by themselves
      @config.close
    end

    private

    def refuse_what_cannot_be_forked
      raise ConfigurationError, "--processes must be positive" unless @processes.positive?
      raise ConfigurationError, "--processes needs a system with fork" unless ::Process.respond_to?(:fork)

      settings = []
      settings << "redis_execution_mode" if @config.redis_channel_entries.any? && @config.redis_execution_mode != :thread
      settings << "execution_mode" if @config.engine_channel_entries.any? && @config.execution_mode != :thread
      return if settings.empty?

      raise ConfigurationError,
        "--processes needs threads: set #{settings.map { |name| "config.#{name} = :thread" }.join(" and ")}. " \
        "With Ractors, one process already uses all the processors"
    end

    def watch
      IO.select([@signals, *@workers.map(&:pulse)], nil, nil, 0.2)
      obey(@signals.gets.strip) while @signals.wait_readable(0)
      listen
      bury
      kill_the_late
      beat_for_the_silent
      give_jobs_back
      @places.select { |_, time| time <= monotonic }.each_key { |number| start(number) }
    end

    def start(number)
      @places.delete(number)
      @config.fire(:before_fork)
      # A worker must not share a connection.
      @config.close
      ::ActiveRecord::Base.connection_handler.clear_all_connections!(:all) if defined?(::ActiveRecord::Base)
      token = SecureRandom.hex(6)
      pulse, beat = IO.pipe
      lifeline, hold = IO.pipe
      pid = ::Process.fork do
        [pulse, hold, *@workers.flat_map { |worker| [worker.pulse, worker.lifeline] }].each(&:close)
        work(number, token, beat, lifeline)
      end
      [beat, lifeline].each(&:close)
      @workers << Worker.new(
        number: number, pid: pid, identity: identity(pid, token), pulse: pulse, lifeline: hold, born: monotonic, silence: 0.0,
      )
    end

    def identity(pid, token) = "#{Socket.gethostname}:#{pid}:#{token}".freeze

    # In the new process, which ends here.
    def work(number, token, beat, lifeline)
      Console::SIGNALS.each { |signal| Signal.trap(signal, "DEFAULT") if Signal.list.key?(signal) }
      ::Process.setproctitle("solid-jobs #{VERSION} [#{number + 1}/#{@processes}]")
      @config.identity = identity(::Process.pid, token)
      Thread.new do
        loop do
          beat.write_nonblock(".", exception: false)
          sleep PULSE
        end
      rescue Errno::EPIPE
        nil # the first process has gone, see the lifeline
      end
      @config.fire(:after_fork)
      exit(@serve.call(lifeline, -> { beat.write_nonblock("R", exception: false) }))
    end

    def obey(signal)
      case signal
      when "INT", "TERM"
        return if @deadline

        @places.clear
        @deadline = monotonic + @config.shutdown_timeout + (2 * Conductor::STOP_GRACE) + LAST_GRACE
        tell("TERM")
      when "TSTP"
        @quiet = true
        @places.clear
        tell("TSTP")
      else
        tell(signal)
      end
    end

    def tell(signal)
      @workers.each { |worker| ::Process.kill(signal, worker.pid) }
    end

    # The time during which this process has slept too, for example with the whole
    # computer, does not count.
    def listen
      now = monotonic
      passed = [now - @tick, PULSE].min
      @tick = now
      @workers.each do |worker|
        signs = worker.pulse.read_nonblock(4_096, exception: false)
        if signs.is_a?(String)
          worker.silence = 0.0
          worker.ready ||= signs.include?("R")
        else
          worker.silence += passed
        end
      end
    end

    # A worker that has not been waited for keeps its number: no signal can reach
    # another process.
    def bury
      @workers.dup.each do |worker|
        next unless ::Process.wait(worker.pid, ::Process::WNOHANG)

        status = $?
        @workers.delete(worker)
        [worker.pulse, worker.lifeline].each(&:close)
        # It was told to stop, here or by Node#request_control. TERM can be faster than its start.
        next if status.success? || (@deadline && !worker.ready && status.termsig == Signal.list["TERM"])

        @orphans << worker.identity if @config.redis_channel_entries.any?
        @status = 1 if @deadline
        replace(worker, status) unless @deadline || @quiet
      end
    end

    def replace(worker, status)
      reason = status.signaled? ? "signal #{Signal.signame(status.termsig)}" : "status #{status.exitstatus}"
      if !worker.ready && @failures.empty? && @workers.none?(&:ready)
        @config.logger.error("SolidJobs process #{worker.pid} could not start (#{reason}): this server ends")
        obey("TERM")
        return @status = 1
      end

      life = monotonic - worker.born
      @failures[worker.number] = life < SHORT_LIFE ? @failures[worker.number] + 1 : 1
      failures = @failures[worker.number]
      pause = failures == 1 ? 0 : [2.0**(failures - 2), LONGEST_PAUSE].min
      @places[worker.number] = monotonic + pause
      @config.logger.error(
        "SolidJobs process #{worker.pid} has ended after #{life.round} s (#{reason}): its jobs go back, " \
        "and another one starts#{" in #{pause.round} s" if pause.positive?}",
      )
    end

    def kill_the_late
      limit = @config.frozen_process_timeout
      @workers.each do |worker|
        frozen = limit && worker.silence > limit
        next unless frozen || (@deadline && monotonic > @deadline)

        @config.logger.error(
          "SolidJobs process #{worker.pid} is killed: " \
          "#{frozen ? "no sign of life for #{worker.silence.round} s" : "it has not stopped in time"}",
        )
        ::Process.kill("KILL", worker.pid)
        worker.silence = 0.0
      end
      @deadline += LAST_GRACE if @deadline && monotonic > @deadline
    end

    # Its last beat stays what it was: only the time that Redis keeps it is prolonged.
    def beat_for_the_silent
      silent = @workers.select { |worker| worker.silence > SILENT }
      return if silent.empty? || @config.redis_channel_entries.empty? || (@beaten && monotonic - @beaten < BEAT_EVERY)

      @beaten = monotonic
      with_redis do |config|
        config.redis_pool.pipelined do |pipeline|
          silent.each do |worker|
            [Keyspace.node(worker.identity), Keyspace.node_work(worker.identity)].each do |key|
              Utilities.idempotent_call(pipeline, "EXPIRE", key, Heartbeat::TTL)
            end
          end
        end
      end
    end

    # As the next start of these servers would do. Should Redis be away, again a bit later: in
    # the end, any other server does it.
    def give_jobs_back
      return if @orphans.empty? || (@tried && monotonic - @tried < 1)

      @orphans.reject! do |identity|
        with_redis do |config|
          config.identity = identity
          Recovery.call(config: config, starting: true)
          Heartbeat.new(config, identity: identity, started_at: 0, concurrency: 0).cleanup
          true
        end
      end
      @tried = @orphans.any? ? monotonic : nil
    end

    def with_redis
      config = @config.for_thread
      yield config
    rescue SolidRedis::Error => error
      @config.logger.warn("SolidJobs could not speak for a process to Redis, retrying: #{error.class}: #{error.message}")
      nil
    ensure
      config&.close
    end

    def monotonic = ::Process.clock_gettime(::Process::CLOCK_MONOTONIC)
  end
end
