# frozen_string_literal: true

require "logger"
require "securerandom"
require "socket"

module SolidJobs
  class Blueprint
    DEFAULT_TASK_OPTIONS = {
      "channel" => "default",
      "max_failures" => 25,
    }.freeze

    attr_accessor :concurrency, :discarded_limit, :discarded_retention, :logger,
      :on_complex_arguments, :poll_interval_average, :shutdown_timeout,
      :reliable_fetch, :retry_base_delay, :retry_max_delay, :instrumenter,
      :backend, :url, :frozen_process_timeout
    attr_reader :max_crashes, :default_task_options, :error_handlers, :execute_interceptors,
      :publish_interceptors, :redis_config, :identity

    def initialize(redis: nil, concurrency: 5, channels: ["default"])
      @redis_config = redis || SolidRedis.config(url: ENV.fetch("REDIS_URL", "redis://127.0.0.1:6379/0"))
      @concurrency = Integer(concurrency)
      @channels = normalize_channels(channels)
      @default_task_options = DEFAULT_TASK_OPTIONS
      @publish_interceptors = InterceptorRegistry.new
      @execute_interceptors = InterceptorRegistry.new
      @error_handlers = []
      @lifecycle_callbacks = Hash.new { |hash, event| hash[event] = [] }
      @on_complex_arguments = :raise
      @poll_interval_average = 5.0
      @shutdown_timeout = 25.0
      @channel_order = :weighted
      @reliable_fetch = true
      @retry_base_delay = 15.0
      @retry_max_delay = 3_600.0
      @max_crashes = 3
      @frozen_process_timeout = 600.0
      @discarded_limit = 10_000
      @discarded_retention = 180 * 24 * 60 * 60
      @logger = Logger.new($stdout)
      @identity = "#{Socket.gethostname}:#{::Process.pid}:#{SecureRandom.hex(6)}".freeze
      @instrumenter = NullInstrumenter
      @redis_pool = nil
      @backend = :redis
      @url = nil
      @backends = {}
      @execution_mode = :ractor
      @redis_execution_mode = :ractor
      @channel_backends = {}
      @backend_adapters = {}
      @keyspace_probes = {}
    end

    REDIS_ADAPTERS = %i[redis solid_redis].freeze

    EXECUTION_MODES = %i[ractor thread].freeze

    KEYSPACE_PROBE_TTL = 30.0

    attr_reader :backends, :channel_backends, :execution_mode, :redis_execution_mode

    # How non-Redis backend workers run: :ractor (parallel, one client per
    # Ractor) or :thread (GVL-bound). The channels of Redis have their own setting.
    def execution_mode=(mode)
      @execution_mode = known_mode(mode, "execution_mode")
    end

    # The same for the channels of Redis. Active Job, and whatever does not run in a
    # Ractor, needs :thread. A server then has no Ractor for them, and its heartbeat
    # and its scheduler are threads too.
    def redis_execution_mode=(mode)
      @redis_execution_mode = known_mode(mode, "redis_execution_mode")
    end

    # Named backend definitions: { name => { adapter:, url:, ... } }.
    def backends=(definitions)
      close_adapters
      @backends = definitions.to_h { |name, spec| [name.to_sym, spec.transform_keys(&:to_sym)] }
    end

    # Per-channel overrides of the default backend: { "bulk" => :solid_engine }.
    def channel_backends=(mapping)
      @channel_backends = mapping.to_h { |channel, name| [channel.to_s, name.to_sym] }
    end

    def backend_name_for(channel)
      (channel_backends[channel.to_s] || backend).to_sym
    end

    def redis_backend?(name)
      REDIS_ADAPTERS.include?((backends.dig(name.to_sym, :adapter) || name).to_sym)
    end

    # True when any channel can leave the default Redis path.
    def routed?
      !redis_backend?(backend) || !channel_backends.empty? || !backends.dig(backend.to_sym, :url).nil?
    end

    # True when the due jobs of this channel stay in the primary Redis
    # keyspace, so the scheduler can promote them atomically: the channel's
    # backend is a Redis adapter without `url:`, or with a `url:` that reaches
    # the same server and database as `redis_config`. The scheduler holds the
    # due jobs of any other channel in place (see HeldTasks).
    def local_redis_channel?(channel)
      return true unless routed?

      name = backend_name_for(channel)
      return false unless redis_backend?(name)
      return true unless backends.dig(name, :url)

      compare_redis_keyspace(name) == :same
    rescue ArgumentError, ConfigurationError
      false
    end

    # The served channels whose jobs are in another Redis than the one of
    # `redis_config`, the only one that an Engine reads. A Redis that could not
    # be compared is left out: a warning has said so.
    def channels_of_another_redis
      redis_channel_entries.map(&:first).select do |channel|
        name = backend_name_for(channel)
        backends.dig(name, :url) && compare_redis_keyspace(name) == :other
      end
    end

    def backend_adapter_for(channel)
      backend_adapter(backend_name_for(channel))
    end

    def backend_adapter(name)
      @backend_adapters[name.to_sym] ||= build_backend(name)
    end

    # Channels served by Redis workers, and those served by other backends.
    def redis_channel_entries
      channel_entries.select { |channel, _| redis_backend?(backend_name_for(channel)) }
    end

    def engine_channel_entries
      channel_entries - redis_channel_entries
    end

    # Adapter for :solid_engine (nil when it is not configured).
    def engine_backend
      name = (backends.keys + [backend, *channel_backends.values]).uniq.find do |candidate|
        !redis_backend?(candidate)
      end
      backend_adapter(name) if name
    end

    # A fresh, unshared adapter instance (one connection per worker thread).
    def build_backend(name)
      name = name.to_sym
      spec = backends[name] || {}
      adapter = (spec[:adapter] || name).to_sym
      case adapter
      when :redis, :solid_redis
        target = SolidRedis.config(url: spec[:url]) if spec[:url]
        return Backends::Redis.new(config: self) if target.nil? || same_redis_account?(target)

        derived = Blueprint.new(redis: target, concurrency: concurrency)
        derived.logger = logger
        derived.instrumenter = instrumenter
        Backends::Redis.new(config: derived, owned: true)
      when :solid_engine
        options = spec.except(:adapter)
        options[:url] ||= url || ENV.fetch("SOLID_ENGINE_URL") do
          raise ConfigurationError, "SolidEngine backend #{name.inspect} needs a url"
        end
        Backends::SolidEngine.new(**options)
      else
        raise ConfigurationError, "Unknown backend adapter #{adapter.inspect} for #{name.inspect}"
      end
    end

    # A process that Cluster has forked is another server.
    def identity=(name)
      @identity = name.dup.freeze
    end

    def redis=(configuration)
      close
      @redis_config = configuration
    end

    def redis_pool
      @redis_pool ||= redis_config.new_pool(size: concurrency + 2, timeout: 1.0)
    end

    def redis
      redis_pool.with { |connection| yield connection }
    end

    def channels
      @channels.map(&:first)
    end

    def channels=(values)
      @channels = normalize_channels(values)
    end

    def channel_entries
      @channels.dup
    end

    def channel_order
      @channel_order
    end

    def channel_order=(mode)
      mode = mode.to_sym
      unless %i[priority weighted shuffle].include?(mode)
        raise ArgumentError, "channel_order must be :priority, :weighted, or :shuffle"
      end

      @channel_order = mode
    end

    # How many times a job comes back after its server has ended while it was
    # running. After one more, it goes to the discarded tasks. nil: each time.
    def max_crashes=(number)
      unless number.nil? || (number.is_a?(Integer) && !number.negative?)
        raise ArgumentError, "max_crashes must be nil or an Integer that is not negative"
      end

      @max_crashes = number
    end

    def prioritized?
      channel_order == :priority
    end

    def prioritized=(value)
      self.channel_order = value ? :priority : :weighted
    end

    def default_task_options=(options)
      @default_task_options = Utilities.shareable_copy(
        DEFAULT_TASK_OPTIONS.merge(Utilities.stringify_keys(options)),
      )
    end

    def on(event, &block)
      raise ArgumentError, "A lifecycle callback block is required" unless block

      @lifecycle_callbacks[event.to_sym] << CallbackCollection.new do |callbacks|
        callbacks.public_send(event, &block)
      end
      self
    end

    def fire(event, *arguments)
      @lifecycle_callbacks[event.to_sym].each do |callbacks|
        callbacks.respond_with(event, *arguments)
      end
    end

    def close
      @redis_pool&.close
      @redis_pool = nil
      close_adapters
      self
    end

    def inspect
      "#<#{self.class.name} concurrency=#{concurrency} channels=#{channels.inspect}>"
    end

    # For a part of the server that is a thread, as #ractor_snapshot is for a Ractor: with
    # connections of its own, but with the very objects of the application.
    def for_thread
      channels = redis_channel_entries
      dup.tap { |copy| copy.detach(channels) }
    end

    def ractor_snapshot
      unless Ractor.shareable?(instrumenter)
        raise ArgumentError, "SolidJobs instrumenter must be Ractor-shareable"
      end

      Utilities.shareable_copy(
        redis_config: redis_config,
        concurrency: concurrency,
        channels: redis_channel_entries,
        channel_order: channel_order,
        reliable_fetch: reliable_fetch,
        default_task_options: default_task_options,
        on_complex_arguments: on_complex_arguments,
        poll_interval_average: poll_interval_average,
        shutdown_timeout: shutdown_timeout,
        max_crashes: max_crashes,
        discarded_limit: discarded_limit,
        discarded_retention: discarded_retention,
        retry_base_delay: retry_base_delay,
        retry_max_delay: retry_max_delay,
        publish_interceptors: publish_interceptors.export,
        execute_interceptors: execute_interceptors.export,
        identity: identity,
        instrumenter: instrumenter,
        backend: backend,
        url: url,
        backends: backends,
        channel_backends: channel_backends,
        execution_mode: execution_mode,
        redis_execution_mode: redis_execution_mode,
      )
    end

    def self.from_ractor_snapshot(snapshot)
      $stdout.sync = true # each Ractor has its own $stdout: its buffer would hold the log back
      config = new(
        redis: snapshot.fetch(:redis_config),
        concurrency: snapshot.fetch(:concurrency),
        channels: snapshot.fetch(:channels),
      )
      config.channel_order = snapshot.fetch(:channel_order)
      config.reliable_fetch = snapshot.fetch(:reliable_fetch)
      config.default_task_options = snapshot.fetch(:default_task_options)
      config.on_complex_arguments = snapshot.fetch(:on_complex_arguments)
      config.poll_interval_average = snapshot.fetch(:poll_interval_average)
      config.shutdown_timeout = snapshot.fetch(:shutdown_timeout)
      config.max_crashes = snapshot.fetch(:max_crashes)
      config.discarded_limit = snapshot.fetch(:discarded_limit)
      config.discarded_retention = snapshot.fetch(:discarded_retention)
      config.retry_base_delay = snapshot.fetch(:retry_base_delay)
      config.retry_max_delay = snapshot.fetch(:retry_max_delay)
      config.publish_interceptors.import(snapshot.fetch(:publish_interceptors))
      config.execute_interceptors.import(snapshot.fetch(:execute_interceptors))
      config.instance_variable_set(:@identity, snapshot.fetch(:identity))
      config.instrumenter = snapshot.fetch(:instrumenter)
      config.backend = snapshot.fetch(:backend)
      config.url = snapshot.fetch(:url)
      config.backends = snapshot.fetch(:backends)
      config.channel_backends = snapshot.fetch(:channel_backends)
      config.execution_mode = snapshot.fetch(:execution_mode)
      config.redis_execution_mode = snapshot.fetch(:redis_execution_mode)
      config
    end

    protected

    def detach(channels)
      @channels = channels
      @redis_pool = nil
      @backend_adapters = {}
      @keyspace_probes = {}
    end

    private

    def known_mode(mode, setting)
      mode = mode.to_sym
      raise ArgumentError, "#{setting} must be :ractor or :thread" unless EXECUTION_MODES.include?(mode)

      mode
    end

    def close_adapters
      @backend_adapters.each_value(&:close)
      @backend_adapters = {}
      @keyspace_probes = {}
    end

    # The server URLs are compared first. A URL written differently for the
    # same keyspace (for example localhost instead of 127.0.0.1) is recognised
    # by a short-lived probe key, written through the primary pool and read
    # through the backend's. The probe result is cached for KEYSPACE_PROBE_TTL.
    # Returns :same, :other or, if the probe cannot run (for example an ACL that
    # refuses its key), :unknown. Only the jobs of this backend are held then.
    def compare_redis_keyspace(name)
      target = backend_adapter(name).config
      return :same if target.equal?(self)

      primary_url = server_url_of(redis_config)
      return :same if primary_url && primary_url == server_url_of(target.redis_config)

      now = Utilities.monotonic_seconds
      cached = @keyspace_probes[name]
      return cached.first if cached && cached.last > now

      result = probe_keyspace(name, target)
      @keyspace_probes[name] = [result, now + KEYSPACE_PROBE_TTL]
      result
    end

    def probe_keyspace(name, target)
      token = SecureRandom.hex(16)
      key = "#{Keyspace::PROBE_PREFIX}#{token}"
      begin
        redis_pool.call("SET", key, token, "PX", 10_000)
      rescue SolidRedis::CommandError => error
        return unknown_keyspace(name, error)
      end
      begin
        target.redis_pool.call("GET", key) == token ? :same : :other
      rescue SolidRedis::Error => error
        unknown_keyspace(name, error)
      ensure
        begin
          redis_pool.call("DEL", key)
        rescue SolidRedis::Error
          nil
        end
      end
    end

    def unknown_keyspace(name, error)
      logger.warn(
        "SolidJobs could not compare the keyspace of Redis backend #{name} with the primary one through a " \
        "#{Keyspace::PROBE_PREFIX}* key (#{error.class}: #{error.message}); the due jobs of this backend are " \
        "held, and the comparison is repeated after #{Integer(KEYSPACE_PROBE_TTL)} s. If this backend is another " \
        "Redis, this server does not run its jobs",
      )
      :unknown
    end

    # A backend with the server and the user of `redis_config` uses its
    # connections, and with them its options, such as those of TLS.
    def same_redis_account?(target)
      return false unless redis_config.is_a?(SolidRedis::Config)

      %i[server_url username password].all? { |field| redis_config.public_send(field) == target.public_send(field) }
    end

    def server_url_of(redis)
      redis.server_url if redis.respond_to?(:server_url)
    end

    def normalize_channels(values)
      Array(values).map do |value|
        name, weight = value.is_a?(Array) ? value : [value, 1]
        name = String(name)
        weight = Integer(weight)
        raise ArgumentError, "Channel weight must be positive" unless weight.positive?

        [name.freeze, weight].freeze
      end
    end
  end
end
