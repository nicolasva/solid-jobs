# frozen_string_literal: true

require "json"
require "set"

module SolidJobs
  class Counters
    attr_reader :config

    def initialize(config: SolidJobs.config)
      @config = config
    end

    def completed
      counter(Keyspace::PROCESSED)
    end

    def failed
      counter(Keyspace::FAILED)
    end

    def ready
      Channel.catalog(config: config).sum(&:size)
    end

    def planned
      cardinality(Keyspace::PLANNED)
    end

    def retrying
      cardinality(Keyspace::RETRIES)
    end

    def discarded
      cardinality(Keyspace::DISCARDED)
    end

    # Due jobs that the scheduler holds because their channel routes away from
    # this Redis keyspace (see HeldTasks).
    def held
      HeldTasks.new(config: config, limit: nil).count
    end

    def quarantined
      Integer(config.redis_pool.call("HLEN", Keyspace::QUARANTINE_RAW))
    end

    def nodes
      Integer(config.redis_pool.call("SCARD", Keyspace::NODES))
    end

    def executions
      Nodes.new(config: config).sum(&:active_count)
    end

    def reset
      config.redis_pool.call("DEL", Keyspace::PROCESSED, Keyspace::FAILED)
      self
    end

    private

    def counter(key)
      Integer(config.redis_pool.call("GET", key) || 0)
    end

    def cardinality(key)
      Integer(config.redis_pool.call("ZCARD", key))
    end
  end

  class Channel
    include Enumerable

    attr_reader :name

    def self.catalog(config: SolidJobs.config)
      Array(config.redis_pool.call("SMEMBERS", Keyspace::CHANNELS)).sort.map do |name|
        new(name, config: config)
      end
    end

    def initialize(name, config: SolidJobs.config)
      @name = String(name)
      @config = config
    end

    def each
      return enum_for(:each) unless block_given?

      Array(@config.redis_pool.call("LRANGE", storage_key, 0, -1)).reverse_each do |raw|
        yield StoredTask.new(raw, config: @config, owner: self)
      end
    end

    def size
      Integer(@config.redis_pool.call("LLEN", storage_key))
    end

    def waiting_time
      raw = @config.redis_pool.call("LINDEX", storage_key, -1)
      return 0.0 unless raw

      envelope = JSON.parse(raw)
      timestamp = envelope["queued_ms"] || envelope["created_ms"]
      timestamp ? [Time.now.to_f - Float(timestamp) / 1_000, 0.0].max : 0.0
    end

    def purge
      @config.redis_pool.pipelined do |pipeline|
        pipeline.call("DEL", storage_key)
        pipeline.call("SREM", Keyspace::CHANNELS, name)
      end
      self
    end

    def paused?
      Integer(@config.redis_pool.call("SISMEMBER", Keyspace::PAUSED_CHANNELS, name)) == 1
    end

    def pause
      @config.redis_pool.call("SADD", Keyspace::PAUSED_CHANNELS, name)
      self
    end

    def resume
      @config.redis_pool.call("SREM", Keyspace::PAUSED_CHANNELS, name)
      self
    end

    def storage_key
      Keyspace.channel(name)
    end
  end

  class StoredTask
    attr_reader :envelope, :score

    def initialize(raw, score: nil, config: SolidJobs.config, owner: nil)
      @raw = raw
      @envelope = JSON.parse(raw)
      @score = Float(score) if score
      @config = config
      @owner = owner
    end

    def id
      envelope["id"]
    end

    def channel
      envelope["channel"]
    end

    def task
      envelope["task"]
    end

    def arguments
      envelope["arguments"]
    end

    def created_at
      millisecond_time(envelope["created_ms"])
    end

    def queued_at
      millisecond_time(envelope["queued_ms"])
    end

    def due_at
      Time.at(score) if score
    end

    def remove
      case @owner
      when TimedTasks
        Utilities.idempotent_call(@config.redis_pool, "ZREM", @owner.key, @raw)
      when Channel
        # Not safe to repeat: a list can hold the same bytes twice.
        @config.redis_pool.call("LREM", @owner.storage_key, 1, @raw)
      else
        false
      end
    end

    # Publishes the job, then removes it from where it is stored. A failure
    # in between leaves the job twice, never zero times. It stays if a publish
    # interceptor suppresses its publication.
    def requeue
      id = Publisher.new(config: @config).publish(envelope)
      remove if id
      id
    end

    private

    def millisecond_time(value)
      Time.at(Float(value) / 1_000) if value
    end
  end

  class TimedTasks
    include Enumerable

    attr_reader :key

    def initialize(key, config: SolidJobs.config)
      @key = key
      @config = config
    end

    def each
      return enum_for(:each) unless block_given?

      values = Array(@config.redis_pool.call("ZRANGE", key, 0, -1, "WITHSCORES"))
      values.each_slice(2) do |raw, score|
        yield StoredTask.new(raw, score: score, config: @config, owner: self)
      end
    end

    def size
      Integer(@config.redis_pool.call("ZCARD", key))
    end

    def purge
      @config.redis_pool.call("DEL", key)
      self
    end

    def locate(*ids)
      wanted = ids.flatten
      select { |task| wanted.include?(task.id) }
    end
  end

  # A due job held in PLANNED or RETRIES because its channel routes to a
  # backend outside this Redis keyspace.
  class HeldTask < StoredTask
    attr_reader :channel, :backend

    def initialize(raw, score:, channel:, backend:, config:, owner:)
      super(raw, score: score, config: config, owner: owner)
      @channel = channel
      @backend = backend
    end

    def source
      @owner.key
    end

    def due_at
      Time.at(score) if score&.finite?
    end

    # Publishes the job through the current routing, without publish
    # interceptors, then removes it from its set. If the removal fails after
    # the publication, the job exists twice, never zero times.
    def requeue
      id = Publisher.new(config: @config).republish(envelope)
      remove
      id
    end
  end

  # The due jobs that the scheduler holds instead of migrating them to another
  # backend. Computed on read from the current routing.
  class HeldTasks
    include Enumerable

    PAGE_SIZE = 1_000
    DEFAULT_LIMIT = 10_000

    def initialize(config: SolidJobs.config, limit: DEFAULT_LIMIT)
      @config = config
      @limit = limit
    end

    def each
      return enum_for(:each) unless block_given?
      return unless @config.routed?

      publisher = Publisher.new(config: @config)
      cutoff = Time.now.to_f
      found = 0
      Timer::COLLECTIONS.each do |key|
        owner = TimedTasks.new(key, config: @config)
        offset = 0
        loop do
          page = Array(
            @config.redis_pool.call(
              "ZRANGE", key, "-inf", cutoff, "BYSCORE", "LIMIT", offset, PAGE_SIZE, "WITHSCORES",
            ),
          )
          break if page.empty?

          page.each_slice(2) do |raw, score|
            envelope, reason = publisher.promotion_candidate(raw)
            next if reason

            channel = envelope.fetch("channel")
            next if @config.local_redis_channel?(channel)

            yield HeldTask.new(
              raw,
              score: Utilities.redis_score(score),
              channel: channel,
              backend: @config.backend_name_for(channel),
              config: @config,
              owner: owner,
            )
            found += 1
            return if @limit && found >= @limit
          end
          offset += PAGE_SIZE
        end
      end
    end

    def size
      count
    end
  end

  # An entry of PLANNED, RETRIES, a channel or a claimed list that could not be
  # read as a job, moved out of the way byte for byte.
  class QuarantinedTask
    attr_reader :id, :raw, :metadata

    def initialize(id, raw, metadata, config: SolidJobs.config)
      @id = id
      @raw = raw
      @metadata = metadata
      @config = config
    end

    def source
      metadata["source"]
    end

    def reason
      metadata["reason"]
    end

    def job_id
      metadata["job_id"]
    end

    def channel
      metadata["channel"]
    end

    def task
      metadata["task"]
    end

    def quarantined_at
      value = metadata["quarantined_ms"]
      Time.at(Float(value) / 1_000) if value
    end

    def delete
      QuarantinedTasks.new(config: @config).delete(id)
    end

    # Publishes a corrected envelope like any new job (publish interceptors
    # included). The entry is deleted only after the publication returned a
    # job ID, so a failed or suppressed publication keeps it.
    def requeue(envelope)
      published = Publisher.new(config: @config).publish(envelope)
      delete if published
      published
    end
  end

  class QuarantinedTasks
    include Enumerable

    SCAN_COUNT = 100

    def initialize(config: SolidJobs.config)
      @config = config
    end

    def each
      return enum_for(:each) unless block_given?

      seen = Set.new
      cursor = "0"
      loop do
        cursor, fields = @config.redis_pool.call(
          "HSCAN", Keyspace::QUARANTINE_RAW, cursor, "COUNT", SCAN_COUNT,
        )
        entries = Array(fields).each_slice(2).select { |id, _raw| seen.add?(id) }
        unless entries.empty?
          metadata = Array(@config.redis_pool.call("HMGET", Keyspace::QUARANTINE_META, *entries.map(&:first)))
          entries.zip(metadata).each do |(id, raw), details|
            yield QuarantinedTask.new(id, raw, parse_metadata(details), config: @config)
          end
        end
        break if cursor == "0"
      end
    end

    def size
      Integer(@config.redis_pool.call("HLEN", Keyspace::QUARANTINE_RAW))
    end

    def [](id)
      raw = @config.redis_pool.call("HGET", Keyspace::QUARANTINE_RAW, id)
      return unless raw

      details = @config.redis_pool.call("HGET", Keyspace::QUARANTINE_META, id)
      QuarantinedTask.new(id, raw, parse_metadata(details), config: @config)
    end

    def delete(id)
      removed, _details = @config.redis_pool.pipelined do |pipeline|
        Utilities.idempotent_call(pipeline, "HDEL", Keyspace::QUARANTINE_RAW, id)
        Utilities.idempotent_call(pipeline, "HDEL", Keyspace::QUARANTINE_META, id)
      end
      Integer(removed) == 1
    end

    private

    def parse_metadata(raw)
      parsed = raw && JSON.parse(raw)
      parsed.is_a?(Hash) ? parsed : {}
    rescue JSON::ParserError
      {}
    end
  end

  class PlannedTasks < TimedTasks
    def initialize(config: SolidJobs.config)
      super(Keyspace::PLANNED, config: config)
    end
  end

  class RetryingTasks < TimedTasks
    def initialize(config: SolidJobs.config)
      super(Keyspace::RETRIES, config: config)
    end

    def requeue_all
      each.to_a.each(&:requeue)
    end
  end

  class DiscardedTasks < TimedTasks
    def initialize(config: SolidJobs.config)
      super(Keyspace::DISCARDED, config: config)
    end

    def requeue_all
      each.to_a.each(&:requeue)
    end
  end

  class Node
    CONTROL_SIGNALS = {
      pause: "TSTP",
      shutdown: "TERM",
      backtraces: "TTIN",
    }.freeze

    attr_reader :identity

    def initialize(identity, config: SolidJobs.config)
      @identity = identity
      @config = config
      fields = Array(@config.redis_pool.call("HGETALL", Keyspace.node(identity)))
      @attributes = fields.each_slice(2).to_h
      @info = JSON.parse(@attributes.fetch("info", "{}"))
    end

    def hostname
      @info["hostname"]
    end

    def pid
      Integer(@info["pid"] || 0)
    end

    def channels
      @info["channels"] || []
    end

    def active_count
      Integer(@attributes["busy"] || 0)
    end

    def concurrency
      Integer(@attributes["concurrency"] || 0)
    end

    def quiet?
      @attributes["quiet"] == "true"
    end

    def last_seen_at
      Time.at(Float(@attributes["beat"])) if @attributes["beat"]
    end

    def request_control(action)
      name = CONTROL_SIGNALS.fetch(action)
      @config.redis_pool.call("LPUSH", Keyspace.node_signals(identity), name)
      true
    end

    def executions
      fields = Array(@config.redis_pool.call("HGETALL", Keyspace.node_work(identity)))
      fields.each_slice(2).map do |executor_id, raw|
        Execution.new(identity, executor_id, raw)
      end
    end
  end

  class Nodes
    include Enumerable

    def initialize(config: SolidJobs.config)
      @config = config
    end

    def each
      return enum_for(:each) unless block_given?

      Array(@config.redis_pool.call("SMEMBERS", Keyspace::NODES)).each do |identity|
        node = Node.new(identity, config: @config)
        if node.last_seen_at
          yield node
        else
          @config.redis_pool.call("SREM", Keyspace::NODES, identity)
        end
      end
    end
  end

  class Execution
    attr_reader :node_id, :executor_id

    def initialize(node_id, executor_id, raw)
      @node_id = node_id
      @executor_id = executor_id
      @attributes = JSON.parse(raw)
    end

    def channel
      @attributes["channel"]
    end

    def envelope
      @attributes["envelope"]
    end

    def started_at
      Time.at(Float(@attributes["started_at"]))
    end

    def claim_token
      @attributes["claim_token"]
    end

    def attempt
      Integer(@attributes["attempt"] || 1)
    end
  end

  class ClaimInfo
    attr_reader :attributes

    def initialize(raw)
      @attributes = JSON.parse(raw)
    end

    %w[task_id claim_token node_id executor_id channel].each do |name|
      define_method(name) { attributes[name] }
    end

    def attempt
      Integer(attributes["attempt"])
    end

    def claimed_at
      Time.at(Float(attributes["claimed_at"]))
    end
  end

  class Claims
    include Enumerable

    def initialize(config: SolidJobs.config)
      @config = config
    end

    def each
      return enum_for(:each) unless block_given?

      keys.each do |key|
        Array(@config.redis_pool.call("HVALS", key)).each do |raw|
          yield ClaimInfo.new(raw)
        end
      end
    end

    def find_task(task_id)
      find { |claim| claim.task_id == task_id }
    end

    private

    def keys
      cursor = "0"
      found = []
      loop do
        cursor, batch = @config.redis_pool.call(
          "SCAN", cursor, "MATCH", "#{Keyspace::PREFIX}:node:*:claims", "COUNT", 100,
        )
        found.concat(batch)
        break if cursor == "0"
      end
      found
    end
  end

  class Executions
    include Enumerable

    def initialize(config: SolidJobs.config)
      @nodes = Nodes.new(config: config)
    end

    def each
      return enum_for(:each) unless block_given?

      @nodes.each { |node| node.executions.each { |execution| yield execution } }
    end
  end
end
