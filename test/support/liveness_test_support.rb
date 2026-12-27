# frozen_string_literal: true

# Recovery only takes the jobs of a server that has missed three beats, and a
# scheduler only judges the others while its own beat arrives. With these
# helpers, a test does not have to wait for it. They need @config.
module LivenessTestSupport
  # A beat of +identity+ from +silence+ seconds ago, by the clock of Redis. The
  # clock of its host is late by +late+ seconds.
  def write_beat(identity, silence: 0, late: 0)
    key = SolidJobs::Keyspace.node(identity)
    @config.redis_pool.call("HSET", key, "beat", Time.now.to_f - silence - late)
    @config.redis_pool.call("PEXPIRE", key, Integer((SolidJobs::Heartbeat::TTL - silence) * 1_000))
  end

  # The servers killed by the test have been silent for +seconds+.
  def silence_all_servers(seconds = 16)
    @config.redis_pool.call("SMEMBERS", SolidJobs::Keyspace::NODES).each do |identity|
      write_beat(identity, silence: seconds)
    end
  end

  # For a scheduler that runs without its heartbeat.
  def write_lasting_beat(identity = @config.identity)
    write_beat(identity, silence: -3_600)
  end

  # The heartbeat and the scheduler read this constant each time, in their
  # Ractor.
  def with_beat_interval(seconds)
    interval = SolidJobs::Heartbeat::INTERVAL
    replace_beat_interval(seconds)
    yield
  ensure
    replace_beat_interval(interval)
  end

  def replace_beat_interval(seconds)
    SolidJobs::Heartbeat.send(:remove_const, :INTERVAL)
    SolidJobs::Heartbeat.const_set(:INTERVAL, seconds)
  end
end
