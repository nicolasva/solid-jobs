# frozen_string_literal: true

# chaos.rb SECONDS SEED: servers with --processes 3 are killed, frozen, stopped and cut from Redis, while jobs of
# Active Job are published. In the end, each job has written its row at least once, and none waits any more.
# From the root of solid-jobs, with gemfiles/rails_8.1.gemfile. Throwaway servers only.
require "pg"
require "tmpdir"
require "json"
require "minitest"
require File.expand_path("test/support/throwaway_postgresql")
require File.expand_path("test/support/cli_process")
seconds, seed = Integer(ARGV[0]), Integer(ARGV[1])
RANDOM = Random.new(seed)
def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
PLACE = ENV["TRIAL_PLACE"] = Dir.mktmpdir("sjchaos", "/tmp")
postgresql = ThrowawayPostgresql.new
port = TCPServer.open("127.0.0.1", 0) { |server| server.addr[1] }
REDIS = spawn("redis-server", "--port", port.to_s, "--bind", "127.0.0.1", "--save", "", "--dir", PLACE, out: File::NULL)
at_exit { Process.kill("CONT", REDIS); Process.kill("KILL", REDIS); @servers&.each(&:cleanup); postgresql.stop; FileUtils.rm_rf(PLACE) }
ENV["RAILS_ENV"] = "production"
ENV["PGHOST"] = postgresql.directory
ENV["REDIS_URL"] = "redis://127.0.0.1:#{port}/0"
ENV["SHUTDOWN"] = "2"
db = postgresql.connect
db.exec("CREATE DATABASE archive")
db.exec("CREATE TABLE notes (id bigserial PRIMARY KEY, name text, value text, pid int); CREATE TABLE people (id bigserial PRIMARY KEY, name text)")
PG.connect(**postgresql.options, dbname: "archive").exec("CREATE TABLE copies (id bigserial PRIMARY KEY, value text)")
require "rails"
require "solid_jobs"
require File.expand_path("test/rails/application/config/environment")
SolidJobs.config.max_crashes = nil
File.write("#{PLACE}/more.rb", <<~RUBY)
  require "#{Dir.pwd}/test/rails/application/config/environment"
  SolidJobs.config.max_crashes = nil # each job may meet as many deaths as this script causes
  SolidJobs.config.frozen_process_timeout = 6
  SolidJobs.config.retry_base_delay = 0.2 # FragileTask and FragileJob
  SolidJobs.config.retry_max_delay = 2
  SolidJobs.config.reliable_fetch = false if ENV["CONTROL"] # then a job is lost with its process
RUBY
start = -> { CliProcess.solid_jobs("--require", "#{PLACE}/more.rb", "--processes", "3", "--concurrency", "5").start }
@servers = Array.new(2) { start.call }
sleep 3
children = -> { @servers.flat_map { |server| `pgrep -P #{server.pid}`.split.map(&:to_i) } }
rss = -> { @servers.map { |server| `ps -o rss= -p #{server.pid}`.to_i / 1024 } }
faults = Hash.new(0)
published = 0
publisher = Thread.new do
  until @enough
    begin
      ActiveJob::Base.descendants
      case published % 10
      when 0 then FragileJob.perform_later(*Fragile.arguments(published))
      when 1, 2 then FragileTask.enqueue(*Fragile.arguments(published))
      else CopyingJob.set(**(RANDOM.rand < 0.1 ? {wait: 0.5} : {})).perform_later(published)
      end
      published += 1
    rescue SolidRedis::Error, SolidJobs::Error
      published += 1 # its outcome is unknown: this number may have no row
      (@unknown ||= []) << published - 1
    end
    sleep 0.004
  end
end
ends = now + seconds
memory = [rss.call]
until now > ends
  sleep 0.5 + RANDOM.rand
  case RANDOM.rand(8)
  when 0..3 then (pid = children.call.sample(random: RANDOM)) && (Process.kill("KILL", pid) rescue nil) && faults[:kill_process] += 1
  when 4 then (pid = children.call.sample(random: RANDOM)) && (Process.kill("STOP", pid) rescue nil) && faults[:freeze_process] += 1
  when 5
    Process.kill("STOP", REDIS)
    sleep 1.5
    Process.kill("CONT", REDIS)
    faults[:silent_redis] += 1
  when 6
    index = RANDOM.rand(2)
    @servers[index].signal("TERM")
    result = @servers[index].wait(timeout: 40)
    faults[result.timed_out ? :STOP_TIMED_OUT : :stop_server] += 1
    @servers[index].cleanup
    @servers[index] = start.call
  when 7
    index = RANDOM.rand(2)
    @servers[index].signal("KILL")
    @servers[index].wait(timeout: 5)
    faults[:kill_first_process] += 1
    @servers[index] = start.call
  end
  memory << rss.call
end
@enough = true
publisher.join
# All the lists at one moment: a job that moves from one to the next is always counted.
COUNT = <<~LUA
  local n = redis.call("llen", "solid_jobs:channel:default") + redis.call("zcard", "solid_jobs:planned") + redis.call("zcard", "solid_jobs:retries")
  for _, key in ipairs(redis.call("keys", "solid_jobs:node:*:claimed:*")) do
    if redis.call("type", key).ok == "list" then n = n + redis.call("llen", key) end
  end
  return n
LUA
waiting = -> { SolidJobs.redis_pool.call("EVAL", COUNT, 0) }
limit = now + 120
sleep 0.5 until waiting.call.zero? || now > limit
rows = db.exec("SELECT value::int, count(*) FROM notes WHERE name = 'copied' GROUP BY 1").to_h { |row| row.values.map(&:to_i) }
missing = (0...published).to_a - rows.keys - (@unknown || [])
left = waiting.call
discarded = SolidJobs.redis_pool.call("ZCARD", SolidJobs::Keyspace::DISCARDED)
corrupted = Integer(db.exec("SELECT count(*) FROM notes WHERE name = 'corrupted'").getvalue(0, 0))
kept = missing.empty? && left.zero? && discarded.zero? && corrupted.zero? && !rows.empty?
puts "#{kept ? "each job has run" : "VIOLATED"}: #{RUBY_VERSION} seed #{seed} published #{published}, unknown #{(@unknown || []).size}, missing #{missing.size} #{missing.first(3)}, " \
  "run more than once #{rows.count { |_, times| times > 1 }}, waiting #{left}, discarded #{discarded}, changed arguments #{corrupted}, faults #{faults}, first processes MB #{memory.first} -> #{memory.last}"
exit kept
