# frozen_string_literal: true

# soak.rb HOURS JOBS_A_SECOND SEED: Active Job for hours, with a real Rails application. Two servers: a calm one, which nobody
# touches and whose memory is followed, and a beaten one, which is killed, frozen, stopped and started again. Redis falls
# silent for a moment now and then. PROCESSES=3 by default, 0 for servers of one process. Every ROUND seconds (600), the
# publication stops until nothing waits: each job must have written its row at least once. From the root of solid-jobs, with
# gemfiles/rails_8.1.gemfile. Throwaway servers only.
require "pg"
require "tmpdir"
require "minitest"
require File.expand_path("test/support/throwaway_postgresql")
require File.expand_path("test/support/cli_process")
HOURS, RATE, SEED = Float(ARGV[0]), Float(ARGV[1]), Integer(ARGV[2])
PROCESSES = Integer(ENV.fetch("PROCESSES", 3))
ROUND = Float(ENV.fetch("ROUND", 600))
RANDOM = Random.new(SEED)
$stdout.sync = true
def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
PLACE = ENV["TRIAL_PLACE"] = Dir.mktmpdir("sjsoak", "/tmp")
postgresql = ThrowawayPostgresql.new
port = TCPServer.open("127.0.0.1", 0) { |server| server.addr[1] }
REDIS = spawn("redis-server", "--port", port.to_s, "--bind", "127.0.0.1", "--save", "", "--dir", PLACE, out: File::NULL)
at_exit do
  %w[CONT KILL].each { |signal| Process.kill(signal, REDIS) }
  [@calm, @beaten].each { |server| server&.cleanup }
  postgresql.stop
  FileUtils.rm_rf(PLACE)
end
ENV.update("RAILS_ENV" => "production", "PGHOST" => postgresql.directory, "REDIS_URL" => "redis://127.0.0.1:#{port}/0", "SHUTDOWN" => "2")
DATABASE = postgresql.connect
DATABASE.exec("CREATE DATABASE archive")
DATABASE.exec("CREATE TABLE notes (id bigserial PRIMARY KEY, name text, value text, pid int); CREATE TABLE people (id bigserial PRIMARY KEY, name text)")
ARCHIVE = PG.connect(**postgresql.options, dbname: "archive")
ARCHIVE.exec("CREATE TABLE copies (id bigserial PRIMARY KEY, value text)")
File.write("#{PLACE}/more.rb", <<~RUBY)
  require "#{Dir.pwd}/test/rails/application/config/environment"
  Rails.logger.level = ActiveJob::Base.logger.level = :warn
  SolidJobs.config.max_crashes = nil # each job may meet as many deaths as this script causes
  SolidJobs.config.frozen_process_timeout = 6
  SolidJobs.config.retry_base_delay = 0.2 # FragileTask and FragileJob
  SolidJobs.config.retry_max_delay = 2
  # Fails twice, then works: the retries of Active Job.
  class FlakyJob < CopyingJob
    retry_on ZeroDivisionError, wait: ->(_) { 0.2 }, attempts: 3
    def perform(number) = executions < 3 ? 1 / 0 : super
  end
RUBY
require "rails"
require "solid_jobs"
require "#{PLACE}/more.rb"

def server
  options = PROCESSES.zero? ? [] : ["--processes", PROCESSES.to_s]
  CliProcess.solid_jobs("--require", "#{PLACE}/more.rb", *options, "--concurrency", "5").start
end
def redis(...) = SolidJobs.redis_pool.call(...)
def children(server) = `pgrep -P #{server.pid}`.split.map(&:to_i)
def kill(signal, pid) = pid && (Process.kill(signal, pid) rescue nil)
# All the lists at one moment: a job that moves from one to the next is always counted.
COUNT = <<~LUA
  local n = redis.call("llen", "solid_jobs:channel:default") + redis.call("zcard", "solid_jobs:planned") + redis.call("zcard", "solid_jobs:retries")
  for _, key in ipairs(redis.call("keys", "solid_jobs:node:*:claimed:*")) do
    if redis.call("type", key).ok == "list" then n = n + redis.call("llen", key) end
  end
  return n
LUA
def waiting = redis("EVAL", COUNT, 0)
# MB and open files of each process of the calm server, the first one included.
def state
  [@calm.pid, *children(@calm)].map do |pid|
    size = File.exist?("/proc/#{pid}/smaps_rollup") ? File.read("/proc/#{pid}/smaps_rollup")[/^Pss:\s+(\d+)/, 1].to_i : `ps -o rss= -p #{pid}`.to_i
    "#{size / 1024}#{"/#{Dir.children("/proc/#{pid}/fd").size}" if File.exist?("/proc/#{pid}/fd")}"
  end.join(" ")
end

def strike(faults)
  victim = PROCESSES.zero? ? @beaten.pid : children(@beaten).sample(random: RANDOM)
  case RANDOM.rand(8)
  when 0..3 then kill("KILL", victim) && faults[:kill] += 1
  when 4
    kill("STOP", victim) && faults[:freeze] += 1
    PROCESSES.zero? && sleep(3) && kill("CONT", victim)
  when 5
    Process.kill("STOP", REDIS)
    sleep 1.5
    Process.kill("CONT", REDIS)
    faults[:silent_redis] += 1
  when 6
    @beaten.signal("TERM")
    faults[@beaten.wait(timeout: 40).timed_out ? :STOP_TIMED_OUT : :stop] += 1
  when 7
    kill("KILL", @beaten.pid)
    @beaten.wait(timeout: 5)
    faults[:kill_first] += 1
  end
  sleep 0.2
  return unless @beaten.exited?

  @beaten.cleanup
  @beaten = server
end

@calm, @beaten = server, server
calm_pids = nil
total = bad = twice = 0
ends = now + (HOURS * 3600)
number = 0
until now > ends
  number += 1
  faults = Hash.new(0)
  published = 0
  unknown = []
  round_ends = [now + ROUND, ends + 1].min
  publisher = Thread.new do
    next_time = now
    while now < round_ends
      later = (published % 7).zero? ? {wait: 1} : {}
      begin
        case published % 10
        when 0 then FlakyJob.set(**later).perform_later(published)
        when 1 then FragileJob.set(**later).perform_later(*Fragile.arguments(published))
        when 2, 3 then FragileTask.enqueue(*Fragile.arguments(published))
        else CopyingJob.set(**later).perform_later(published)
        end
      rescue SolidRedis::Error, SolidJobs::Error
        unknown << published
      end
      published += 1
      sleep([(next_time += 1 / RATE) - now, 0].max)
      next_time = now if next_time < now - 5
    end
  end
  while now < round_ends
    sleep 3 + (RANDOM.rand * 10)
    strike(faults)
  end
  publisher.join
  limit = now + 180
  sleep 0.5 until waiting.zero? || now > limit
  rows = DATABASE.exec("SELECT value::int, count(*) FROM notes WHERE name = 'copied' GROUP BY 1").to_h { |row| row.values.map(&:to_i) }
  missing = (0...published).to_a - rows.keys - unknown
  left = waiting
  discarded = redis("ZCARD", SolidJobs::Keyspace::DISCARDED)
  corrupted = DATABASE.exec("SELECT value FROM notes WHERE name = 'corrupted'").column_values(0)
  repeated = rows.count { |_, times| times > 1 }
  calm_pids ||= [@calm.pid, *children(@calm)].sort
  touched = calm_pids != [@calm.pid, *children(@calm)].sort
  good = missing.empty? && left.zero? && discarded.zero? && corrupted.empty? && !touched && faults[:STOP_TIMED_OUT].zero?
  bad += 1 unless good
  total += published
  twice += repeated
  puts "#{Time.now.strftime("%d %H:%M")} round #{number} #{good ? "good" : "VIOLATED"}: published #{published}, unknown #{unknown.size}, missing #{missing.size} #{missing.first(3)}, " \
    "more than once #{repeated}, left #{left}, discarded #{discarded}, changed arguments #{corrupted.size} #{corrupted.first}, calm server #{touched ? "HAS CHANGED" : ""} MB/files #{state}, " \
    "Redis #{redis("INFO", "memory")[/used_memory:(\d+)/, 1].to_i / 1024} KB #{redis("DBSIZE")} keys, #{faults}"
  unless left.zero?
    puts "  left: #{redis("ZRANGE", "solid_jobs:retries", 0, 2)} #{redis("LRANGE", "solid_jobs:channel:default", 0, 2)} #{redis("KEYS", "solid_jobs:node:*:claimed:*")}"
  end
  DATABASE.exec("TRUNCATE notes")
  ARCHIVE.exec("TRUNCATE copies")
end
@calm.signal("TERM")
status = @calm.wait(timeout: 40).exitstatus
puts "#{bad.zero? && status == 0 ? "EACH JOB HAS RUN" : "VIOLATED"}: #{total} jobs in #{number} rounds, #{bad} bad rounds, #{twice} ran more than once, the calm server ended with #{status}"
exit bad.zero? && status == 0
