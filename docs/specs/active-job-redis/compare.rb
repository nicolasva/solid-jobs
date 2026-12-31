# frozen_string_literal: true

# compare.rb: Active Job on Redis with threads, with --processes, with the warm workers of today, and on Sidekiq. From the
# root of solid-jobs, with the gems activejob, activerecord, pg and sidekiq. WHAT=speed,crash,hold,stop,timeout,transaction;
# KINDS=threads,processes,unreliable,warm,sidekiq; ROUNDS; PG_BIN; throwaway servers only.
require "tmpdir"
require "socket"
require "fileutils"
require "securerandom"
require "pg"
HERE = __dir__
ROOT = Dir.pwd
DIR = Dir.mktmpdir("sjcmp", "/tmp")
def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
def quiet(*command, **options) = spawn(*command, out: File::NULL, err: File::NULL, **options)
bin = ENV.fetch("PG_BIN")
system("#{bin}/initdb", "-D", "#{DIR}/data", "-U", "owner", "-A", "trust", "-N", out: File::NULL, err: File::NULL) or abort "initdb"
SERVERS = [quiet("#{bin}/postgres", "-D", "#{DIR}/data", "-k", DIR, "-h", "", "-c", "max_connections=200", "-c", "fsync=off")]
port = TCPServer.open("127.0.0.1", 0) { |server| server.addr[1] }
SERVERS << quiet("redis-server", "--port", port.to_s, "--bind", "127.0.0.1", "--save", "", "--dir", DIR)
at_exit do
  stop_server
  SERVERS.each { |pid| Process.kill("INT", pid); Process.wait(pid) }
  FileUtils.rm_rf(DIR)
end
ENV["REDIS_URL"] = "redis://127.0.0.1:#{port}/0"
ENV["PG_SOCKET"] = DIR
ENV["SOLID_JOBS_ROOT"] = ROOT
ENV["SOLID_JOBS_WARM_SOCKET"] = "#{DIR}/warm_%s.sock"
begin
  DB = PG.connect(host: DIR, user: "owner", dbname: "postgres", gssencmode: "disable")
rescue PG::Error
  sleep 0.2
  retry
end
DB.exec("CREATE TABLE results (id bigserial PRIMARY KEY, name text, number int, pid int, at timestamptz DEFAULT clock_timestamp())")
require File.join(HERE, "app")
SolidJobs.config.logger = Logger.new(File::NULL)
def redis(*command) = SolidJobs.redis_pool.call(*command)
def wait(limit = 60) = (limit += now; sleep 0.01 until (value = yield) || now > limit; value)
def rows(name) = Integer(DB.exec_params("SELECT count(*) FROM results WHERE name = $1", [name]).getvalue(0, 0))
def seconds(from, number, to, other = number) = DB.exec_params("SELECT extract(epoch FROM (SELECT min(at) FROM results WHERE name = $3 AND number = $4) - (SELECT min(at) FROM results WHERE name = $1 AND number = $2))", [from, number, to, other]).getvalue(0, 0)&.to_f&.round(1)

RUBY = [RbConfig.ruby, "-W0", "-I#{ROOT}/lib"].freeze
# How each one gives COUNT jobs at the same time.
# The same jobs, for one or the other.
def adapter(name)
  ENV["ADAPTER"] = name.to_s
  if name == :sidekiq
    require "sidekiq"
    require "active_job/queue_adapters/sidekiq_adapter"
  end
  ActiveJob::Base.queue_adapter = name
end

def start_server(kind, processes, threads)
  redis("FLUSHDB")
  adapter(kind == :sidekiq ? :sidekiq : :solid_jobs)
  DB.exec("TRUNCATE results")
  @ending = false
  # As the free version of Sidekiq: a job leaves Redis before it runs.
  ENV["UNRELIABLE"] = kind == :unreliable ? "1" : nil
  kind = processes == 1 ? :threads : :processes if kind == :unreliable
  log = {out: "#{DIR}/log", err: "#{DIR}/log", pgroup: true}
  @groups = case kind
  when :threads then [supervised(*RUBY, "exe/solid-jobs", "-r", "#{HERE}/app.rb", "-c", threads.to_s, "--redis-execution-mode", "thread", **log)]
  when :processes then [supervised(*RUBY, "exe/solid-jobs", "-r", "#{HERE}/app.rb", "-c", threads.to_s, "--processes", processes.to_s, "--redis-execution-mode", "thread", **log)]
  when :sidekiq then Array.new(processes) { supervised(*RUBY, "-S", "sidekiq", "-r", "#{HERE}/app.rb", "-c", threads.to_s, "-t", "5", **log) }
  when :warm
    ENV["SOLID_JOBS_WARM_WORKERS"] = processes.to_s
    workers = Array.new(processes) { |id| supervised(*RUBY, "-r#{HERE}/app_warm.rb", "script/warm_worker.rb", id.to_s, **log) }
    wait { processes.times.all? { |id| File.exist?("#{DIR}/warm_#{id}.sock") } }
    [supervised(*RUBY, "exe/solid-jobs", "-r", "#{HERE}/app_warm.rb", "-c", processes.to_s, **log), *workers]
  end
  nodes = %i[processes sidekiq].include?(kind) ? processes : 1
  wait { redis("SCARD", kind == :sidekiq ? "processes" : SolidJobs::Keyspace::NODES) == nodes } or abort File.read("#{DIR}/log")
  sleep 0.5
end

# As systemd would do: started again one second after its end. Returns a list with the number of the current process.
def supervised(*command, **options)
  [spawn(*command, **options)].tap do |place|
    Thread.new do
      loop do
        Process.wait(place[0])
        place[1] = true
        break if @ending

        sleep 1
        break if @ending

        place.replace([spawn(*command, **options)])
      end
    end
  end
end

def stop_server
  started = now
  return unless @groups

  @ending = true
  @groups.each { |pid, _| Process.kill("TERM", pid) rescue nil }
  @groups.each { |place| wait(20) { place[1] } or Process.kill("KILL", -place[0]) }
  @groups = nil
  (now - started).round(1)
end

def children(pid) = `pgrep -P #{pid}`.split.map(&:to_i)
def processes_of_server = @groups.flat_map { |pid, _| [pid, *children(pid)] }
# The memory of all the processes in MB. PSS counts a page that n processes share for 1/n in each one: the sum is what
# the server really takes. USS only counts what no other process shares.
def memory
  pss = uss = 0
  processes_of_server.each do |pid|
    if File.exist?("/proc/#{pid}/smaps_rollup")
      sizes = File.read("/proc/#{pid}/smaps_rollup").scan(/^(\w+):\s+(\d+)/).to_h { |name, size| [name, size.to_i / 1024.0] }
      pss += sizes["Pss"]
      uss += sizes["Private_Clean"] + sizes["Private_Dirty"]
    else # macOS has neither
      pss += `footprint -p #{pid} 2>/dev/null`[/Footprint: ([\d.]+) MB/, 1].to_f
    end
  end
  uss.positive? ? format("%4d MB PSS, %4d MB USS", pss, uss) : format("%4d MB", pss)
end
def done = redis("GET", "done").to_i
def waiting = redis("LLEN", "solid_jobs:channel:default") + redis("LLEN", "queue:default")
def failures = redis("ZCARD", SolidJobs::Keyspace::RETRIES) + redis("ZCARD", "retry")
# The seconds of processor that the server has used since its start: another program that loads the machine changes it little.
def cpu
  processes_of_server.sum do |pid|
    if File.exist?("/proc/#{pid}/stat") then File.read("/proc/#{pid}/stat").split(") ").last.split.values_at(11, 12).sum(&:to_i) / 100.0
    else `ps -o time= -p #{pid}`.strip.split(":").map(&:to_f).then { |m, s| (m.to_f * 60) + s.to_f }
    end
  end
end
def idle_cpu
  before = cpu
  sleep 5
  ((cpu - before) / 5 * 100).round(1)
end

KINDS = {threads: [1, 10], processes: [4, 3], unreliable: [1, 10], warm: [4, 1], sidekiq: [1, 10]}.slice(*ENV.fetch("KINDS", "threads,processes,unreliable,warm,sidekiq").split(",").map(&:to_sym)).freeze
puts "#{RUBY_DESCRIPTION[/ruby \S+/]}, #{RUBY_PLATFORM}, Active Job #{ActiveJob.version}, load #{`uptime`[/averages?: (.*)/, 1]}"
what = ENV.fetch("WHAT", "speed,crash,hold,stop,timeout,transaction").split(",")
if what.include?("speed")
  [[:threads, 1, 10], [:unreliable, 1, 10], [:sidekiq, 1, 10], [:processes, 4, 10], [:unreliable, 4, 10], [:sidekiq, 4, 10], [:warm, 4, 1], [:warm, 12, 1]]
    .cycle(ENV.fetch("ROUNDS", "1").to_i).select { |kind, _| KINDS.key?(kind) }.each do |kind, processes, threads|
    start_server(kind, processes, threads)
    idle = ENV["IDLE"] ? idle_cpu : 0
    speeds = [[Nothing, 10_000], [Waits, 1500], [Computes, 500]].select { |job, _| ENV.fetch("JOBS", "nothing,waits,computes").include?(job.name.downcase) }.map do |job, number|
      redis("DEL", "done")
      ActiveJob.perform_all_later(Array.new(50) { |n| job.new(n) }) # warms up
      wait { done == 50 }
      # They all wait before the first one runs.
      paused = processes_of_server
      paused.each { |pid| Process.kill("STOP", pid) }
      ActiveJob.perform_all_later(Array.new(number) { |n| job.new(n) })
      paused.each { |pid| Process.kill("CONT", pid) }
      wait { done > 50 + (number / 20) }
      started = now
      before = done
      used = cpu
      wait(120) { done == number + 50 }
      [job.name.downcase, ((done - before) / (now - started)).round, (cpu - used) * 1000 / (number + 50 - before)]
    end
    puts format("speed   %-10s %2d x %-2d | #{speeds.map { |name, speed, cost| format("%s %5d jobs/s, %5.2f ms of CPU", name, speed, cost) }.join(" | ")} | %s | idle %4.1f %% CPU | retries %d", kind, processes, threads, memory, idle, failures)
    stop_server
  end
end
if what.include?("crash")
  # The same number of processes for both, where a job takes one of them with it.
  KINDS.merge(KINDS.key?(:sidekiq) ? {sidekiq: [4, 3]} : {}).to_a.cycle(ENV.fetch("ROUNDS", "3").to_i) do |kind, (processes, threads)|
    start_server(kind, processes, threads)
    2.times { |n| Lasts.perform_later(n, 4) }
    wait { rows("started") == 2 }
    Kills.perform_later(100)
    wait(10) { rows("started") == 3 }
    sleep 1
    20.times { |n| Lasts.perform_later(200 + n, 0) }
    others = wait(15) { DB.exec("SELECT count(*) FROM results WHERE name = 'ended' AND number >= 200").getvalue(0, 0).to_i == 20 }
    again = wait(45) { DB.exec("SELECT count(*) FROM results WHERE name = 'ended' AND number = 100").getvalue(0, 0).to_i == 1 }
    twice = DB.exec("SELECT count(*) FROM (SELECT number FROM results WHERE name = 'started' AND number < 2 GROUP BY number HAVING count(*) > 1) x").getvalue(0, 0)
    # Started, and neither ended, nor in progress, nor waiting.
    wait(10) { rows("ended") >= 23 }
    lost = DB.exec("SELECT count(DISTINCT number) FROM results s WHERE name = 'started' AND NOT EXISTS (SELECT 1 FROM results e WHERE e.name = 'ended' AND e.number = s.number)").getvalue(0, 0)
    puts format("crash   %-9s | the next jobs run: %-3s | the job runs again after %s s | its neighbours run again: %s of 2 | jobs lost: %s | counted as failures: %d", kind, others ? "yes" : "no", again ? seconds("started", 100, "ended") : "> 45", twice, lost, failures)
    stop_server
  end
end
if what.include?("hold")
  KINDS.each do |kind, (processes, threads)|
    start_server(kind, processes, threads)
    Holds.perform_later(1, 50_000_000)
    wait(60) { rows("started") == 1 }
    silence = 0
    wait(60) do
      redis("SMEMBERS", SolidJobs::Keyspace::NODES).each { |node| left = redis("PTTL", SolidJobs::Keyspace.node(node)); silence = [silence, 60 - left / 1000.0].max if left.positive? }
      rows("ended") == 1
    end
    puts format("hold    %-9s | one call in C of %s s | longest silence of a server %.1f s", kind, seconds("started", 1, "ended"), silence)
    stop_server
  end
end
if what.include?("stop")
  KINDS.each do |kind, (processes, threads)|
    [2, 30].each do |length|
      start_server(kind, processes, threads)
      2.times { |n| Lasts.perform_later(n, length) }
      wait { rows("started") == 2 }
      sleep 0.3
      time = stop_server
      puts format("stop    %-9s | 2 jobs of %2d s | %4.1f s | ended %d | back in the channel %d | counted as failures %d", kind, length, time, rows("ended"), waiting, failures)
    end
  end
end
if what.include?("timeout")
  ENV["SOLID_JOBS_WARM_TIMEOUT"] = "2"
  KINDS.each do |kind, (processes, threads)|
    start_server(kind, processes, threads)
    Lasts.perform_later(1, 5)
    wait { rows("started") == 1 }
    sleep 8
    puts format("timeout %-9s | a job of 5 s, warm limit of 2 s instead of 30 | started %d | ended %d | waiting for a retry %d", kind, rows("started"), rows("ended"), failures)
    stop_server
  end
end
if what.include?("transaction")
  {threads: [1, 5], processes: [2, 5], sidekiq: [1, 5]}.slice(*KINDS.keys).each do |kind, (processes, threads)|
    start_server(kind, processes, threads)
    5.times { |n| Writes.perform_later(n) }
    wait { rows("outside") == 5 }
    sleep 0.3
    stop_server
    puts format("transaction %-9s | 5 jobs cut inside a transaction | rows of the transactions %d | back in the channel %d", kind, rows("inside"), waiting)
  end
end
