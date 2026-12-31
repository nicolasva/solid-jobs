# beat.rb MODE CONCURRENCY KIND SECONDS: how late the beats are while each engine computes
$stdout.sync = true
require "solid_jobs"; require "logger"
mode, count, kind, seconds = ARGV[0].to_sym, Integer(ARGV[1]), ARGV[2], Float(ARGV[3])
class Burn
  include SolidJobs::Task
  def execute_task(kind)
    case kind
    when "ruby" then x = 0; 3_000_000.times { x += 1 }
    when "json" then d = Array.new(20_000) { |i| {"a" => i, "b" => "x" * 50} }; 10.times { JSON.parse(JSON.generate(d)) }
    when "regexp" then ("a" * 24 + "b").match?(/(a|aa)+\1$/) # one C call that keeps the lock
    when "sort" then Array.new(40_000_000) { rand }.sort; sleep 6
    end
  end
end
SolidJobs.configure { |c| c.concurrency = count; c.redis_execution_mode = mode; c.logger = Logger.new($stderr); c.shutdown_timeout = 2 }
SolidJobs.redis { |r| r.call("FLUSHDB") }
Burn.enqueue_many(Array.new(20_000) { [kind] })
server = SolidJobs::Conductor.new.start
# read by another process, so that this one adds nothing
r = IO.popen([RbConfig.ruby, "-rsolid_jobs", "-e", <<~'R', SolidJobs.config.identity, seconds.to_s], "r")
  k = SolidJobs::Keyspace.node(ARGV[0]); worst = 0; beats = []; t = Time.now.to_f; p0 = SolidJobs.redis_pool
  while Time.now.to_f - t < ARGV[1].to_f
    left = p0.call("PTTL", k); worst = [worst, 60 - left / 1000.0].max if left > 0; beats |= [p0.call("HGET", k, "beat")]
    sleep 0.05
  end
  print "beats #{beats.size}, longest silence #{worst.round(1)} s, last interval max #{beats.map(&:to_f).each_cons(2).map { |a, b| b - a }.max&.round(1)} s"
R
line = r.read
t = Process.clock_gettime(Process::CLOCK_MONOTONIC); left = SolidJobs.redis_pool.call("LLEN", "solid_jobs:channel:default")
puts "#{RUBY_VERSION} #{mode} #{count} #{kind}: #{line}; jobs left #{left}"
exit!(0)
