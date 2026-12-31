# frozen_string_literal: true

# processes.rb PROCESSES THREADS APPLICATION: a prototype, not a feature. The application is loaded once, then forked. Each
# process is an ordinary server, in threads: it takes its jobs from Redis itself. The first process runs no job. It
# replaces the one that ends, gives its jobs back at once, and says every second that the others live.
require "solid_jobs"

processes, threads = Integer(ARGV[0]), Integer(ARGV[1])
SolidJobs.config.redis_execution_mode = :thread
SolidJobs.config.concurrency = threads
require File.expand_path(ARGV[2])
# Nothing that is open may be shared.
ActiveRecord::Base.connection_handler.clear_all_connections! if defined?(ActiveRecord::Base)
SolidJobs.config.close
Process.warmup if Process.respond_to?(:warmup)

children = {}
stopping = false
start = lambda do
  reader, writer = IO.pipe
  pid = fork do
    reader.close
    children.clear
    config = SolidJobs.config
    config.instance_variable_set(:@identity, "#{Socket.gethostname}:#{Process.pid}:#{SecureRandom.hex(6)}".freeze)
    stop = Queue.new
    %w[TERM INT].each { |signal| Signal.trap(signal) { stop << signal } }
    writer.puts(config.identity)
    writer.close
    server = SolidJobs::Conductor.new(config: config).start
    Thread.new { sleep 0.2 while server.running? && Process.ppid != 1; stop << "END" }
    stop.pop
    server.stop
    exit!(server.abandoned.empty? ? 0 : 1)
  end
  writer.close
  children[pid] = reader.gets&.chomp
  reader.close
end
recover = lambda do |identity|
  config = SolidJobs.config.dup
  config.instance_variable_set(:@identity, identity)
  SolidJobs::Recovery.call(config: config, starting: true)
end

%w[TERM INT].each { |signal| Signal.trap(signal) { stopping = true } }
processes.times { start.call }
until children.empty?
  unless stopping
    children.each_value { |identity| SolidJobs.config.redis_pool.call("EXPIRE", SolidJobs::Keyspace.node(identity), 60) }
  end
  children.each_key { |pid| Process.kill("TERM", pid) } && (told = true) if stopping && !told
  20.times do
    pid, = Process.wait2(-1, Process::WNOHANG)
    if pid
      identity = children.delete(pid)
      unless stopping
        recover.call(identity)
        start.call
      end
    end
    break if stopping && !told
    sleep 0.05
    break if children.empty?
  end
end
SolidJobs.config.close
