# frozen_string_literal: true

# app.rb: the application of compare.rb, with the real Active Job and Active Record.
require "active_record"
require "active_job"
require "solid_jobs"
require "active_job/queue_adapters/solid_jobs_adapter"

ActiveRecord::Base.establish_connection(adapter: "postgresql", host: ENV.fetch("PG_SOCKET"), username: "owner", database: "postgres", pool: 60, gssencmode: "disable")
class Result < ActiveRecord::Base; end
ActiveJob::Base.logger = Logger.new(File::NULL)
ActiveJob::Base.queue_adapter = :solid_jobs
SolidJobs.config.poll_interval_average = 0.5
SolidJobs.config.shutdown_timeout = 5

# What Rails does around each job: the connection goes back to the pool.
ActiveJob::Callbacks.singleton_class.set_callback(:execute, :around) do |_, inner|
  inner.call
ensure
  ActiveRecord::Base.connection_handler.clear_active_connections!
end

class Note < ActiveJob::Base
  def note(name, number) = Result.create!(name: name, number: number, pid: Process.pid)
end
class Waits < ActiveJob::Base # as a job that waits for a database or for the network
  def perform(_) = Result.connection.execute("SELECT pg_sleep(0.02)")
end
class Computes < ActiveJob::Base # about 10 ms of Ruby
  def perform(_) = 200_000.times.sum { |n| n & 3 }
end
class Lasts < Note
  def perform(number, seconds)
    note("started", number)
    sleep seconds
    note("ended", number)
  end
end
class Holds < Note # one call in C that keeps the lock of Ruby
  def perform(number, size)
    data = Array.new(size) { |n| -n.to_f }
    note("started", number)
    data.sort!
    note("ended", number)
  end
end
class Kills < Note
  def perform(number)
    return note("ended", number) if Result.exists?(name: "started", number: number)

    note("started", number)
    sleep 0.3
    Process.kill("KILL", Process.pid)
    sleep
  end
end
class Writes < Note
  def perform(number)
    note("outside", number)
    Result.transaction { note("inside", number); sleep 30 }
  end
end
