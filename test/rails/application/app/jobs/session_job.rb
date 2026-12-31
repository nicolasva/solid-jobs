# frozen_string_literal: true

# Says which connections it has: the server of the other side numbers them.
class SessionJob < ApplicationJob
  def self.sessions
    records = [ApplicationRecord, ArchiveRecord].map { |base| base.connection.select_value("SELECT pg_backend_pid()") }
    [Process.pid, *records, SolidJobs.redis_pool.call("CLIENT", "ID")].join(" ")
  end

  def perform
    Note.write("session", self.class.sessions)
    sleep 0.1
  end
end
