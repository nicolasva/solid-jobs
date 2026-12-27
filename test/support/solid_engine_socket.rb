# frozen_string_literal: true

require "socket"
require "timeout"

module SolidEngineSocket
  # The file of the socket exists a moment before the server listens.
  def self.wait(path)
    Timeout.timeout(10) do
      UNIXSocket.open(path).close
    rescue Errno::ENOENT, Errno::ECONNREFUSED
      sleep 0.02
      retry
    end
  end
end
