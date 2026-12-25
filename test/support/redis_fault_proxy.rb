# frozen_string_literal: true

require "socket"
require "uri"

class RedisFaultProxy
  attr_reader :port

  def initialize(target_url)
    uri = URI(target_url)
    @target_host = uri.host
    @target_port = uri.port
    @mutex = Mutex.new
    @connections = []
    @enabled = true
    @drop_command = nil
    @delay_command = nil
    @delay_seconds = nil
    @late_request = nil
    @lost_request = nil
    @answer = nil
  end

  def start
    @server = TCPServer.new("127.0.0.1", 0)
    @port = @server.local_address.ip_port
    @acceptor = Thread.new { accept_connections }
    self
  end

  def url
    "redis://127.0.0.1:#{port}/0"
  end

  def cut!
    @mutex.synchronize do
      @enabled = false
      @connections.each { |socket| socket.close rescue nil }
      @connections.clear
    end
  end

  def restore!
    @mutex.synchronize { @enabled = true }
  end

  def drop_next_response_for!(command)
    @mutex.synchronize { @drop_command = command.to_s.upcase }
  end

  # Like drop_next_response_for!, but matches any exact, case-sensitive bulk
  # argument of the request, such as a key name or a script SHA.
  def drop_next_response_for_argument!(value)
    @mutex.synchronize { @drop_command = value.to_s }
  end

  # True until a request has matched the armed drop.
  def drop_pending?
    @mutex.synchronize { !@drop_command.nil? }
  end

  # The next request that contains the exact bulk argument +value+ reaches
  # Redis only after +seconds+. The other connections are not slowed down.
  def delay_next_request_for_argument!(value, seconds)
    @mutex.synchronize { @late_request = [value.to_s, Float(seconds)] }
  end

  # True until a request has matched the armed delay.
  def late_request_pending?
    @mutex.synchronize { !@late_request.nil? }
  end

  # The next request that contains the exact bulk argument +value+ never
  # reaches Redis: its connection is closed instead. For the client, this looks
  # exactly like a lost reply.
  def lose_next_request_for_argument!(value)
    @mutex.synchronize { @lost_request = value.to_s }
  end

  # True until a request has been lost.
  def lost_request_pending?
    @mutex.synchronize { !@lost_request.nil? }
  end

  # The proxy answers the next connection itself, as Redis does while
  # loading, on a replica or at maxclients: the first request gets the error
  # reply +message+, then the proxy closes its side of the connection.
  def answer_next_connection_with_error!(message)
    answer_next_connection_with!("-#{message}\r\n")
  end

  # Like answer_next_connection_with_error!, with any bytes as the reply.
  def answer_next_connection_with!(bytes)
    @mutex.synchronize { @answer = bytes.to_s }
  end

  # True until a connection has been answered with the armed reply.
  def answer_pending?
    @mutex.synchronize { !@answer.nil? }
  end

  def delay_next_response_for!(command, seconds)
    @mutex.synchronize do
      @delay_command = command.to_s.upcase
      @delay_seconds = Float(seconds)
    end
  end

  def stop
    @server&.close
    cut!
    @acceptor&.join
  rescue IOError
    nil
  end

  private

  def accept_connections
    loop do
      client = @server.accept
      enabled, answer = @mutex.synchronize do
        armed = @enabled ? @answer : nil
        @answer = nil if armed
        [@enabled, armed]
      end
      unless enabled
        client.close
        next
      end
      if answer
        track(client)
        Thread.new { answer_with(client, answer) }
        next
      end
      upstream = TCPSocket.new(@target_host, @target_port)
      track(client, upstream)
      Thread.new { proxy_connection(client, upstream) }
    end
  rescue IOError, Errno::EBADF
    nil
  end

  def proxy_connection(client, upstream)
    state = {drop_response: false, delay_response: nil}
    request = Thread.new { forward_requests(client, upstream, state) }
    response = Thread.new { forward_responses(upstream, client, state) }
    request.join
    response.join
  ensure
    untrack(client, upstream)
    client.close rescue nil
    upstream.close rescue nil
  end

  # Reads until the client closes, so that closing does not reset the
  # connection before the client has read the reply.
  def answer_with(client, bytes)
    client.readpartial(16_384)
    client.write(bytes)
    client.close_write
    loop { client.readpartial(16_384) }
  rescue EOFError, IOError, SystemCallError
    nil
  ensure
    untrack(client)
    client.close rescue nil
  end

  def forward_requests(client, upstream, state)
    buffer = +""
    loop do
      chunk = client.readpartial(16_384)
      buffer << chunk
      command = @mutex.synchronize { @drop_command }
      if command && buffer.include?("\r\n$#{command.bytesize}\r\n#{command}\r\n")
        @mutex.synchronize do
          if @drop_command == command
            @drop_command = nil
            state[:drop_response] = true
          end
        end
        delay_command, delay_seconds = @mutex.synchronize { [@delay_command, @delay_seconds] }
        if delay_command && buffer.include?("\r\n$#{delay_command.bytesize}\r\n#{delay_command}\r\n")
          @mutex.synchronize do
            if @delay_command == delay_command
              @delay_command = @delay_seconds = nil
              state[:delay_response] = delay_seconds
            end
          end
        end
      end
      if lose_request?(buffer)
        client.close
        break
      end
      delay = take_late_request(buffer)
      buffer = buffer.byteslice(-128, 128) || buffer
      sleep(delay) if delay
      upstream.write(chunk)
    end
  rescue EOFError, IOError, SystemCallError
    nil
  ensure
    upstream.close_write rescue nil
  end

  def take_late_request(buffer)
    @mutex.synchronize do
      value, seconds = @late_request
      next unless value && argument?(buffer, value)

      @late_request = nil
      seconds
    end
  end

  def lose_request?(buffer)
    @mutex.synchronize do
      next false unless @lost_request && argument?(buffer, @lost_request)

      @lost_request = nil
      true
    end
  end

  def argument?(buffer, value)
    buffer.include?("\r\n$#{value.bytesize}\r\n#{value}\r\n")
  end

  def forward_responses(upstream, client, state)
    loop do
      chunk = upstream.readpartial(16_384)
      if (delay = state.delete(:delay_response))
        sleep delay
      end
      if state[:drop_response]
        client.close
        upstream.close
        break
      end
      client.write(chunk)
    end
  rescue EOFError, IOError, SystemCallError
    nil
  ensure
    client.close_write rescue nil
  end

  def track(*sockets)
    @mutex.synchronize { @connections.concat(sockets) }
  end

  def untrack(*sockets)
    @mutex.synchronize { sockets.each { |socket| @connections.delete(socket) } }
  end
end
