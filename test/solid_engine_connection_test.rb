# frozen_string_literal: true

require_relative "test_helper"
require "logger"
require "socket"
require "stringio"
require "timeout"
require "zlib"

# J5: a call to SolidEngine that is interrupted halfway leaves its reply on the
# way. The next call must not read it: it gets a new connection. The server of
# this test only speaks as much of the protocol as it needs, so these tests run
# without the SolidEngine binary.
class SolidEngineConnectionTest < Minitest::Test
  Engine = SolidJobs::Backends::SolidEngine

  class FakeServer
    attr_reader :port, :connections, :closed, :requests, :sizes

    def initialize
      @server = TCPServer.new("127.0.0.1", 0)
      @port = @server.local_address.ip_port
      @connections = 0
      @closed = Queue.new
      @requests = Queue.new
      @sizes = Queue.new
      @replies = Queue.new
      @thread = Thread.new do
        loop do
          socket = @server.accept
          @connections += 1
          Thread.new { serve(socket) }
        end
      rescue IOError
        nil
      end
    end

    # How the next requests are answered: a delay in seconds, or a block that
    # returns the bytes to send.
    def answer_next(delay = 0, &bytes)
      @replies << [delay, bytes]
    end

    def self.frame(type, request_id, body = "".b, magic: Engine::MAGIC)
      header = [magic, Engine::VERSION, type, 0, request_id, body.bytesize].pack("L<CCS<Q<L<")
      header + body + [Zlib.crc32(body, Zlib.crc32(header))].pack("L<")
    end

    def stop
      @server.close
      @thread.join
    end

    private

    def serve(socket)
      loop do
        header = socket.read(Engine::HEADER_LEN) or break
        _magic, _version, type, _flags, id, length = header.unpack("L<CCS<Q<L<")
        socket.read(length + 4)
        @requests << type
        @sizes << length
        delay, bytes = @replies.empty? ? [0, nil] : @replies.pop
        sleep delay
        socket.write(bytes ? bytes.call(type, id) : self.class.frame(type | Engine::RESPONSE_BIT, id))
      end
    rescue IOError, SystemCallError
      nil
    ensure
      socket.close
      @closed << true
    end
  end

  def setup
    super
    @server = FakeServer.new
    @engine = Engine.new(url: "tcp://127.0.0.1:#{@server.port}", timeout: 1.0)
  end

  def teardown
    @engine.close
    @server.stop
    super
  end

  def test_a_call_works_after_an_interrupted_one
    [Timeout::Error, RuntimeError, Interrupt].each do |interruption|
      @server.answer_next(0.3)

      assert_raises(interruption) { interrupted_after(0.1, interruption) { @engine.cancel(SecureRandom.uuid) } }
      sleep 0.3 # the reply of the interrupted call has arrived meanwhile

      assert @engine.cancel(SecureRandom.uuid)
      assert @engine.ping
    end
    assert_equal 4, @server.connections
  end

  def test_a_call_works_after_a_killed_thread
    @server.answer_next(0.3)
    thread = Thread.new { @engine.cancel(SecureRandom.uuid) }
    sleep 0.1
    thread.kill
    thread.join
    sleep 0.3

    assert @engine.cancel(SecureRandom.uuid)
  end

  # The server must see at once that nobody waits any more, for example for a
  # job that it would otherwise reserve.
  def test_an_interrupted_call_closes_its_connection_at_once
    @server.answer_next(0.1)

    assert_raises(Timeout::Error) { interrupted_after(0.05, Timeout::Error) { @engine.cancel(SecureRandom.uuid) } }

    assert @server.closed.pop(timeout: 2), "the connection stayed open"
  end

  # A second interruption can land in the cleanup itself.
  def test_a_call_works_after_an_interrupted_cleanup
    interrupted = false
    @engine.define_singleton_method(:disconnect) do
      unless interrupted
        interrupted = true
        raise "interrupted again"
      end
      super()
    end
    @server.answer_next(0.2)

    assert_raises(RuntimeError) { interrupted_after(0.1, Timeout::Error) { @engine.cancel(SecureRandom.uuid) } }
    sleep 0.2

    assert interrupted
    assert @engine.cancel(SecureRandom.uuid)
  end

  # The request may have run: only reads are sent again.
  def test_an_interrupted_call_is_not_sent_again
    @server.answer_next(0.3)

    assert_raises(Timeout::Error) { interrupted_after(0.1, Timeout::Error) { @engine.cancel(SecureRandom.uuid) } }
    @engine.ping

    assert_equal [Engine::CANCEL_JOB, Engine::PING], Array.new(@server.requests.size) { @server.requests.pop }
  end

  def test_a_reply_that_cannot_be_read_ends_the_connection
    {
      "bad magic" => ->(type, id) { FakeServer.frame(type | Engine::RESPONSE_BIT, id, magic: 1) },
      "unexpected request id" => ->(type, id) { FakeServer.frame(type | Engine::RESPONSE_BIT, id + 1) },
      "unexpected response type" => ->(_type, id) { FakeServer.frame(Engine::PING, id) },
      "checksum mismatch" => ->(type, id) { FakeServer.frame(type | Engine::RESPONSE_BIT, id).tap { |f| f.setbyte(-1, f.getbyte(-1) ^ 1) } },
    }.each do |message, bytes|
      @server.answer_next(&bytes)

      error = assert_raises(Engine::ProtocolError) { @engine.cancel(SecureRandom.uuid) }
      assert_match(message, error.message)
      assert @engine.ping, message
    end
    assert_equal 5, @server.connections
  end

  # Another program can have published it. The worker ends its lease, and the engine
  # keeps it as dead.
  def test_a_claim_shows_a_payload_that_is_not_an_envelope
    ['["a list"]', "12", "null", "no JSON"].each do |payload|
      claimed = [1, *Array.new(16, 0), 1, 1, 0, 1, payload.bytesize].pack("C17Q<3L<2") + payload
      @server.answer_next { |type, id| FakeServer.frame(type | Engine::RESPONSE_BIT, id, claimed) }

      lease = @engine.claim
      assert_equal [nil, payload, 1], [lease.envelope, lease.payload, lease.reservation_id]
    end
    assert_equal 1, @server.connections
  end

  # An error reply is complete: the connection is as good as before.
  def test_an_error_reply_keeps_the_connection
    message = "no such job".b
    @server.answer_next { |_type, id| FakeServer.frame(Engine::ERROR, id, [2, message.bytesize].pack("S<L<") + message) }

    error = assert_raises(Engine::Error) { @engine.cancel(SecureRandom.uuid) }
    assert_equal :not_found, error.code
    assert @engine.ping
    assert_equal 1, @server.connections
  end

  # Neither side reads or writes everything at once.
  def test_a_large_request_and_a_reply_in_pieces
    @server.answer_next(0.2) { |type, id| FakeServer.frame(type | Engine::RESPONSE_BIT, id, "x" * 3) }
    body = "a" * (4 * 1024 * 1024)
    type, reply = @engine.send(:call, Engine::PING, body)

    assert_equal Engine::PING | Engine::RESPONSE_BIT, type
    assert_equal "xxx", reply
    assert_equal body.bytesize, @server.sizes.pop
    assert @engine.ping
    assert_equal 1, @server.connections
  end

  def test_a_reply_that_does_not_come_ends_the_connection
    @engine = Engine.new(url: "tcp://127.0.0.1:#{@server.port}", timeout: 0.1)
    @server.answer_next(0.3)

    error = assert_raises(Engine::ProtocolError) { @engine.cancel(SecureRandom.uuid) }
    assert_equal "read timeout", error.message
    assert @engine.ping
    assert_equal 2, @server.connections
  end

  # See SolidJobs::RactorSupport: on Ruby 3.3, other ways to wait can stop the
  # whole process.
  def test_a_call_only_waits_with_select
    @engine.ping
    socket = @engine.instance_variable_get(:@socket)
    %i[read readpartial gets write wait wait_readable wait_writable].each do |name|
      socket.define_singleton_method(name) { |*| raise "the client uses ##{name}" }
    end
    @server.answer_next(0.1)

    assert @engine.ping
    assert_equal 1, @server.connections
  end

  private

  def interrupted_after(seconds, exception)
    target = Thread.current
    interrupter = Thread.new do
      sleep seconds
      target.raise(exception, "interrupted")
    end
    yield
  ensure
    interrupter.join
  end
end
