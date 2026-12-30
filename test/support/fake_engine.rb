# frozen_string_literal: true

require "fileutils"
require "json"
require "securerandom"
require "socket"
require "tmpdir"
require "zlib"

# A small SolidEngine in memory, whose answers a test can replace: errors,
# silence, a cut connection, wrong bytes. It keeps the rules of the real one that
# the tests rely on: a reservation ends with its lease, and none outlives a
# restart.
class FakeEngine
  NAMES = {1 => :ping, 2 => :push, 3 => :claim, 4 => :ack, 5 => :nack, 6 => :extend, 7 => :get, 11 => :auth}.freeze
  CODES = {bad_request: 1, not_found: 2, stale_reservation: 3, invalid_state: 4, overloaded: 5, payload_too_large: 6,
           internal: 7, shutting_down: 8, unauthorized: 9}.freeze
  STATES = %i[ready claimed completed scheduled dead cancelled].freeze

  Job = Struct.new(:id, :channel, :payload, :state, :attempts, :reservation, :lease_until, :extended, :delays)
  Rule = Struct.new(:on, :answer, :times, :after, :delay, :channel, :hits)

  attr_reader :url, :connections

  def self.frame(type, id, body = "".b, magic: 0x474E4553)
    header = [magic, 1, type, 0, id, body.bytesize].pack("L<CCS<Q<L<")
    header + body + [Zlib.crc32(body, Zlib.crc32(header))].pack("L<")
  end

  def self.error(id, code, text = "fake #{code}")
    frame(0xFF, id, [CODES.fetch(code), text.bytesize].pack("S<L<") + text.b)
  end

  def initialize(tcp: false, token: nil)
    @token = token
    @lock = Monitor.new
    @jobs = []
    @rules = []
    @calls = []
    @reservations = 0
    @connections = 0
    @sockets = []
    if tcp
      @port = 0
    else
      @dir = Dir.mktmpdir("se-fake-", "/tmp")
      @path = File.join(@dir, "engine.sock")
    end
    listen
  end

  # The next +times+ requests of this kind get +answer+: an error code, :close,
  # :silence, or the bytes that the block returns. With +after+, the engine has
  # done the work before. +channel+: only for the claims of this channel.
  def answer(on, answer = nil, times: 1, after: false, delay: 0, channel: nil, &bytes)
    @lock.synchronize { @rules << Rule.new(on, bytes || answer, times, after, delay, channel, 0) }
  end

  def calls = @lock.synchronize { @calls.map(&:first) }
  def count(name) = calls.count(name)

  # When the requests of this kind have come.
  def times(name) = @lock.synchronize { @calls.select { |call,| call == name }.map(&:last) }

  def jobs = @lock.synchronize { @jobs.map(&:dup) }
  def job(id = nil) = jobs.find { |job| id.nil? || job.id == number(id) }

  # A job that comes from any program.
  def add(payload, id: SecureRandom.uuid, channel: nil)
    payload = JSON.generate({"id" => id}.merge(payload)) if payload.is_a?(Hash)
    @lock.synchronize { @jobs << Job.new(number(id), channel, payload.b, :ready, 0, nil, nil, 0, []) }
    id
  end

  # Ends every connection, then answers again +pause+ seconds later at the same
  # address. The jobs that were running are ready again.
  def restart(pause = 0)
    halt
    @lock.synchronize { @jobs.each { |job| job.state = :ready if job.state == :claimed } }
    sleep pause
    listen
  end

  # No more answer, and nobody at the address.
  def halt
    @server.close
    @acceptor.join
    @lock.synchronize { @sockets.each { |socket| close_socket(socket) } }
    FileUtils.rm_f(@path) if @path
  end

  def stop
    halt unless @server.closed?
    FileUtils.remove_entry(@dir) if @dir
  end

  private

  def number(id) = id.delete("-").to_i(16)

  def listen
    if @path
      @server = UNIXServer.new(@path)
      @url = "unix://#{@path}"
    else
      @server = TCPServer.new("127.0.0.1", @port)
      @port = @server.local_address.ip_port
      @url = "tcp://127.0.0.1:#{@port}"
    end
    @acceptor = Thread.new(@server) do |server|
      loop do
        socket = server.accept
        @lock.synchronize { @sockets << socket; @connections += 1 }
        Thread.new { serve(socket) }
      end
    rescue IOError, SystemCallError
      nil
    end
  end

  def close_socket(socket)
    socket.shutdown
    socket.close
  rescue IOError, SystemCallError
    nil
  end

  def serve(socket)
    known = @token.nil?
    while (header = socket.read(20))
      _magic, _version, type, _flags, id, length = header.unpack("L<CCS<Q<L<")
      body = socket.read(length + 4).byteslice(0, length)
      name = NAMES.fetch(type)
      if name == :auth ? body.byteslice(4..) != @token.to_s : !known
        @lock.synchronize { @calls << [:refused, now] }
        socket.write(self.class.error(id, :unauthorized))
        break
      end
      known = true
      break unless reply(socket, name, type, id, body)
    end
  rescue IOError, SystemCallError
    nil
  ensure
    @lock.synchronize { @sockets.delete(socket) }
    close_socket(socket)
  end

  # False when the connection has to end.
  def reply(socket, name, type, id, body)
    rule = result = nil
    @lock.synchronize do
      @calls << [name, now]
      rule = @rules.find do |candidate|
        candidate.on == name && candidate.hits < candidate.times &&
          (candidate.channel.nil? || candidate.channel == body.unpack1("S<"))
      end
      rule.hits += 1 if rule
      result = send(name, body) if rule.nil? || rule.after || rule.answer.nil?
    end
    sleep rule.delay if rule
    case rule&.answer
    when :close then return false
    when :silence then nil
    when Symbol then socket.write(self.class.error(id, rule.answer))
    when Proc then socket.write(rule.answer.call(type, id, result.is_a?(String) ? result : "".b))
    else socket.write(result.is_a?(Symbol) ? self.class.error(id, result) : self.class.frame(type | 0x80, id, result))
    end
    true
  end

  def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  def ping(_body) = "".b
  def auth(_body) = "".b
  def number_at(body) = body.unpack("Q<Q<").then { |low, high| (high << 64) | low }

  def push(body)
    id = number_at(body)
    channel, _priority, _attempts, _delay, partition = body.byteslice(16, 19).unpack("S<CL<Q<L<")
    known = @jobs.any? { |job| job.id == id }
    @jobs << Job.new(id, channel, body.byteslice(39 + partition..), :ready, 0, nil, nil, 0, []) unless known
    body.byteslice(0, 16) + [known ? 1 : 0].pack("C")
  end

  def claim(body)
    channel, lease_ms = body.unpack("S<L<")
    @jobs.each { |job| job.state = :ready if job.state == :claimed && job.lease_until <= now }
    job = @jobs.find { |candidate| candidate.state == :ready && [nil, channel].include?(candidate.channel) }
    return "\0".b unless job

    job.state = :claimed
    job.attempts += 1
    job.reservation = (@reservations += 1)
    job.lease_until = now + (lease_ms / 1000.0)
    [1, job.id & 0xFFFF_FFFF_FFFF_FFFF, job.id >> 64, job.reservation, job.reservation, 0, job.attempts,
     job.payload.bytesize].pack("CQ<Q<Q<Q<Q<L<L<") + job.payload
  end

  def reserved(body)
    @jobs.find do |job|
      job.id == number_at(body) && job.state == :claimed && job.lease_until > now &&
        job.reservation == body.byteslice(16, 8).unpack1("Q<")
    end
  end

  def ack(body)
    job = reserved(body) or return :stale_reservation

    job.state = :completed
    "".b
  end

  # Ready at once, whatever the delay.
  def nack(body)
    job = reserved(body) or return :stale_reservation

    dead, delay = body.byteslice(32, 9).unpack("CQ<")
    job.state = dead.zero? ? :ready : :dead
    job.delays << delay if dead.zero?
    "".b
  end

  def extend(body)
    job = reserved(body) or return :stale_reservation

    job.extended += 1
    job.lease_until = now + (body.byteslice(32, 4).unpack1("L<") / 1000.0)
    [0].pack("Q<")
  end

  def get(body)
    job = @jobs.find { |candidate| candidate.id == number_at(body) } or return :not_found

    body.byteslice(0, 16) + [job.channel.to_i, STATES.index(job.state), 0, job.attempts, 0, 0, 0, 0, 0,
                             job.payload.bytesize].pack("S<CCL<L<Q<Q<Q<Q<L<")
  end
end
