# frozen_string_literal: true

require "json"
require "securerandom"
require "socket"
require "uri"
require "zlib"

module SolidJobs
  module Backends
    # Native client and backend adapter for the SolidEngine storage engine
    # (binary protocol v1 over Unix sockets or TCP).
    #
    #   SolidJobs.config.backend = :solid_engine
    #   SolidJobs.config.url = "unix:///var/run/solidengine.sock"
    #
    # Whatever ends a request, the engine or the network, its error answers
    # #outcome_unknown?, see Outcome.
    class SolidEngine < Base
      MAGIC = 0x474E4553
      VERSION = 1
      HEADER_LEN = 20
      RESPONSE_BIT = 0x80
      ERROR = 0xFF
      DELAY_FROM_POLICY = 0xFFFF_FFFF_FFFF_FFFF

      PING = 1
      PUSH_JOB = 2
      CLAIM_NEXT_JOB = 3
      ACK_JOB = 4
      NACK_JOB = 5
      EXTEND_LEASE = 6
      GET_JOB = 7
      CANCEL_JOB = 8
      WAIT_FOR_JOB = 9
      GET_QUEUE_STATS = 10
      AUTH = 11

      # The requests that change nothing: they are sent again after a lost
      # connection, and their outcome is never in doubt.
      READS = [PING, GET_JOB, GET_QUEUE_STATS].freeze

      ERROR_CODES = {
        1 => :bad_request, 2 => :not_found, 3 => :stale_reservation, 4 => :invalid_state,
        5 => :overloaded, 6 => :payload_too_large, 7 => :internal, 8 => :shutting_down, 9 => :unauthorized,
      }.freeze
      JOB_STATES = %i[ready claimed completed scheduled dead cancelled].freeze
      STATS_FIELDS = %i[
        ready claimed scheduled completed dead cancelled pushed claims acks nacks lease_expirations
      ].freeze

      # What the error of a request says besides its class: a SystemCallError, an
      # IOError or a SocketError of the network as well.
      module Outcome
        # The identifier of the job that could not be pushed. Pushed again under
        # the same one, the job exists once, as long as the engine remembers it.
        attr_accessor :job_id

        # True if the engine may have done what was asked, although it has not
        # said so. False in all other cases: nothing complete was sent, the engine
        # has refused, or the request only reads.
        def outcome_unknown?
          @outcome_unknown == true
        end

        # For the client only.
        def outcome_unknown!
          @outcome_unknown = true
          self
        end
      end

      # The engine has answered with an error.
      class Error < StandardError
        include Outcome

        attr_reader :code

        def initialize(code, message)
          @code = code
          super("#{code}: #{message}")
        end
      end

      # The answer did not come in time, or cannot be read.
      class ProtocolError < StandardError
        include Outcome
      end

      CAPABILITIES = %i[
        scheduling fencing_tokens lease_extension get_job cancel deduplication
        crash_recovery server_side_retries
      ].freeze

      # #envelope is nil if another program has pushed the job and its payload is
      # not one of ours.
      Lease = Struct.new(:job_id, :reservation_id, :fencing_token, :lease_deadline, :attempts, :payload, :envelope,
                         keyword_init: true) do
        def id = envelope&.dig("id") || SolidEngine.int_to_uuid(job_id)
        def channel = envelope&.dig("channel")
        def attempt = attempts
      end

      def self.int_to_uuid(value)
        hex = value.to_s(16).rjust(32, "0")
        "#{hex[0, 8]}-#{hex[8, 4]}-#{hex[12, 4]}-#{hex[16, 4]}-#{hex[20, 12]}"
      end

      attr_reader :url, :lease_ms

      # +timeout+: the seconds that a request may take, connection included.
      # +auth_token+: what the engine asks of the clients that come through TCP.
      def initialize(url:, channel_ids: {}, lease_ms: 30_000, timeout: 5.0, auth_token: nil)
        super()
        @url = URI(url)
        unless %w[unix tcp].include?(@url.scheme)
          raise ArgumentError, "unsupported SolidEngine url scheme: #{@url.scheme.inspect}"
        end

        @channel_ids = channel_ids.transform_keys(&:to_s)
        @lease_ms = Integer(lease_ms)
        @timeout = timeout
        @auth_token = auth_token
        @mutex = Mutex.new
        @socket = nil
        @request_id = 0
        @awaiting = false
      end

      # Never shows the token.
      def inspect = "#<#{self.class.name} #{@url}>"

      def ping
        call(PING)
        true
      end

      def enqueue(envelope, run_at: nil, priority: 0, max_attempts: 0, partition_key: "")
        envelope = envelope.transform_keys(&:to_s)
        id = (envelope["id"] ||= SecureRandom.uuid)
        run_at ||= envelope.delete("run_at")
        delay_ms = run_at ? [((run_at.to_f - Time.now.to_f) * 1000).ceil, 0].max : 0
        body = pack_u128(uuid_to_int(id))
        body << [channel_id(envelope.fetch("channel", "default")), priority, max_attempts, delay_ms].pack("S<CL<Q<")
        body << pack_bytes(partition_key.to_s) << pack_bytes(JSON.generate(envelope))
        call(PUSH_JOB, body) { |reply| { id: id, duplicate: part(reply, 16, 1) != "\0" } }
      rescue Outcome => error
        error.job_id = id
        raise
      end

      def schedule(envelope, at: nil, run_at: nil, **options)
        enqueue(envelope, run_at: at || run_at, **options)
      end

      def enqueue_many(envelopes)
        envelopes.each do |envelope|
          failures = envelope["max_failures"]
          bounded = failures && !envelope["retry_within"]
          enqueue(envelope, max_attempts: bounded ? Integer(failures) + 1 : 0)
        end
        []
      end

      def capabilities = CAPABILITIES

      def claim(channel = "default", lease_ms: @lease_ms, wait_ms: 0)
        body = [channel_id(channel), lease_ms, wait_ms].pack("S<L<L<")
        call(CLAIM_NEXT_JOB, body, read_timeout: (wait_ms / 1000.0) + @timeout) do |reply|
          next if part(reply, 0, 1) == "\0"

          low, high, reservation_id, fencing, deadline, attempts, length = part(reply, 1, 48).unpack("Q<Q<Q<Q<Q<L<L<")
          payload = part(reply, 49, length)
          Lease.new(job_id: (high << 64) | low, reservation_id: reservation_id, fencing_token: fencing,
                    lease_deadline: deadline, attempts: attempts, payload: payload,
                    envelope: read_envelope(payload))
        end
      end

      def ack(lease)
        call(ACK_JOB, reservation(lease))
        true
      end

      # Retries the job; delay: nil applies the engine's backoff policy.
      def nack(lease, delay: nil, fail: false)
        flags = fail ? 1 : 0
        # A delay below zero would be centuries for the engine.
        delay_ms = if fail then 0 elsif delay.nil? then DELAY_FROM_POLICY else [(delay * 1000).ceil, 0].max end
        call(NACK_JOB, reservation(lease) + [flags, delay_ms].pack("CQ<"))
        true
      end

      def fail_job(lease)
        nack(lease, fail: true)
      end

      def retry_job(lease, delay: nil)
        nack(lease, delay: delay)
      end

      # The engine reclaims expired leases itself; nothing to do client-side.
      def recover(**) = 0

      def extend_lease(lease, lease_ms: @lease_ms)
        deadline = call(EXTEND_LEASE, reservation(lease) + [lease_ms].pack("L<")) { |reply| part(reply, 0, 8).unpack1("Q<") }
        lease.lease_deadline = deadline
      end

      def cancel(job_id)
        call(CANCEL_JOB, pack_u128(uuid_to_int(job_id)))
        true
      end

      def get_job(job_id) = job(job_id)

      def job(job_id)
        call(GET_JOB, pack_u128(uuid_to_int(job_id))) do |reply|
          channel, state, priority, attempts, max_attempts, fencing, deadline, scheduled_at, created_at, length =
            part(reply, 16, 48).unpack("S<CCL<L<Q<Q<Q<Q<L<")
          { channel_id: channel, state: JOB_STATES.fetch(state) { raise ProtocolError, "unknown job state #{state}" },
            priority: priority, attempts: attempts, max_attempts: max_attempts, fencing_token: fencing,
            lease_deadline: deadline, scheduled_at: scheduled_at, created_at: created_at, payload_length: length }
        end
      end

      def stats(channel: nil)
        body = channel ? [1, channel_id(channel)].pack("CS<") : [0, 0].pack("CS<")
        call(GET_QUEUE_STATS, body) { |reply| STATS_FIELDS.zip(part(reply, 0, 88).unpack("Q<11")).to_h }
      end

      def close
        @mutex.synchronize { disconnect }
      end

      def channel_id(name)
        @channel_ids.fetch(name.to_s) { (Zlib.crc32(name.to_s) % 65_535) + 1 }
      end

      def uuid_to_int(id)
        hex = id.to_s.delete("-")
        raise ArgumentError, "job id must be a UUID: #{id.inspect}" unless hex.match?(/\A\h{32}\z/)

        hex.to_i(16)
      end

      def int_to_uuid(value) = self.class.int_to_uuid(value)

      private

      def reservation(lease)
        pack_u128(lease.job_id) + [lease.reservation_id, lease.fencing_token].pack("Q<Q<")
      end

      def pack_u128(value)
        [value & 0xFFFF_FFFF_FFFF_FFFF, value >> 64].pack("Q<Q<")
      end

      def pack_bytes(string)
        string = string.b
        [string.bytesize].pack("L<") + string
      end

      # An answer that is cut short says nothing, not even "no".
      def part(reply, offset, size)
        raise ProtocolError, "answer cut short" if reply.bytesize < offset + size

        reply.byteslice(offset, size)
      end

      # The payload belongs to whoever has pushed the job.
      def read_envelope(payload)
        envelope = JSON.parse(payload)
        envelope if envelope.is_a?(Hash)
      rescue JSON::ParserError
        nil
      end

      # A connection is only used again if its last request got a complete
      # reply. Whatever ends a call halfway (a timeout of the caller,
      # Thread#raise, Thread#kill, a reply that cannot be read), the reply may
      # still come, and the next request would read it. @awaiting stays true
      # even if the ensure is interrupted as well.
      #
      # The engine runs a request once it has read it to the end. A request that
      # could not be sent to the end has changed nothing.
      def call(type, body = "".b, read_timeout: @timeout)
        @mutex.synchronize do
          deadline = Utilities.monotonic_seconds + read_timeout
          attempts = 0
          begin
            sent = false
            disconnect if @awaiting || (@socket && !silent?(@socket))
            socket = (@socket ||= connect(deadline))
            @request_id += 1
            @awaiting = true
            write_frame(socket, type, @request_id, body.b, deadline)
            sent = true
            reply = read_response(socket, type, @request_id, deadline)
            reply = yield(reply.last) if block_given?
            @awaiting = false
            reply
          rescue Error => error
            @awaiting = false # an error reply is complete
            disconnect if error.code == :shutting_down # the engine that starts again needs a new connection
            raise outcome(error, type, error.code == :internal)
          rescue ProtocolError, SystemCallError, IOError, SocketError => error
            if attempts.zero? && READS.include?(type) && lost?(error)
              disconnect
              attempts += 1
              retry
            end
            raise outcome(error, type, sent)
          ensure
            disconnect if @awaiting
          end
        end
      end

      def lost?(error)
        error.is_a?(Errno::EPIPE) || error.is_a?(Errno::ECONNRESET) || error.is_a?(IOError)
      end

      def outcome(error, type, unknown)
        error.extend(Outcome) unless error.is_a?(Outcome)
        error.outcome_unknown! if unknown && !READS.include?(type)
        error
      end

      # Nothing may come through a connection that waits for nothing. Its end
      # means that the engine has closed it, for example to restart: a request
      # sent through it would be lost, and its outcome in doubt.
      def silent?(socket)
        socket.read_nonblock(1, exception: false) == :wait_readable
      rescue SystemCallError, IOError
        false
      end

      def disconnect
        @socket&.close
        @socket = nil
        @awaiting = false
      end

      def connect(deadline)
        return connect_to(Addrinfo.unix(@url.path), deadline) if @url.scheme == "unix"

        addresses = Addrinfo.getaddrinfo(@url.hostname, @url.port, nil, :STREAM, timeout: remaining(deadline))
        begin
          # One that does not answer leaves some of the time to the next.
          share = remaining(deadline) / addresses.size
          connect_to(addresses.shift, Utilities.monotonic_seconds + share)
        rescue SystemCallError, ProtocolError
          retry unless addresses.empty?
          raise
        end
      end

      # See RactorSupport: waits with IO.select, unlike TCPSocket and Socket.tcp.
      def connect_to(address, deadline)
        socket = Socket.new(address.pfamily, :STREAM)
        await_connection(socket, address, deadline)
        if address.ip?
          socket.setsockopt(Socket::IPPROTO_TCP, Socket::TCP_NODELAY, 1)
          authenticate(socket, deadline) if @auth_token
        end
        kept = socket
      ensure
        socket.close if socket && !kept
      end

      def await_connection(socket, address, deadline)
        return unless socket.connect_nonblock(address, exception: false) == :wait_writable

        IO.select(nil, [socket], nil, remaining(deadline)) or raise Errno::ETIMEDOUT, @url.to_s
        failure = socket.getsockopt(Socket::SOL_SOCKET, Socket::SO_ERROR).int
        raise SystemCallError.new(@url.to_s, failure) unless failure.zero?
      rescue Errno::EAGAIN
        # Linux: too many clients wait at this Unix socket.
        raise Errno::ETIMEDOUT, @url.to_s unless remaining(deadline).positive?

        sleep 0.01
        retry
      end

      def authenticate(socket, deadline)
        write_frame(socket, AUTH, 0, pack_bytes(@auth_token), deadline)
        read_response(socket, AUTH, 0, deadline)
      end

      def remaining(deadline) = [deadline - Utilities.monotonic_seconds, 0].max

      def write_frame(socket, type, request_id, body, deadline)
        header = [MAGIC, VERSION, type, 0, request_id, body.bytesize].pack("L<CCS<Q<L<")
        crc = Zlib.crc32(body, Zlib.crc32(header))
        RactorSupport.write(socket, header + body + [crc].pack("L<"), remaining(deadline)) do
          raise ProtocolError, "write timeout"
        end
      end

      def read_response(socket, request_type, request_id, deadline)
        header = read_exact(socket, HEADER_LEN, deadline)
        magic, version, type, _flags, id, length = header.unpack("L<CCS<Q<L<")
        raise ProtocolError, "bad magic" unless magic == MAGIC
        raise ProtocolError, "unsupported version #{version}" unless version == VERSION

        body = read_exact(socket, length, deadline)
        crc = read_exact(socket, 4, deadline).unpack1("L<")
        raise ProtocolError, "checksum mismatch" unless Zlib.crc32(body, Zlib.crc32(header)) == crc
        raise ProtocolError, "unexpected request id #{id}" unless id == request_id

        if type == ERROR
          code, length = part(body, 0, 6).unpack("S<L<")
          raise Error.new(ERROR_CODES.fetch(code, :internal), part(body, 6, length))
        end
        raise ProtocolError, "unexpected response type #{type}" unless type == (request_type | RESPONSE_BIT)

        [type, body]
      end

      def read_exact(socket, count, deadline)
        data = "".b
        while data.bytesize < count
          chunk = RactorSupport.read(socket, count - data.bytesize, remaining(deadline)) { raise ProtocolError, "read timeout" }
          raise EOFError if chunk.nil?

          data << chunk
        end
        data
      end
    end
  end
end
