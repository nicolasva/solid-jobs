# frozen_string_literal: true

module SolidJobs
  # What a Ractor of the server avoids while it works, because of two defects
  # that Ruby 4.0 has corrected:
  #
  # - Starting and ending threads. On Ruby 3.3 and 3.4, a thread that ends can
  #   take the next one of its Ractor with it: Ruby marks that one as running,
  #   but no native thread runs it, and the Ractor stands still for ever
  #   (https://github.com/ruby/ruby/commit/ef2bb61018).
  # - Waiting for a socket or a pipe without IO.select. When the answer comes at
  #   the very moment when the thread falls asleep, Ruby counts it as running
  #   twice, and the whole process stands still. IO#wait_readable has this risk
  #   on Ruby 3.3, a read that has to wait has it on 3.4
  #   (https://github.com/ruby/ruby/commit/8d8159e7d8). Hence #write and #read.
  module RactorSupport
    module_function

    def value(ractor)
      ractor.respond_to?(:value) ? ractor.value : ractor.take
    end

    # Ruby 4.0 numbers the threads and fibers of a Ractor from 1, but the number of its
    # first thread comes from the Ractor that creates it. For a Mutex, two threads with
    # the same number are one: it raises "deadlock; recursive locking" instead of
    # waiting. A worker of SolidEngine ended so when it extended a lease. The first
    # thread calls this before it starts another one: fibers use up the numbers up to
    # its own, or a thousand if the application has already started more than that.
    # Ruby 4.1 has corrected it (https://github.com/ruby/ruby/commit/bde63b65b7).
    def keep_threads_apart
      return unless RUBY_VERSION.start_with?("4.0.")

      lock = Mutex.new
      lock.synchronize { 1_000.times { break if Fiber.new { lock.owned? }.resume } }
    end

    # Ends the second thread of a Ractor that has finished its work. The caller
    # sleeps meanwhile: Thread#join would wake it up at the very moment when the
    # other thread ends.
    def end_thread(thread)
      thread.kill
      sleep 0.05 while thread.alive?
    end

    # The block raises the error of the caller when the other side has not taken
    # everything within +timeout+ seconds.
    def write(io, data, timeout = nil)
      deadline = Utilities.monotonic_seconds + timeout if timeout
      until data.empty?
        written = io.write_nonblock(data, exception: false)
        if written == :wait_writable
          left = [deadline - Utilities.monotonic_seconds, 0].max if deadline
          yield unless IO.select(nil, [io], nil, left)
        else
          data = data.byteslice(written..)
        end
      end
    end

    # The next bytes, +count+ at most, or nil at the end of the stream. The block
    # raises the error of the caller when nothing comes within +timeout+ seconds.
    def read(io, count, timeout = nil)
      loop do
        chunk = io.read_nonblock(count, exception: false)
        return chunk unless chunk == :wait_readable

        yield unless IO.select([io], nil, nil, timeout)
      end
    end
  end
end
