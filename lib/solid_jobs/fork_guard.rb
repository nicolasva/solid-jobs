# frozen_string_literal: true

module SolidJobs
  # The code of the application can fork the server (Kernel#fork without a block).
  # The new process ends where that code ends, if it has not ended before. It must
  # not come back to the server: with the same identity and the same connections, it
  # would take jobs too.
  module ForkGuard
    # Passes each `rescue ApplicationFailure`.
    class EndOfFork < SystemExit; end

    class << self
      def call
        process = ::Process.pid
        in_main_ractor = Ractor.current.equal?(Ractor.main)
        yield
      rescue Exception => error # whatever ends the new process
        raise
      ensure
        end_fork(error, in_main_ractor) unless ::Process.pid == process
      end

      private

      # Like the block of Kernel#fork: the status is that of `exit`, or an error is
      # shown and the status is 1.
      def end_fork(error, in_main_ractor)
        status = error ? 1 : 0
        if error.is_a?(SystemExit)
          status = error.status
        elsif error
          place, *callers = error.backtrace
          $stderr.puts("#{place}: #{Utilities.error_message(error)} (#{error.class})", callers.map { |line| "\tfrom #{line}" })
        end
        [$stdout, $stderr].each(&:flush)
      ensure # also when nobody reads these messages any more
        raise EndOfFork.new(status) if in_main_ractor

        # On Ruby 3, the end of a Ractor does not end a process that it has forked.
        exit!(status)
      end
    end
  end
end
