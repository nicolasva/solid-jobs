# frozen_string_literal: true

module SolidJobs
  # What a server tells its Ractors: to take no more jobs (:quiet), then to stop
  # (:stop). Each order is a byte in a pipe of its own, which nobody takes out. So
  # each Ractor sees it, whenever it looks.
  #
  # They are no messages: before Ruby 4.0, a Ractor only has room for one waiting
  # thread. Once a job has waited for another Ractor, which `require` does on 3.4,
  # Ruby never wakes up the thread that waits in Ractor.receive.
  class Orders
    # Calls the block with each order, in a second thread of the Ractor that has
    # received #to_ractor. The thread goes on until RactorSupport.end_thread.
    def self.listen(pipes)
      Thread.new do
        waiting = pipes.to_h { |order, number| [IO.for_fd(number, autoclose: false), order] }
        loop do
          order = waiting.delete(IO.select(waiting.keys).first.first)
          yield order
          sleep if order == :stop
        end
      end
    end

    def initialize
      @process = ::Process.pid
      @pipes = {quiet: IO.pipe, stop: IO.pipe}
      # Only #close may close them: a Ractor that has been abandoned can still look.
      @pipes.values.flatten.each { |io| io.autoclose = false }
    end

    # The numbers of the ends to read, for .listen.
    def to_ractor = Ractor.make_shareable(@pipes.transform_values { |(reader, _)| reader.fileno })

    # A process that the application has forked shares the pipes, but gives no order.
    def give(order)
      @pipes.fetch(order).last.write_nonblock("!", exception: false) if ::Process.pid == @process
    end

    # Once each Ractor has ended.
    def close
      @pipes.values.flatten.each do |io|
        io.autoclose = true # otherwise, not even IO#close closes it
        io.close
      end
    end
  end
end
