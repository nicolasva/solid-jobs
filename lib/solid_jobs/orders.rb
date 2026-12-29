# frozen_string_literal: true

module SolidJobs
  # What a server tells its Ractors: to take no more jobs (:quiet), then to stop
  # (:stop). Each order is a byte in a pipe of its own, which nobody takes out. So
  # each Ractor sees it, whenever it looks.
  #
  # They are no messages: before Ruby 4.0, a Ractor only has room for one waiting
  # thread. Once a job has waited for another Ractor, which `require` does on 3.4,
  # Ruby never wakes up the thread that waits in Ractor.receive.
  #
  # A third pipe goes the other way: a part of the server that ends without an
  # order leaves its name there, see Supervision.
  class Orders
    # Calls the block with each order, in a second thread of the Ractor that has
    # received #to_ractor. The thread goes on until RactorSupport.end_thread.
    def self.listen(pipes)
      Thread.new do
        waiting = pipes.slice(:quiet, :stop).to_h { |order, number| [IO.for_fd(number, autoclose: false), order] }
        loop do
          order = waiting.delete(IO.select(waiting.keys).first.first)
          yield order
          sleep if order == :stop
        end
      end
    end

    # For a part of the server that ends. Returns nil if it may: the server has told
    # it to stop, or it is in a process that the application has forked.
    def self.give_alarm(pipes, name)
      return unless ::Process.pid == pipes.fetch(:process)
      return if IO.select([IO.for_fd(pipes.fetch(:stop), autoclose: false)], nil, nil, 0)

      IO.for_fd(pipes.fetch(:alarm), autoclose: false).write_nonblock("#{name}\n", exception: false)
    end

    def initialize
      @process = ::Process.pid
      @pipes = {quiet: IO.pipe, stop: IO.pipe, alarm: IO.pipe}
      # Only #close may close them: a Ractor that has been abandoned can still look.
      @pipes.values.flatten.each { |io| io.autoclose = false }
    end

    # For .listen and .give_alarm: the numbers of the ends that a part of the server uses.
    def to_ractor
      numbers = @pipes.to_h { |name, (reader, writer)| [name, (name == :alarm ? writer : reader).fileno] }
      Ractor.make_shareable(numbers.merge(process: @process))
    end

    # A process that the application has forked shares the pipes, but gives no order.
    def give(order)
      @pipes.fetch(order).last.write_nonblock("!", exception: false) if ::Process.pid == @process
    end

    # Has a part of the server ended without an order?
    def alarm?
      !IO.select([@pipes.fetch(:alarm).first], nil, nil, 0).nil?
    rescue IOError # another thread has just called #close
      false
    end

    # The names of these parts, once.
    def take_alarms
      alarm? ? @pipes.fetch(:alarm).first.read_nonblock(65_536).lines(chomp: true) : []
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
