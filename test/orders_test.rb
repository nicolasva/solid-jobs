# frozen_string_literal: true

require_relative "test_helper"

class OrdersTest < Minitest::Test
  def setup
    super
    @orders = SolidJobs::Orders.new
  end

  def teardown
    @orders.close
    super
  end

  def test_each_ractor_hears_each_order_once_even_if_it_listens_later
    early = Array.new(2) { listener }
    2.times { @orders.give(:quiet) }
    sleep 0.1
    @orders.give(:stop)
    heard = early.map { |ractor| SolidJobs::RactorSupport.value(ractor) }
    GC.start # takes what these two have left
    heard << SolidJobs::RactorSupport.value(listener)

    assert_equal [%i[quiet stop]] * 3, heard
  end

  def test_a_stop_comes_without_quiet
    ractor = listener
    sleep 0.1
    @orders.give(:stop)

    assert_equal [:stop], SolidJobs::RactorSupport.value(ractor)
  end

  # A server that has abandoned a Ractor can be forgotten before that Ractor looks.
  def test_the_garbage_collector_does_not_take_an_order_away
    pipes = Array.new(5) { SolidJobs::Orders.new.tap { |orders| orders.give(:stop) }.to_ractor }
    GC.start

    heard = pipes.map { |ends| IO.select([IO.for_fd(ends.fetch(:stop), autoclose: false)], nil, nil, 0) }
    assert_equal 5, heard.compact.size
  end

  # For example one that a hook of the application has forked, and that ends with
  # `exit`: Conductor#start then stops what it has started.
  def test_a_forked_process_gives_no_order
    Process.wait(fork { @orders.give(:stop); exit!(0) })
    reader = IO.for_fd(@orders.to_ractor.fetch(:stop), autoclose: false)

    assert_nil IO.select([reader], nil, nil, 0)
    @orders.give(:stop)
    assert IO.select([reader], nil, nil, 0)
  end

  private

  # What a Ractor hears until it is told to stop. The thread must not end by itself, see
  # SolidJobs::RactorSupport.
  def listener
    Ractor.new(@orders.to_ractor) do |pipes|
      heard = Queue.new
      thread = SolidJobs::Orders.listen(pipes) { |order| heard << order }
      list = [heard.pop]
      list << heard.pop until list.last == :stop
      sleep 0.05
      list << :end_of_the_thread unless thread.alive?
      SolidJobs::RactorSupport.end_thread(thread)
      list
    end
  end
end
