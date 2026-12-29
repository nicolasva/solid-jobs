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

  # --- The alarm: a part of the server that ends before it is told to stop -----

  def test_the_server_learns_once_which_parts_have_ended_by_themselves
    refute_predicate @orders, :alarm?
    assert_empty @orders.take_alarms
    ended = %w[heartbeat scheduler].map do |name|
      Ractor.new(@orders.to_ractor, name) { |pipes, part| SolidJobs::Orders.give_alarm(pipes, part) && :given }
    end
    assert_equal %i[given given], ended.map { |ractor| SolidJobs::RactorSupport.value(ractor) }

    assert_predicate @orders, :alarm?
    assert_equal %w[heartbeat scheduler], @orders.take_alarms.sort
    refute_predicate @orders, :alarm?
    assert_empty @orders.take_alarms
  end

  # What it has written with must not take the pipes along, once Ruby collects it.
  def test_a_part_that_has_ended_leaves_the_pipes_to_the_others
    20.times { SolidJobs::Orders.give_alarm(@orders.to_ractor, "scheduler") }
    GC.start
    SolidJobs::Orders.give_alarm(@orders.to_ractor, "heartbeat")

    assert_equal "heartbeat", @orders.take_alarms.last
  end

  def test_a_part_that_ends_after_the_stop_gives_no_alarm
    @orders.give(:quiet)
    assert SolidJobs::Orders.give_alarm(@orders.to_ractor, "scheduler")
    @orders.take_alarms
    @orders.give(:stop)

    assert_nil SolidJobs::Orders.give_alarm(@orders.to_ractor, "scheduler")
    refute_predicate @orders, :alarm?
  end

  def test_a_forked_process_gives_no_alarm
    pipes = @orders.to_ractor
    Process.wait(fork { exit!(SolidJobs::Orders.give_alarm(pipes, "backend worker 0").nil?) })

    assert_predicate $?, :success?
    refute_predicate @orders, :alarm?
  end

  # Conductor#running? can come from another thread than the stop.
  def test_there_is_no_alarm_any_more_once_the_pipes_are_closed
    orders = SolidJobs::Orders.new
    SolidJobs::Orders.give_alarm(orders.to_ractor, "scheduler")
    orders.close

    refute_predicate orders, :alarm?
    assert_empty orders.take_alarms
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
