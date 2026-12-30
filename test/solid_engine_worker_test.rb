# frozen_string_literal: true

require_relative "test_helper"
require_relative "support/fake_engine"
require "logger"
require "stringio"
require "timeout"

class EngineJob
  include SolidJobs::Task

  RUNS = Queue.new

  def execute_task(what, seconds = 0)
    RUNS << what
    sleep seconds
    case what
    when "fail", "callback" then raise "boom"
    when "exit" then exit 3
    when "missing method" then raise NotImplementedError, "not written"
    when "endless" then execute_deeper(0)
    when "strange" then raise Exception, "not an ordinary error"
    when "silent" then raise Class.new(StandardError) { def message = raise("no message") }
    end
  end

  def execute_deeper(depth) = execute_deeper(depth + 1)

  class << self
    attr_accessor :delay, :final_failures

    def retry_delay_callback(_count, _error, envelope)
      raise "the callback fails" if envelope["arguments"].first == "callback"

      delay
    end

    def final_failure_callback(envelope, _error)
      raise "the callback fails" if envelope["arguments"].first == "callback"

      self.final_failures = final_failures.to_i + 1
    end
  end
end

# It runs in a Ractor, and leaves its traces in the engine only.
class LonelyJob
  include SolidJobs::Task

  def execute_task(what, seconds = 0)
    sleep seconds
    exit 3 if what == "exit"
    execute_deeper(0) if what == "endless"
  end

  def execute_deeper(depth) = execute_deeper(depth + 1)
end

# What the engine and the network can do to a worker. None of it may end the
# worker, make it say that something is done when the engine has not confirmed it,
# or make it repeat what may have been done. The engine of these tests is a fake
# one, which gives the wrong answers on demand; see
# solid_engine_reliability_test.rb for the real one.
class SolidEngineWorkerTest < Minitest::Test
  Client = SolidJobs::Backends::SolidEngine
  LEASE = 0.6

  class Events
    def initialize = @seen = Queue.new
    def names = Array.new(@seen.size) { @seen.pop.tap { |event| @seen << event } }

    def instrument(name, _payload = nil)
      @seen << name.delete_prefix("job.")
      yield if block_given?
    end
  end

  def setup
    super
    EngineJob::RUNS.clear
    EngineJob.delay = 0
    EngineJob.final_failures = 0
    @engine = FakeEngine.new
    @log = StringIO.new
    @events = Events.new
    @stop = false
  end

  def teardown
    @stop = true
    @thread&.join(5) || @thread&.kill
    @client&.close
    @engine.stop
    super
  end

  # Disconnections

  def test_a_cut_connection_does_not_end_the_worker
    @engine.answer(:claim, :close, times: 3)
    add("job")
    start_worker

    wait_for { state == :completed }
    assert_equal ["job"], runs
    assert_alive
  end

  # One lost renewal used to be the last one: the job then ran twice.
  def test_the_lease_of_a_running_job_survives_a_cut_connection
    @engine.answer(:extend, :close, times: 2)
    add("long", LEASE * 3)
    start_worker

    wait_for { state == :completed }
    assert_equal ["long"], runs
    assert_equal 1, @engine.job.attempts
    assert_operator @engine.job.extended, :>=, 2
  end

  def test_the_lease_of_a_running_job_survives_a_refusal_of_the_moment
    %i[overloaded shutting_down internal].each { |code| @engine.answer(:extend, code) }
    add("long", LEASE * 4)
    start_worker

    wait_for { state == :completed }
    assert_equal ["long"], runs
    assert_equal 1, @engine.job.attempts
  end

  # An engine that does not answer must not cost more than the time limit, or the
  # lease ends meanwhile.
  def test_the_lease_of_a_running_job_survives_an_answer_that_does_not_come
    @engine.answer(:extend, :silence)
    add("long", 3)
    start_worker(lease_ms: 1_500, timeout: 0.3)

    wait_for { state == :completed }
    assert_equal ["long"], runs
    assert_equal 1, @engine.job.attempts
  end

  def test_an_address_that_does_not_answer_has_a_time_limit
    with_silent_address do |address|
      @client = Client.new(url: "tcp://#{address}", timeout: 0.3)
      started = monotonic
      error = assert_raises(SystemCallError) { within(5) { @client.enqueue({"task" => "EngineJob"}) } }

      assert_operator monotonic - started, :<, 1
      refute_predicate error, :outcome_unknown?, "nothing was sent"
    end
  end

  def test_an_engine_that_reads_nothing_has_a_time_limit
    Dir.mktmpdir("se-deaf-", "/tmp") do |dir|
      server = UNIXServer.new(File.join(dir, "engine.sock"))
      @client = Client.new(url: "unix://#{server.path}", timeout: 0.3)

      error = assert_raises(Client::ProtocolError) { within(5) { @client.enqueue({"text" => "x" * 8_000_000}) } }
      assert_equal "write timeout", error.message
      refute error.outcome_unknown?, "a request that is not complete is not executed"
    ensure
      server&.close
    end
  end

  # Restarts of the server

  def test_the_worker_goes_on_after_a_restart_of_the_server
    add("before")
    start_worker
    wait_for { state == :completed }

    @engine.restart(0.5)
    add("after")

    wait_for { @engine.jobs.all? { |job| job.state == :completed } }
    assert_equal %w[before after], runs
    assert_alive
  end

  # The engine answers with an error while it stops, then nobody is there.
  def test_the_worker_goes_on_after_a_stop_that_refuses_the_claims
    @engine.answer(:claim, :shutting_down, times: 5)
    start_worker
    wait_for { @engine.count(:claim) > 5 }
    @engine.restart(0.3)
    add("after")

    wait_for { state == :completed }
    assert_alive
  end

  # The reservations do not outlive a restart: the job runs again, and only the
  # second run is reported as acknowledged.
  def test_a_job_that_runs_during_a_restart_is_acknowledged_once
    add("long", 0.5)
    start_worker(lease_ms: 30_000)
    wait_for { runs.size == 1 }
    @engine.restart

    wait_for { @events.names.include?("acknowledged") }
    assert_equal :completed, state
    assert_equal %w[long long], runs
    assert_equal 1, @events.names.count("acknowledged")
    assert_equal 1, @worker.processed
  end

  # The former connection is dead, but nothing was sent through it: the first
  # request after the restart must not be the one that finds out.
  def test_the_first_push_after_a_restart_succeeds
    client.enqueue({"task" => "EngineJob"})
    @engine.restart
    result = client.enqueue({"task" => "EngineJob"})

    refute result[:duplicate]
    assert_equal 2, @engine.jobs.size
  end

  def test_a_job_finished_while_the_server_is_away_is_settled_when_it_comes_back
    add("long", 0.3)
    start_worker(lease_ms: 30_000)
    wait_for { runs.size == 1 }
    @engine.halt
    sleep 0.6 # the job has ended meanwhile
    @engine.send(:listen) # with its reservations: a cut of the network, not a restart

    wait_for { state == :completed }
    assert_equal ["long"], runs
    wait_for { @worker.processed == 1 }
  end

  # Invalid answers

  WRONG = {
    "bad magic" => ->(type, id, _result) { FakeEngine.frame(type | 0x80, id, magic: 1) },
    "checksum mismatch" => ->(type, id, _result) { FakeEngine.frame(type | 0x80, id).tap { |f| f.setbyte(-1, f.getbyte(-1) ^ 1) } },
    "unexpected request id" => ->(type, id, _result) { FakeEngine.frame(type | 0x80, id + 1) },
    "unexpected response type" => ->(_type, id, _result) { FakeEngine.frame(0x81, id) },
    "answer cut short" => ->(type, id, _result) { FakeEngine.frame(type | 0x80, id) },
    "error cut short" => ->(_type, id, _result) { FakeEngine.frame(0xFF, id, "\5\0".b) },
  }.freeze
  NO_PAYLOAD = ->(type, id, _result) { FakeEngine.frame(type | 0x80, id, "\1".b + ("\0".b * 44) + [9].pack("L<")) }

  def test_answers_that_cannot_be_read_do_not_end_the_worker
    @engine.answer(:claim, &WRONG.fetch("answer cut short"))
    @engine.answer(:claim, &WRONG.fetch("checksum mismatch"))
    @engine.answer(:claim, &NO_PAYLOAD)
    add("job")
    start_worker

    wait_for { state == :completed }
    assert_equal ["job"], runs
    assert_alive
  end

  def test_an_answer_that_cannot_be_read_confirms_nothing
    WRONG.each do |name, bytes|
      @engine.answer(:push, &bytes)
      error = assert_raises(Client::ProtocolError, name) { client.enqueue({"task" => "EngineJob"}) }
      assert_predicate error, :outcome_unknown?, name
    end
    @engine.answer(:claim, &NO_PAYLOAD)
    assert_raises(Client::ProtocolError) { client.claim }
  end

  def test_random_answers_are_refused_and_leave_nothing_behind
    random = Random.new(20_261_227)
    @client = Client.new(url: @engine.url, timeout: 0.05)
    100.times do
      wrong = random.bytes(random.rand(1..60))
      @engine.answer(:claim) { |_type, _id, _result| wrong }
      @engine.answer(:claim) { |type, id, _result| FakeEngine.frame(type | 0x80, id, "\1".b + wrong) }
      2.times { assert_raises(Client::ProtocolError) { client.claim } }
      assert client.ping
    end
  end

  # A payload belongs to whoever has pushed the job.
  def test_a_payload_that_is_not_one_of_ours_is_kept_as_dead
    foreign = ["not json", "[1]", "null", "{}", '{"task":5}', '{"task":"EngineJob"}', "\xFF\xFE".b].map { |payload| @engine.add(payload) }
    add("job")
    start_worker

    wait_for { @engine.jobs.last.state == :completed }
    assert_equal([:dead], foreign.map { |id| @engine.job(id).state }.uniq)
    assert_equal ["job"], runs
    assert_match foreign.first, @log.string
    assert_alive
  end

  def test_retry_options_that_cannot_be_read_do_not_end_the_worker
    ids = [{"max_failures" => nil}, {"max_failures" => "many"}, {"retry_within" => "soon"}].map { |options| add("fail", **options) }
    start_worker

    wait_for { ids.all? { |id| state(id) == :dead } }
    assert_alive
  end

  # Mutations whose outcome is in doubt

  # The engine has completed the job, but its answer is lost.
  def test_an_ack_without_an_answer_is_neither_repeated_nor_reported
    @engine.answer(:ack, :close, after: true)
    add("job")
    start_worker

    wait_for { @log.string.include?("settlement failed") }
    assert_equal :completed, state
    assert_equal 1, @engine.count(:ack)
    assert_equal 0, @worker.processed
    refute_includes @events.names, "acknowledged"
    assert_alive
  end

  # The engine has not received the ack: the job is delivered again.
  def test_a_job_whose_ack_is_lost_runs_again_at_the_end_of_its_lease
    @engine.answer(:ack, :close)
    add("job")
    start_worker

    wait_for { @events.names.include?("acknowledged") }
    assert_equal :completed, state
    assert_equal %w[job job], runs
    assert_equal 2, @engine.count(:ack)
    assert_equal 1, @events.names.count("acknowledged")
    assert_equal 1, @worker.processed
  end

  def test_an_internal_error_leaves_the_outcome_in_doubt
    @engine.answer(:ack, :internal, after: true)
    @engine.answer(:nack, :internal, times: 1)
    add("job")
    add("fail")
    start_worker

    wait_for { @engine.count(:nack) == 2 }
    assert_equal 1, @engine.count(:ack), "an ack in doubt was sent again"
    assert_equal %i[completed dead], @engine.jobs.map(&:state)
    wait_for { @events.names.include?("dead") }
    assert_equal 1, @events.names.count("dead"), "the first nack was not confirmed"
    refute_includes @events.names, "acknowledged"
    assert_alive
  end

  # The engine says that it has not done it: the job must not run twice for that.
  def test_a_settlement_that_was_refused_for_now_is_sent_again
    @engine.answer(:ack, :overloaded, times: 2)
    @engine.answer(:ack, :shutting_down)
    add("job")
    start_worker(lease_ms: 30_000)

    wait_for { @worker.processed == 1 }
    assert_equal :completed, state
    assert_equal ["job"], runs
    assert_equal 4, @engine.count(:ack)
  end

  def test_a_job_of_another_worker_is_not_reported
    @engine.answer(:ack, :stale_reservation)
    add("job")
    start_worker

    wait_for { @log.string.include?("rejected stale settlement") }
    refute_includes @events.names, "acknowledged"
    assert_equal 1, @engine.count(:ack)
  end

  # The reservation is over: its token is not used any more.
  def test_a_lost_lease_is_reported_and_its_result_is_not_sent
    @engine.answer(:extend, :stale_reservation)
    id = add("long", LEASE)
    start_worker

    wait_for { @log.string.include?("its result is not reported") }
    assert_match(/has lost the lease of job #{id} \(reservation 1, backend engine, worker 0\)/, @log.string)
    assert_equal 0, @engine.count(:ack)
    refute_includes @events.names, "acknowledged"
  end

  # The job that such a claim has reserved comes back with the end of its lease.
  def test_a_claim_without_an_answer_is_not_repeated
    @engine.answer(:claim, :close, after: true)
    add("job")
    start_worker

    wait_for { state == :completed }
    assert_equal ["job"], runs
    assert_equal 2, @engine.job.attempts
  end

  def test_a_push_in_doubt_names_its_job
    @engine.answer(:push, :close, after: true)
    error = assert_raises(EOFError, SystemCallError) { client.enqueue({"task" => "EngineJob"}) }

    assert_predicate error, :outcome_unknown?
    assert client.enqueue({"id" => error.job_id, "task" => "EngineJob"})[:duplicate]
    assert_equal 1, @engine.jobs.size
    assert_equal 2, @engine.count(:push), "only the caller may push it again"
  end

  # The same thing as an application sees it.
  def test_an_application_can_publish_again_without_a_second_job
    config = config_for({"default" => 1})
    SolidJobs.testing!(:disable)
    SolidJobs.use_config(config)
    @engine.answer(:push, :internal, after: true)
    error = assert_raises(Client::Outcome) { EngineJob.enqueue("once") }

    assert_predicate error, :outcome_unknown?
    assert_equal error.job_id, EngineJob.with_options(id: error.job_id).enqueue("once")
    assert_equal 1, @engine.jobs.size
  ensure
    config&.close
    SolidJobs.reset!
  end

  def test_a_list_that_was_stored_in_part_can_be_published_again
    config = config_for({"default" => 1})
    SolidJobs.testing!(:disable)
    SolidJobs.use_config(config)
    ids = Array.new(4) { SecureRandom.uuid }
    publish = -> { EngineJob.enqueue_many([["a"], ["b"], ["c"], ["d"]], ids: ids, chunk_size: 3) }
    @engine.answer(:push, :close, after: true)
    error = assert_raises(Client::Outcome) { publish.call }

    assert_equal [ids[0], true, 1], [error.job_id, error.outcome_unknown?, @engine.jobs.size]
    assert_equal ids, publish.call
    assert_equal 4, @engine.jobs.size
    [ids, ids[0]].each do |wrong|
      assert_raises(SolidJobs::InvalidJobError) { EngineJob.enqueue_many([["a"], ["b"]], ids: wrong) }
    end
  ensure
    config&.close
    SolidJobs.reset!
  end

  def test_the_errors_of_a_push_tell_what_was_not_done
    {overloaded: false, shutting_down: false, payload_too_large: false, internal: true}.each do |code, unknown|
      @engine.answer(:push, code)
      error = assert_raises(Client::Error) { client.enqueue({"task" => "EngineJob"}) }
      assert_equal code, error.code
      assert_equal unknown, error.outcome_unknown?, code
      refute_nil error.job_id
    end
    @engine.halt
    error = assert_raises(SystemCallError) { client.enqueue({"task" => "EngineJob"}) }
    refute_predicate error, :outcome_unknown?
  end

  # A read changes nothing: it is never in doubt, and it is sent again.
  def test_a_read_is_sent_again
    id = client.enqueue({"task" => "EngineJob"})[:id]
    @engine.answer(:get, :close)

    assert_equal :ready, client.job(id)[:state]
    @engine.answer(:get, :internal)
    refute_predicate assert_raises(Client::Error) { client.job(id) }, :outcome_unknown?
  end

  # Error codes

  def test_no_error_code_ends_the_worker
    channels = FakeEngine::CODES.each_with_index.to_h { |(code, _), index| [code.to_s, index + 1] }
    channels.each { |code, id| @engine.answer(:claim, code.to_sym, channel: id) }
    channels.each { |code, id| @engine.add({"task" => "EngineJob", "arguments" => [code], "channel" => code}, channel: id) }
    start_worker(channels: channels.transform_values { 1 }, channel_ids: channels)

    wait_for { @engine.jobs.all? { |job| job.state == :completed } }
    assert_equal channels.keys.sort, runs.sort
    assert_alive
  end

  def test_an_engine_that_refuses_is_not_asked_without_a_pause
    @engine.answer(:claim, :overloaded, times: 10_000)
    start_worker
    sleep 1.5

    assert_operator @engine.count(:claim), :<=, 10
    assert_equal 1, @log.string.scan("claim failed").size, "a failure that lasts must not fill the log"
    assert_alive
  end

  def test_a_channel_that_is_refused_neither_stops_nor_slows_the_others
    @engine.answer(:claim, :overloaded, times: 10_000, channel: 1)
    start_worker(channels: {"closed" => 3, "open" => 1}, channel_ids: {"closed" => 1, "open" => 2})
    sleep 0.5 # its pauses have grown

    started = monotonic
    10.times do |index|
      id = @engine.add({"task" => "EngineJob", "arguments" => ["job #{index}"], "channel" => "open"}, channel: 2)
      wait_for { state(id) == :completed }
    end
    assert_operator monotonic - started, :<, 1.5
  end

  # The engine that starts again only knows the connections that come to it.
  def test_a_connection_is_not_used_again_once_the_engine_has_said_that_it_stops
    {overloaded: 1, shutting_down: 2}.each do |code, connections|
      @engine.answer(:push, code)
      assert_raises(Client::Error) { client.enqueue({"task" => "EngineJob"}) }
      client.ping

      assert_equal connections, @engine.connections, code
    end
  end

  # What a task does

  def test_no_task_ends_the_worker
    ids = ["fail", "exit", "missing method", "endless", "strange", "silent"].map { |what| add(what) }
    add("job")
    start_worker

    wait_for { @engine.jobs.last.state == :completed }
    assert_equal([:dead], ids.map { |id| state(id) }.uniq)
    assert_equal ids.size, @worker.failed
    assert_alive
  end

  def test_a_callback_that_fails_does_not_keep_the_job_from_being_settled
    add("callback", "max_failures" => 1)
    start_worker

    wait_for { state == :dead }
    assert_equal %w[callback callback], runs
    assert_match "the callback fails", @log.string
    assert_alive
  end

  # NaN has no number, and a delay below zero is centuries for the engine.
  def test_a_retry_delay_that_means_nothing_does_not_end_the_worker
    [Float::NAN, Float::INFINITY, -5].each do |delay|
      EngineJob.delay = delay
      id = add("fail", "max_failures" => 1)
      start_worker unless @thread
      wait_for { state(id) == :dead }
      assert_operator @engine.job(id).delays.fetch(0), :<, 60_000, delay.to_s
    end
    assert_alive
  end

  # A stop

  # The lease goes on until the last job has ended, whatever the time it takes.
  def test_a_stop_lets_the_job_finish_with_its_lease
    add("long", LEASE * 3)
    add("next")
    start_worker
    wait_for { runs.size == 1 }
    @stop = true

    assert @thread.join(LEASE * 5), "the worker did not stop"
    assert_equal ["long"], runs
    assert_equal %i[completed ready], @engine.jobs.map(&:state)
    assert_equal 1, @engine.jobs.first.attempts
    assert_equal 1, @worker.processed
    refute @worker.instance_variable_get(:@keeper).alive?
    assert_nil @worker.instance_variable_get(:@backend).instance_variable_get(:@socket)
  end

  def test_a_stop_does_not_wait_for_an_engine_that_is_away
    start_worker
    @engine.halt
    sleep 2 # the pauses are long by now
    @stop = true

    assert @thread.join(1), "the worker did not stop"
  end

  def test_a_stop_does_not_wait_for_a_settlement_that_is_refused
    @engine.answer(:ack, :overloaded, times: 10_000)
    add("job")
    start_worker(lease_ms: 30_000)
    wait_for { @engine.count(:ack) >= 2 }
    @stop = true

    assert @thread.join(3), "the worker did not stop"
    assert_equal :claimed, state, "the job waits for the end of its lease"
    assert_equal 0, @worker.processed
  end

  # The claim was on its way when the stop came. To give the job back would cost
  # it one of its attempts.
  def test_a_job_that_comes_during_the_stop_is_run
    add("job")
    @engine.answer(:claim, delay: 0.3)
    start_worker
    wait_for { @engine.count(:claim) == 1 }
    @stop = true

    assert @thread.join(3), "the worker did not stop"
    assert_equal :completed, state
    assert_equal 1, @worker.processed
  end

  # Ractors

  # Constants, threads and sockets have their own rules there.
  def test_a_worker_in_a_ractor_survives_the_same_failures
    @engine.answer(:claim, :shutting_down)
    @engine.answer(:claim, :close)
    @engine.answer(:claim, &WRONG.fetch("answer cut short"))
    @engine.answer(:extend, :close)
    @engine.answer(:extend, :overloaded)
    @engine.answer(:ack, :overloaded)
    long, exits, endless, last = [["long", LEASE * 3], ["exit"], ["endless"], ["last"]].map do |arguments|
      @engine.add({"task" => "LonelyJob", "arguments" => arguments, "channel" => "default", "max_failures" => 0})
    end
    config = config_for({"default" => 1})
    config.instrumenter = SolidJobs::NullInstrumenter
    config.logger = Logger.new(File::NULL)
    config.execution_mode = :ractor
    config.concurrency = 1
    conductor = SolidJobs::Conductor.new(config: config).start

    wait_for(20) { state(last) == :completed }
    assert_equal %i[completed dead dead], [long, exits, endless].map { |id| state(id) }
    assert_equal 1, @engine.job(long).attempts
    assert_equal [{processed: 2, failed: 2}], within(10) { conductor.stop }
    assert_empty conductor.abandoned
  ensure
    conductor&.stop
  end

  # Authentication

  def test_a_token_opens_the_engine
    @engine.stop
    @engine = FakeEngine.new(tcp: true, token: "secret")
    add("job")
    start_worker(auth_token: "secret")

    wait_for { state == :completed }
    @engine.restart
    add("again")
    wait_for { @engine.jobs.last.state == :completed }
    assert_equal 0, @engine.count(:refused)
  end

  def test_a_wrong_token_is_reported_and_does_not_end_the_worker
    @engine.stop
    @engine = FakeEngine.new(tcp: true, token: "secret")
    add("job")
    start_worker(auth_token: "wrong")

    wait_for { @engine.count(:refused) >= 3 }
    assert_match "unauthorized", @log.string
    assert_alive
    refute_match(/wrong|secret/, @worker.instance_variable_get(:@backend).inspect + @log.string)
  end

  private

  def client = @client ||= Client.new(url: @engine.url, timeout: 1.0)

  # Where a connection attempt gets no answer at all: an address that macOS gives
  # to nobody, or the full queue of a server that accepts nothing.
  def with_silent_address
    return yield("127.0.0.2:7777") if RUBY_PLATFORM.include?("darwin")

    server = Socket.new(:INET, :STREAM)
    server.bind(Addrinfo.tcp("127.0.0.1", 0))
    server.listen(0)
    waiting = Array.new(4) do
      Socket.new(:INET, :STREAM).tap { |socket| socket.connect_nonblock(server.local_address, exception: false) }
    end
    yield "127.0.0.1:#{server.local_address.ip_port}"
  ensure
    [server, *waiting].compact.each(&:close)
  end

  def add(what, seconds = 0, **options)
    @engine.add({"task" => "EngineJob", "arguments" => [what, seconds], "channel" => "default", "max_failures" => 0,
                 **options.transform_keys(&:to_s)})
  end

  def start_worker(channels: {"default" => 1}, **options)
    config = config_for(channels, **options)
    @worker = SolidJobs::Backends::Worker.new(config: config, backend_name: :engine, channels: channels)
    @thread = Thread.new { @worker.run(stop: -> { @stop }) }
    @thread.report_on_exception = false
  end

  def config_for(channels, **options)
    SolidJobs::Blueprint.new(channels: channels.keys).tap do |config|
      config.logger = Logger.new(@log)
      config.instrumenter = @events
      config.retry_base_delay = 0.01
      config.backends = {engine: {adapter: :solid_engine, url: @engine.url, lease_ms: (LEASE * 1000).to_i, timeout: 1.0, **options}}
      config.backend = :engine
    end
  end

  def state(id = nil) = @engine.job(id).state

  def runs = Array.new(EngineJob::RUNS.size) { EngineJob::RUNS.pop.tap { |run| EngineJob::RUNS << run } }

  def assert_alive = assert(@thread.alive?, "the worker has ended")

  def monotonic = Process.clock_gettime(Process::CLOCK_MONOTONIC)

  def within(seconds, &) = Timeout.timeout(seconds, &)

  def wait_for(seconds = 8)
    deadline = monotonic + seconds
    until yield
      if monotonic > deadline || (@thread && !@thread.alive? && !@stop)
        flunk "waited in vain; worker #{@thread&.status.inspect}, jobs #{@engine.jobs.map(&:state)}, log:\n#{@log.string}"
      end
      sleep 0.01
    end
  end
end
