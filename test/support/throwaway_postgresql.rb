# frozen_string_literal: true

require "fileutils"
require "open3"
require "tmpdir"

# A throwaway PostgreSQL of the tests, on a Unix socket in its own directory: it has no TCP port, and
# no test can reach another server by mistake. PG_BIN names the directory of its programs.
class ThrowawayPostgresql
  PLACES = ["/opt/homebrew/opt/postgresql@17/bin", *Dir["/usr/lib/postgresql/*/bin"].sort.reverse].freeze

  def self.programs = [ENV["PG_BIN"], *PLACES].compact.find { |place| File.executable?("#{place}/initdb") }

  def self.shared = @shared ||= new.tap { |server| Minitest.after_run { server.stop } }

  attr_reader :directory

  def initialize
    @bin = self.class.programs or raise "PostgreSQL is needed: set PG_BIN"
    @directory = Dir.mktmpdir("sjpg", "/tmp")
    run("initdb", "-D", data, "-U", "owner", "-A", "trust", "--locale=C", "-E", "UTF8", "--no-sync")
    run("pg_ctl", "-D", data, "-w", "-l", "#{directory}/log", "-o", "-k #{directory} -c listen_addresses=''", "start")
  end

  def options = {host: directory, user: "owner", dbname: "postgres"}

  def connect = PG.connect(**options)

  def stop
    run("pg_ctl", "-D", data, "-m", "immediate", "stop")
  ensure
    FileUtils.rm_rf(directory)
  end

  private

  def data = "#{directory}/data"

  # Its output goes to a file: the server would keep a pipe open.
  def run(program, *arguments)
    system("#{@bin}/#{program}", *arguments, out: "#{directory}/out", err: %i[child out]) or
      raise "#{program} failed: #{File.read("#{directory}/out")}"
  end
end
