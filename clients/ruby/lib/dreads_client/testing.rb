# frozen_string_literal: true

require "dreads_client"
require "fileutils"
require "socket"
require "tmpdir"

module DreadsClient
  # A real server for tests, in place of an imitation of one.
  #
  #   server = DreadsClient::Testing::Server.new
  #   redis = server.client
  #   redis.set("k", "v")
  #
  # It is there in some 10 ms and nobody else reaches it: no TCP port, only a unix socket in a directory of its
  # own, which goes with it. It ends with this process, however that ends.
  module Testing
    # The dreads to run: $DREADS_BIN, or the one in the PATH.
    def self.binary
      ENV["DREADS_BIN"] ||
        ENV.fetch("PATH", "").split(File::PATH_SEPARATOR).map { |d| File.join(d, "dreads") }
          .find { |b| File.file?(b) && File.executable?(b) } ||
        raise("no dreads: put it in the PATH, or its path in DREADS_BIN")
    end

    class Server
      attr_reader :dir, :path

      # An empty server, up when this returns. The options are its own: `Server.new(shards: 4, appendonly: "yes")`.
      def initialize(timeout: 10, **options)
        @dir = Dir.mktmpdir("dreads-") # (short: the path of a unix socket has 107 bytes at most)
        @path = File.join(@dir, "s")
        args = { port: 0, dir: @dir, unixsocket: @path, exit_with_stdin: "yes", **options }
          .flat_map { |k, v| ["--#{k.to_s.tr("_", "-")}", v.to_s] }
        # (DREADS_... in the environment are options too, and not meant for this one)
        env = ENV.keys.grep(/\ADREADS_/).to_h { |k| [k, nil] }
        input, @input = IO.pipe
        begin
          @owner = Process.pid
          @pid = Process.spawn(env, Testing.binary, *args, in: input, %i[out err] => File.join(@dir, "log"))
          at_exit { close }
          wait(timeout)
        rescue StandardError, Interrupt
          close
          raise
        ensure
          input.close
        end
      end

      # With a block: its server, which ends with it.
      def self.open(**options)
        server = new(**options)
        begin
          yield server
        ensure
          server.close
        end
      end

      def url = "unix://#{@path}"

      # A new client to this server.
      def client(**options) = Redis.new(path: @path, **options)

      # Empty again, scripts and functions too: cheaper than a new one for each test.
      def flush
        client.then do |c|
          c.flushall
          c.call("SCRIPT", "FLUSH")
          c.call("FUNCTION", "FLUSH")
          c.close
        end
      end

      # What it has written so far.
      def log = File.read(File.join(@dir, "log"))

      # Nothing of it stays.
      def close
        return if @closed || @owner != Process.pid # (in a fork it is not ours)

        @closed = true
        if @pid
          Process.kill(:KILL, @pid) unless @ended
          Process.wait(@pid) unless @ended
        end
        @input.close
        FileUtils.rm_rf(@dir)
      end

      private

      def wait(timeout)
        by = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
        begin
          UNIXSocket.open(@path) do |s|
            s.write("PING\r\n")
            s.gets or raise Errno::ECONNRESET # (whatever it says: with a password it is not PONG)
          end
        rescue SystemCallError
          @ended = !Process.wait(@pid, Process::WNOHANG).nil?
          if @ended || Process.clock_gettime(Process::CLOCK_MONOTONIC) > by
            raise "dreads did not come up:\n#{log[-2000..] || log}"
          end

          sleep 0.001
          retry
        end
      end
    end
  end
end
