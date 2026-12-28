# frozen_string_literal: true

module DreadsClient
  SLOTS = 16_384

  CRC = Array.new(256) do |i|
    8.times.inject(i << 8) { |c, _| c & 0x8000 == 0 ? c << 1 : (c << 1 ^ 0x1021) & 0xffff }
  end.freeze
  private_constant :CRC

  # CRC16 (XMODEM) of the key, or of what is in its first {}, modulo 16384.
  def self.slot(key)
    key = key.b
    if (a = key.index("{")) && (b = key.index("}", a + 1)) && b > a + 1
      key = key.byteslice(a + 1, b - a - 1)
    end
    crc = 0
    key.each_byte { |x| crc = (crc << 8 & 0xffff) ^ CRC[crc >> 8 ^ x] }
    crc % SLOTS
  end

  def self.shard(key, shards)
    i = slot(key) / (SLOTS / shards)
    i < shards ? i : shards - 1
  end

  # What is known of the server at one address. Found out in a thread of its own: until then, and wherever
  # anything is not as expected, there are no shards, and a client goes on without them.
  class Topology
    AGAIN = 60.0 # seconds until a server that has no shards to offer is asked again
    SOON = 1.0 # until one that was not there is
    WAIT = 1.0 # for one that does not answer; nobody waits for this but the thread that asks

    @known = {}
    @lock = Mutex.new

    # The one for a client. nil where shards cannot be used: no TCP, TLS, or sentinels.
    def self.of(config)
      return if ENV["DREADS_CLIENT_SMART"] == "0" || config.path || config.ssl? || !config.resolved?
      return if config.respond_to?(:sentinel?) && config.sentinel?

      # (after a fork the thread that asks is not there)
      who = [Process.pid, config.host, config.port, config.username, config.password]
      @lock.synchronize { @known[who] ||= new(config) }
    end

    attr_reader :shards # [host, port] of each; nil: none known

    def initialize(config)
      @config = config
      @lock = Mutex.new
      @due = 0.0
    end

    # Ask if it is time to. Returns at once.
    def check
      return if @shards || now < @due

      @lock.synchronize do
        return if @shards || now < @due

        @due = now + AGAIN
        @asking = Thread.new { ask }
        @asking.report_on_exception = false
      end
    end

    # These were not there: the server may have been restarted with others.
    def lost(shards)
      @lock.synchronize do
        if @shards.equal?(shards)
          @shards = nil
          @due = 0.0
        end
      end
    end

    # Wait until the question under way is answered, and say whether there are any. For tests.
    def settled?
      check
      @asking&.join
      !@shards.nil?
    end

    # The options of a client like this one, somewhere else. `custom` keeps this module out of it.
    def self.plain(config, host, port, **more)
      { host: host, port: port, username: config.username, password: config.password, db: config.db,
        protocol: config.protocol, id: config.id, driver: config.driver, inherit_socket: config.inherit_socket,
        connect_timeout: config.connect_timeout, read_timeout: config.read_timeout,
        write_timeout: config.write_timeout, custom: { dreads_client: :plain }, **more }
    end

    private

    def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)

    def ask
      id, told = ask_one(@config.host, @config.port)
      return if id.nil? || told.size < 2

      shards = told.map do |x|
        host, _, port = x.rpartition(":")
        [host.delete("[]"), Integer(port)]
      end
      # behind a port mapping they may be out of reach, or be another's
      @shards = shards.freeze if shards.all? { |host, port| ask_one(host, port).first == id }
    rescue RedisClient::AuthenticationError, RedisClient::PermissionError
      nil
    rescue RedisClient::ConnectionError
      @due = now + SOON
    rescue StandardError # not a dreads: all the same
      nil
    end

    # The id of the server there, and the addresses of its shards.
    def ask_one(host, port)
      c = RedisClient.config(**self.class.plain(@config, host, port, timeout: WAIT, connect_timeout: WAIT,
        read_timeout: WAIT, write_timeout: WAIT, reconnect_attempts: 0)).new_client
      a = c.call("DREADS", "SHARDS")
      a = a.each_slice(2).to_h if a.is_a?(Array)
      a["slots"] == SLOTS ? [a["id"], a["shards"]] : [nil, []]
    ensure
      c&.close
    end
  end
end
