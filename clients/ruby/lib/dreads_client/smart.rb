# frozen_string_literal: true

module DreadsClient
  # A middleware of redis-client, of which every client has an object of its own. It comes after those of
  # others, which so see all commands, wherever they go.
  module Smart
    # What changes a connection holds for all that comes after: from there on all goes by that one.
    STATE = %w[SELECT MULTI AUTH HELLO RESET].freeze
    STATE_OF_CLIENT = %w[REPLY TRACKING CACHING NO-TOUCH NO-EVICT].freeze
    private_constant :STATE, :STATE_OF_CLIENT

    def connect(config)
      @dreads_new = true
      super
    end

    def call(command, config)
      topology = dreads_topology(config)
      return super unless topology

      unless ONE_KEY[command[0]] || ONE_KEY[command[0].to_s.upcase]
        @dreads_topology = false if dreads_state?(command)
        return super
      end
      unless (shards = topology.shards)
        topology.check
        return super
      end
      key = command[1]
      return super unless key.is_a?(String)

      begin
        dreads_client(config, shards, DreadsClient.shard(key, shards.size)).call_v(command)
      rescue RedisClient::CannotConnectError
        topology.lost(shards)
        super # (it was never sent)
      rescue RedisClient::ConnectionError => e
        topology.lost(shards) unless e.is_a?(RedisClient::TimeoutError)
        raise
      end
    end

    def call_pipelined(commands, config)
      if dreads_topology(config)
        # The first on a new connection is that of redis-client itself: HELLO, AUTH, SELECT, CLIENT SETINFO.
        # A transaction ends in the pipeline it starts in.
        own = @dreads_new && commands.all? { |c| %w[HELLO AUTH SELECT CLIENT].include?(c[0]) }
        whole = commands[0][0] == "MULTI" && commands[-1][0] == "EXEC"
        among = whole ? commands[1...-1] : commands
        @dreads_topology = false if !own && among.any? { |c| dreads_state?(c) }
      end
      @dreads_new = false
      super
    end

    def dreads_close
      shards, @dreads_shards = @dreads_shards, nil
      shards&.each { |c| c&.close }
    end

    private

    def dreads_topology(config)
      return @dreads_topology unless @dreads_topology.nil?

      client.instance_variable_set(:@dreads_smart, self)
      @dreads_topology = (config.custom[:dreads_client] != :plain && Topology.of(config)) || false
    end

    def dreads_client(config, shards, i)
      unless @dreads_of.equal?(shards)
        dreads_close
        @dreads_of = shards
      end
      @dreads_shards ||= Array.new(shards.size)
      # (another try is that of the client itself, which by then knows of no shards)
      @dreads_shards[i] ||= RedisClient.config(**Topology.plain(config, *shards[i], reconnect_attempts: 0)).new_client
    end

    def dreads_state?(command)
      name = command[0].to_s.upcase
      STATE.include?(name) || (name == "CLIENT" && STATE_OF_CLIENT.include?(command[1].to_s.upcase))
    end
  end

  # The connections to the shards go with the client's own.
  module Closing
    def close
      @dreads_smart&.dreads_close
      super
    end
  end
end
