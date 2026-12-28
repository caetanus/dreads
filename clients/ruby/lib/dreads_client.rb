# frozen_string_literal: true

require "redis"
require "dreads_client/commands"
require "dreads_client/topology"
require "dreads_client/smart"

# The redis gem, for dreads and for Redis alike. `Redis` stays `Redis`: with this loaded, a client of a dreads
# that has a port for each shard sends a command about one key straight to the shard that owns it.
module DreadsClient
  RedisClient.register(Smart)
  RedisClient.prepend(Closing)
end
