# dreads-client

The [redis](https://github.com/redis/redis-rb) gem for dreads and for Redis alike. Only the Gemfile changes:

```ruby
gem "dreads-client" # was: gem "redis"
```

`Redis` stays `Redis`: it is redis-rb underneath, a dependency, so all it has is there. (Without Bundler:
`require "dreads_client"`.)

## Straight to the shard

A dreads with `--shards N --shard-port-base PORT` has a port for each shard. A client asks for their addresses
(`DREADS SHARDS`) in the background, and from then on sends a command about one key to the shard that owns it.
The rest (several keys, pipelines, transactions, pub/sub) goes by the usual port, where dreads finds the owner
itself. (Keys of several shards in one command are `CROSSSLOT` there, as in Redis Cluster: `{tags}` keep them
together.) A client that is given `SELECT` or the like uses one connection from then on. With a Redis, a unix
socket, TLS, sentinels, through a port mapping that hides the shards, or with `DREADS_CLIENT_SMART=0`, it is
redis-rb and no more.

It is a middleware of redis-client, so a `RedisClient` of one's own (Sidekiq's too) has it as well, and the
middlewares of others see every command, wherever it goes.

## A real server for unit tests

```ruby
require "dreads_client/testing"

server = DreadsClient::Testing::Server.new
redis = server.client
redis.set("k", "v")
server.flush # empty again, for the next test
```

It has no TCP port, only a unix socket in a directory of its own, and it ends with your process, however that
ends. The `dreads` it runs is the one in the `PATH`, or `$DREADS_BIN`.

## Tests

    DREADS_BIN=/path/to/dreads REDIS_URL=redis://localhost:6379/9 ruby -Ilib test/test_client.rb

(`REDIS_URL` is optional; that database is emptied.)
