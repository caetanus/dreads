# go-redis, for dreads

[go-redis](https://github.com/redis/go-redis) for dreads and for Redis alike. Only the import changes:

```go
import redis "github.com/caetanus/dreads/clients/go" // was: "github.com/redis/go-redis/v9"
```

The names are aliases, the types the very same, so what takes a `*redis.Client` (redisotel, redsync, …)
takes this one.

## Straight to the shard

A dreads with `--shards N --shard-port-base PORT` has a port for each shard. The client asks for their
addresses (`DREADS SHARDS`) in the background, and from then on sends a command about one key to the shard
that owns it. The rest (several keys, pipelines, transactions, `Watch`, `Conn`, pub/sub) goes by the usual
port, where dreads finds the owner itself. (Keys of several shards in one command are `CROSSSLOT` there, as in
Redis Cluster: `{tags}` keep them together.) With a Redis, a unix socket, TLS, client side caching, through a
port mapping that hides the shards, or with `DREADS_CLIENT_SMART=0`, it is go-redis and no more.

A hook added to the client sees every command, and for that all go by the usual port. To have both:

```go
redis.Each(rdb, func(c *redis.Client) { redisotel.InstrumentTracing(c) })
```

## A real server for unit tests

```go
import "github.com/caetanus/dreads/clients/go/dreadstest"

func TestX(t *testing.T) {
	rdb := dreadstest.Start(t).Client()
	rdb.Set(ctx, "k", "v", 0)
}
```

It has no TCP port, only a unix socket in a directory of its own, and it ends with the test, or with the
process, however that ends. The `dreads` it runs is the one in the `PATH`, or `$DREADS_BIN`.

## Tests

    DREADS_BIN=/path/to/dreads REDIS_URL=redis://localhost:6379/9 go test ./...

(`REDIS_URL` is optional; that database is emptied.) `go generate` renews the names after an update of go-redis.
