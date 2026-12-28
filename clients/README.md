# Clients

The library that a language already has for Redis, for dreads and for Redis alike: changing to it changes an
import, or the name of a dependency, and nothing else.

| | on top of | what changes |
|---|---|---|
| [Python](python) | redis-py (threads, gevent, asyncio) | `import dreads_client as redis` |
| [Go](go) | go-redis | `import redis "github.com/caetanus/dreads/clients/go"` |
| [Rust](rust) | redis (sync, async, r2d2, bb8) | `redis = { package = "dreads-client", … }` |
| [Ruby](ruby) | redis-rb | `gem "dreads-client"` |
| [PHP](php) | phpredis, Predis | `use Dreads\Redis;`, `use Dreads\Predis\Client;` |

Each of them

- goes on as that library with any server, and where it finds a dreads that has a port for each shard
  (`--shards N --shard-port-base PORT`) sends a command about one key straight to the shard that owns it;
- has a real server for unit tests: an empty dreads for this process alone, on a unix socket, that ends with it.

## For a client of one's own

`DREADS SHARDS` answers a map: `id` (of this run of the server, the same on all its ports), `slots` (16384) and
`shards`, the `host:port` of each, in order; empty where there are none to go to. The host is the one that the
question came by, or that of `--shard-announce-ip`. A key belongs to shard `min(slot / (slots / N), N - 1)`, in
whole numbers, where `slot` is that of Redis Cluster: CRC16 (XMODEM) of the key, or of what is in its first `{}`,
modulo 16384. A command sent to another shard than the owner's is answered all the same.
