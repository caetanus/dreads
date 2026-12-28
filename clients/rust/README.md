# dreads-client

The [redis](https://docs.rs/redis) crate for dreads and for Redis alike. Only `Cargo.toml` changes, not the code:

```toml
redis = { package = "dreads-client", version = "0.1" }   # was: redis = "1"
```

The features are those of redis, by the same names, `r2d2` and `bb8` too. Sync, async, and the
`ConnectionManager`. (A crate that takes the types of redis itself, such as deadpool-redis, goes on with redis.)

## Straight to the shard

A dreads with `--shards N --shard-port-base PORT` has a port for each shard. A client asks for their addresses
(`DREADS SHARDS`) in the background, and from then on sends a command about one key to the shard that owns it.
The rest (several keys, pipelines, transactions, pub/sub) goes by the usual port, where dreads finds the owner
itself. (Keys of several shards in one command are `CROSSSLOT` there, as in Redis Cluster: `{tags}` keep them
together.) A connection that is given `SELECT`, `MULTI` or the like stays one from then on. With a Redis, a unix
socket, TLS, through a port mapping that hides the shards, or with `DREADS_CLIENT_SMART=0`, it is redis and no
more.

## A real server for unit tests

```toml
[dev-dependencies]
redis = { package = "dreads-client", version = "0.1", features = ["testing"] }
```

```rust
let server = redis::testing::Server::new(&[]).unwrap();
let mut con = server.client().get_connection().unwrap();
```

It has no TCP port, only a unix socket in a directory of its own, and it ends when it is dropped, or with the
process, however that ends. The `dreads` it runs is the one in the `PATH`, or `$DREADS_BIN`.

## Tests

    DREADS_BIN=/path/to/dreads REDIS_URL=redis://localhost:6379/9 \
        cargo test --features testing,tokio-comp,connection-manager,r2d2,bb8

(`REDIS_URL` is optional; that database is emptied.)
