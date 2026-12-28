# dreads-client

The `redis` package you know, for dreads and for Redis alike:

```python
import dreads_client as redis          # was: import redis
from dreads_client.asyncio import Redis # was: from redis.asyncio import Redis
```

Nothing else changes. It is redis-py underneath, a dependency, so all it has is there: pipelines, locks,
scripts, pub/sub, `redis.exceptions`. It works with threads, with gevent and with asyncio.

## Straight to the shard

A dreads with `--shards N --shard-port-base PORT` has a port for each shard. The client asks for their
addresses (`DREADS SHARDS`) in the background, and from then on sends a command about one key to the shard
that owns it. The rest (several keys, pipelines, transactions, pub/sub) goes by the usual port, where dreads
finds the owner itself. (Keys of several shards in one command are `CROSSSLOT` there, as in Redis Cluster:
`{tags}` keep them together.) With a Redis, with TLS, through a port mapping that hides the shards, or with
`DREADS_CLIENT_SMART=0`, it is redis-py and no more.

`--shard-announce-ip HOST` where clients reach the server by another address than its own.

## A real server for unit tests

```python
from dreads_client.testing import Server

with Server() as server:
    r = server.client(decode_responses=True)
    r.set("k", "v")
```

or, in pytest, the fixture `dreads`: a client of a server that is empty at the start of each test.

It has no TCP port, only a unix socket in a directory of its own, and it ends with your process, however
that ends. The `dreads` it runs is the one in the `PATH`, or `$DREADS_BIN`.

## Tests

    DREADS_BIN=/path/to/dreads REDIS_URL=redis://localhost:6379/9 pytest tests
    DREADS_BIN=/path/to/dreads python -m gevent.monkey --module pytest tests/test_sync.py

(`REDIS_URL` is optional; that database is emptied.)
