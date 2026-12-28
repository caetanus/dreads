# dreads/client

[phpredis](https://github.com/phpredis/phpredis) and [Predis](https://github.com/predis/predis) for dreads and for
Redis alike. Only the import changes:

```php
use Dreads\Redis;         // was: use Redis;            (or: new \Redis)
use Dreads\Predis\Client; // was: use Predis\Client;
```

They are subclasses: `Dreads\Redis` is a `\Redis`, so whatever takes one takes it, and all it has is there.

## Straight to the shard

A dreads with `--shards N --shard-port-base PORT` has a port for each shard. A connection that has had a hundred
commands asks for their addresses (`DREADS SHARDS`), and from then on sends a command about one key to the shard
that owns it. (A page has fewer than that, and connections of its own to each shard would cost it more than they
save. `DREADS_CLIENT_SMART=1`: from the first command on; `0`: never.)

The rest (several keys, pipelines, transactions, pub/sub) goes by the usual port, where dreads finds the owner
itself. (Keys of several shards in one command are `CROSSSLOT` there, as in Redis Cluster: `{tags}` keep them
together.) With a Redis, a unix socket, TLS, or through a port mapping that hides the shards, it is phpredis or
Predis and no more.

## A real server for unit tests

```php
$server = new \Dreads\Testing\Server();
$redis = $server->redis();   // or ->predis()
$redis->set('k', 'v');
$server->flush();            // empty again, for the next test
```

It has no TCP port, only a unix socket in a directory of its own, and it ends with your process, however that
ends. The `dreads` it runs is the one in the `PATH`, or `$DREADS_BIN`.

## Tests

    DREADS_BIN=/path/to/dreads REDIS_URL=redis://localhost:6379/9 vendor/bin/phpunit

(`REDIS_URL` is optional; that database is emptied.) `src/Client/OneKey.php` is made by `bin/generate` from the
phpredis that is installed; with another version of it the class is made on the way.
