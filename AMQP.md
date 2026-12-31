# AMQP 0-9-1

dreads speaks **AMQP 0-9-1** — the RabbitMQ dialect — as a native protocol face
over the same sharded core that serves RESP. It is not a bridge or a shim: a
queue **is** a Redis list, an exchange is routing metadata, and every published
message flows through the exact data plane a `RPUSH` uses. One engine, many
faces.

> **Stated honestly, like the rest of dreads.** This page tells you what works,
> what is an extension, and what is deliberately not here yet. The v1 scope line
> lives in the source (`source/dreads/amqp.d`); this document expands it.

## The model: a queue is a list

The structural bet is simple and it pays for everything else:

> **An AMQP queue named `q` is the Redis list at key `amq.q.<q>`, on the shard
> that owns `keyToSlot("amq.q.<q>")`.**

Consequences you get for free:

- **`basic.publish` is an `RPUSH`**; `basic.get` / `basic.consume` are `LPOP` /
  `LRANGE`. The queue depth is `LLEN`.
- **Durability is the per-shard AOF** — the same log that persists your RESP
  writes persists your queue. Survives `kill -9`; replayed on boot; re-sharded
  automatically when `--shards N` changes.
- **Same storage engine, dedicated DB.** The queue is a real list object built
  and persisted by the exact keyspace machinery a RESP `LPUSH` uses — it lives in
  logical DB **17**, one of the skins' own (MQTT 18, SQS 19, Kafka 20), that sit **above** the
  RESP-addressable range (`databases` caps `SELECT` at 0–15), so skin state never
  collides with — or is reachable by — a user keyspace. It is the same engine, not
  a Redis-visible key.
- **Distributes like Redis Cluster.** The queue lives at its CRC16 slot, so
  queues spread across shards by name — identical to how a key spreads. A
  producer served by another shard reaches the owner over the internal SPSC hop
  (see [Sharding](#sharding-and-performance)).

Exchange and binding metadata (declarations, bindings, dead-letter/TTL/max-length
policy) is **thread-local per shard, replicated by broadcast** over the SPSC
fabric — declares are control-plane-rare, so every shard holds a full copy and
routing is a local lookup with no hop.

## Enabling it

Config directives (redis.conf-style) or `--flags`:

| directive | flag | default | meaning |
|---|---|---|---|
| `amqp-port N` | `--amqp-port=N` | `0` (off) | plaintext AMQP listener, e.g. `5672` |
| `amqp-tls-port N` | `--amqp-tls-port=N` | `0` (off) | AMQP-over-TLS (`amqps`) |
| `amqp-db N` | `--amqp-db=N` | `17` | its database, out of reach of RESP. Only where an older version was told to use one of 0–15: that number, and the data are taken from there at start |
| `appendonly yes` | `--appendonly=yes` | `no` | persist queues to the AOF |
| `management-port N` | `--management-port=N` | `0` (off) | RabbitMQ management HTTP API (RMQ uses `15672`) |

```sh
dreads --port=6379 --amqp-port=5672 --appendonly=yes --dir=/var/lib/dreads
```

A standard client connects with no special options:

```python
import pika
conn = pika.BlockingConnection(pika.ConnectionParameters("localhost", 5672))
ch = conn.channel()
ch.queue_declare("orders", durable=True)
ch.basic_publish(exchange="", routing_key="orders", body=b"hello")
```

## What is supported

**Exchanges** — `direct`, `fanout`, `topic` (AMQP topic wildcards `*` and `#` on
dot-segments), plus the default (`""`) exchange (route by queue name) and the
seeded `amq.*` exchanges. Alternate-exchange (`alternate-exchange` arg) cascades
an unroutable message to a fallback exchange.

**Methods** — `connection.*` / `channel.*` open+close, `exchange.declare`,
`queue.declare` (durable / exclusive / auto-delete / passive), `queue.bind`,
`basic.publish`, `basic.get`, `basic.consume` / `basic.cancel`, `basic.ack` /
`basic.nack` / `basic.reject`, `confirm.select` (publisher confirms), `tx.select`
/ `tx.commit` / `tx.rollback`. A transaction holds up to 256 MB of
  publications; one that asks for more has its channel closed (406), and nothing of it
  is done.

**Publisher confirms** (`confirm.select`) — every publish is acked with a
`basic.ack` (or returned via `basic.return` for a mandatory unroutable one). See
[Durability](#durability-and-publisher-confirms) for exactly what the ack
promises.

**Consumers** — `basic.consume` and `basic.get` with **auto-ack** semantics. A
consumer receives `basic.deliver` frames as messages arrive. Explicit
`basic.ack`/`nack`/`reject` are accepted; a `nack`/`reject` with `requeue=true`
puts the message back at the **front** of the queue.

**RabbitMQ extensions that work:**

- **Dead-lettering** — `x-dead-letter-exchange` / `x-dead-letter-routing-key`. A
  message that expires (TTL), is rejected, or overflows `x-max-length` is
  re-published to the DLX. An `x-death` hop counter bounds pathological
  A→X→A dead-letter loops.
- **Message TTL** — `x-message-ttl` (per-queue), expiring messages to the DLX (or
  dropping them if none).
- **Queue length limit** — `x-max-length` (drop-head overflow to the DLX).
- **Mandatory publish** — an unroutable `mandatory` message comes back as
  `basic.return` (`312 NO_ROUTE`) instead of vanishing; in confirm mode it is
  still acked (the broker took responsibility).
- **Sender-selected routing** — `CC` / `BCC` header arrays add routing keys; `BCC`
  is stripped from the delivered headers.
- **Direct reply-to** — publishing with `reply-to = amq.rabbitmq.reply-to` routes
  the reply straight to the requesting channel's live fast-reply consumer (the
  dominant RPC pattern).
- **Exclusive** and **passive** queues, **durable** / **auto-delete** flags.
- **Errors** — code, text and what is closed (the channel or the connection) are
  RabbitMQ's: 211 questions, most of them wrong in some way, are kept with its answers
  in `test/d/data/amqp_answers.txt`, and those where dreads does otherwise are marked.
- **Declaring again** — as in RabbitMQ, who declares a queue that exists must ask for
  what it is: the same flags and the same arguments, there or not there. Otherwise
  the channel is closed (406; 409 in AMQP 1.0), and the text names the argument. A value
  that is the default is not the same as none (`x-overflow=drop-head`), but for
  `x-queue-type=classic`; arguments nobody knows are ignored. A queue written down by a
  version that did not keep all of its arguments takes those of the next declaration.
- **One consumer at a time** — on a queue declared with `x-single-active-consumer`
  only the first consumer is fed, whatever thread the others are on. When it leaves,
  what it had not acknowledged goes back and the next one, in the order they came, is
  fed.
- **Exclusive consumers** — `basic.consume` with `exclusive` is refused (403) where
  somebody consumes already, and so is any other while that one is there.
- **Consumer priorities** — `x-priority` (`rabbitmq:priority` in AMQP 1.0): those with
  the highest are fed while they have room in their window, then the next. It counts
  over all shards and both protocols, and not on a queue that feeds one at a time.

**Authentication** — SASL `PLAIN` / `AMQPLAIN` against the ACL user set; a refused
login gets `ACCESS_REFUSED`. TLS via `amqp-tls-port` (`amqps://`).

**Management** — RabbitMQ's management HTTP API when `management-port` is set: queues, exchanges,
bindings (list, declare, delete, purge), publish and get, connections, channels, consumers, overview,
health checks, `aliveness-test`, definitions (out and in), with `columns`, `sort`, `page`, `name` and
`use_regex`. Codes and texts were measured with RabbitMQ 3.13. What it changes goes through dreads' own
AMQP port as the user who asks, under the same rules and rights as any client; so it needs `amqp-port`.
Who may ask: see [ACCESS.md](ACCESS.md). Users and permissions are shown and not changed here (that is
`ACL SETUSER`); policies, parameters and other virtual hosts do not exist.

## Durability and publisher confirms

A confirmed publish is durable at the **`appendonly=everysec`** level — the same
guarantee Redis gives with `appendfsync everysec`.

> **Disparity vs RabbitMQ.** RabbitMQ `fsync`s a *persistent* message to disk
> before confirming it; dreads confirms at everysec durability, so a **hard**
> `kill -9` / power loss can forfeit up to the last ~1s of confirmed messages.
> A **clean** shutdown (`SIGTERM`) loses nothing (see graceful shutdown below).
> This is the same tradeoff Redis makes and is **divergent by design**, not a bug.

Concretely:

- **Same-shard (local) publish** — the message is applied and its AOF record
  `fwrite`+`fflush`'d to the OS **before** the `basic.ack` ships. Not a promise,
  a fact.
- **Cross-shard publish** — the message is **fire-and-forget** enqueued into the
  owner shard's in-process SPSC ring; the ack ships as soon as it is enqueued.
  The ring is drained FIFO in the same process, so "enqueued" is a binding
  promise the write will be applied — and the owner `fflush`es its AOF after
  every drain pass. The only extra loss window (enqueued, not-yet-drained) is
  microseconds, strictly inside the everysec window a crash already exposes.

**Graceful shutdown keeps the promise.** On `SIGTERM` dreads denies new work,
drains every shard's ring — applying confirmed-but-not-yet-applied publishes —
and flushes every AOF before exiting (~0.1s). A clean shutdown loses nothing that
was acked. (A hard `kill -9` still forfeits the sub-second everysec tail, exactly
like Redis.)

For a message to survive a *restart* the queue keyspace must be persisted:
`appendonly yes`. Without it, queues are in-memory only.

**Declarations** survive too: durable queues that are not exclusive, durable exchanges, and the
bindings between them, with their arguments. They are written, before the declaration is answered,
to the hash `amq.topology` in the skin's database (so to the AOF or the Raft log), and every shard
knows them before the first client is served, after a start or on a new Raft leader. What is not
durable is gone after a restart, as the protocol has it. A queue that AMQP 1.0 makes by attaching
to its name is not durable: declare it, or attach again.

**What a consumer got and has not acked** goes back to its queue, in order, when its
connection drops and on `SIGTERM`. For that to hold after a `kill -9`, a power loss or,
under Raft, the death of the leader, start with

```
--amqp-durable-unacked yes
```

Deliveries then move to a hash beside their queue (same shard, so in the AOF, its rewrite and
the Raft log and snapshot) instead of leaving the keyspace, and go back at the next start, marked
redelivered: at least once, within the everysec window above. The log gets a short line per batch
delivered or acked, never the body again. It is **off by default** for what it costs: with an ack
per message (100-byte bodies, 8 consumers, AOF on, 2026-12-25) one shard goes from 3.1M to 1.8M
messages/s, four from about 4.6M to 3.4M, and what is unacked is in memory twice. Off, a hard crash
loses those messages, with up to 64 per consumer that the server had taken ahead. The same option
covers [AMQP 1.0](AMQP10.md). Consumers that ask for no acks are not affected.

## Sharding and performance

Because a queue lives at its slot, publishers served by other shards hop the
write to the owner. That hop is the whole performance story:

- The hop carries `[db][key][record]` **raw** — no RESP synthesis, no reply
  round-trip. It applies the `RPUSH` directly on the owner and confirms on
  enqueue (fire-and-forget). This is what stops per-shard throughput from
  collapsing as shards grow.
- A **single hot queue** cannot be parallelized — it is one list on one shard, so
  all its producers converge there. Spread load across **many queues** (or use
  same-slot `{hashtag}` queue names deliberately) and the shards run independent.

Measured on a 3950X, 16 producers over 16 queues, aggregate publish rate: ~5.0M
msg/s at 1 shard, staying near that through 4 shards; a single hop-bound stream
runs ~3–4× faster than the naive synchronous hop it replaced. RabbitMQ's peak on
the same box is ~264K msg/s.

## Where it differs from RabbitMQ

Everything on the wire — method framing, error codes, property tables, content
headers — targets RabbitMQ byte-for-byte (the `pika` suite is the yardstick). The
differences below are the exceptions (what the [README](README.md#compatibility-stated-honestly)
calls **divergent by design**: permanent, an architectural choice). Read them before
migrating an app that leans on RabbitMQ's exact semantics.

### Divergent by design — these will stay

- **Confirm durability is everysec, not fsync-per-message** — see the box above.
  A confirm means "in memory + written to the AOF, fsync within 1s / on clean
  shutdown," not "on disk right now."
- **A queue is a single list on one shard.** It cannot be split across shards, so
  one hot queue does not get faster with `--shards`; scale by using **many**
  queues. This is the Redis-Cluster slot model, applied to queues.
- **Delivery tags count per connection**, not per channel: on each channel they are
  unique and only grow, as the specification asks, but a second channel does not
  start at 1.
- **`x-delivery-limit` works on classic queues too**, where RabbitMQ refuses it, and
  `x-overflow=reject-publish-dlx` is refused (RabbitMQ takes it).
- **Any password will do until users are configured** (`ACL SETUSER`).
- **No RDB / no classic mirrored-queue replication.** Persistence is the AOF (and,
  under `--raft`, the committed log); there is no `.rdb`-style snapshot and no
  RabbitMQ HA-policy mirroring. Redundancy comes from Raft, not queue mirrors.

## Interop

Tested against **pika** (the reference Python client) — publisher confirms, FIFO
ordering, cross-shard queues, dead-lettering, and mandatory returns. Any AMQP
0-9-1 client that negotiates down to the pre-flexible method set (kombu, the Java
client, Bunny, amqplib) speaks to dreads.

## See also

- [SHARDING.md](SHARDING.md) — the slot model and the SPSC hop fabric.
- [AMQP 1.0](AMQP10.md) — the separate, newer protocol (not a superset of 0-9-1).
- `source/dreads/amqp.d` — the implementation and the authoritative scope line.

## Under Raft

Under Raft the leader alone serves this protocol: what it confirms is committed by a
majority, and a follower closes the connection, so give clients the address of every node.
