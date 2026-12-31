<p align="center">
  <img src="assets/dreads-logo.jpg" alt="dreads — a fast, reliable, in-memory data store, written in DLANG" width="360">
</p>

<h1 align="center">dreads ⚡</h1>

<p align="center"><b>A fast, reliable, in-memory data store — written in D.</b></p>

<p align="center">
  <a href="https://github.com/caetanus/dreads/actions/workflows/ci.yml"><img src="https://github.com/caetanus/dreads/actions/workflows/ci.yml/badge.svg?branch=master" alt="CI — 596 tests + native Valkey parity sweep"></a>
  <a href="https://github.com/caetanus/dreads/actions/workflows/windows.yml"><img src="https://github.com/caetanus/dreads/actions/workflows/windows.yml/badge.svg?branch=master" alt="Windows build (static x64)"></a>
  <a href="https://github.com/caetanus/dreads/actions/workflows/macos.yml"><img src="https://github.com/caetanus/dreads/actions/workflows/macos.yml/badge.svg?branch=master" alt="macOS build (arm64)"></a>
  <a href="https://github.com/caetanus/dreads/actions/workflows/docker.yml"><img src="https://github.com/caetanus/dreads/actions/workflows/docker.yml/badge.svg" alt="docker publish"></a>
  <a href="https://github.com/caetanus/dreads/pkgs/container/dreads"><img src="https://img.shields.io/badge/ghcr.io-caetanus%2Fdreads-2496ED?logo=docker&logoColor=white" alt="container image"></a>
  <a href="https://github.com/caetanus/dreads/releases"><img src="https://img.shields.io/github/v/tag/caetanus/dreads?label=release&sort=semver" alt="latest release"></a>
</p>

<p align="center"><sub>The CI badge is green only when the full test suite passes — the native Valkey parity sweep (<code>source/tests/valkey_*</code>), the Lua sandbox tests, and every unit test, on each push.</sub></p>

Redis-compatible, built with D/dub, vibe-core fibers, and the `draft` Raft
package. The day-to-day build uses reggae+ninja; the runtime is built around
three commitments: zero GC in the data plane, arena memory, and one purpose —
speed. It speaks RESP2/RESP3 and tracks Redis/Valkey on the supported command
surface. Builds on Linux, macOS (Apple Silicon), and Windows — the Windows build
is standalone (**[no Raft on Windows](WINDOWS.md)**).

```
⟜ Ultra-light. 16 logical DBs on one event-loop thread.
⟜ Arena memory. Zero-GC data plane.
⟜ Raft-replicated log. Custom types. One purpose: Speed.
```

## Try it today

One command, no build — pull and run:

```sh
docker run --rm -p 6379:6379 ghcr.io/caetanus/dreads:latest
```

Then, from another shell, talk to it with any Redis client:

```sh
redis-cli -p 6379 PING           # PONG
redis-cli -p 6379 SET hello world
redis-cli -p 6379 GET hello      # "world"
```

The image is **multi-arch (amd64 + arm64)** — it runs on Apple Silicon and AWS
Graviton. Want the smaller one? Use `ghcr.io/caetanus/dreads:latest-alpine`
(lighter, slightly slower). To keep your data, mount a volume and enable the AOF:

```sh
docker run -d --name dreads -p 6379:6379 -v dreads-data:/data \
  ghcr.io/caetanus/dreads:latest 6379 --appendonly yes
```

**Swap it in for Redis in dev.** dreads speaks RESP2/RESP3 on port 6379, so your
existing clients and tooling — `redis-cli`, `ioredis`, `redis-py`, `go-redis`,
`Sidekiq`, … — talk to it **unchanged**. Just point them at the dreads port; no
code changes. The quickest migration is a one-line image swap in your Compose stack:

```diff
 services:
   cache:
-    image: redis:7
+    image: ghcr.io/caetanus/dreads:latest
     ports: ["6379:6379"]
```

For a fuller dev setup — AOF persistence plus the built-in web dashboard — a
ready-made [`docker-compose.yml`](docker-compose.yml) ships in the repo:

```sh
docker compose up -d
redis-cli -p 6379 ping        # PONG — point REDIS_URL=redis://localhost:6379 here
open http://localhost:6380    # the built-in dashboard (keys/streams/pubsub inspectors)
```

Or point your app straight at it via its usual env: `REDIS_URL=redis://localhost:6379`.
Anything dreads doesn't yet implement identically is tracked in **[DRIFT.md](DRIFT.md)** —
for day-to-day dev against the common command surface, it's a drop-in.

See **[Docker](#docker)** for the image matrix, the dashboard, and the
redis/valkey-style config interface.

## Built-in dashboard

A web dashboard lives **inside the binary** — opt-in, its own thread, hand-rolled
`@nogc` HTTP/WebSocket (no vibe-d GC to stop-the-world the data plane). It's a
developer-debug tool: live rates, key/stream/queue inspectors, a Lua playground, and
ACL admin. **Off by default, and it costs nothing when off** — no thread, no port, no
per-command work; it can even be [compiled out](DASHBOARD.md#compile-it-out).

<p align="center">
  <img src="assets/dashboard/overview.png" alt="dreads dashboard — overview" width="800">
</p>

```sh
dreads --port 6379 --dashboard yes            # http://127.0.0.1:6380
```

Tabs: **overview** (live per-command rates + memory), **console**, **keys** (inspect any
key by type), **pubsub** (channels + a batched live tail), **queues** (lists as RabbitMQ-
style queues with real in/out rates), **streams** (groups / consumers / PEL), **brokers** (what there is
in AMQP, MQTT, Kafka and SQS, and a look at the messages), **lua playground** (examples + save-by-SHA), and **admin** (an ACL *builder* — no hand-writing
rules — plus memory bump/shrink). Themeable (desert / solarized / mocha / dracula, or
upload your own — stored in the keyspace). Full guide + screenshots: **[DASHBOARD.md](DASHBOARD.md)**.

## Compatibility, stated honestly

**The goal is to be as close to 100% Redis-compatible as possible — the only
permanent exceptions are deliberate architectural divergences.** Everything a
client can observe on the wire is meant to converge on Redis/Valkey behaviour,
byte for byte; where dreads differs it is because a *design decision* makes it
differ, not because a command was left half-done. The line between "not done
yet" (a bug we will close) and "divergent by design" (an exception we own) is
tracked mechanically in **[DRIFT.md](DRIFT.md)** — that file, not this README,
is the source of truth, and we never claim 1:1 parity without citing it.

The architectural exceptions — the things that will *stay* different:

- **Single-writer per keyspace, no locks** — one event-loop thread by default,
  or **thread-per-core sharding** (`--shards N`): each shard owns its slot
  range, its 16 DBs, its allocators and its AOF file; cross-shard work is
  explicit message passing over per-pair SPSC rings (Redis Cluster slot
  semantics on ONE process — hashtags, `CROSSSLOT`, same-slot transactions).
  `--threads N` is the other way to use several cores: one keyspace that all
  threads serve, each part of it under a lock of its own (see
  [Threads](#threads-one-keyspace-n-cores)).
- **Replication is Raft consensus**, not the legacy async wire. `SYNC`/`PSYNC`/
  `REPLICAOF`/`min-replicas-*` are therefore no-ops or unsupported by design;
  durability comes from the committed log instead.
- **Scripts replicate their *effects*** (like Redis 7+): the `EVAL` never
  enters the log — each write it performs is logged as itself. Scripts also run
  on a **dedicated Lua thread** off the event loop and are **atomic**: other
  clients' commands on the shards a script uses wait for it. A long script still
  leaves the server responsive (`PING` and `SCRIPT KILL` answer, never `-BUSY`).
- **The append log is dreads' own format.** Redis parity means the
  client-visible surface; the log only owes deterministic replay + compaction.
- **Persistence is the AOF/Raft log, not RDB** — so `DUMP`/`RESTORE`/`MIGRATE`
  and an RDB file format are out of scope until a documented serialization
  lands.

Everything else — commands, replies, error strings, encodings, RESP3 framing —
is a convergence target, and the live Valkey blackbox suite is the yardstick.

## Protocol faces

RESP is one face. The same process, threads, and share-nothing fabric serve
**four more messaging protocols natively** — no bridge, no sidecar. The structural
trick is always the same: a queue or partition **is** a keyspace list, so it is
durable via the AOF and inspectable through the core, and the cross-shard hop that
routes RESP routes these too. Each face has its own guide, including an explicit
*"where it differs"* section (divergent-by-design vs. not-done-yet):

| Face | Wire | Guide |
|---|---|---|
| **AMQP 0-9-1** | RabbitMQ classic | [AMQP.md](AMQP.md) |
| **AMQP 1.0** | OASIS/ISO standard | [AMQP10.md](AMQP10.md) |
| **MQTT** | 3.1.1 + 5.0 (TCP/TLS/WS) | [MQTT.md](MQTT.md) |
| **Kafka** | Apache Kafka protocol | [KAFKA.md](KAFKA.md) |
| **Amazon SQS** | AWS SQS JSON (boto3) | [SQS.md](SQS.md) |

Each is off by default; a single `--amqp-port` / `--mqtt-port` / `--kafka-port` /
`--sqs-port` lights it up on its own listener.

### Verified against the incumbents' own test suites

"Compatible" is what every broker claims. These are the **upstream projects' own
suites** — the tests RabbitMQ, Eclipse and Confluent wrote for their own
software — run against dreads. The tests are as they wrote them; what was adapted is the
broker-management plumbing (node boot, `rabbitmqctl`, CT certs), justified
in-file; results and runner logs are versioned under **[conformance/](conformance/)**.

| Suite | Whose | Result |
|---|---|---|
| `amqp_client system_SUITE` (network group) | RabbitMQ server, Erlang | **344 / 344 pass** · re-run 2026-08-26 |
| `FunctionalTestSuite` | rabbitmq-java-client | **325 pass, 0 fail** (5 errors are `rabbitmqctl`-driven, 7 skip) |
| `blocking_adapter_test` | pika (reference AMQP client) | **82 / 82** |
| Paho v5 / v3.1.1 | Eclipse (reference MQTT client) | **27 / 27** and **10 / 10** |
| librdkafka suite | Confluent (reference Kafka client) | **150 / 166** · re-run 2026-08-26 |
| AMQP 1.0 interop matrix + rhea/java | mixed | **6 / 6**, AmqpTest 52/54 |

**The Kafka 16, stated plainly:** six are artifacts of the harness, not dreads —
five need Kafka's Java CLI (`test_kafka_topics`/`test_kafka_cmd`) which the runner
box lacks, and one sets `security.protocol=ssl` against a client built
`--disable-ssl`. The rest are real and cluster in **one place: Admin API response
encoding** (`CreateTopics` parses as NULL, `CreateAcls` v1 fails to parse) — none
of them on the produce/consume data path. That re-run also carries **zero
regressions** against `baseline-2026-08-24` (38 tests improved, none broke), which
is what a re-run is for.

Two suites are dreads' own rather than upstream: `test/d/checks/sqs_conformance.d`
(19 checks, boto3-free) and the golib-derived Kafka invariants (14). And
`test/run-conformance.sh` runs the whole battery against one dreads with every skin
bound — the five faces are verified to coexist, not just to work one at a time.

## Origin

dreads started as an experiment with a single question: **would D's fibers give
a real edge for a Redis-like server?** Redis is single-threaded and bound on
multiplexing many connections; D's lightweight fibers on a single-threaded
event loop (vibe-core) promised a fiber-per-connection model without the weight
of OS threads. The zero-GC data plane, arena memory, and the Raft log all came
from taking that first result seriously once the answer looked like *yes*.

## but is it really fast?

> *don't worry about a thing...* 🐦🐦🐦

All numbers in this section come from ONE machine, one methodology, measured
the same day (2026-08-21), server and clients pinned to disjoint physical
cores, no hyperthread siblings used:

> **Bench box:** AMD Ryzen 9 3950X (Zen 2, 16 cores / 32 threads, 4× 4-core
> CCX with 16 MB L3 each), 62 GiB DDR4, Linux 7.1.8 (Manjaro), performance
> governor, default mitigations ON. Clients: `redis-benchmark -c 25 -P 64
> -r 200000`, 4 pinned processes summed (5 for results above ~7M rps — four
> clients saturate there). dreads: LDC release, AOF off. Valkey 9.1.1:
> distro build (jemalloc), `--save '' --appendonly no --io-threads 1`.

Single-threaded head-to-head — both servers pinned to one core:

| Command | dreads | Valkey 9.1.1 | |
|---|---:|---:|---:|
| SET | **1.86M rps** | 0.83M | 2.2× |
| LPUSH | **2.11M** | 1.06M | 2.0× |
| HSET | **1.62M** | 0.81M | 2.0× |
| SADD | **1.65M** | 1.08M | 1.5× |
| GET | **1.70M** | 1.22M | 1.4× |
| INCR | **1.58M** | 1.26M | 1.3× |
| ZADD (one growing zset) | **0.42M** | 0.35M | 1.2× |

dreads leads on every command (1.2–2.2×) — the D + zero-GC + per-command
arena engine does less work per request. Unpipelined throughput is
round-trip bound on both sides; pipelined numbers show the real per-command
cost. Reproduce with the scripts referenced in
[bench/valkey-comparison.md](bench/valkey-comparison.md).

### Sharded: one process, N cores

`--shards N` runs a full thread-per-core engine: N SO_REUSEPORT routers, one
keyspace shard per thread, cross-shard commands hop over per-pair SPSC rings.
Same box and methodology as above; dumb clients (no cluster-awareness — every
client hits a random router and ~(1−1/N) of commands pay an internal hop):

| shards | SET | GET | INCR |
|---:|---:|---:|---:|
| 1 | 1.78M | 1.75M | 1.78M |
| 2 | 2.99M | — | — |
| 4 | 5.23M | — | — |
| 8 | **6.84M** | **9.81M** | **8.06M** |

Same box, same clients, same day, against **Dragonfly v1.40.1** (official
release binary, as shipped: io_uring, `--proactor_threads N`, pinned to the
same cores) — the same thread-per-core architecture:

| op@8 threads | dreads | dragonfly | |
|---|---:|---:|---:|
| SET | **6.84M** | 4.26M | 1.6× |
| GET | **9.81M** | 4.71M | 2.1× |
| INCR | **8.06M** | 4.62M | 1.7× |
| SET @1 thread | **1.78M** | 0.63M | 2.8× |

Full ladders, methodology and the measurement-gotcha notes live in
[bench/valkey-comparison.md](bench/valkey-comparison.md). Correctness under
sharding is held to the same yardstick as everything else: the live Valkey
suite battery runs green at shards=1, 4 and 8 with identical test counts.

### Threads: one keyspace, N cores

`--threads N` (or `threads N` in the file, or `DREADS_THREADS`) keeps one keyspace
in 64 parts, each under a lock of its own, and every thread serves any key. Which
one to take:

- **`--shards N`** when the clients know the shards (`DREADS SHARDS`, see
  [clients/](clients)) or there are many cores: nothing is shared, so nothing waits.
- **`--threads N`** when any client may ask for any key, up to a handful of cores
  that share a cache: no command goes from thread to thread. `MGET`, `MSET`, `DEL`,
  `UNLINK`, `EXISTS` and `TOUCH` take keys of any slot, and there is one append only
  file and one `maxmemory` for all.

Everything else is the same in both: scripts, transactions, search, the other
protocols, and raft. The two do not go together, and neither can change while the
server runs. An append only file written in one is read by the other. With raft the
writes go through one log on the main thread, so more threads speed up reads only.

### Pub/Sub: publish cost is independent of pattern count

Redis/Valkey match a published channel against pattern subscribers by walking the
*whole* pattern list and running the glob matcher on each — **O(P)** per publish.
dreads indexes patterns by their anchor (`A*` / `*B` / `A*B`) so a publish is
**O(len(channel)), independent of P** (see [PUBSUB.md](PUBSUB.md); the design is
our own). `bench/pubsub_bench.d` drives `PubSub.publish` directly:

| Pattern subscribers `P` | dreads (ns/pub) | naive glob-all (ns/pub) | speedup |
|---:|---:|---:|---:|
| 100 | 400 | 805 | 2.0× |
| 1,000 | 399 | 7,301 | 18× |
| 10,000 | 418 | 74,846 | 179× |
| 100,000 | 520 | 842,303 | **1621×** |

The header-indexed matcher stays flat (~400–520 ns/pub) as `P` grows four orders
of magnitude, while the naive scan grows linearly. Fan-out delivery to exact
subscribers is sub-linear too: 228 ns/pub at 1 subscriber, 307 ns/pub at 64.
Reproduce with `dub run --config=pubsub-bench --compiler=ldc2 --build=release`.

## How it's fast

- **Zero-GC data plane.** The RESP parser, every data structure, command
  dispatch and the AOF are `@nogc nothrow`, compiler-enforced. Memory is
  malloc/jemalloc plus a per-connection **arena** reset after each command. The
  D GC is disabled at startup and nothing in the request path allocates on it.
- **Zero-copy parsing.** Commands are parsed as slices into the connection
  buffer; incomplete input is a status, not an exception.
- **Real data structures.** Open-addressing hash tables (FNV-1a, tombstones),
  intrusive doubly-linked lists, a skiplist with per-level spans for O(log n)
  ZRANK, plus **small containers inspired by LLVM's SmallVector/SmallSet
  family**: a compact contiguous representation with linear scan that promotes
  to the full structure past a threshold, so small sets/hashes/zsets cost far
  less memory than a full dict.
- **vibe-core front-end.** Fiber per connection on a single-threaded event
  loop; fibers and connections are recycled, so steady state allocates nothing.
- **Lock-free `draft` handoff.** The main event loop and the dedicated `draft`
  Raft thread communicate through SPSC Lamport-ring queues: atomic head/tail
  on the hot path, no mutex or syscall unless one side actually parks.

## Why fibers matter

dreads is not just "single-threaded like Redis". Its front-end is
**fiber-intensive by design**: every connection, blocking wait, subscriber
writer, pause barrier, stream read, and long-lived protocol interaction can keep
a natural sequential control flow without becoming an OS thread and without
turning the server into a maze of callback state machines.

That matters most where Redis-like systems are event-heavy rather than purely
request/response:

- blocking commands (`BLPOP`, `BZPOPMIN`, `XREAD BLOCK`, `XREADGROUP BLOCK [CLAIM min-idle]`, ...)
  park a fiber and resume it when the keyspace event arrives;
- Pub/Sub subscribers get ordered async delivery without forcing the publisher
  to block on slow sockets;
- Lua runs off the event loop while the main loop continues serving ordinary
  clients;
- `CLIENT PAUSE`, migration-style buffering, timers, and Raft commit waits all
  compose as ordinary suspended execution instead of scattered continuation
  state.

The result is a shared-nothing-friendly model: one shard owns its keyspace on
one event-loop thread, fibers provide massive cooperative concurrency inside
that shard, and cross-thread work is explicit message passing. The hot data
structures stay lock-free from the shard's point of view; concurrency is paid
for only at the boundaries where another service or shard is involved.

## Features

- **Thread-per-core sharding** (`--shards N`): Redis Cluster slot semantics in
  one process — O(1) key routing, `{hashtags}`, CROSSSLOT enforcement,
  keyless broadcasts (KEYS/DBSIZE/FLUSH*/SCAN with a composite cursor),
  blocking commands parked on the key owner, cross-shard pub/sub and keyspace
  notifications, aggregated INFO/stats, same-slot atomic MULTI/EXEC, and
  **per-shard AOF** with automatic re-sharding replay when `N` changes.
- **243 of Valkey's 257 base commands** — see [DRIFT.md](DRIFT.md) for the
  honest gap list and every semantic difference (the 14 missing are all cluster /
  legacy-replication / sentinel / debug — architectural exclusions). All data
  types including **streams** with consumer groups; **GEO** (geohash-scored zsets,
  Redis-exact outputs); **bitmaps** with `BITFIELD`; **HyperLogLog**;
  **per-field hash TTL** (`HEXPIRE` family); **DUMP/RESTORE/MIGRATE**;
  TTL/expiration with the full `SET` option set (including Valkey's
  `SET ... IFEQ|IFNE|IFDEQ|IFDNE`, `DELEX`, `DIGEST` and `DELIFEQ` compare-and-set) and opt-in active expiry;
  from Redis 8.2 `KEEPREF`, `DELREF` and `ACKED` of `XADD` and `XTRIM`; from Redis 8.6 `HOTKEYS` (which keys take the most time and traffic, over all shards) and `XADD ... IDMP`/`IDMPAUTO` with `XCFGSET` and `XIDMPRECORD` (a message sent again is not
  added again, also after a restart or on a new leader); from Redis 8.8 and 8.10 `MAXCOUNT` and `MAXSIZE` of `XREAD`/`XREADGROUP` (at most so many
  entries, or bytes, in a whole reply; of a group the bytes are counted as in RESP2), `INCREX` (a bounded increment with a TTL: a rate limiter in one command),
  `LMOVEM`/`BLMOVEM`, `XNACK` (a consumer gives messages back at once), `SUNIONCARD`, `SDIFFCARD` and `AGGREGATE COUNT`; the
  `SCAN` family;
  `SORT`, `LCS`, `OBJECT ENCODING`; **16 logical databases** (`SELECT`,
  `SWAPDB`, `MOVE`, per-connection keyspace); transactions
  (`MULTI`/`EXEC`/`WATCH`); **blocking commands** (`BLPOP`, `BLMOVE`,
  `BZPOPMIN`, `BLMPOP`, `XREAD BLOCK`, ...) on fiber wakeups; `MONITOR`;
  `maxmemory` with sampled LRU, LFU, TTL or random eviction (jemalloc-exact accounting);
  redis.conf-style config with live `CONFIG GET/SET`; and Redis's exact error
  strings (`WRONGTYPE`, arity, `NOSCRIPT`, `BUSYGROUP`, ...), audited against
  Valkey source.
- **RESP2 and RESP3.** `HELLO 2`/`HELLO 3` negotiate per connection; the RESP3
  types (null, boolean, double, big number, verbatim, map, set, push) are
  emitted through a proto-aware reply oracle, and pub/sub confirmations/messages
  are framed as Push under RESP3. RESP2 clients are byte-unchanged.
- **Pub/Sub**: `SUBSCRIBE`/`PSUBSCRIBE` (glob) / `PUBLISH`/`PUBSUB`, shard
  pub/sub, subscribe-mode command gating (a RESP3 subscriber may run any command;
  a RESP2 one is limited to the pub/sub verbs + `PING`/`QUIT`/`RESET`/`HELLO`),
  and **keyspace notifications** (`__keyspace@<db>__` / `__keyevent@<db>__` — the
  channel carries the actual database index the command touched, not a fixed 0).
- **Client-side caching (`CLIENT TRACKING`)**: server-assisted invalidation over
  a connection registry of `Weak` handles (a cross-fiber delivery `lock()`s the
  target, so it can't dangle). Default and **`BCAST`** modes (per-prefix message
  grouping), `REDIRECT` to another connection, `OPTIN`/`OPTOUT` + `CLIENT
  CACHING`, `NOLOOP`, and `TRACKINGINFO`/`GETREDIR`. Invalidations are framed by
  the target's protocol (a RESP3 client gets an `invalidate` **push**, a RESP2
  redirection target a `message __redis__:invalidate`), spooled per command and
  flushed at the command boundary so a client's own-key push trails its reply;
  key expiry and eviction invalidate too, and a dead redirection target yields a
  `tracking-redir-broken` push. Works across shards and under raft (on every node):
  the shard that owns a key knows who read it and tells them. `tracking.tcl` passes
  37 tests with 1 and with 4 shards (not: rax-memory accounting, a `lazyfree` field of
  `INFO`).
  At most `tracking-table-max-keys` keys are remembered (a million by default, 0 for no
  limit): past that, one is forgotten at random and its readers are told.
- **Connection introspection & admin (`CLIENT`)**: `CLIENT INFO`/`LIST` emit the
  full Valkey field set (`age`/`idle`, `tot-net-in`/`tot-net-out`/`tot-cmds`,
  `lib-name`/`lib-ver`, `redir`, `resp`, `cmd=container|subcommand`, …), with one
  shared filter engine for `CLIENT LIST` and `CLIENT KILL` — `id`, `type`, `addr`,
  `laddr`, `ip`, `user`, `name`, `flags`, `capa`, `lib-name`/`lib-ver`, `db`,
  `maxage`/`idle`/`skipme`, and every `not-*` negation, with Valkey-exact error
  messages. Plus `CLIENT SETINFO`, `CAPA`, `REPLY ON|OFF|SKIP`, `READONLY`/
  `READWRITE`, `INFO connected_clients`, `sdscatrepr`-escaped `MONITOR` output, and
  a `PUBSUB NUMPAT` that counts *unique* patterns. `introspection.tcl` passes 59/61
  (the 2 skips: `redis.call` sub-command counting — cross-thread — and RDB
  `bgsave`, which dreads has no fork for). The per-command cost stays off the hot
  path: byte/command counters live in the serve loop, and the container-command
  test is deferred to `CLIENT INFO` (verified SET/GET-neutral by A/B benchmark).
- **AUTH + ACL**: real authentication and a full ACL engine. `AUTH`/`HELLO
  AUTH`, `ACL SETUSER|DELUSER|GETUSER|LIST|USERS|CAT|WHOAMI|GENPASS` with
  Valkey-format rule output. Passwords are **Argon2id** (libsodium, OWASP
  memory-hard) hashed on a worker thread so the KDF never stalls the loop; a
  bare SHA-256 hex is accepted for `aclfile`/`#hash` interop. Enforcement
  covers **commands** (single-bitset test), **keys** (`~pattern`, `%R`/`%W`,
  via generated key-specs incl. numkeys/keyword commands), **channels**
  (`&pattern`, glob/literal), and **per-subcommand** rules (`+client|id`) —
  applied at the top level, at MULTI queue time, and *inside scripts* (each
  `redis.call` re-checks the caller, so `+eval` can't smuggle a denied
  operation). Zero cost when ACL is unused (a single global gate) and for the
  unrestricted default user. ACL mutations replicate + persist through the
  AOF/Raft log in a canonical, already-hashed, idempotent form.
- **Lua scripting** — system Lua 5.4 with a malloc-backed allocator (its GC
  never touches the D GC), running on a **dedicated thread** off the event loop:
  - `EVAL`/`EVALSHA`(`_RO`), `SCRIPT LOAD|EXISTS|FLUSH|SHOW`, and Redis
    **Functions** (`FUNCTION LOAD|...`, `FCALL`/`FCALL_RO`);
  - `redis.call`/`pcall`, `cjson`, `cmsgpack`, `bit`, `redis.sha1hex`,
    `redis.setresp`, `redis.set_repl`, a Lua 5.1 compat layer, and RESP3
    replies inside scripts;
  - a real sandbox — curated libraries, `_G` protected against global
    creation/undefined reads, throwaway `_ENV` per run, `lua-time-limit` and
    `lua-memory-limit` (with working `SCRIPT KILL`);
  - the `#!lua flags=...` shebang (`no-writes`, `allow-oom`, ...), the deny-oom
    contract enforced inside scripts, `SELECT` inside a script, a frozen
    per-EVAL clock, and **effects replication** (each `redis.call` write reaches
    the log in its propagation form).
- **Persistence (AOF) + Raft**: `--appendonly[=path]` logs writes as RESP,
  `fflush` per batch, `fsync` every second (`appendfsync always`: before each answer),
  replay on boot. Time/randomness are
  logged **resolved** — `EXPIRE`→absolute `PEXPIREAT`, `XADD *`→generated ID,
  `SPOP`→`SREM` — so replay is deterministic. That same log is the substrate for
  **Raft replication** (`vendor/raft`): leader election, log replication,
  deterministic apply, failover, dynamic membership (joint consensus) and
  `InstallSnapshot` compaction, all verified on a live cluster.
  `--raft-node-id 1 --raft-port 7001 --raft-peers "2@host2:7001,3@host3:7001" --raft-secret …` on each node;
  without `--raft-secret` whoever reaches that port can write (see [ACCESS.md](ACCESS.md)).
  Nodes may have different numbers of shards, but not one with 1 beside others with more: alone it takes
  commands with keys of any slot (`RENAME`, `SINTERSTORE`...), which the others cannot follow.

**Clients that know the shards.** With `--shard-port-base PORT`, shard *i* also listens on `PORT + i`, and a
client that asks (`DREADS SHARDS`) learns where each one is and saves the hop. [clients/](clients) has such
clients for Python, Go, Rust, Ruby and PHP. Each is the library that the language already has for Redis, under
another import, and works with any Redis too. Where the shards are reached by another address than the one that a
client came by, say which: `--shard-announce-ip ADDRESS`.

## Build & run

Requirements: a D compiler (LDC recommended for release), dub, a C toolchain +
`curl` (the build fetches the upstream Lua 5.4.8 tarball, applies dreads' own
read-only-sandbox patch, and links it statically — see `vendor/lua/build.sh`; this
step needs network), and on Linux jemalloc (linked automatically).

Requirements also include libsodium (Argon2id password hashing for AUTH/ACL),
linked automatically via the `libsodiumd` dependency.

```sh
dub build -b release --compiler=ldc2
./bin/dreads                       # port 6379
./bin/dreads 6390 --appendonly     # custom port + AOF persistence
redis-cli -p 6390 PING
```

Each instance takes a per-port `flock` on `$XDG_RUNTIME_DIR/dreadlock-<port>.lck`
(override with `--lockfile=<path>`) and refuses to start if a live instance
already holds that port — `SO_REUSEPORT` is kept for instant restarts but can no
longer silently co-bind and split traffic.

**Who gets in.** `--requirepass SECRET` asks everyone for a password, and `--bind 127.0.0.1` listens on those
addresses only (every port that has no option of its own for it, those of the other protocols included). Users,
passwords and rights are the same for all protocols: [ACCESS.md](ACCESS.md). An option
about access that dreads does not have (`aclfile`, `user`, `rename-command`) stops it from starting, instead of
leaving it more open than it was meant to be.

**For unit tests**, a real server instead of an imitation: `--port 0 --unixsocket PATH --exit-with-stdin yes` opens
no TCP port, and ends when whoever holds its standard input does, however that ends. The [clients](clients) do it
in one line.

Day-to-day builds go through [reggae](https://github.com/atilaneves/reggae)
(faster incremental builds):

```sh
reggae -b ninja && ninja
```

### Docker

Two images are published to GHCR on each release, like Redis/Valkey ship a Debian
and an Alpine variant. Both are **multi-arch (amd64 + arm64)** — the arm64 image
runs on Apple Silicon and AWS Graviton:

| tag | base | size | notes |
| --- | --- | --- | --- |
| `ghcr.io/caetanus/dreads:latest` (and `:X.Y.Z`) | distroless (glibc) | ~29 MB | the default — **faster** (glibc + jemalloc); includes a busybox shell for `docker exec … sh` |
| `ghcr.io/caetanus/dreads:X.Y.Z-alpine` | Alpine (musl) | ~16 MB | **lighter but slower** — ~6–14 % behind on GET/SET (musl's allocator/string ops), still ahead of `valkey:*-alpine` |

**Rule of thumb: glibc for speed, Alpine for size.** Both are smaller than
`valkey:9.1.0-alpine` (45 MB) and `redis:7-alpine` (39 MB).

```sh
docker run -d --name dreads -p 6379:6379 ghcr.io/caetanus/dreads:latest
redis-cli -p 6379 PING

# persist the AOF by mounting a volume and enabling it
docker run -d --name dreads -p 6379:6379 -v dreads-data:/data \
  ghcr.io/caetanus/dreads:latest 6379 --appendonly yes
```

**Config — three redis/valkey-style layers, later overrides earlier:** the baked
`/etc/dreads/dreads.conf` (mount your own over it), `DREADS_<DIRECTIVE>=value` env
(kubernetes-native — underscores become dashes, e.g. `DREADS_MAXMEMORY=256mb` →
`--maxmemory 256mb`), and plain `--<directive> value` args. Both images run the same
[`docker/docker-entrypoint.sh`](docker/docker-entrypoint.sh); see
[`docker/dreads.conf`](docker/dreads.conf).

**Dashboard in a container.** The built-in web dashboard is opt-in and binds
`127.0.0.1` by default, so to reach it through a port mapping bind it off localhost
and set a password:

```sh
docker run -d --name dreads -p 6379:6379 -p 6380:6380 \
  -e DREADS_DASHBOARD=yes -e DREADS_DASHBOARD_BIND=0.0.0.0 \
  -e DREADS_DASHBOARD_PASSWORD=changeme \
  ghcr.io/caetanus/dreads:latest
# then open http://localhost:6380
```

A full dev stack (AOF persistence + dashboard) is in
[`docker-compose.yml`](docker-compose.yml) — `docker compose up -d`.

Build locally with `docker build -t dreads .` (glibc) or
`docker build -f Dockerfile.alpine -t dreads:alpine .` (musl).

## Tests

```sh
dub test
```

Unit tests via [unit-threaded](https://github.com/atilaneves/unit-threaded)
with [fluent-asserts](https://github.com/gedaiu/fluent-asserts), including a
storage-recovery suite that replays the AOF into a fresh keyspace and requires
byte-identical replies, crash-recovery verified live with `kill -9`, and Raft
verified on a live multi-node cluster. Compatibility is measured against a live
Valkey server with the upstream **blackbox** suite (`blackbox/sweep.sh`); every
suite failure fixed gets its own internal unit test, and the by-design skips are
catalogued in `blackbox/valkey-sync.skip`.

For the messaging faces there is a second battery:

```sh
test/run-conformance.sh          # build + unit + every skin suite
test/run-conformance.sh --quick  # skip build and unit, checks only
```

The checks ([test/d](test/d)) run side by side against one dreads with RESP, AMQP,
MQTT, Kafka and SQS all bound, each in a database of its own — so coexistence is
proven, not assumed. With `--redis` the replies are also compared with those of a stock
Redis 8 (docker image `redis:8`). The heavyweight upstream suites (RabbitMQ's
Erlang and Java suites, librdkafka) are driven separately from
[conformance/](conformance/), which also holds their dated results and logs.

## Architecture

```
source/dreads/
  mem.d        ByteBuffer (malloc) + Arena (region allocator)   @nogc
  resp.d       RESP2/RESP3 zero-copy parser + encoder           @nogc
  respvariant  RValue tree + lazy, zero-alloc reply oracle      @nogc
  dict.d       open-addressing Dict!V + StrVal tagged union     @nogc
  smallset.d   LLVM-inspired small containers (array → dict/skip) @nogc
  list.d       doubly-linked list, inline payload               @nogc
  zset.d       skiplist with spans + score dict                 @nogc
  stream.d     stream entries, binary-searched ranges           @nogc
  obj.d        RObj tagged union + typed Keyspace (TTL-aware)   @nogc
  commands.d   dispatch, 229 commands, deterministic propagation @nogc
  acl.d        ACL model, rule parsing, command/key/channel checks @nogc
  authpw.d     Argon2id password hashing (libsodium), off-loop
  det.d        the single injectable "now" (frozen per command)  @nogc
  notify.d     keyspace notifications (deferred publish)
  pubsub.d     channel/pattern registry, sink-based delivery
  scripting.d  Lua bridge on a dedicated thread; Functions; sandbox
  config.d     redis.conf parsing + live CONFIG GET/SET
  cluster.d    command flags / CLUSTER surface
  aof.d        append-only log: write, fsync policy, replay
  raftq.d      SPSC Lamport-ring CrossQueue for event-loop <-> draft thread
  replicator.d Raft integration (CrossQueue handoff, apply loop)
  server.d     vibe-core TCP front-end (fiber per connection)
vendor/raft/   `draft` Raft consensus package (git submodule)
vendor/emplace/ non-GC containers + RAII smart pointers (submodule)
```

## Roadmap

Sharding landed — `--shards N` is thread-per-core share-nothing today, with
Redis Cluster slot semantics (hashtags, `CROSSSLOT`, same-slot transactions) on
one process, and Raft per shard. What is still open:

- **Kafka Admin API response encoding** — `CreateTopics` returns a result
  librdkafka parses as NULL and `CreateAcls` v1 fails to parse, the residual
  cluster in that suite (see `conformance/kafka-librdkafka/result-2026-08-26.txt`).
  Nothing on the produce/consume path.
- **Automated crash-consistency** — `kill -9` at each apply/log/fsync/ack point,
  asserting no acknowledged write is ever lost. Verified by hand today; it needs
  to be continuous, and it is the weakest link in the durability story.
- **Closing the blackbox tail** — error-stats telemetry (`INFO Errorstats`/
  `Commandstats`), the remaining ACL niceties (subcommand-arg validation,
  `ACL CAT <category>` command listing, subscriber-kill on channel revoke), and
  the remaining semantic drift listed in [DRIFT.md](DRIFT.md).
- **Value serialization** — a documented `DUMP`/`RESTORE`/`MIGRATE` format.

## License

[Business Source License 1.1](LICENSE) © Marcelo Aires Caetano.

- **Additional Use Grant** — production use is allowed, *except* offering dreads
  to third parties on a hosted or embedded basis as a competitive offering (a
  paid product or service that significantly overlaps with the capabilities of
  the paid version). A product that is not a competitive offering when it first
  ships does not become one later just because dreads releases a new version.
- **Change Date** — 2030-08-22. On that date each version converts to its
  **Change License: Apache License, Version 2.0**.

The full parameters and the exact terms are in [LICENSE](LICENSE); this summary
is for orientation only. Third-party components are listed in
[THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
