# Drift: dreads vs Redis

Honest, mechanically-derived gap analysis. Method: the canonical base command
set from the **Valkey** command tables (`src/commands/*.json`, 258 base
commands; the live Valkey blackbox is the project's yardstick) diffed against
dreads' dispatch tables (`LC_ALL=C` set-diff of case labels), plus a hand-audit
of semantic differences in commands we *do* implement. Regenerate whenever the
dispatch grows.

**Status: 243 of 257 base commands implemented; 14 missing.** Every missing
command is an architectural exclusion (cluster / legacy replication wire /
sentinel) or an internal debug command — dreads otherwise implements the entire
base data + admin surface. Module families (RedisJSON, RediSearch, Bloom,
TimeSeries — bundled in the Redis 8 image) are out of scope entirely.

## Missing commands

| Family | Missing | Why |
|---|---|---|
| **cluster (2)** | clusterscan asking | No slot migration, so there is never an ASK. The rest is there with `--cluster-nodes`: `CLUSTER SLOTS/SHARDS/NODES/INFO/MYID/KEYSLOT`, `MOVED`, `CROSSSLOT` (test/d/checks/cluster.d) |
| **replication (6)** | replicaof slaveof failover psync sync replconf | Replication is the Raft roadmap (`vendor/raft`), not the legacy wire protocol |
| **hll debug (2)** | pfdebug pfselftest | Internal debug commands |
| **sentinel (1)** | sentinel | Sentinel HA is out of scope (Raft handles failover) |

Implemented since the previous count (was listed missing): the **hash-field TTL**
family (`HEXPIRE`/`HPEXPIRE`/`HTTL`/`HPERSIST`/`HGETEX`/`HSETEX`/… —
`hashexpire.tcl` 230/0) and **serialization** (`DUMP`/`RESTORE`/`MIGRATE`,
interop-verified against Valkey 9.1).

AUTH and the full ACL command set (`ACL SETUSER|GETUSER|…`) ARE implemented and
enforced — see the AUTH + ACL entry below.

## Semantic drift in implemented commands

These exist but do not match Redis exactly:

- **SET**: full option set implemented (`EX/PX/EXAT/PXAT/NX/XX/KEEPTTL/GET`).
- **SPOP** takes any member, each with the same chance, and is in the AOF as the
  `SREM` of what it took. With raft the log has the `SPOP` itself: the time of its
  entry says which members go, the same on all nodes.
- **SCAN family**: as in Redis, what is there from the start of a scan to its end
  comes, whatever else is written or deleted meanwhile, and may come twice.
- **MULTI**: `EXEC` is one record in the log. Blocking commands inside it make one attempt, as in Redis.
- **Streams**: what a group has pending, and when its consumers were last seen,
  is in the AOF rewrite, the raft snapshot and `DUMP`; after a restart from the
  AOF, what was read since the last rewrite counts its idle time from the restart.
  `MAXLEN ~` and `MINID ~` trim exactly (there are no nodes to round to), so `LIMIT`
  drops up to that many entries instead of whole nodes. `XACKDEL`/`XDELEX` answer
  as Valkey 9.2 where Redis 8 differs: `XDELEX ... ACKED` of an id that never was
  is -1, and an option after the ids is a syntax error.
- **Expiration**: a key past its time is never seen, and goes when it is next
  asked for. Those nobody asks for go by themselves only with
  `active-expire sweep` (a walk through the tables, a little at a time) or
  `active-expire yes` (that, and an index by deadline: within 0.2 s, for more work
  per write); off by default, where Redis always looks for them. Every removal is
  a `DEL` in the AOF, and in raft an entry of the log.
- **Lua**: system Lua 5.4, not Redis's patched 5.1. **Sandboxed**: only
  base/string/table/math are loaded (no io/os/package/debug),
  `dofile`/`loadfile`/`load`/`print` pruned, `_G` protected against global
  creation/reads of undefined globals, `math.random` reseeded per invocation
  from a distinct seed (effects replication removes the need for a deterministic
  RNG, matching Redis 7+; an in-script `math.randomseed` still overrides it), and
  resource limits enforced —
  `lua-time-limit` (instruction-count hook, default 5000ms) and
  `lua-memory-limit` (allocator cap, default unlimited), both settable at
  runtime via CONFIG SET. Scripts also get a **throwaway `_ENV` per run**
  (globals they create die with the execution — fresh-interpreter isolation
  at shared-state cost) and the state is recycled past 32MB of heap.
  `cjson`, `cmsgpack`, `bit` and `struct` are ours, with the answers of Redis' (`test/d/checks/script_answers.d`
  has 300 of them, of Redis 8).
  Redis marks `_G` and the library tables read-only at the Lua VM level; our build of Lua 5.4 has a patch
  that does the same (`vendor/lua`), and two more: 10/2 is written `5`, not `5.0`, and a fraction given where
  a whole number is due is cut, as in 5.1. Integers are of 64 bits, so `tostring(1700000000123456)` has all its
  digits (Redis: `1.7000000001235e+15`), and `5 % 0` is an error. `cmsgpack` packs a self-referential table to a
  fixed depth (16) as Redis does, but the byte order of the packed map depends on Lua's
  hash iteration and 5.4 differs from 5.1 (semantics/unpack identical; only the
  hex dump differs). Deep-table reply conversion reserves Lua stack via
  `lua_checkstack` and caps at "reached lua stack limit" rather than overflowing.
  `redis.sha1hex`, `bit`, `redis.log` (accepted, dropped), `redis.setresp`,
  `redis.set_repl`, `redis.breakpoint` (false: no debugger), and what 5.2 to 5.4 dropped (`unpack`,
  `table.getn`, `table.foreach`, `math.pow`, `loadstring` of text…).
  Redis **Functions** (FUNCTION LOAD/DELETE/FLUSH/LIST/STATS/DUMP/RESTORE/KILL, FCALL/FCALL_RO)
  are implemented. **Threading model diverges on
  purpose**: scripts run on a dedicated Lua thread (one, off the event loop),
  every `redis.call` round-trips to the main thread (the single keyspace
  writer). Scripts are **atomic** as in Redis: from its first `redis.call` on a
  shard until it ends, a script holds that shard and other clients' commands
  there wait. What diverges is a LONG script: commands on held keys wait for it
  (never `-BUSY`), while `PING`, `INFO`, `SCRIPT KILL` and a few others keep
  answering, as do the shards it did not touch and a script that only computes.
  With `--shards` a script takes each shard at its first call there, so scripts
  are serializable; whole-keyspace commands inside one (`DBSIZE`, `KEYS`...)
  are not a snapshot across shards. The hold covers databases 0-15: a skin
  configured onto one of those is not held. **SCRIPT KILL works** (a shared flag the worker's instruction hook
  polls, like the time limit), but the BUSY-state tests are N/A since there
  is no BUSY state.
  **Replication model: EFFECTS** (like Redis 7+, where it is also the only
  mode): the EVAL itself never enters the raft/AOF log — each write the
  script performs via redis.call is logged as itself, in its propagation
  form (SETEX → `SET k v PXAT`, SPOP → SREM, XADD * → resolved id). Under
  raft the bridge PROPOSES each inner write, so the leader's state only
  changes through the log; standalone, a server-installed sink appends each
  effect to the AOF. Random-reply commands need no write guard — replicas
  replay what happened. A script that fails halfway keeps its earlier
  writes in the log, exactly like it keeps them in the dataset (dreads does
  not wrap script effects in MULTI/EXEC, same as its unwrapped EXEC).
  `redis.replicate_commands()` answers **true**. The clock is frozen for
  the whole EVAL (in-script `TIME` is deterministic; relative TTLs resolve
  like their logged effects).
- **COMMAND**: `COMMAND`, `INFO`, `LIST`, `GETKEYS` and `GETKEYSANDFLAGS` come from our own
  tables (ACL, arity, forms). `COMMAND DOCS` is an empty map: we do not have the texts.
- **Scripts in cluster mode**: a script goes by the keys it declares; one that touches an
  undeclared key of another node runs on the local keyspace instead of failing.
- **Protocol**: RESP2 **and RESP3** (branch `resp3-oracle`). `HELLO 2`/`HELLO 3`
  negotiate per-connection (`Conn.resp3`); `HELLO 3` replies as a map. RESP3
  types implemented: null (`_`), boolean (`#`), double (`,`), big number (`(`),
  verbatim (`=`), map (`%`), set (`~`), push (`>`). Pub/sub (subscribe
  confirmations + message/pmessage/smessage) framed as Push under RESP3.
  Divergent replies routed through the proto-aware oracle: HGETALL/CONFIG GET
  (map), SMEMBERS/SINTER/SDIFF/SUNION (set), ZSCORE/ZINCRBY (double),
  INFO/LOLWUT (verbatim), all nils (`_`). RESP2 clients are byte-unchanged.
  Still to migrate: WITHSCORES array-of-pairs restructuring (ZRANGE family),
  XPENDING/XINFO maps.
- **AUTH + ACL**: implemented and enforced, selectors included: at top level, when queued by `MULTI` and again at
  `EXEC`, inside scripts, and at every pass of a command that waits. Passwords are Argon2id (libsodium) hashed off
  the event loop; SHA-256 hex accepted for interop. Changes are in the AOF and the raft log. Not there: `aclfile`
  (`ACL SAVE`/`LOAD`).
- **`CLIENT NO-EVICT`** and **`NO-TOUCH`** are shown in `CLIENT LIST` and have no effect: clients are not evicted, and
  what such a client reads counts as used.
- **`SLOWLOG`** times a command where it runs. Of one that another shard served for the client's own, the
  address and the name of the client are empty. `SET`, and commands that never take long (`GET`, `INCR`…),
  are timed only when `slowlog-log-slower-than` is below 1000. `COMMANDLOG` has the type `slow`; its other two are empty.
  A blocking command (`BLPOP`…) is not recorded; one with the wrong number of arguments is.
- **`MONITOR`**: with several shards the lines of one client are in order, those of two on different shards may be
  a little apart (the times in them are right). Lines are written before the command runs.
  Who monitors may still give other commands (Redis refuses those that touch keys).
- **`CONFIG REWRITE`** writes what `CONFIG SET` changed since the start; options of the command line stay there. `port`,
  `bind`, `tls-*`, `dir` and `appendfilename` are for the start only (Redis changes them while it runs), and
  `CONFIG GET` has the options that dreads has, not all of Redis'.
- **`client-output-buffer-limit`** looks at what others send to a client: messages, invalidations, `MONITOR`. Replies to
  a subscriber's own commands do not count: it is not served further while 1 MB of them waits. To a client that is
  not subscribed replies are written as they are made; one longer than the hard limit of `normal` ends the connection.
- **`CONFIG SET requirepass`** changes the user `default` on every shard and in the log, so it outlives a
  restart (Redis forgets it without CONFIG REWRITE). The option given at the start comes before the log;
  with raft, change it on every node too.
- **Keyspace notifications**: `notify-keyspace-events` flags (K/E/g/$/l/s/h/z/x/
  e/t/m/n/d/A) and the `__keyspace@<db>__` / `__keyevent@<db>__` channels work —
  the channel names carry the **actual database index** the command touched (the
  dispatch shapes them; the active-expire and eviction cycles set the swept db).
  Every write command of the data types fires what Redis 8 fires (`test/d/checks/key_events.d` lists them,
  command by command), and `del` when a container empties or a STORE has nothing to store. As in Valkey, a key or
  field given a deadline that is already past fires `expired`/`hexpired`, where Redis says `del`/`hdel`. Vector sets
  fire `vadd`, `vrem` and `vsetattr`, Redis nothing. Still NOT covered: `keymiss`/`m`.
  Events fire on the standalone path (not the Raft apply path),
  and `CONFIG SET notify-keyspace-events` is wired for standalone runtime changes.
- **maxmemory/LRU**: accounting via jemalloc `stats.allocated` (Linux only —
  inert elsewhere); approximate: `maxmemory-samples` (5) keys are looked at per
  eviction, without a pool of candidates; LRU, LFU (`lfu-log-factor`,
  `lfu-decay-time`), `volatile-ttl` and random. Scripts honour the
  deny-oom contract: over the limit, a legacy (no-shebang) script's write
  commands fail with `OOM command not allowed`, a `#!lua`-shebang script without
  `allow-oom` is refused outright, and `allow-oom`/`no-writes`/read-only runs
  proceed. The script-side check is read-only (it does not run the eviction
  cycle, which is main-thread-only), so a script write is not retried after
  eviction the way a direct client write is.
- **MEMORY USAGE** is a rough structural estimate, not allocator-exact.
- **INFO** takes the sections asked for and has the fields a monitor reads. Not
  there: the time commands took (`usec` is 0), `Latencystats`, `Keysizes`,
  `Modules`; `avg_ttl` is 0. With several shards a command that asks all of them
  is counted once for each. `SAVE`/
  `BGSAVE`/`LASTSAVE` are fsync-backed (no RDB files); `CONFIG SET appendonly yes`
  puts the files of an earlier log aside as `<file>.before`; `BGREWRITEAOF` is
  written by a child process, one per shard, and at once if the log is in the old format.
  It starts by itself as in Redis (`auto-aof-rewrite-percentage`, `auto-aof-rewrite-min-size`: the
  latter for the files of all shards together), one shard at a time.
- **Memory model**: small hashes/sets/zsets use dreads' own contiguous
  listpack/intset-style encodings and spill to the full structures past the
  configured thresholds. The encodings are Redis-shaped for `OBJECT ENCODING`,
  but the in-memory layout is dreads-specific.

## Raft replication (phase 1 — implemented, verified live)

`vendor/raft` + `dreads/replicator.d` replace the legacy replication wire with
a consensus-replicated log. Opt-in via `raft-node-id`/`raft-peers`/`raft-port`;
standalone dreads (no config) instantiates none of it and the write path is
byte-identical. Verified on a live 3-node cluster: leader election,
replication of writes to followers, deterministic apply (EXPIRE resolves to
the same absolute TTL on every replica via the injectable determinism clock),
and leader-failover with committed data surviving. The log entry is
`[u64 clock][raw RESP command]`; the leader logs without executing (Raft only
mutates state on commit) and every replica applies with the injected clock.

What says which server this is among others is read strictly: with a `raft-*` option, a
port, `shards` or `cluster-nodes` that is wrong, or a port that another program has, dreads
says so and does not start. (Redis stops at any directive it does not know; others are
ignored here, with a message.) The same `raft-peers` can be given to every node: each
leaves itself out. In `cluster-nodes` a node is the entry with its port; if every machine
uses the same one, that with an address of the machine, or `cluster-announce-ip`.

Optional **wire authentication** (`raft-secret <passphrase>`, default off) signs
every raft frame with a keyed BLAKE2b-128 MAC (libsodium) and drops any frame
that fails — closing, at the transport layer, the disruption a peer can cause on
an otherwise unauthenticated wire (term-poisoning, forged snapshots/configs).
The codec is injected by dreads so the `draft` library stays crypto-free. BLAKE2b
was picked over HMAC-SHA512 after a microbench (`dub run --config=raft-auth-bench`):
~5× lower fixed cost, ~3× the bandwidth, and deterministic (no per-frame nonce).
The secret must match on every node (coordinated, not a rolling change).

Optional **LZ4 wire compression** (`raft-compress yes`, default off) compresses
AppendEntries log batches and InstallSnapshot chunks — the codec is injected by
dreads so the `draft` library keeps no compression dependency of its own. A node
always decodes compressed frames (understands a compressing peer regardless), so
the flag can be rolled out one node at a time. Measured gain on realistic
group-commit batches: ~2.6–4× smaller (60–75% bandwidth saved) at >1 GB/s
compress / >3 GB/s decompress (`dub run --config=lz4-bench`). Sub-256-byte
frames (heartbeats, votes, replies, single-command batches) are sent plaintext.

**Remaining Raft / Redis-surface gaps:**

- **No ReadIndex.** Leader reads are served locally; a just-partitioned leader
  could serve slightly stale data until it steps down. Followers serve their
  local applied state (Redis async-replica read semantics).
- **`ROLE`, `HELLO` and `INFO replication`** tell of the raft group: who leads
  is `master`, the others `slave`/`replica`, `connected_slaves` those that answer
  now. The replicas are not named one by one. `WAIT` and `REPLICAOF` are as in a
  server that stands alone.
- Dynamic membership is supported (joint consensus §6): `RAFT ADDNODE
  id@host:port` / `REMOVENODE id` / `STATUS`, join-mode learner
  (`raft-join yes`). InstallSnapshot (§7) IS supported: `RAFT COMPACT` (and
  auto-compaction past a log threshold) collapses dead history into a snapshot
  and discards the log; a joining node whose needed entries were compacted
  catches up via snapshot transfer. A server that was cut off asks before it has
  an election (PreVote), so it does not depose the leader when it comes back.
  A snapshot goes in chunks. Remaining membership gap: the disruptive-
  removed-server edge is only handled by the not-in-config election guard.

## Roadmap beyond parity

Phase-2: **sharding** — slot ranges (CRC16/16384) each owned by a Raft group,
which is the single-machine shared-nothing threading model (thread-per-shard).
This is also where dynamic membership and the `CLUSTER`/`MOVED`/`ASK` command
surface land. `DUMP`/`RESTORE`/`MIGRATE`, INFO Errorstats/Commandstats, the ACL
niceties above, and the blackbox long tail remain parity work.
