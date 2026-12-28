# What of Valkey's test suite our unit tests cover

dreads has no code of Valkey. Its tests are another matter: what a client may expect of a server that speaks
this protocol is written down best in Valkey's `tests/unit/**/*.tcl`. The scenarios and the answers expected
there are written anew in D here, and run in `dub test` against our own dispatch, with no server
(`ks.run("CMD", args...)`). Where we differed, we changed the server and not the test. The licence (BSD 3-Clause)
and the notice are in [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).

What takes a server (framing, several clients, pushes, replication, limits of the configuration) is run as it
is, by Valkey's own runner against a live dreads.

## In our unit tests
- [x] `type/incr` → `valkey_incr_tests.d` (4 tests: int paths, errors, INCRBYFLOAT ±)
- [x] `type/string` → `valkey_string_tests.d` (5 tests: set/get/mget/getset, mset/msetnx, extended SET NX/XX/GET, append/strlen/setrange/getrange, LCS)
- [x] `bitfield` → `valkey_bitfield_tests.d` (4 tests: set/get, #idx, overflow wrap/sat, RO)
- [x] `keyspace` → `valkey_keyspace_tests.d` (4 tests: del/exists/dbsize, rename edges, copy same-db, type)
- [x] `type/list` → `valkey_list_tests.d` (4 tests: push/range/index/lset/pushx, pop+count, insert/rem/trim, move/lpos)
- [x] `type/set` → `valkey_set_tests.d` (3 tests: add/card/ismember/rem, pop/move, inter/union/diff + STORE + intercard) [sorted-compare helper]
- [x] `type/zset` → `valkey_zset_tests.d` (3 tests: add/score/rank/count, incr/rem/pop, ranges by-index/score/lex)
- [x] `type/hash` → `valkey_hash_tests.d` (3 tests: set/get/del/setnx/mget, getall/keys/vals, hincrby/hincrbyfloat)
- [x] `expire` → `valkey_expire_tests.d` (4 tests: ttl/persist, setex/errors, past-deletes, NX/XX/GT/LT options)
- [x] `sort` → `valkey_sort_tests.d` (2 tests: numeric/alpha/limit/desc/nosort, BY weight+hash / GET / STORE)
- [x] `scan` → `valkey_scan_tests.d` (2 tests: SCAN match/type/count, HSCAN/SSCAN/ZSCAN + NOVALUES) [cursor-loop helper]
- [x] `geo` → `valkey_geo_tests.d` (2 tests: add/hash/dist, geosearch byradius/frommember)
- [x] `hyperloglog` → `valkey_hll_tests.d` (1 test: pfadd/pfcount/pfmerge) — FOUND+FIXED: PFADD empty-key creation returns 1
- [x] `type/stream` → `valkey_stream_tests.d` (2 tests: add/len/range/revrange, del/trim)
- [x] `dump` → `valkey_dump_tests.d` (1 test: DUMP/RESTORE round-trip str/list/hash/zset, BUSYKEY, REPLACE)
- [x] `type/stream-cgroups` → `valkey_stream_cgroups_tests.d` (1 test: group/read/ack/pending/consumers)

## Pending — UT-portable (pure command logic)
type/string, type/list(+list-2,list-3), type/hash, type/set, type/zset,
type/stream(+cgroups), keyspace, scan, sort, expire, hashexpire, bitops, dump,
geo, hyperloglog, multi (MULTI/EXEC/DISCARD/WATCH logic), pubsub (channel bookkeeping)

## Blackbox-only (server / protocol / multi-client / replication / config)
protocol, networking, obuf-limits, querybuf, replybufsize, io-threads, tls, mptcp,
oom-score-adj, client-eviction, maxmemory, memefficiency, pause, wait, tracking
(invalidation push over wire), introspection(-2) (CLIENT KILL/bgsave, access-time),
info(-command), latency-monitor, slowlog, commandlog, shutdown, quit, auth, acl,
acl-v2, functions, scripting (mostly), aofrw, limits, violations, lazyfree

Notes: many "pending" files also have server-only sub-cases (DEBUG RELOAD, refcount,
wait_for_condition, deferring clients) — those specific cases go to blackbox; the
rest port to UT. The blackbox sweep (blackbox/sweep.sh) already validates the whole
files against a live dreads with Valkey as oracle.

## Not UT-portable (need per-connection state) → blackbox sweep only
- `multi` (MULTI/EXEC/DISCARD/WATCH — the queue is per-connection)
- `pubsub` / `pubsubshard` (SUBSCRIBE tracks per-connection channels; sweep 35/0)
The in-process `ks.run()` harness dispatches single commands against a Keyspace with
no Conn, so transaction/subscription state can't be exercised — those stay in the
blackbox sweep where a real server + client drive them.
