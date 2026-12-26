# Vector sets

dreads speaks the **Redis 8 vector set** commands natively — `VADD`, `VSIM` and
the rest — so the clients that already talk to Redis 8 vector sets (redis-py,
Jedis, go-redis, the CLI) talk to dreads unchanged.

> A vector set is a **native keyspace type** (`TYPE` answers `vectorset`), not a
> module: it lives in the same sharded core as strings and hashes, is persisted
> by the same AOF, replicated by the same Raft log, and is placed on a shard by
> its key slot like any other key.

The implementation is **in-house and clean-room**: the semantics come from the
public redis.io command docs and the HNSW paper (Malkov & Yashunin, 2016); the
reply shapes, option ranges and error texts were pinned by comparing against a
stock `redis:8` **on the wire** (black box). No Redis source was read.

> Stated honestly. This page tells you what works and where it differs from
> Redis 8. **When in doubt, the tests are the source of truth** —
> `test/d/checks/vector_conformance.d` (53 checks, the same 53/53 a stock
> redis:8 passes) and `test/d/checks/vfilter_diff.d` (the FILTER language,
> diffed against redis:8).

## Enabling it

Nothing to enable: the commands are always there, on the RESP port, at any
`--shards` count, with or without `appendonly` and Raft.

```python
import redis
r = redis.Redis(port=6379)
r.execute_command("VADD", "docs", "VALUES", 3, 0.1, 0.9, 0.2, "doc:1",
                  "SETATTR", '{"lang": "pt", "year": 2024}')
r.execute_command("VSIM", "docs", "VALUES", 3, 0.1, 0.8, 0.3,
                  "COUNT", 5, "WITHSCORES", "FILTER", '.lang == "pt" and .year > 2020')
```

## What is supported

**All 13 Redis 8 commands:** `VADD`, `VSIM`, `VREM`, `VCARD`, `VDIM`, `VEMB`
(incl. `RAW`), `VINFO`, `VLINKS` (incl. `WITHSCORES`), `VRANDMEMBER`, `VRANGE`,
`VISMEMBER`, `VSETATTR`, `VGETATTR` — RESP2 and RESP3 reply shapes as Redis
sends them (booleans, maps and doubles in RESP3).

- **Search** is an HNSW graph (`M`, build `EF`, search `EF`, `EPSILON`,
  `COUNT`, `WITHSCORES`, `WITHATTRIBS`); `TRUTH` forces the exact linear scan.
  Similarity is cosine; the score is `(1 + cos) / 2` in `[0, 1]`, as in Redis.
- **Quantization** per set: `Q8` (default, int8 scaled by the vector's largest
  component), `NOQUANT` (float32), `BIN` (one sign bit per dimension) — plus
  dreads' `F16` (below).
- **`REDUCE dim`** — random projection to a smaller dimension, the matrix kept
  with the set (it survives `RENAME`, AOF rewrite, Raft snapshots and `DUMP`).
- **Filtered search** — `FILTER '<expression>'` over the JSON attributes
  (`SETATTR` / `VSETATTR`), with `FILTER-EF`. The expression language matches
  redis:8 exactly, including its corners (see *Filter expressions*).
- **Removal is exact**: `VREM` unlinks the element from the graph at once and
  returns its memory — no tombstones. The last `VREM` deletes the key.
- **`VRANGE`** iterates in byte order with exclusive / inclusive bounds; a
  stable set pages in `O(log n + M)` per call.
- **Keyspace integration:** `DEL`/`UNLINK` (large sets are freed off the event
  loop with `lazyfree-lazy-server-del`), `RENAME`, `EXPIRE`/TTL, `MULTI`/`EXEC`,
  `SCAN TYPE vectorset`, `MEMORY USAGE`, `OBJECT ENCODING`, `DUMP`/`RESTORE`,
  `COPY`, ACL key patterns, keyspace notifications.

## Performance

`bench/vector/vecbench.py`, 100k vectors × 384 dims (clustered, normalized), one
client, the same box, release build; recall@10 against the exact top-10:

| variant | recall dreads / redis | QPS dreads / redis | build s | memory MB |
|---|---|---|---|---|
| Q8 (default) | 0.927 / 0.927 | **4928** / 2400 | **21.9** / 27.5 | **70** / 112 |
| NOQUANT | 1.000 / 1.000 | **4402** / 2148 | **27.6** / 37.1 | **180** / 222 |
| BIN | 0.096 / 0.094 | **6788** / 2630 | **15.7** / 18.2 | **39** / 80 |
| F16 (dreads) | 0.995 / — | 4725 / — | 28.6 / — | 108 / — |

Filtered (`FILTER`, attribute selectivity 10% / 1%), same recall as redis:8:

| variant | QPS 10% dreads / redis | QPS 1% dreads / redis |
|---|---|---|
| Q8 | **960** / 526 | **741** / 428 |
| NOQUANT | **781** / 470 | **592** / 377 |
| BIN | **1239** / 470 | **741** / 387 |

At **1M vectors × 384** (same bench, 500 queries):

| variant | recall dreads / redis | QPS dreads / redis | build s | memory MB |
|---|---|---|---|---|
| Q8 (default) | 0.833 / 0.833 | **1647** / 885 | **623** / 718 | **669** / 1119 |
| NOQUANT | 0.871 / 0.886 | **1640** / 682 | **634** / 1013 | **1768** / 2218 |
| F16 (dreads) | 0.869 / — | 1678 / — | 658 / — | 1035 / — |

| variant | QPS 10% dreads / redis (recall) | QPS 1% dreads / redis (recall) |
|---|---|---|
| Q8 | **483** / 243 (0.929 / 0.922) | **362** / 211 (0.952 / 0.948) |
| NOQUANT | **422** / 194 (0.993 / 0.988) | **307** / 170 (0.989 / 0.991) |

Stated honestly: at 1M the unfiltered NOQUANT recall is a little **below**
redis:8 (0.871 vs 0.886) at the default EF — pass a larger `EF` to `VSIM` to
trade QPS for recall. During the dreads half of this run, unrelated compile jobs
ran on other cores of the same box (another CCX); that can only have slowed
dreads, not helped it.

How: neighbour lists are `u32` ids (half the memory of pointers), vector rows
live in a segmented array that never copies on growth, the dot products are
AVX2 FMA (and F16C for `F16`), and neighbour rows are prefetched during the walk.

## `F16` — a dreads extension

`VADD key ... element F16` stores IEEE half precision (2 bytes per dimension):
near-`NOQUANT` recall at roughly half its memory (table above). `VINFO` and
`VEMB RAW` report the quantization as `f16`. **Not a Redis option** — a Redis
client sends it like any other token, but a set created with it only exists on
dreads, and a future Redis could define an `F16` option differently.

## Filter expressions

`.field` (top-level only), numbers, `"strings"` / `'strings'`, `null`, scalar
arrays `[...]`; `+ - * / % **`, `== != < > <= >=`, `in`, `and or not` (also
`&& || !`), parentheses. Followed exactly as redis:8 answers on the wire, which
is not always what the docs suggest:

- an element **without attributes never matches**; attributes that are not
  valid JSON still evaluate a constant expression, but any field access fails;
- every field the expression names must exist (and not be an object) — a
  missing one makes the whole expression false, **with no short-circuit**
  (`.n or .missing` is false);
- there are **no `true` / `false` literals**; JSON booleans read as `1` / `0`;
- `-` is only part of a numeric literal (`-.n` is a syntax error), an exponent
  takes no sign (`25e-1` is an error), and `not` applies once (`!!x` is an error);
- precedence: `or` < `and` < comparisons and `in` (one level, left to right, so
  `5 > 3 > 1` is false) < `+ -` < `* / %` < `**` (right to left) < `not`;
- `==` compares two strings as bytes, otherwise numerically; arrays count as
  `0` (so `[1,2] == [2,1]` holds); a string is a number only if it is entirely
  numeric (`"5abc"` is `0`); `null` equals only `null`;
- `a in b`: membership when `b` is an array, substring when both are strings;
- in attribute JSON only `\n \t \r` are control escapes — `A` reads as
  `u0041`; in an expression a backslash only keeps the quote from closing;
- `FILTER-EF` bounds the candidates **expanded** (default `COUNT × 100`);
  `FILTER-EF 0` is an error (the docs call it "unlimited"; redis:8 refuses it).

## Persistence, replication, sharding

- **AOF**: the commands themselves are logged. The rewrite does not re-run
  `VADD` (re-quantizing would not reproduce the same bytes): it stores each
  element's exact row and the **HNSW graph itself** through internal commands
  (`DREADS.VINIT2` / `DREADS.VNODE` / `DREADS.VGRAPH`), so a restart rebuilds
  the identical set. AOFs written by older builds (`DREADS.VINIT` /
  `DREADS.VADDRAW`) still load.
- **Raft**: every replica re-executes `VADD`/`VREM`, and the graph is built
  deterministically (levels derived from the element, ties broken by id), so
  replicas are **byte-identical** — rows, links, attributes and `VSIM` answers —
  including a follower that catches up from a snapshot
  (`test/d/checks/vector_raft_determinism.d`). Replicas must run the same binary.
- **Sharding**: one key lives on one shard; a set is never split. Use hashtags
  (`{t}a`, `{t}b`) for multi-key commands such as `RENAME`/`COPY`.

## Where it differs from Redis 8

### Divergent by design — these will stay

- **`DUMP` payloads do not cross servers.** Redis stores a vector set as an opaque
  module type; dreads uses its own RDB type. `RESTORE` of a dreads `DUMP` works
  on dreads only, and vice versa. (A crafted payload can only ever produce the
  internal restore commands, and the graph it carries is fully validated —
  anything inconsistent is rebuilt, never trusted.)
- **`COPY` works** on a vector set; redis:8 refuses it.
- **`CAS` and `NOTHREAD` are accepted and do nothing**: searches and inserts run
  on the key's shard thread; parallelism comes from different keys on different
  shards, not from threads inside one set.
- **`vset-uid`** in `VINFO` is a per-process creation counter (informational).
- **Where the docs and the wire disagree, dreads follows the wire**: `NOQUANT
  BIN` together is accepted and the last one wins; `FILTER-EF 0` is an error.

### Not done yet

- **`FT.*` (the Query Engine) is in progress** — see [FT-PLAN.md](FT-PLAN.md)
  and the next section. TAG / NUMERIC / VECTOR fields over hashes work today;
  TEXT (full-text), JSON documents, GEO and `FT.AGGREGATE` are the next
  increments.
- **Cosine only** for vector sets — like Redis vector sets. (Search `VECTOR`
  fields have L2 / IP / COSINE, see below.)
- A single very large set is searched by one thread (its shard).

## Search `VECTOR` fields (`FT.CREATE` / `FT.SEARCH … KNN`)

The other Redis vector API — the one RedisVL, LangChain and LlamaIndex use — is
the Query Engine: a `VECTOR` field in an `FT.CREATE` schema over hashes, queried
with `KNN` / `VECTOR_RANGE`. dreads implements it on the same in-house HNSW as
the vector sets (same graph code, compiled per metric so the vector-set path
carries no extra test).

```python
import numpy as np, redis
r = redis.Redis(port=6379)
r.execute_command("FT.CREATE", "docs", "PREFIX", 1, "doc:", "SCHEMA",
                  "lang", "TAG", "year", "NUMERIC", "SORTABLE",
                  "emb", "VECTOR", "HNSW", 6, "TYPE", "FLOAT32", "DIM", 384,
                  "DISTANCE_METRIC", "COSINE")
r.hset("doc:1", mapping={"lang": "pt", "year": 2024,
                         "emb": np.random.rand(384).astype(np.float32).tobytes()})
q = np.random.rand(384).astype(np.float32).tobytes()
r.execute_command("FT.SEARCH", "docs", "(@lang:{pt} @year:[2020 +inf])=>[KNN 5 @emb $q AS d]",
                  "PARAMS", 2, "q", q, "SORTBY", "d", "RETURN", 2, "d", "year", "DIALECT", 2)
```

What works:

- `FLAT` and `HNSW` (`M`, `EF_CONSTRUCTION`, `EF_RUNTIME`, `EPSILON`,
  `INITIAL_CAP`, `BLOCK_SIZE`), every `TYPE` (`FLOAT32`, `FLOAT64`, `FLOAT16`,
  `BFLOAT16`, `INT8`, `UINT8`), `DISTANCE_METRIC` `L2` / `IP` / `COSINE`,
  `INDEXMISSING`.
- `KNN k @field $blob` with `$param` k, `EF_RUNTIME`, `HYBRID_POLICY`
  (`ADHOC_BF` / `BATCHES`), `BATCH_SIZE`, `AS name`, and the attribute form
  `=>{$YIELD_DISTANCE_AS: …; $EF_RUNTIME: …}`; the pre-filter is `*`, one
  expression or a parenthesized group (as on the wire).
- `@field:[VECTOR_RANGE r $blob]` anywhere in a query (AND / OR / NOT), with
  `$YIELD_DISTANCE_AS` and `$EPSILON`.
- The reply as redis:8 gives it: the distance field (`__<field>_score` by
  default) first, `%.12g`; results in **indexing order** unless `SORTBY` (in
  every dialect — not nearest first); `WITHSCORES` answers `0`; RESP2 and RESP3;
  `FT.INFO` attributes and per-field vector statistics; every error text.
- A wrong-size vector keeps the document out (`SEARCH_VECTOR_BLOB_SIZE_MISMATCH`
  in `FT.INFO`), as in redis:8.
- Sharded: each shard indexes its own keys; a KNN asks every shard for its k
  nearest and the router keeps the global k — no hashtag needed.

**Distances are redis:8's to the printed digit**, per type: float types in
float
arithmetic over the stored rows (COSINE rows normalized the way redis:8 does
it — the norm in double, the division in float, then rounded to the type), FLOAT64
entirely in double, INT8 / UINT8 over the integers. The one exception is the
summation order: redis:8 sums with SIMD lanes chosen by the CPU it runs on
(AVX2 vs AVX-512 give different last digits on redis:8 itself); dreads sums in
order, the same on every machine (what raft replicas need). Below ~8 dimensions
the digits agree exactly; above, the last printed digits may differ (~1e-7
relative).

Where it differs from redis:8, on purpose:

- **VECTOR_RANGE is exact.** redis:8 answers it on an HNSW index approximately
  (it can miss documents inside the radius); dreads scans, so its answer is a
  superset of redis:8's, and always the true one.
- **Hybrid KNN is never worse.** A selective pre-filter is scanned exactly (the
  true k nearest of the filter); a wide one walks the graph filtered. Measured
  costs pick the side (`knnEval`).
- `SVS-VAMANA` is refused ("not supported yet") — it is a later increment.

Tests: `test/d/checks/ft_vec_diff.d` diffs 2412 replies against redis:8 —
every type × metric × algorithm, KNN / range / hybrid / yields / SORTBY /
paging, RESP2 and RESP3, the error texts, and the maintenance of a live index —
**0 differences at `--shards 1` and `--shards 4`**.
`test/d/checks/ft_vec_persist.d` checks AOF restart / rewrite and raft (replicas,
snapshot install, cluster restart) with a vector index.

### Performance (`bench/vector/ftbench.py`)

100k vectors × 384 (vecbench's clustered dataset), COSINE, HNSW defaults
(M 16, EF_CONSTRUCTION 200), k = 10, one client, sequential queries, release
build, dreads `--shards 1` on one core; recall@10 against the exact top-10:

| query | recall dreads / redis | QPS dreads / redis |
|---|---|---|
| KNN, EF_RUNTIME 10 | 0.759 / 0.746 | **4296** / 2008 |
| KNN, EF_RUNTIME 100 | 1.000 / 0.999 | **2504** / 2197 |
| tag filter 10% + KNN, EF 10 | 0.997 / 0.997 | **2772** / 925 |
| tag filter 10% + KNN, EF 100 | 1.000 / 0.998 | 699 / **970** |
| tag filter 1% + KNN, EF 10 | 1.000 / 1.000 | **4537** / 2403 |
| tag filter 1% + KNN, EF 100 | 1.000 / 1.000 | **3203** / 2371 |

Stated honestly:

- **Build is slower.** Loading the 100k documents takes 33.7 s on dreads
  (one client, one shard) against 6.8 s on redis:8, which inserts into its HNSW
  on background worker threads. dreads parallelizes by shard instead: with
  `--shards 4` and 16 loading clients it takes 17.4 s. Closing this gap is F8.
- **Memory**: 490 MB (one shard) / 438 MB (four) against 409 MB.
- With `--shards 4`, each shard searches its own graph with the same EF, so
  the same EF_RUNTIME 10 gives recall **0.973** at the same QPS (4213).
- The 10% filter at EF 100 is the one case below redis:8: the filtered graph
  walk there costs more than redis:8's batches.

## See also

- [VECTOR-PLAN.md](VECTOR-PLAN.md) — design notes, increments, decisions.
- `source/dreads/vectorset.d` (container + HNSW), `vectorsetops.d` (commands),
  `vfilter.d` (FILTER).
- [SHARDING.md](SHARDING.md) — how a key is placed on a shard.
