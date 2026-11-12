#!/usr/bin/env python3
# Differential test of the Query Engine's VECTOR fields (F1) against a stock
# redis:8 (the wire oracle, black box): FT.CREATE ... VECTOR (FLAT / HNSW, every
# TYPE and metric), KNN (k, $params, AS, EF_RUNTIME, HYBRID_POLICY, yields),
# VECTOR_RANGE (+ $YIELD_DISTANCE_AS / $EPSILON), the reply shapes in RESP2 and
# RESP3, and the error texts. Distances must match TO THE PRINTED DIGIT.
#
#   ft_vec_diff.py <redis_port> <dreads_port> [-v]
#
# Datasets are small (<= 64 documents per index) so the HNSW answers are exact on
# both sides: two different HNSW graphs agree only where the search is exhaustive.
import os
import struct
import sys
import random

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ft_diff import Raw, plain, norm_search, norm_set  # noqa: E402

VERBOSE = "-v" in sys.argv

rnd = random.Random(7)
DIM = 4


def pack(t, v):
    if t == "FLOAT32":
        return struct.pack("<%df" % len(v), *v)
    if t == "FLOAT64":
        return struct.pack("<%dd" % len(v), *v)
    if t == "FLOAT16":
        return struct.pack("<%de" % len(v), *v)
    if t == "BFLOAT16":
        return b"".join(struct.pack("<f", x)[2:] for x in v)
    if t == "INT8":
        return struct.pack("<%db" % len(v), *[int(x) for x in v])
    if t == "UINT8":
        return struct.pack("<%dB" % len(v), *[int(x) for x in v])
    raise ValueError(t)


def vec(t):
    if t in ("INT8",):
        return [rnd.randint(-100, 100) for _ in range(DIM)]
    if t in ("UINT8",):
        return [rnd.randint(0, 200) for _ in range(DIM)]
    # few distinct values: exercises ties (same distance, different docs)
    return [rnd.choice([-1.0, -0.5, 0.0, 0.25, 0.5, 1.0, 2.0]) + rnd.choice([0, 0.125])
            for _ in range(DIM)]


TYPES = ["FLOAT32", "FLOAT64", "FLOAT16", "BFLOAT16", "INT8", "UINT8"]
METRICS = ["L2", "IP", "COSINE"]
INDEXES = []  # (name, prefix, field type, metric, algo)
for ti, t in enumerate(TYPES):
    for mi, m in enumerate(METRICS):
        for algo in ("FLAT", "HNSW"):
            if t not in ("FLOAT32", "FLOAT16") and algo == "FLAT" and m != "L2":
                continue  # keep the matrix small: FLAT covers the scan path
            INDEXES.append(("vx%d%d%s" % (ti, mi, algo[0]), "vd%d:" % ti, t, m, algo))

DOCS = {}  # key -> hash
for ti, t in enumerate(TYPES):
    for i in range(40):
        k = "vd%d:%02d" % (ti, i)
        h = {"tag": rnd.choice(["a", "b", "c"]), "n": str(rnd.randint(0, 9))}
        if i % 13 != 5:  # a few documents without a vector
            h["v"] = pack(t, vec(t))
        DOCS[k] = h
    DOCS["vd%d:bad" % ti] = {"tag": "a", "v": b"xyz"}  # wrong blob size: excluded


def qvec(t):
    return pack(t, vec(t))


def create_args(name, prefix, t, m, algo, extra=()):
    a = ["TYPE", t, "DIM", DIM, "DISTANCE_METRIC", m] + list(extra)
    return [name, "PREFIX", 1, prefix, "SCHEMA", "tag", "TAG", "n", "NUMERIC", "SORTABLE",
            "v", "VECTOR", algo, len(a)] + a


Q = []  # FT.SEARCH args


def q(*a):
    Q.append(list(a))


for name, prefix, t, m, algo in INDEXES:
    for rep in range(2):
        b = qvec(t)
        P = ["PARAMS", 2, "q", b]
        for d in (2, 3, 4):
            D = ["DIALECT", d]
            q(name, "*=>[KNN 5 @v $q]", *P, *D)
            q(name, "*=>[KNN 5 @v $q]", *P, "RETURN", 1, "__v_score", *D)
        q(name, "*=>[KNN 7 @v $q AS dist]", *P, "SORTBY", "dist", "RETURN", 2, "dist", "n",
          "DIALECT", 2)
        q(name, "*=>[KNN 7 @v $q AS dist]", *P, "SORTBY", "dist", "DESC", "RETURN", 1, "dist",
          "DIALECT", 2)
        q(name, "@tag:{a}=>[KNN 4 @v $q]", *P, "SORTBY", "__v_score", "RETURN", 2, "__v_score",
          "tag", "DIALECT", 2)
        q(name, "@n:[2 6]=>[KNN 6 @v $q]=>{$YIELD_DISTANCE_AS: d}", *P, "SORTBY", "d",
          "RETURN", 1, "d", "DIALECT", 2)
        q(name, "(@tag:{a|b} @n:[0 5])=>[KNN 3 @v $q]", *P, "NOCONTENT", "DIALECT", 3)
        # RedisVL's shape: a doubly parenthesized filter with an exclusive bound
        q(name, "((@tag:{b} @n:[-inf (6]))=>[KNN 5 @v $q AS vector_distance]", *P, "RETURN", 2,
          "n", "vector_distance", "SORTBY", "vector_distance", "ASC", "DIALECT", 2, "LIMIT", 0, 5)
        q(name, "@tag:{c}=>[KNN 3 @v $q HYBRID_POLICY ADHOC_BF]", *P, "NOCONTENT", "DIALECT", 3)
        q(name, "*=>[KNN 50 @v $q]", *P, "NOCONTENT", "LIMIT", 0, 100, "DIALECT", 2)
        q(name, "*=>[KNN 5 @v $q EF_RUNTIME 100]", *P, "SORTBY", "n", "DIALECT", 2)
        q(name, "*=>[KNN 5 @v $q]", *P, "WITHSCORES", "NOCONTENT", "DIALECT", 2)
    b = qvec(t)
    P = ["PARAMS", 2, "q", b]
    # radius: the same order of magnitude as the distances of the type
    rad = {"L2": {"INT8": 20000, "UINT8": 20000}.get(t, 4), "IP": 0.5, "COSINE": 0.3}[m]
    if m == "IP" and t in ("INT8", "UINT8"):
        rad = 1
    q(name, "@v:[VECTOR_RANGE %s $q]" % rad, *P, "NOCONTENT", "LIMIT", 0, 100, "DIALECT", 2)
    q(name, "@v:[VECTOR_RANGE %s $q]=>{$YIELD_DISTANCE_AS: d}" % rad, *P, "SORTBY", "d",
      "RETURN", 1, "d", "LIMIT", 0, 100, "DIALECT", 2)
    q(name, "@v:[VECTOR_RANGE %s $q] @tag:{a}" % rad, *P, "NOCONTENT", "LIMIT", 0, 100,
      "DIALECT", 2)
    q(name, "@v:[VECTOR_RANGE $r $q]=>{$EPSILON: 0.5; $YIELD_DISTANCE_AS: d}", "PARAMS", 4,
      "q", b, "r", rad, "SORTBY", "d", "RETURN", 1, "d", "LIMIT", 0, 100, "DIALECT", 2)

# grammar / errors (index vx00F: FLOAT32 L2 FLAT; vx00H: FLOAT32 L2 HNSW)
b32 = pack("FLOAT32", [1, 0.5, 0, 0.25])
P = ["PARAMS", 4, "q", b32, "k", 3, "DIALECT", 2, "NOCONTENT"]
for qs in ["*=>[KNN 2 @v $q]", "*=>[KNN $k @v $q]", "*=>[ KNN 2 @v $q ]", "*=>[knn 2 @v $q]",
           "* => [KNN 2 @v $q]", "*=>[KNN 2 @v $q AS d EF_RUNTIME 5]",
           "*=>[KNN 2 @v $q EF_RUNTIME 5 AS d]", "*=>[KNN 2 @v $q HYBRID_POLICY ADHOC_BF]",
           "*=>[KNN 2 @v $q BATCH_SIZE 10]", "*=>[KNN 2 @v $q EPSILON 0.1]", "*=>[KNN 0 @v $q]",
           "*=>[KNN -1 @v $q]", "*=>[KNN x @v $q]", "*=>[KNN 1.5 @v $q]", "*=>[KNN 2 @x $q]",
           "*=>[KNN 2 @tag $q]", "*=>[KNN 2 @v $z]", "*=>[KNN 2 @v $k]", "*=>[KNN 2 @v]",
           "*=>[KNN 2 @v $q", "*=>[KNN 2 @v $q] @tag:{a}", "*=>[KNN 2 @v $q] foo",
           "@tag:{a} @n:[0 3]=>[KNN 2 @v $q]", "@tag:{a} | @tag:{b}=>[KNN 2 @v $q]",
           "-@tag:{a}=>[KNN 2 @v $q]", "*=>[KNN 2 @v $q AS d]=>{$YIELD_DISTANCE_AS: dd}",
           "@tag:{a}=>[KNN 2 @v $q HYBRID_POLICY FOO]",
           "@tag:{a}=>[KNN 2 @v $q HYBRID_POLICY ADHOC_BF BATCH_SIZE 3]",
           "@tag:{a}=>[KNN 2 @v $q HYBRID_POLICY BATCHES BATCH_SIZE 3]",
           "@tag:{a}=>[KNN 2 @v $q BATCH_SIZE 0]", "@tag:{a}=>[KNN 2 @v $q EF_RUNTIME x]",
           "*=>[KNN 2 @v $q EF_RUNTIME]", "*=>[KNN 2 @v $q EF_RUNTIME 0]", "*=>[KNN 2 @v $q FOO 1]",
           "*=>[KNN 2 @v $q]=>{$FOO: 1}", "*=>[KNN 2 @v $q]=>{$yield_distance_as: tag}",
           "*=>[KNN 2 @v $q]=>{$EF_RUNTIME: 30}", "*=>[KNN 2 @v $q]=>{$HYBRID_POLICY: ADHOC_BF}",
           "*=>[KNN 2 @v $q AS]", "*=>[KNN 2 @v $q AS n]", "*=>[KNN 2 @v $q AS __v_score]",
           "*=>[KNN 2 @v $q]=>{$EPSILON: 0.1}", "@v:[VECTOR_RANGE 2 $q]", "@v:[VECTOR_RANGE $k $q]",
           "@v:[vector_range 2 $q]", "@v:[VECTOR_RANGE 2 $q] | @tag:{a}", "-@v:[VECTOR_RANGE 2 $q]",
           "@v:[VECTOR_RANGE 2 $q]=>[KNN 1 @v $q]", "@v:[VECTOR_RANGE -1 $q]",
           "@v:[VECTOR_RANGE x $q]", "@tag:[VECTOR_RANGE 2 $q]", "@v:[VECTOR_RANGE 2 $q]=>{$EPSILON: 0}",
           "@v:[VECTOR_RANGE 2 $q]=>{$EF_RUNTIME: 3}", "@v:[VECTOR_RANGE 2 $q]=>{$FOO: 3}",
           "@v:[VECTOR_RANGE 2 $q] => {$YIELD_DISTANCE_AS:d}",
           "@v:[VECTOR_RANGE 2 $q]=>{$YIELD_DISTANCE_AS: n}", "@v:[VECTOR_RANGE 2 $z]",
           "@v:[VECTOR_RANGE 2 $q", "@v:[1 2]", "@v:{a}"]:
    for ix in ("vx00F", "vx00H"):
        q(ix, qs, *P)
q("vx00H", "*=>[KNN 2 @v $q]", "PARAMS", 2, "q", b"abc", "DIALECT", 2)
q("vx00H", "*=>[KNN 2 @v $q]", "PARAMS", 2, "q", b32, "DIALECT", 1)
q("vx00H", "@v:[VECTOR_RANGE 2 $q]", "PARAMS", 2, "q", b32, "DIALECT", 1)
q("vx00H", "*=>[KNN 3 @v $q AS d]", "PARAMS", 2, "q", b32, "SORTBY", "d", "WITHSORTKEYS",
  "RETURN", 1, "d", "DIALECT", 2)
q("vx00H", "*=>[KNN 3 @v $q]", "PARAMS", 2, "q", b32, "RETURN", 1, "v", "DIALECT", 2)
q("vx00H", "*=>[KNN 3 @v $q]", "PARAMS", 2, "q", b32, "RETURN", 3, "n", "__v_score", "AS",
  "DIALECT", 2)
q("vx00H", "*=>[KNN 3 @v $q]", "PARAMS", 2, "q", b32, "RETURN", 3, "n", "__v_score", "AS", "x",
  "DIALECT", 2)
q("vx00H", "*", "SORTBY", "v", "NOCONTENT", "LIMIT", 0, 100)
q("vx00H", "*", "SORTBY", "__v_score")
q("vx00H", "@v:[VECTOR_RANGE 3 $q]=>{$YIELD_DISTANCE_AS: a} @v:[VECTOR_RANGE 1 $q]=>{$YIELD_DISTANCE_AS: b}",
  "PARAMS", 2, "q", b32, "LIMIT", 0, 100, "DIALECT", 2)

CREATE_ERRS = []


def ce(*extra, algo="HNSW", count=None):
    a = list(extra)
    CREATE_ERRS.append(["vxe", "SCHEMA", "v", "VECTOR", algo, len(a) if count is None else count]
                       + a)


ce()
ce(count=6)
ce("TYPE", "FLOAT32", "DIM", 2, count=5)
ce("TYPE", "FLOAT32", "DIM", 2)
ce("TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "XX")
ce("TYPE", "FOO", "DIM", 2, "DISTANCE_METRIC", "L2")
ce("TYPE", "FLOAT32", "DIM", 0, "DISTANCE_METRIC", "L2")
ce("TYPE", "FLOAT32", "DIM", "x", "DISTANCE_METRIC", "L2")
ce("TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2", algo="FOO")
ce("TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2", "M", 0)
ce("TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2", "M", "x")
ce("TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2", "FOO", 1)
ce("TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2", "M", 8, "EF_CONSTRUCTION", 100,
   "EF_RUNTIME", 20, "EPSILON", 0.5)
ce("TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2", "INITIAL_CAP", 100, "BLOCK_SIZE", 50,
   algo="FLAT")
ce("TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2", "M", 8, algo="FLAT")
ce("TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2", "INITIAL_CAP", 100)
ce("TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2", "BLOCK_SIZE", 100)
ce("type", "float32", "dim", 2, "distance_metric", "cosine")
ce("TYPE", "FLOAT32", "DISTANCE_METRIC", "L2")
ce("DIM", 2, "DISTANCE_METRIC", "L2")
ce("DISTANCE_METRIC", "L2")
ce("TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2", "EF_RUNTIME", 0)
ce("TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2", "EF_CONSTRUCTION", 0)
ce("TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2", "EPSILON", 0)
ce("TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2", "EPSILON", "x")
ce("TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2", "INITIAL_CAP", -1)
ce("TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2", "BLOCK_SIZE", 0, algo="FLAT")
for x in (["SORTABLE"], ["INDEXMISSING"], ["NOINDEX"], ["DIM", 3], ["INDEXEMPTY"]):
    CREATE_ERRS.append(["vxe", "SCHEMA", "v", "VECTOR", "HNSW", 6, "TYPE", "FLOAT32", "DIM", 2,
                        "DISTANCE_METRIC", "L2"] + x)
CREATE_ERRS.append(["vxe", "SCHEMA", "v", "VECTOR"])
CREATE_ERRS.append(["vxe", "SCHEMA", "v", "VECTOR", "HNSW"])
CREATE_ERRS.append(["vxe", "SCHEMA", "v", "VECTOR", "HNSW", "x"])

# num_records is left out: redis:8 keeps stale records of updated documents
# until its GC runs (like ft_diff.py)
INFO_KEYS = ["index_name", "index_options", "index_definition", "attributes", "num_docs",
             "hash_indexing_failures", "num_terms", "indexing", "percent_indexed",
             "Index Errors", "field statistics"]


def settled_info(c, ix):
    """FT.INFO once the background scan of a fresh index is done (redis:8
    indexes asynchronously; dreads builds synchronously)."""
    import time
    for _ in range(200):
        v = c.cmd("FT.INFO", ix)
        if v[0] == "-":
            return v
        d = dict(norm_info(v))
        if d.get("indexing") in ("(':', 0)",) and "1" in d.get("percent_indexed", ""):
            return v
        time.sleep(0.02)
    return v


def strip_mem(v):
    """field statistics minus the byte counts (each engine's own layout)."""
    t, x = v
    if t == "*" and x is not None:
        out = []
        i = 0
        while i < len(x):
            if (i + 1 < len(x) and x[i][0] in "+$" and plain(x[i]) in ("memory", "marked_deleted")):
                i += 2
                continue
            out.append(strip_mem(x[i]))
            i += 1
        return (t, out)
    if t == "%":
        return (t, [(a, strip_mem(b)) for a, b in x if plain(a) not in ("memory", "marked_deleted")])
    return v


def norm_info(v):
    t, x = v
    if t == "-":
        return v
    if t == "*":
        pairs = [(plain(x[i]), x[i + 1]) for i in range(0, len(x), 2)]
    else:
        pairs = [(plain(a), b) for a, b in x]
    return [(k, repr(strip_mem(b))) for k, b in pairs if k in INFO_KEYS]


def hnsw_range(args):
    return str(args[0]).endswith("H") and "VECTOR_RANGE" in str(args[1]).upper()


def no_last_key(info):
    """Which failure is the LAST one of a scan depends on the iteration order
    (and, sharded, on which shard finished last): mask its text and key."""
    import re
    out = []
    for k, v in info:
        v = re.sub(r"last indexing error key'\), \('\$', b'[^']*'", "KEY", v)
        v = re.sub(r"last indexing error'\), \('\+', '[^']*'", "ERR", v)
        out.append((k, v))
    return out


def range_ok(args, r, d):
    """redis:8's HNSW VECTOR_RANGE may miss documents inside the radius; the
    exact scan may not: dreads ⊇ redis (⊆ under a negation)."""
    if r[0] != d[0]:
        return False
    neg = str(args[1]).lstrip().startswith("-")
    if r[0] == "search":
        a, b = set(r[2]), set(d[2])
        return (a >= b) if neg else (a <= b)
    if r[0] == "search-page":
        return r[2] == d[2]
    return False


def superset(r, d):
    """redis:8 answers VECTOR_RANGE on HNSW approximately (it may miss documents
    inside the radius); dreads scans exactly. Accept dreads ⊇ redis with the
    same rendering of every common document (RESP2 replies)."""
    if r[0] != "*" or d[0] != "*":
        return False
    def docs(v):
        x = v[1]
        per = 2 if len(x) > 1 and len(x) > 2 and x[2][0] == "*" else 1
        return {repr(x[i]): repr(x[i + 1]) if per == 2 else None for i in range(1, len(x), per)}
    a, b = docs(r), docs(d)
    return all(k in b and b[k] == v for k, v in a.items())


def untie(v, sk):
    """Under SORTBY, redis:8 orders a vector query's TIES arbitrarily (not by
    indexing order as plain queries do): sort runs of equal sort keys (the
    first field of each document) by key, so only the key sequence counts."""
    t, x = v
    if t == "*" and x and len(x) >= 3 and x[2][0] == "*":
        docs = [(x[i], x[i + 1]) for i in range(1, len(x), 2)]
        def key(dv):
            f = dv[1][1] or []
            for i in range(0, len(f) - 1, 2):
                if plain(f[i]) == sk:
                    return repr(f[i + 1])
            return ""
        out, i = [], 0
        while i < len(docs):
            j = i
            while j < len(docs) and key(docs[j]) == key(docs[i]):
                j += 1
            out += sorted(docs[i:j], key=lambda dv: repr(dv[0]))
            i = j
        return (t, [x[0]] + [e for dv in out for e in dv])
    if t == "%":
        d = dict((plain(a), (a, b)) for a, b in x)
        if "results" in d:
            a, (rt, rs) = d["results"]
            def k3(m):
                ea = [b for a2, b in m[1] if plain(a2) == "extra_attributes"]
                for a3, b3 in (ea[0][1] if ea else []):
                    if plain(a3) == sk:
                        return repr(b3)
                return ""
            out, i = [], 0
            while i < len(rs):
                j = i
                while j < len(rs) and k3(rs[j]) == k3(rs[i]):
                    j += 1
                out += sorted(rs[i:j], key=repr)
                i = j
            return (t, [(a2, (rt, out)) if plain(a2) == "results" else (a2, b2) for a2, b2 in x])
    return v


def ordered(args):
    """Without SORTBY a KNN answers in indexing order (every dialect), which two
    engines need not share: compared as a set, like any unsorted reply."""
    return False


def main():
    rp, dp = int(sys.argv[1]), int(sys.argv[2])
    fails = 0
    total = 0
    for proto in (2, 3):
        R, Dd = Raw(rp, proto), Raw(dp, proto)

        def both(*a):
            return R.cmd(*a), Dd.cmd(*a)

        if proto == 2:
            for c in (R, Dd):
                for ix in INDEXES:
                    c.cmd("FT.DROPINDEX", ix[0])
                c.cmd("FT.DROPINDEX", "vxe")
                for k in DOCS:
                    c.cmd("DEL", k)
                for ix in INDEXES:
                    r = c.cmd("FT.CREATE", *create_args(*ix))
                    assert r == ("+", "OK"), (ix, r)
                    settled_info(c, ix[0])  # no scan racing the writes below
                for k, h in DOCS.items():
                    c.cmd("HSET", k, *[x for kv in h.items() for x in kv])

        def check(kind, args, a, b):
            nonlocal fails, total
            total += 1
            if a == b:
                if VERBOSE:
                    print("ok  ", kind, args)
                return
            fails += 1
            shown = [x if not isinstance(x, bytes) else "<blob>" for x in args]
            print("DIFF RESP%d %s %s" % (proto, kind, " ".join(map(str, shown))))
            print("   redis :", a)
            print("   dreads:", b)

        for a in Q:
            r, d = both("FT.SEARCH", *a)
            if hnsw_range(a) and range_ok(a, norm_search(r, a), norm_search(d, a)):
                total += 1  # KNOWN: exact range ⊇ redis:8's approximate one
                continue
            up = [str(x).upper() for x in a]
            if "SORTBY" in up:
                sk = str(a[up.index("SORTBY") + 1])
                r, d = untie(r, sk), untie(d, sk)
            check("SEARCH", a, norm_search(r, a), norm_search(d, a))
        for a in CREATE_ERRS:
            r, d = both("FT.CREATE", *a)
            check("CREATE", a, r, d)
            if r == ("+", "OK"):
                # a fresh scan: the "last" failing key depends on each engine's
                # keyspace iteration order — compared without it
                r, d = settled_info(R, "vxe"), settled_info(Dd, "vxe")
                check("INFO", ["vxe"], no_last_key(norm_info(r)), no_last_key(norm_info(d)))
            both("FT.DROPINDEX", "vxe")
        for ix in INDEXES[:6]:
            r, d = both("FT.INFO", ix[0])
            check("INFO", [ix[0]], norm_info(r), norm_info(d))
        r, d = both("FT._LIST")
        check("_LIST", [], norm_set(r), norm_set(d))

    # maintenance: vectors change under a live index
    R, Dd = Raw(rp), Raw(dp)

    def both(*a):
        return R.cmd(*a), Dd.cmd(*a)

    b0 = pack("FLOAT32", [0.5, 0.5, 0.5, 0.5])
    steps = [
        ("HSET", "vd0:{m}1", "v", pack("FLOAT32", [0.5, 0.5, 0.5, 0.5]), "tag", "z"),
        ("HSET", "vd0:{m}2", "v", pack("FLOAT32", [0.5, 0.5, 0.5, 0.75]), "tag", "z"),
        ("HSET", "vd0:{m}1", "v", pack("FLOAT32", [9, 9, 9, 9])),
        ("HSET", "vd0:{m}2", "n", "4"),
        ("HDEL", "vd0:{m}2", "v"),
        ("HSET", "vd0:{m}2", "v", b"short"),
        ("HSET", "vd0:{m}2", "v", pack("FLOAT32", [0.5, 0.5, 0.5, 0.625])),
        ("DEL", "vd0:00"),
        ("RENAME", "vd0:{m}2", "vd0:{m}3"),
        ("MULTI",), ("HSET", "vd0:{m}4", "v", b0, "tag", "z"), ("DEL", "vd0:{m}1"), ("EXEC",),
    ]
    for st in steps:
        both(*st)
        for a in (["vx00H", "*=>[KNN 4 @v $q]", "PARAMS", 2, "q", b0, "SORTBY", "__v_score",
                   "RETURN", 2, "__v_score", "tag", "DIALECT", 2],
                  ["vx00F", "@tag:{z}=>[KNN 4 @v $q]", "PARAMS", 2, "q", b0, "NOCONTENT",
                   "DIALECT", 3],
                  ["vx02H", "@v:[VECTOR_RANGE 0.01 $q]", "PARAMS", 2, "q", b0, "NOCONTENT",
                   "DIALECT", 2]):
            r, d = both("FT.SEARCH", *a)
            total += 1
            na = r if ordered(a) else norm_search(r, a)
            nb = d if ordered(a) else norm_search(d, a)
            if na != nb:
                fails += 1
                print("DIFF after", [x if not isinstance(x, bytes) else "<blob>" for x in st],
                      "FT.SEARCH", a[:2])
                print("   redis :", plain(r))
                print("   dreads:", plain(d))
    r, d = both("FT.INFO", "vx00H")
    total += 1
    if norm_info(r) != norm_info(d):
        fails += 1
        print("DIFF INFO after writes\n   redis :", norm_info(r), "\n   dreads:", norm_info(d))
    for c in (R, Dd):
        for ix in INDEXES:
            c.cmd("FT.DROPINDEX", ix[0])
        for k in list(DOCS) + ["vd0:{m}%d" % i for i in range(1, 5)]:
            c.cmd("DEL", k)
    print("ft_vec_diff: %d checks, %d diffs" % (total, fails))
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
