#!/usr/bin/env python3
# Differential test of FT.CREATE ON JSON (F6) against a stock redis:8 (the wire
# oracle, black box): RedisJSON documents with arrays, nulls, nested objects and
# values of the wrong type (whole-document failures), TEXT / TAG / NUMERIC /
# GEO / VECTOR fields on JSONPaths, queries, RETURN by attribute and by path in
# dialects 2 and 3, SORTBY, FT.AGGREGATE LOAD, FT.INFO, RESP2 and RESP3.
#
#   ft_json_diff.py <redis_port> <dreads_port> [-v] [--seed N]
import json
import os
import random
import struct
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ft_diff import Raw, plain, norm_search  # noqa: E402

VERBOSE = "-v" in sys.argv
SEED = int(sys.argv[sys.argv.index("--seed") + 1]) if "--seed" in sys.argv else 1
rnd = random.Random(SEED)

WORDS = ["hello", "world", "redis", "json", "search", "vector", "apple", "banana", "cherry"]
TAGS = ["a", "b", "c", "x y", "Q"]


def doc(i):
    d = {}
    r = rnd.random
    if r() < 0.9:
        d["title"] = " ".join(rnd.choice(WORDS) for _ in range(rnd.randint(1, 4)))
    elif r() < 0.5:
        d["title"] = [rnd.choice(WORDS), rnd.choice(WORDS)]
    if r() < 0.85:
        d["tags"] = rnd.choice([[rnd.choice(TAGS)], [rnd.choice(TAGS), rnd.choice(TAGS)], rnd.choice(TAGS), [], None])
    if r() < 0.85:
        d["price"] = rnd.choice([rnd.randint(0, 100), round(rnd.uniform(0, 100), 2), [rnd.randint(0, 50), rnd.randint(50, 100)], None])
    if r() < 0.6:
        d["loc"] = "%s,%s" % (round(rnd.uniform(-5, 5), 4), round(rnd.uniform(40, 50), 4))
    if r() < 0.8:
        d["emb"] = [round(rnd.uniform(-1, 1), 3) for _ in range(3)]
    d["meta"] = {"author": rnd.choice(["ann", "bob", "cid"]), "n": rnd.randint(1, 5)}
    if r() < 0.05:
        d["price"] = "not a number"  # a failure: the document stays out
    if r() < 0.04:
        d["tags"] = [1, 2]  # a failure
    if r() < 0.03:
        d["emb"] = [1, 2]  # wrong dimension: a failure
    return d


DOCS = {"jd:%03d" % i: doc(i) for i in range(80)}

INDEX = ["jx", "ON", "JSON", "PREFIX", 1, "jd:", "SCHEMA",
         "$.title", "AS", "title", "TEXT", "SORTABLE",
         "$.tags", "AS", "tags", "TAG",
         "$.price", "AS", "price", "NUMERIC", "SORTABLE",
         "$.loc", "AS", "loc", "GEO",
         "$.emb", "AS", "emb", "VECTOR", "FLAT", 6, "TYPE", "FLOAT32", "DIM", 3, "DISTANCE_METRIC", "L2",
         "$.meta.author", "AS", "author", "TAG",
         "$.meta.n", "AS", "n", "NUMERIC"]

QV = struct.pack("<3f", 0.1, -0.2, 0.3)
Q = []


def q(*a):
    Q.append(list(a))


for d in (2, 3):
    D = ["DIALECT", d]
    q("jx", "*", "LIMIT", 0, 100, *D)
    q("jx", "*", "NOCONTENT", "LIMIT", 0, 100, *D)
    q("jx", "@tags:{a}", "NOCONTENT", "LIMIT", 0, 100, *D)
    q("jx", "@tags:{a|Q}", "RETURN", 2, "tags", "price", "LIMIT", 0, 100, *D)
    q("jx", "@tags:{x y}", "NOCONTENT", "LIMIT", 0, 100, *D)
    q("jx", "@price:[20 60]", "RETURN", 1, "price", "LIMIT", 0, 100, *D)
    q("jx", "@price:[20 60]", "SORTBY", "price", "RETURN", 1, "price", "LIMIT", 0, 100, *D)
    q("jx", "*", "SORTBY", "price", "DESC", "WITHSORTKEYS", "NOCONTENT", "LIMIT", 0, 100, *D)
    q("jx", "*", "SORTBY", "title", "WITHSORTKEYS", "NOCONTENT", "LIMIT", 0, 100, *D)
    q("jx", "hello", "RETURN", 2, "title", "$.meta", "LIMIT", 0, 100, *D)
    q("jx", "@title:(redis|json)", "RETURN", 3, "$.meta.author", "AS", "who", "LIMIT", 0, 100, *D)
    q("jx", "@author:{bob}", "RETURN", 1, "$.emb", "LIMIT", 0, 100, *D)
    q("jx", "@n:[2 3] @author:{ann}", "NOCONTENT", "LIMIT", 0, 100, *D)
    q("jx", "@loc:[0 45 300 km]", "NOCONTENT", "LIMIT", 0, 100, *D)
    q("jx", "-@tags:{a}", "NOCONTENT", "LIMIT", 0, 100, *D)
    q("jx", "*=>[KNN 5 @emb $v AS dist]", "PARAMS", 2, "v", QV, "SORTBY", "dist", "RETURN", 2, "dist", "title", *D)
    q("jx", "@tags:{b}=>[KNN 3 @emb $v]", "PARAMS", 2, "v", QV, "NOCONTENT", *D)
    q("jx", "@emb:[VECTOR_RANGE 1 $v]", "PARAMS", 2, "v", QV, "NOCONTENT", "LIMIT", 0, 100, *D)
    q("jx", "*", "RETURN", 1, "$.nope", "LIMIT", 0, 5, *D)
    q("jx", "*", "RETURN", 1, "$..n", "LIMIT", 0, 100, *D)

AGGS = [
    ["jx", "*", "LOAD", 2, "@title", "@price", "SORTBY", 2, "@price", "ASC", "LIMIT", 0, 100],
    ["jx", "*", "LOAD", 3, "$.meta.author", "AS", "who", "GROUPBY", 1, "@who", "REDUCE", "COUNT", 0, "AS", "c", "SORTBY", 2, "@who", "ASC"],
    ["jx", "@tags:{a}", "LOAD", 1, "$.tags", "LIMIT", 0, 100],
    ["jx", "*", "GROUPBY", 1, "@author", "REDUCE", "SUM", 1, "@n", "AS", "s", "SORTBY", 2, "@author", "ASC"],
]

INFO_KEYS = ["index_name", "index_definition", "attributes", "num_docs", "hash_indexing_failures"]


def norm_info(v):
    t, x = v
    if t == "-":
        return v
    if t == "*":
        pairs = [(plain(x[i]), x[i + 1]) for i in range(0, len(x), 2)]
    else:
        pairs = [(plain(a), b) for a, b in x]
    return [(k, repr(b)) for k, b in pairs if k in INFO_KEYS]


def norm_agg(v):
    t, x = v
    if t == "*":
        return ("agg", repr(x[0]), sorted(repr(e) for e in x[1:]))
    if t == "%":
        d = {plain(a): b for a, b in x}
        rs = d.get("results", (None, []))[1] or []
        return ("agg3", repr(d.get("total_results")), sorted(repr(e) for e in rs))
    return v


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
                c.cmd("FT.DROPINDEX", "jx")
                for k in DOCS:
                    c.cmd("DEL", k)
                assert c.cmd("FT.CREATE", *INDEX) == ("+", "OK")
            time.sleep(0.5)
            for k, d in DOCS.items():
                both("JSON.SET", k, "$", json.dumps(d))
            time.sleep(0.3)

        def check(kind, args, a, b):
            nonlocal fails, total
            total += 1
            if a == b:
                if VERBOSE:
                    print("ok  ", kind, args)
                return
            fails += 1
            shown = [x if not isinstance(x, bytes) else "<blob>" for x in args]
            print("DIFF RESP%d %s %s" % (proto, kind, shown))
            print("   redis :", repr(a)[:700])
            print("   dreads:", repr(b)[:700])

        for a in Q:
            r, d = both("FT.SEARCH", *a)
            check("SEARCH", a, norm_search(r, a), norm_search(d, a))
        for a in AGGS:
            r, d = both("FT.AGGREGATE", *a)
            check("AGG", a, norm_agg(r), norm_agg(d))
        r, d = both("FT.INFO", "jx")
        check("INFO", [], norm_info(r), norm_info(d))
    # maintenance: JSON writes re-index
    R, Dd = Raw(rp), Raw(dp)

    def both(*a):
        return R.cmd(*a), Dd.cmd(*a)

    for st in [("JSON.SET", "jd:000", "$.tags", '["zz"]'), ("JSON.ARRAPPEND", "jd:001", "$.tags", '"zz"'),
               ("JSON.DEL", "jd:002", "$.tags"), ("JSON.NUMINCRBY", "jd:003", "$.meta.n", "10"),
               ("JSON.SET", "jd:004", "$.price", '"bad"'), ("DEL", "jd:005"),
               ("JSON.MERGE", "jd:006", "$", '{"tags":["zz"],"price":null}')]:
        both(*st)
        for a in (["jx", "@tags:{zz}", "NOCONTENT", "LIMIT", 0, 100], ["jx", "@n:[11 20]", "NOCONTENT"],
                  ["jx", "*", "NOCONTENT", "LIMIT", 0, 0]):
            r, d = both("FT.SEARCH", *a)
            total += 1
            if norm_search(r, a) != norm_search(d, a):
                fails += 1
                print("DIFF after", st, a, plain(r), plain(d))
    if "--keep" not in sys.argv:
        for c in (R, Dd):
            c.cmd("FT.DROPINDEX", "jx")
            for k in DOCS:
                c.cmd("DEL", k)
    print("ft_json_diff: %d checks, %d diffs" % (total, fails))
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
