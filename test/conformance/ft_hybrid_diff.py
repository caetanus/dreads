#!/usr/bin/env python3
# Differential test of FT.HYBRID (F5) against a stock redis:8 (the wire
# oracle, black box): random documents (TEXT / TAG / NUMERIC / VECTOR) and
# random hybrid queries — SEARCH (scorers, yields), VSIM (KNN / RANGE, FILTER,
# yields), COMBINE (RRF / LINEAR, WINDOW), LOAD / APPLY / SORTBY / GROUPBY /
# FILTER / LIMIT, FORMAT, errors — in RESP2 and RESP3. execution_time is
# dropped; GROUPBY rows are compared as a set (redis:8 lists groups in its hash
# order).
#
#   ft_hybrid_diff.py <redis_port> <dreads_port> [--seed N] [--queries N] [-v]
import os
import random
import struct
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ft_diff import Raw, plain  # noqa: E402

VERBOSE = "-v" in sys.argv
SEED = int(sys.argv[sys.argv.index("--seed") + 1]) if "--seed" in sys.argv else 1
NQ = int(sys.argv[sys.argv.index("--queries") + 1]) if "--queries" in sys.argv else 300
rnd = random.Random(SEED)

WORDS = ["red", "blue", "green", "shoe", "shoes", "apple", "fast", "car", "cars"]
DIM = 4


def vec():
    return struct.pack("<%df" % DIM, *[round(rnd.uniform(-1, 1), 3) for _ in range(DIM)])


INDEX = ["hy", "ON", "HASH", "PREFIX", 1, "y:", "SCHEMA", "t", "TEXT", "g", "TAG", "n", "NUMERIC", "SORTABLE",
         "m", "NUMERIC", "v", "VECTOR", "FLAT", 6, "TYPE", "FLOAT32", "DIM", DIM, "DISTANCE_METRIC", "L2",
         "w", "VECTOR", "FLAT", 6, "TYPE", "FLOAT32", "DIM", DIM, "DISTANCE_METRIC", "COSINE"]
# (FLAT both: an HNSW's approximate neighbours are each engine's own graph)


def doc(i):
    d = {"n": i % 17, "g": rnd.choice("abcd")}
    if rnd.random() < 0.9:
        d["t"] = " ".join(rnd.choice(WORDS) for _ in range(rnd.randint(1, 5)))
    if rnd.random() < 0.7:
        d["m"] = rnd.randint(0, 9)
    if rnd.random() < 0.92:
        d["v"] = vec()
    if rnd.random() < 0.9:
        d["w"] = vec()
    return d


DOCS = {"y:%d" % i: doc(i) for i in range(60)}


def search_q():
    return rnd.choice([rnd.choice(WORDS), "%s %s" % (rnd.choice(WORDS), rnd.choice(WORDS)),
                       "%s|%s" % (rnd.choice(WORDS), rnd.choice(WORDS)), "*", "@g:{%s}" % rnd.choice("abcd"),
                       "@n:[%d %d]" % (rnd.randint(0, 8), rnd.randint(8, 16)), "nothinghere",
                       "@t:%s -@g:{a}" % rnd.choice(WORDS), "@g:{$tg}"])


def query():
    a = ["hy", "SEARCH"]
    q = search_q()
    a.append(q)
    if rnd.random() < 0.2:
        a += ["SCORER", rnd.choice(["TFIDF", "BM25", "BM25STD", "DISMAX", "TFIDF.DOCNORM", "BM25STD.NORM",
                                    "BM25STD.TANH"])]
    if rnd.random() < 0.3:
        a += ["YIELD_SCORE_AS", "ts"]
    a += ["VSIM", rnd.choice(["@v", "@w"]), "$qv"]
    r = rnd.random()
    if r < 0.5:
        a += ["KNN", 2, "K", rnd.randint(1, 30)]
    elif r < 0.65:
        a += ["RANGE", 2, "RADIUS", rnd.choice([0.3, 0.8, 1.5, 3])]
    if rnd.random() < 0.3:
        a += ["YIELD_SCORE_AS", "vs"]
    if rnd.random() < 0.25:
        f = rnd.choice(["@g:{a|b}", "@n:[0 8]", "@n>5", "-@g:{c}"])
        a += rnd.choice([["FILTER", f], ["FILTER", 1, f], ["FILTER", 3, f, "POLICY", "ADHOC"]])
    r = rnd.random()
    if r < 0.3:
        kv = []
        if rnd.random() < 0.5:
            kv += ["CONSTANT", rnd.choice([1, 10, 60, 2.5])]
        if rnd.random() < 0.5:
            kv += ["WINDOW", rnd.randint(1, 30)]
        a += ["COMBINE", "RRF", len(kv)] + kv
        if rnd.random() < 0.3:
            a += ["YIELD_SCORE_AS", "hs"]
    elif r < 0.6:
        kv = []
        if rnd.random() < 0.6:
            al = round(rnd.uniform(0, 1), 2)
            kv += ["ALPHA", al, "BETA", round(1 - al, 2)]
        if rnd.random() < 0.5:
            kv += ["WINDOW", rnd.randint(1, 30)]
        if rnd.random() < 0.3:
            kv += ["YIELD_SCORE_AS", "hs"]
        a += ["COMBINE", "LINEAR", len(kv)] + kv
    tail = []
    grouped = False
    r = rnd.random()
    if r < 0.25:
        flds = rnd.sample(["@t", "@g", "@n", "@m", "@__key", "@__score"], rnd.randint(1, 3))
        tail += ["LOAD", len(flds)] + flds
        if rnd.random() < 0.3 and "@n" in flds:
            tail += ["APPLY", "@n*2", "AS", "n2"]
        if rnd.random() < 0.3 and "@m" in flds:
            tail += ["FILTER", "exists(@m) && @m>=4"]
    elif r < 0.35:
        tail += ["LOAD", "*"]
    if rnd.random() < 0.15:
        tail += ["APPLY", "@__score*100", "AS", "sc"]
    if rnd.random() < 0.1:
        grouped = True
        tail += ["GROUPBY", 1, "@g", "REDUCE", "COUNT", 0, "AS", "c"]
    elif rnd.random() < 0.25:
        tail += ["SORTBY", 2, rnd.choice(["@n", "@__key", "@__score"]), rnd.choice(["ASC", "DESC"])]
    if not grouped and rnd.random() < 0.3:
        tail += ["EXPLAINSCORE"]
    if rnd.random() < 0.6:
        # (groups come in redis:8's hash order: a page of them is not comparable)
        tail += ["LIMIT", 0, 20] if grouped else ["LIMIT", rnd.randint(0, 5), rnd.randint(1, 15)]
    if rnd.random() < 0.1:
        tail += ["FORMAT", "EXPAND"]
    params = ["qv", vec()]
    if "$tg" in q:
        params += ["tg", rnd.choice("abcd")]
    a += tail + ["PARAMS", len(params)] + params
    return a, grouped


ERRS = [
    ["hy", "SEARCH", "red"],
    ["hy", "SEARCH", "red", "VSIM", "@v", "$qv", "KNN", 2, "K", 0, "PARAMS", 2, "qv", vec()],
    ["hy", "SEARCH", "red", "VSIM", "@n", "$qv", "PARAMS", 2, "qv", vec()],
    ["hy", "SEARCH", "red", "VSIM", "v", "$qv", "PARAMS", 2, "qv", vec()],
    ["hy", "SEARCH", "red", "VSIM", "@v", "qv", "PARAMS", 2, "qv", vec()],
    ["hy", "SEARCH", "red", "VSIM", "@v", "$qv", "KNN", 1, "K", "PARAMS", 2, "qv", vec()],
    ["hy", "SEARCH", "red", "VSIM", "@v", "$qv", "BOGUS", "PARAMS", 2, "qv", vec()],
    ["hy", "SEARCH", "red", "VSIM", "@v", "$qv", "PARAMS", 2, "qv", "abc"],
    ["hy", "SEARCH", "red", "VSIM", "@v", "$qv"],
    ["hy", "SEARCH", "red", "VSIM", "@v", "$qv", "DIALECT", 2, "PARAMS", 2, "qv", vec()],
    ["hy", "SEARCH", "red", "VSIM", "@v", "$qv", "EXPLAINSCORE", "GROUPBY", 1, "@g", "PARAMS", 2, "qv", vec()],
    ["hy", "SEARCH", "red", "VSIM", "@v", "$qv", "COMBINE", "LINEAR", 2, "ALPHA", 0.5, "PARAMS", 2, "qv", vec()],
    ["hy", "SEARCH", "red", "VSIM", "@v", "$qv", "SORTBY", 3, "@n", "MAX", 4, "PARAMS", 2, "qv", vec()],
    ["hy", "SEARCH", "red", "SCORER", "NOPE", "VSIM", "@v", "$qv", "PARAMS", 2, "qv", vec()],
    ["hy", "SEARCH", "red", "VSIM", "@v", "$qv", "FORMAT", "X", "PARAMS", 2, "qv", vec()],
    ["hy", "SEARCH", "red", "VSIM", "@v", "$qv", "APPLY", "@n*2", "AS", "x", "PARAMS", 2, "qv", vec()],
    ["nope", "SEARCH", "red", "VSIM", "@v", "$qv", "PARAMS", 2, "qv", vec()],
    ["hy", "VSIM", "@v", "$qv", "PARAMS", 2, "qv", vec(), "x", "y"],
    ["hy", "SEARCH", "red", "VSIM", "@v", "$qv", "KNN", 4, "K", 3, "EF_RUNTIME", 0, "PARAMS", 2, "qv", vec()],
    ["hy", "SEARCH", "red", "VSIM", "@v", "$qv", "KNN", 2, "K", "x", "PARAMS", 2, "qv", vec()],
    ["hy", "SEARCH", "red", "VSIM", "@v", "$qv", "RANGE", 2, "RADIUS", "x", "PARAMS", 2, "qv", vec()],
    ["hy", "SEARCH", "red", "VSIM", "@v", "$qv", "RANGE", 2, "RADIUS", -1, "PARAMS", 2, "qv", vec()],
    ["hy", "SEARCH", "red", "VSIM", "@v", "$qv", "KNN", 2, "K", 3, "FILTER", 0, "PARAMS", 2, "qv", vec()],
    ["hy", "SEARCH", "red", "VSIM", "@v", "$qv", "COMBINE", "RRF", 2, "WINDOW", 0, "PARAMS", 2, "qv", vec()],
    ["hy", "SEARCH", "red", "VSIM", "@v", "$qv", "COMBINE", "RRF", 2, "CONSTANT", "x", "PARAMS", 2, "qv", vec()],
    ["hy", "SEARCH", "red", "VSIM", "@v", "$qv", "COMBINE", "FOO", 0, "PARAMS", 2, "qv", vec()],
    ["hy", "SEARCH", "red", "VSIM", "@v", "$qv", "COMBINE", "RRF", 3, "WINDOW", 3, "PARAMS", 2, "qv", vec()],
    ["hy", "SEARCH", "red", "VSIM", "@v", "$qv", "LOAD", 1, "@t", "FILTER", "@n>1", "FILTER", "@n>2",
     "PARAMS", 2, "qv", vec()],
]


def norm(v, grouped, loadall=False):
    t, x = v
    if t == "-":
        return v
    if t == "*":
        d = {plain(x[i]): x[i + 1] for i in range(0, len(x) - 1, 2)}
    elif t == "%":
        d = {plain(a): b for a, b in x}
    else:
        return v
    d.pop("execution_time", None)
    # (a post-processing error: redis:8's count of the rows it got through
    # before stopping is not reproduced — FT-PLAN.md F5)
    w = d.get("warnings")
    if w is not None and w[1]:
        d.pop("total_results", None)
    # (LOAD *: redis:8 creates the fields' slots while each branch loads its
    # rows, before the fusion — compared per row as a set)
    if loadall and "results" in d:
        rt, rx = d["results"]
        d["results"] = (rt, [sorted(repr(p) for p in zip(e[1][0::2], e[1][1::2])) if e[0] == "*"
                             else sorted(repr(p) for p in e[1]) for e in rx])
    if grouped and "results" in d:
        rt, rx = d["results"]
        d["results"] = (rt, sorted(repr(e) for e in rx))
    return sorted((k, repr(b)) for k, b in d.items())


def main():
    rp, dp = int(sys.argv[1]), int(sys.argv[2])
    fails = total = known = 0
    for c in (Raw(rp), Raw(dp)):
        c.cmd("FT.DROPINDEX", "hy")
        for k in DOCS:
            c.cmd("DEL", k)
        assert c.cmd("FT.CREATE", *INDEX) == ("+", "OK")
    time.sleep(0.5)
    for c in (Raw(rp), Raw(dp)):
        for k, d in DOCS.items():
            args = []
            for f, val in d.items():
                args += [f, val]
            c.cmd("HSET", k, *args)
    time.sleep(0.5)
    qs = [query() for _ in range(NQ)] + [(e, False) for e in ERRS]
    for proto in (2, 3):
        R, D = Raw(rp, proto), Raw(dp, proto)
        for a, grouped in qs:
            r, d = R.cmd("FT.HYBRID", *a), D.cmd("FT.HYBRID", *a)
            total += 1
            la = "*" in [str(x) for x in a]
            nr, nd = norm(r, grouped, la), norm(d, grouped, la)
            if nr == nd:
                if VERBOSE:
                    print("ok  ", a)
                continue
            if "EXPLAINSCORE" in a and "@n:[" in str(a[2]):
                # (a NUMERIC range over more than one leaf of redis:8's
                # numeric tree is a union there: one more node in its
                # explanation — FT-PLAN.md F2b. The rest must still match.)
                b = [x for x in a if x != "EXPLAINSCORE"]
                if norm(R.cmd("FT.HYBRID", *b), grouped, la) == norm(D.cmd("FT.HYBRID", *b), grouped, la):
                    known += 1
                    continue
            fails += 1
            shown = [x if not isinstance(x, bytes) else "<blob>" for x in a]
            print("DIFF RESP%d %s" % (proto, " ".join(str(x) for x in shown)))
            print("   redis :", repr(nr)[:900])
            print("   dreads:", repr(nd)[:900])
            if isinstance(nr, list) and isinstance(nd, list):
                dr, dd = dict(nr), dict(nd)
                for k in dr:
                    if dr.get(k) != dd.get(k):
                        a1, b1 = dr.get(k) or "", dd.get(k) or ""
                        i = next((j for j in range(min(len(a1), len(b1))) if a1[j] != b1[j]), 0)
                        print("   first diff in %s: redis …%s… dreads …%s…" % (k, a1[max(0, i - 150):i + 150],
                                                                          b1[max(0, i - 150):i + 150]))
    if "--keep" not in sys.argv:
        for c in (Raw(rp), Raw(dp)):
            c.cmd("FT.DROPINDEX", "hy")
            for k in DOCS:
                c.cmd("DEL", k)
    print("ft_hybrid_diff: %d checks, %d diffs (EXPLAINSCORE over a NUMERIC text query, known: %d)"
          % (total, fails, known))
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
