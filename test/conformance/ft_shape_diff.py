#!/usr/bin/env python3
# Differential test of the Query Engine's GEOSHAPE fields (F3) against a stock
# redis:8 (the wire oracle, black box): WKT POINT / POLYGON (holes, either
# orientation), FLAT and SPHERICAL coordinate systems, the WITHIN / CONTAINS /
# INTERSECTS / DISJOINT predicates over random star-shaped (often concave)
# polygons and points, the WKT and validity errors, FT.EXPLAIN, FT.INFO and
# combinations with other fields, in RESP2 and RESP3.
#
#   ft_shape_diff.py <redis_port> <dreads_port> [-v] [--seed N] [--n N]
import math
import os
import random
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ft_diff import Raw, plain, norm_search  # noqa: E402

VERBOSE = "-v" in sys.argv
SEED = int(sys.argv[sys.argv.index("--seed") + 1]) if "--seed" in sys.argv else 1
NQ = int(sys.argv[sys.argv.index("--n") + 1]) if "--n" in sys.argv else 300
rnd = random.Random(SEED)


def f(x):
    return ("%.4f" % x).rstrip("0").rstrip(".")


def star(cx, cy, r, n=None, rmin=0.4, ccw=None):
    n = n or rnd.randint(3, 9)
    while True:
        # a star-shaped ring is simple only if no angular gap exceeds pi
        angs = sorted(rnd.uniform(0, 2 * math.pi) for _ in range(n))
        gaps = [b - a for a, b in zip(angs, angs[1:])] + [angs[0] + 2 * math.pi - angs[-1]]
        if max(gaps) < math.pi * 0.7:
            break
    rad = [r * rnd.uniform(rmin, 1) for _ in angs]
    pts = [(cx + q * math.cos(a), cy + q * math.sin(a)) for a, q in zip(angs, rad)]
    if ccw is False or (ccw is None and rnd.random() < 0.5):
        pts = pts[::-1]
    return pts


def ring(pts):
    pts = pts + [pts[0]]
    return "(" + ", ".join("%s %s" % (f(x), f(y)) for x, y in pts) + ")"


def poly(cx, cy, r, hole=None):
    outer = star(cx, cy, r, rmin=0.6)
    if hole is None:
        hole = rnd.random() < 0.3
    rs = [ring(outer)]
    if hole:
        rs.append(ring(star(cx, cy, r * 0.25, n=rnd.randint(3, 6), rmin=0.5)))
    return "POLYGON (" + ", ".join(rs) + ")"


def point(cx, cy, r):
    return "POINT (%s %s)" % (f(cx + rnd.uniform(-r, r)), f(cy + rnd.uniform(-r, r)))


def shape(cx, cy, span):
    if rnd.random() < 0.45:
        return point(cx, cy, span)
    return poly(cx + rnd.uniform(-span, span), cy + rnd.uniform(-span, span),
                rnd.uniform(span * 0.1, span * 0.8))


DOCS = {}
for i in range(140):
    DOCS["sd:%03d" % i] = {"g": shape(0, 0, 10), "t": rnd.choice(["a", "b"]), "n": str(i % 7)}
# spherical-only area (higher latitudes, wide spans: arcs bulge poleward)
for i in range(60):
    DOCS["sd:h%02d" % i] = {"g": shape(rnd.uniform(-40, 40), rnd.uniform(50, 70), 14),
                            "t": "h", "n": str(i % 5)}
# crafted boundary cases
# (POINT EMPTY: redis:8 reads its coordinates uninitialized — not compared)
CRAFT = ["POINT (0 0)", "POINT (2 0)", "POINT (1 1)", "POINT (1)",
         "POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))", "POLYGON ((0 0, 0 2, 2 2, 2 0, 0 0))",
         "POLYGON ((0 0, 4 0, 4 4, 0 4, 0 0), (1 1, 2 1, 2 2, 1 2, 1 1))",
         "POLYGON ((1 1, 2 1, 2 2, 1 2, 1 1))", "POLYGON ((2 0, 4 0, 4 2, 2 2, 2 0))",
         "POLYGON ((0 0, 2 0, 2 2, 0 2, 1 1, 0 0))", "POLYGON ((-60 60, 60 60, 60 70, -60 70, -60 60))",
         "POINT (0 65)", "POINT (0 76)", "POINT (200 100)"]
for k, w in enumerate(CRAFT):
    DOCS["sd:c%02d" % k] = {"g": w, "t": "c", "n": str(k)}
BAD = ["LINESTRING (0 0, 1 1)", "bad", "point (1 1)", "", "MULTIPOINT ((1 1))", "POINT (1 1 1)",
       "POINT (1,1)", "POINT (a b)", "POINT (inf 1)", "POLYGON ((0 0, 0 2))", "POLYGON EMPTY",
       "POLYGON ((0 0, 2 2, 0 2, 2 0, 0 0))", "POLYGON ((0 0, 2 0, 2 2, 2 3, 2 2, 0 2, 0 0))",
       "POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0), (5 5, 6 5, 6 6, 5 5))", "POLYGON ((0 0, 2 0, 1 0, 0 0))",
       "POINT (1 1) x", "  POINT (1 1)", "POINT Z (1 1 1)", "POLYGON ((0 0, 0 0, 0 0, 0 0))",
       "POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0)", "POLYGON (0 0, 2 0, 2 2, 0 2, 0 0)", "POINT (1e400 1)",
       "POLYGON ((1 1, 0 0, 0 2, 2 2, 2 0, 0 0, 1 1))"]
for k, w in enumerate(BAD):
    DOCS["sd:b%02d" % k] = {"g": w, "t": "x", "n": "0"}
for k in range(4):
    DOCS["sd:m%d" % k] = {"t": "m", "n": str(k)}

INDEXES = [
    ["sf", "ON", "HASH", "PREFIX", 1, "sd:", "SCHEMA", "g", "GEOSHAPE", "FLAT", "INDEXMISSING", "t",
     "TAG", "n", "NUMERIC"],
    ["ss", "ON", "HASH", "PREFIX", 1, "sd:", "SCHEMA", "g", "GEOSHAPE", "SPHERICAL", "t", "TAG"],
    ["sn", "ON", "HASH", "PREFIX", 1, "sd:", "SCHEMA", "g", "GEOSHAPE", "NOINDEX"],
]

PREDS = ["WITHIN", "CONTAINS", "INTERSECTS", "DISJOINT"]
Q = []


def q(*a):
    Q.append(list(a))


for _ in range(NQ):
    ix = rnd.choice(["sf", "ss"])
    if ix == "ss" and rnd.random() < 0.5:
        w = shape(rnd.uniform(-40, 40), rnd.uniform(50, 70), 14)
    else:
        w = rnd.choice([shape(0, 0, 12), poly(rnd.uniform(-5, 5), rnd.uniform(-5, 5), rnd.uniform(4, 14))])
    pr = rnd.choice(PREDS)
    extra = rnd.choice(["", " @t:{a}", " -@t:{b}", " | @t:{c}"])
    if pr == "DISJOINT" and rnd.random() < 0.7:
        extra = " @t:{a|b|h}"
    q(ix, "@g:[%s $p]%s" % (pr, extra), "PARAMS", 2, "p", w, "NOCONTENT", "LIMIT", 0, 1000,
      "DIALECT", rnd.choice([2, 3]))
# crafted queries
for w in ["POINT (1 1)", "POINT (0 0)", "POINT (2 1)", "POINT (1 0)", "POINT (1.5 1.5)", "POINT (3 3)",
          "POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))", "POLYGON ((1 1, 2 1, 2 2, 1 2, 1 1))",
          "POLYGON ((-1 -1, 5 -1, 5 5, -1 5, -1 -1))",
          "POLYGON ((-1 -1, 5 -1, 5 5, -1 5, -1 -1), (0.5 0.5, 3 0.5, 3 3, 0.5 3, 0.5 0.5))",
          "POLYGON ((2.5 2.5, 3 2.5, 3 3, 2.5 2.5))", "POLYGON ((2 1, 3 1, 3 3, 2 1))",
          "POLYGON ((-60 60, 60 60, 60 70, -60 70, -60 60))",
          "POLYGON ((-60 70, 60 70, 60 80, -60 80, -60 70))"]:
    for pr in PREDS:
        for ix in ("sf", "ss"):
            q(ix, "@g:[%s $p]" % pr, "PARAMS", 2, "p", w, "NOCONTENT", "LIMIT", 0, 1000, "DIALECT", 3)
# grammar and errors
for qs in ["@g:[WITHIN $p]", "@g:[within $p]", "@g:[FOO $p]", "@g:[WITHIN]", "@g:[WITHIN $z]",
           "@g:[WITHIN 'POINT (1 1)']", "@t:[WITHIN $p]", "@n:[WITHIN $p]", "@g:[ WITHIN $p ]",
           "@g:[WITHIN $p] => {$weight: 2}", "-@g:[WITHIN $p]", "@g:[WITHIN $p] | ismissing(@g)",
           "ismissing(@g)", "@g:[WITHIN $p", "@g:[WITHIN $p $p]"]:
    for d in (1, 2, 3):
        q("sf", qs, "PARAMS", 2, "p", "POLYGON ((-1 -1, 5 -1, 5 5, -1 5, -1 -1))", "NOCONTENT",
          "LIMIT", 0, 1000, "DIALECT", d)
for w in ["bad", "POLYGON ((0 0, 1 1, 0 1, 1 0, 0 0))", "POLYGON ((0 0, 1 0))", "POINT (a b)",
          "POINT (inf 1)", "LINESTRING (0 0, 1 1)", "POINT (1 1) x", "POLYGON ((0 0, 2 0, 1 0, 0 0))"]:
    q("sf", "@g:[WITHIN $p]", "PARAMS", 2, "p", w, "NOCONTENT", "DIALECT", 3)
q("sn", "@g:[INTERSECTS $p]", "PARAMS", 2, "p", "POLYGON ((-9 -9, 9 -9, 9 9, -9 9, -9 -9))",
  "NOCONTENT", "DIALECT", 3)
for sc in ["BM25STD", "TFIDF", "BM25", "DISMAX"]:
    q("sf", "@g:[INTERSECTS $p] @n:[1 3]", "PARAMS", 2, "p", "POLYGON ((-9 -9, 9 -9, 9 9, -9 9, -9 -9))",
      "WITHSCORES", "NOCONTENT", "LIMIT", 0, 1000, "SCORER", sc, "DIALECT", 3)
q("sf", "*", "SORTBY", "g", "NOCONTENT", "LIMIT", 0, 1000)
q("sf", "@g:[WITHIN $p]", "PARAMS", 2, "p", "POLYGON ((-1 -1, 5 -1, 5 5, -1 5, -1 -1))", "RETURN", 1,
  "g", "LIMIT", 0, 1000, "DIALECT", 3)

EXPLAINS = ["@g:[WITHIN $p]", "@g:[CONTAINS $p]", "@g:[INTERSECTS $p]", "@g:[DISJOINT $p] @t:{a}",
            "@g:[DISJOINT $p]=>{$weight:2}"]

INFO_KEYS = ["index_name", "index_options", "index_definition", "attributes", "num_docs",
             "hash_indexing_failures", "indexing", "percent_indexed"]


def norm_info(v):
    t, x = v
    if t == "-":
        return v
    if t == "*":
        pairs = [(plain(x[i]), x[i + 1]) for i in range(0, len(x), 2)]
    else:
        pairs = [(plain(a), b) for a, b in x]
    return [(k, repr(b)) for k, b in pairs if k in INFO_KEYS]


def settle(c, ix):
    for _ in range(300):
        v = c.cmd("FT.INFO", ix)
        if v[0] == "-":
            return
        d = dict(norm_info(v))
        if "0)" in d.get("indexing", "") and "1" in d.get("percent_indexed", ""):
            return
        time.sleep(0.02)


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
                for k in DOCS:
                    c.cmd("DEL", k)
                for ix in INDEXES:
                    r = c.cmd("FT.CREATE", *ix)
                    assert r == ("+", "OK"), (ix, r)
                    settle(c, ix[0])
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
            print("DIFF RESP%d %s %s" % (proto, kind, " ".join(map(str, args))))
            print("   redis :", a)
            print("   dreads:", b)

        for a in Q:
            r, d = both("FT.SEARCH", *a)
            check("SEARCH", a, norm_search(r, a), norm_search(d, a))
        for e in EXPLAINS:
            for cmd in ("FT.EXPLAIN", "FT.EXPLAINCLI"):
                r, d = both(cmd, "sf", e, "PARAMS", 2, "p", "POLYGON ((0 0, 1 0, 1 1, 0 0))", "DIALECT", 3)
                check(cmd, [e], r, d)
        for ix in INDEXES:
            r, d = both("FT.INFO", ix[0])
            check("INFO", [ix[0]], norm_info(r), norm_info(d))
    if "--keep" not in sys.argv:
        R, Dd = Raw(rp), Raw(dp)
        for c in (R, Dd):
            for ix in INDEXES:
                c.cmd("FT.DROPINDEX", ix[0])
            for k in DOCS:
                c.cmd("DEL", k)
    print("ft_shape_diff: %d checks, %d diffs" % (total, fails))
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
