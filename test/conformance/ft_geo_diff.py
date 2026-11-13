#!/usr/bin/env python3
# Differential test of the Query Engine's GEO fields (F3) against a stock
# redis:8 (the wire oracle, black box): FT.CREATE ... GEO (SORTABLE, UNF,
# NOINDEX, INDEXMISSING), the value grammar and its indexing errors, radius
# queries `@f:[lon lat radius unit]` (every unit, $params, NOT/OR/AND with
# other fields), GEOFILTER, ismissing(), SORTBY on a GEO field, WITHSCORES,
# FT.EXPLAIN / FT.EXPLAINCLI, FT.AGGREGATE over geo queries, RESP2 and RESP3,
# the error texts, and index maintenance. Points are placed CENTIMETRES from
# the query circles, so the membership test must be redis:8's to the bit
# (haversine from the exact center to the stored point's geohash cell center).
#
#   ft_geo_diff.py <redis_port> <dreads_port> [-v] [--seed N]
import math
import os
import random
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ft_diff import Raw, plain, norm_search, norm_set  # noqa: E402

VERBOSE = "-v" in sys.argv
SEED = int(sys.argv[sys.argv.index("--seed") + 1]) if "--seed" in sys.argv else 1
rnd = random.Random(SEED)
R_EARTH = 6372797.560856
UNITS = {"m": 1.0, "km": 1000.0, "mi": 1609.34, "ft": 0.3048}


def offset(lon, lat, meters, bearing):
    """A point `meters` from (lon, lat) along `bearing` (spherical, approx)."""
    d = meters / R_EARTH
    la1, lo1 = math.radians(lat), math.radians(lon)
    la2 = math.asin(math.sin(la1) * math.cos(d) + math.cos(la1) * math.sin(d) * math.cos(bearing))
    lo2 = lo1 + math.atan2(math.sin(bearing) * math.sin(d) * math.cos(la1),
                           math.cos(d) - math.sin(la1) * math.sin(la2))
    lon2 = (math.degrees(lo2) + 540) % 360 - 180
    return lon2, math.degrees(la2)


def fmt(x):
    return repr(round(x, 7))


# query circles: (lon, lat, radius, unit)
CIRCLES = []
for _ in range(14):
    u = rnd.choice(list(UNITS))
    r = {"m": rnd.choice([50, 500, 2000]), "km": rnd.choice([1, 30, 400]),
         "mi": rnd.choice([1, 20, 300]), "ft": rnd.choice([300, 5000, 90000])}[u]
    CIRCLES.append((round(rnd.uniform(-179, 179), 5), round(rnd.uniform(-80, 80), 5), r, u))
CIRCLES.append((179.99, 10.0, 5, "km"))      # across the antimeridian
CIRCLES.append((-0.5, 84.9, 50, "km"))       # near the latitude limit
CIRCLES.append((2.35, 48.85, 1000, "km"))

DOCS = {}
i = 0
for (lon, lat, r, u) in CIRCLES:
    m = r * UNITS[u]
    for k in range(10):
        # on the rim (centimetres either side), inside, outside
        d = m + rnd.choice([-0.3, -0.05, 0.05, 0.3, -m * 0.5, m * 0.2, 0.0])
        if d <= 0:
            d = m * 0.1
        plon, plat = offset(lon, lat, d, rnd.uniform(0, 2 * math.pi))
        if abs(plat) > 85.05:
            continue
        DOCS["gd:%03d" % i] = {"loc": "%s,%s" % (fmt(plon), fmt(plat)),
                               "t": rnd.choice(["a", "b", "c"]), "n": str(rnd.randint(0, 9)),
                               "x": rnd.choice(["hello world", "hello", "world there", "foo"])}
        i += 1
# value grammar: valid and invalid spellings
SPELLINGS = ["2.35,48.85", "2.35 48.85", "1e1,2e1", "+2.35,+48.85", "2.35, 48.85", "2.35  48.85",
             "\t2.35,48.85", "2.35,48.85 ", ".5,5.", "-180,-85.05112878", "180,85.05112878",
             "-0,-0", "1E2,1", "bad", "200,10", "10,89", " 2.35 , 48.85 ", "2.35,48.85,3", "",
             "0x10,5", "2.35 ,48.85", "2.35,", ",", "2.35", "inf,1", "nan,1", "x,inf",
             "1.5.5,1", "1_0,1", "2.35\t48.85", "1,2,", "180.0000001,0", "1,85.06", "1e,1",
             "2.35,1e400", "INF,1"]
for k, s in enumerate(SPELLINGS):
    DOCS["gd:s%02d" % k] = {"loc": s, "t": "s", "n": str(k)}
for k in range(5):
    DOCS["gd:m%d" % k] = {"t": "m", "n": str(k), "x": "missing loc"}
for k in range(6):
    DOCS["gd:l%d" % k] = {"loc": "%s,%s" % (fmt(rnd.uniform(-10, 10)), fmt(rnd.uniform(-10, 10))),
                          "l2": "%s,%s" % (fmt(rnd.uniform(-10, 10)), fmt(rnd.uniform(-10, 10))),
                          "t": "l", "n": str(k)}

INDEXES = [
    ["gx", "ON", "HASH", "PREFIX", 1, "gd:", "SCHEMA", "loc", "GEO", "SORTABLE", "t", "TAG", "n",
     "NUMERIC", "x", "TEXT", "l2", "GEO", "INDEXMISSING", "SORTABLE", "UNF"],
    ["gy", "ON", "HASH", "PREFIX", 1, "gd:", "SCHEMA", "loc", "GEO", "NOINDEX", "t", "TAG"],
    ["gz", "ON", "HASH", "PREFIX", 1, "gd:", "SCHEMA", "loc", "GEO", "INDEXMISSING", "n",
     "NUMERIC"],
]

Q = []  # FT.SEARCH args


def q(*a):
    Q.append(list(a))


for (lon, lat, r, u) in CIRCLES:
    g = "@loc:[%s %s %s %s]" % (lon, lat, r, u)
    U = rnd.choice([u, u.upper()])
    q("gx", "@loc:[%s %s %s %s]" % (lon, lat, r, U), "NOCONTENT", "LIMIT", 0, 1000)
    q("gx", g, "NOCONTENT", "LIMIT", 0, 1000, "DIALECT", 2)
    q("gx", "-" + g, "NOCONTENT", "LIMIT", 0, 1000)
    q("gx", g + " @t:{a|b}", "NOCONTENT", "LIMIT", 0, 1000)
    q("gx", g + " | @n:[3 4]", "NOCONTENT", "LIMIT", 0, 1000)
    q("gx", g + " hello", "WITHSCORES", "NOCONTENT", "LIMIT", 0, 1000)
    q("gx", "*", "GEOFILTER", "loc", lon, lat, r, u, "NOCONTENT", "LIMIT", 0, 1000)
    q("gx", "@t:{a}", "GEOFILTER", "loc", lon, lat, r * 2, u, "NOCONTENT", "LIMIT", 0, 1000)
    q("gx", "@loc:[$lo $la $r $u]", "PARAMS", 8, "lo", lon, "la", lat, "r", r, "u", u,
      "NOCONTENT", "LIMIT", 0, 1000, "DIALECT", 2)
    q("gx", g, "SORTBY", "loc", "LIMIT", 0, 5, "RETURN", 2, "loc", "t")
    q("gx", g, "SORTBY", "loc", "DESC", "WITHSORTKEYS", "NOCONTENT", "LIMIT", 0, 5)
    q("gz", g, "NOCONTENT", "LIMIT", 0, 1000)
    q("gy", g, "NOCONTENT", "LIMIT", 0, 1000)
    q("gx", g, "RETURN", 1, "loc", "LIMIT", 0, 1000)
for sc in ["TFIDF", "BM25", "DISMAX", "DOCSCORE", "TFIDF.DOCNORM", "BM25STD.NORM", "HAMMING",
           "BM25STD"]:
    q("gx", "@loc:[2.35 48.85 1000 km]", "WITHSCORES", "NOCONTENT", "LIMIT", 0, 1000, "SCORER", sc)
    q("gz", "@loc:[2.35 48.85 1000 km]", "WITHSCORES", "NOCONTENT", "LIMIT", 0, 1000, "SCORER", sc)
    q("gx", "@loc:[2.35 48.85 1000 km]=>{$weight: 2}", "WITHSCORES", "NOCONTENT", "LIMIT", 0,
      1000, "SCORER", sc)
q("gx", "*", "SORTBY", "loc", "WITHSORTKEYS", "NOCONTENT", "LIMIT", 0, 1000)
q("gx", "*", "SORTBY", "l2", "WITHSORTKEYS", "NOCONTENT", "LIMIT", 0, 1000)
q("gy", "*", "SORTBY", "loc", "NOCONTENT", "LIMIT", 0, 1000)
q("gx", "*", "GEOFILTER", "loc", 2.35, 48.85, 1000, "km", "GEOFILTER", "l2", 0, 0, 2000, "km",
  "NOCONTENT", "LIMIT", 0, 1000)
q("gx", "*", "GEOFILTER", "t", 2.35, 48.85, 1000, "km", "NOCONTENT")
q("gx", "*", "GEOFILTER", "nope", 2.35, 48.85, 1000, "km", "NOCONTENT")
q("gx", "*", "GEOFILTER", "loc", 2.35, 48.85, 1000, "km", "FILTER", "n", 2, 6, "NOCONTENT",
  "LIMIT", 0, 1000)
q("gx", "ismissing(@l2)", "NOCONTENT", "LIMIT", 0, 1000, "DIALECT", 2)
q("gx", "-ismissing(@l2)", "NOCONTENT", "LIMIT", 0, 1000, "DIALECT", 2)
q("gz", "ismissing(@loc) @n:[0 3]", "NOCONTENT", "LIMIT", 0, 1000, "DIALECT", 2)
q("gz", "ismissing(@loc)", "WITHSCORES", "NOCONTENT", "LIMIT", 0, 1000, "DIALECT", 2,
  "SCORER", "TFIDF")
# grammar and errors
for gq in ["@loc:[2.35 48.85 500km]", "@loc:[2.35 48.85 5 km 7]", "@loc:[2.35 48.85 5 km",
           "@loc:[+2.35 48.85 500 km]", "@loc:[2.35 48.85 5]", "@loc:[2.35 48.85]",
           "@loc:[2.35,48.85 500 km]", "@loc:[ 2.35 48.85 500 km ]", "@loc:[(2.35 48.85 500 km]",
           "@loc:[2.35 48.85 0 km]", "@loc:[2.35 48.85 -5 km]", "@loc:[2.35 48.85 inf km]",
           "@loc:[2.35 48.85 1e3 km]", "@loc:[200 48.85 5 km]", "@loc:[2.35 90.1 5 km]",
           "@loc:[2.35 86 10000 km]", "@loc:[2.35 90 10000 km]", "@loc:[2.35 48.85 500 xx]",
           "@loc:[200 48 -5 xx]", "@loc:[200 48 -5 km]", "@loc:[1 2 3 4]", "@loc:[1 2 3 k.m]",
           "@loc:[1 2 3 km_]", "@loc:[1 2 3 \"km\"]", "@loc:[nan 48.85 5 km]",
           "@loc:[2 48.85 nan km]", "@loc:{a}", "@loc:hello", "@loc:[1 5]", "@t:[1 2 3 km]",
           "@n:[1 2 3 km]", "@x:[1 2 3 km]", "@nope:[1 2 3 km]", "hello @t:[1 2 3 km]",
           "hello @nope:[1 2 3 km]", "hello @loc:[1 5]", "hello @loc:{a}",
           "@loc|t:[1 2 3 km]", "@loc:[2.35 48.85 5 km] => {$weight: 3}",
           "@loc:[2.35 48.85 5 $u]", "ismissing(@l2)", "ismissing(@loc)", "ismissing(@nope)",
           "ISMISSING(@l2)", "ismissing( @l2 )", "ismissing(l2)", "ismissing(@l2",
           "hello ismissing", "ismissing", "@x:ismissing(@l2)"]:
    for d in (1, 2):
        q("gx", gq, "NOCONTENT", "LIMIT", 0, 1000, "DIALECT", d, "PARAMS", 2, "u", "km")
for pv in [("abc", "48", "5"), ("2", "abc", "5"), ("2", "48", "abc"), ("nan", "48", "5"),
           ("2", "48", "nan"), ("2", "48", "-inf"), ("2", "48", "0x10"), ("2", "91", "5"),
           ("2", "1e1", "9000")]:
    q("gx", "@loc:[$a $b $c km]", "PARAMS", 6, "a", pv[0], "b", pv[1], "c", pv[2], "NOCONTENT",
      "DIALECT", 2)
q("gx", "@loc:[$a $b $c km]", "PARAMS", 4, "a", 1, "b", 2, "NOCONTENT", "DIALECT", 2)
q("gx", "@loc:[$a 48.85 $c]", "PARAMS", 4, "a", 1, "c", 2, "NOCONTENT", "DIALECT", 2)
q("gx", "@loc:[2 48 5 $u]", "PARAMS", 2, "u", "xx", "NOCONTENT", "DIALECT", 2)
for gf in [["loc", 1, 2], ["loc"], [], ["loc", 1, 2, 3, "km", 5], ["loc", "x", 2, 3, "km"],
           ["loc", 1, "x", 3, "km"], ["loc", 1, 2, "x", "km"], ["loc", 1, 2, "inf", "km"],
           ["loc", "inf", 2, 3, "km"], ["loc", 1, 2, -3, "km"], ["loc", 1, 2, 0, "km"],
           ["loc", 1, 2, 3, "xx"], ["loc", 1, 200, 3, "km"], ["loc", 1, 2, "nan", "km"],
           ["loc", 1, 2, "", "km"], ["loc", 1, 2, " 3", "km"], ["loc", 1, 2, "3 ", "km"],
           ["loc", 1, 2, "0x3", "km"], ["loc", 1, 2, "1e400", "km"], ["loc", "nan", 2, 3, "km"],
           ["loc", 1, 2, 3, "KM"], ["loc", 100, 1, 3000000, "M"]]:
    q("gx", "*", "NOCONTENT", "GEOFILTER", *gf)
q("gx", "foo(", "NOCONTENT", "GEOFILTER", "loc", 1, 2, -3, "km")
q("gx", "*", "NOCONTENT", "GEOFILTER", "loc", 1, 2, -3, "km", "LIMIT", "x", "y")
q("gx", "*", "NOCONTENT", "GEOFILTER", "loc", 1, 2, 3, "km", "GEOFILTER", "loc", 1, 2, 3, "xx")

EXPLAINS = ["@loc:[2.35 48.85 500 km]", "@loc:[2.35 48.85 500 KM]", "@loc:[-2.35 -48.85 1e10 Km]",
            "@loc:[2.123456789 48.85 0.0000001 m]", "@loc:[2.35 48.85 inf km]",
            "@loc:[2.35 48.85 500 km] -@loc:[1 2 3 m]", "@loc:[2.35 48.85 5 km] => {$weight: 3}",
            "@loc:[2.35 48.85 500 mi] | @t:{a}", "ismissing(@l2) -ismissing(@l2)", "@n:[1 2]",
            "@t:{a}", "*", "hello world"]

AGGS = [
    ["gx", "@loc:[2.35 48.85 1000 km]", "LOAD", 1, "@loc", "SORTBY", 2, "@loc", "ASC",
     "LIMIT", 0, 1000],
    ["gx", "*", "LOAD", 2, "@loc", "@l2", "FILTER", "exists(@l2)", "APPLY",
     "geodistance(@loc, @l2)", "AS", "d", "SORTBY", 2, "@d", "ASC"],
    ["gx", "@loc:[2.35 48.85 1000 km]", "APPLY", "geodistance(@loc, 2.35, 48.85)", "AS", "d",
     "SORTBY", 2, "@d", "DESC", "LIMIT", 0, 5],
    ["gx", "@loc:[2.35 48.85 1000 km]", "GROUPBY", 1, "@t", "REDUCE", "COUNT", 0, "AS", "c",
     "SORTBY", 2, "@t", "ASC"],
    ["gx", "*", "SORTBY", 2, "@l2", "DESC", "LIMIT", 0, 4],
    ["gx", "*", "GEOFILTER", "loc", 1, 2, 3, "km"],
]

INFO_KEYS = ["index_name", "index_options", "index_definition", "attributes", "num_docs",
             "hash_indexing_failures", "indexing", "percent_indexed", "Index Errors",
             "field statistics"]


def norm_info(v):
    t, x = v
    if t == "-":
        return v
    if t == "*":
        pairs = [(plain(x[i]), x[i + 1]) for i in range(0, len(x), 2)]
    else:
        pairs = [(plain(a), b) for a, b in x]
    return [(k, repr(b)) for k, b in pairs if k in INFO_KEYS]


def no_last_key(info):
    """The LAST failure of a scan depends on the keyspace iteration order."""
    import re
    out = []
    for k, v in info:
        v = re.sub(r"last indexing error key'\), \('\$', b'[^']*'", "KEY", v)
        v = re.sub(r"last indexing error'\), \('[+$]', b?'[^']*'", "ERR", v)
        out.append((k, v))
    return out


def norm_agg(v, args):
    """Rows compared as a multiset unless the pipeline ends in SORTBY over a
    unique key (dreads and redis:8 group in different orders)."""
    t, x = v
    if t == "-" or t not in "*%":
        return v
    if t == "*":
        return ("agg", repr(x[0]), sorted(repr(e) for e in x[1:]))
    d = {plain(a): b for a, b in x}
    rs = d.get("results", (None, []))[1] or []
    return ("agg3", repr(d.get("total_results")), sorted(repr(e) for e in rs))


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
                for dl in (1, 2):
                    r, d = both(cmd, "gx", e, "DIALECT", dl)
                    check(cmd, [e, dl], r, d)
        for a in AGGS:
            r, d = both("FT.AGGREGATE", *a)
            check("AGGREGATE", a, norm_agg(r, a), norm_agg(d, a))
        for ix in INDEXES:
            r, d = both("FT.INFO", ix[0])
            check("INFO", [ix[0]], no_last_key(norm_info(r)), no_last_key(norm_info(d)))
        for bad in (["gb", "SCHEMA", "loc", "GEO", "INDEXEMPTY"], ["gb", "SCHEMA", "loc", "GEO", "UNF"],
                    ["gb", "SCHEMA", "loc", "GEO", "CASESENSITIVE"], ["gb", "SCHEMA", "loc", "GEO",
                    "SEPARATOR", ","], ["gb", "SCHEMA", "loc", "GEO", "NOSTEM"],
                    ["gb", "SCHEMA", "loc", "GEO", "WITHSUFFIXTRIE"],
                    ["gb", "SCHEMA", "loc", "GEO", "SORTABLE", "UNF", "NOINDEX", "INDEXMISSING"]):
            r, d = both("FT.CREATE", *bad)
            check("CREATE", bad, r, d)
            if r == ("+", "OK"):
                r, d = both("FT.INFO", "gb")
                check("INFO", ["gb"], norm_info(r), norm_info(d))
            both("FT.DROPINDEX", "gb")

    # maintenance under a live index
    R, Dd = Raw(rp), Raw(dp)

    def both(*a):
        return R.cmd(*a), Dd.cmd(*a)

    probe = [["gx", "@loc:[2.35 48.85 50 km]", "NOCONTENT", "LIMIT", 0, 1000],
             ["gx", "ismissing(@l2)", "NOCONTENT", "LIMIT", 0, 1000, "DIALECT", 2],
             ["gz", "ismissing(@loc)", "NOCONTENT", "LIMIT", 0, 1000, "DIALECT", 2],
             ["gx", "*", "SORTBY", "loc", "LIMIT", 0, 3, "RETURN", 1, "loc"]]
    steps = [("HSET", "gd:{w}1", "loc", "2.36,48.86", "t", "a"),
             ("HSET", "gd:{w}1", "loc", "bad"),
             ("HSET", "gd:{w}1", "loc", "2.37,48.87"),
             ("HSET", "gd:{w}2", "loc", "2.35,48.85", "l2", "1,1"),
             ("HDEL", "gd:{w}2", "l2"),
             ("HDEL", "gd:{w}1", "loc"),
             ("RENAME", "gd:{w}2", "gd:{w}3"),
             ("DEL", "gd:{w}3")]
    for st in steps:
        both(*st)
        for a in probe:
            r, d = both("FT.SEARCH", *a)
            total += 1
            if norm_search(r, a) != norm_search(d, a):
                fails += 1
                print("DIFF after", st, a)
                print("   redis :", plain(r))
                print("   dreads:", plain(d))
    r, d = both("FT.INFO", "gx")
    total += 1
    if no_last_key(norm_info(r)) != no_last_key(norm_info(d)):
        fails += 1
        print("DIFF INFO after writes\n   redis :", norm_info(r), "\n   dreads:", norm_info(d))
    if "--keep" not in sys.argv:
        for c in (R, Dd):
            for ix in INDEXES:
                c.cmd("FT.DROPINDEX", ix[0])
            for k in list(DOCS) + ["gd:{w}1", "gd:{w}2", "gd:{w}3"]:
                c.cmd("DEL", k)
    print("ft_geo_diff: %d checks, %d diffs" % (total, fails))
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
