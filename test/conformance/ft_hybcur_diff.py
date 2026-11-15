#!/usr/bin/env python3
# Differential test of FT.HYBRID ... WITHCURSOR against a stock redis:8 (the
# wire oracle, black box): the reply's two cursors (SEARCH, VSIM), each read to
# its end. redis:8 breaks score ties in no fixed order, so per cursor the
# pages' totals and sizes are compared, and the rows as a multiset.
#
#   ft_hybcur_diff.py <redis_port> <dreads_port> [--seed N] [--queries N] [-v]
import os
import random
import struct
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ft_diff import Raw  # noqa: E402

VERBOSE = "-v" in sys.argv
SEED = int(sys.argv[sys.argv.index("--seed") + 1]) if "--seed" in sys.argv else 1
NQ = int(sys.argv[sys.argv.index("--queries") + 1]) if "--queries" in sys.argv else 120
rnd = random.Random(SEED)
WORDS = "alpha beta gamma delta epsilon zeta eta theta iota kappa".split()


def vec(r):
    return struct.pack("2f", round(r.uniform(-5, 5), 2), round(r.uniform(-5, 5), 2))


def opts():
    a = ["SEARCH", " ".join(rnd.sample(WORDS, rnd.randint(1, 2))) if rnd.random() < 0.8 else rnd.choice(WORDS) + "|" + rnd.choice(WORDS)]
    if rnd.random() < 0.4:
        a += ["YIELD_SCORE_AS", "ts"]
    a += ["VSIM", "@v", "$q"]
    r = rnd.random()
    if r < 0.3:
        a += ["KNN", 2, "K", rnd.randint(1, 30)]
    elif r < 0.45:
        a += ["RANGE", 2, "RADIUS", rnd.choice([5, 20, 60])]
    if rnd.random() < 0.4:
        a += ["YIELD_SCORE_AS", "vs"]
    if rnd.random() < 0.3:
        a += ["COMBINE", "RRF", 2, "WINDOW", rnd.randint(1, 30)]
    if rnd.random() < 0.4:
        a += ["LOAD"] + rnd.choice([[1, "@n"], [2, "@t", "@n"], [1, "@__key"], ["*"]])
    a += ["PARAMS", 2, "q", vec(rnd), "WITHCURSOR"]
    if rnd.random() < 0.7:
        a += ["COUNT", rnd.randint(1, 12)]
    return a


def drain(c, idx, cid):
    pages = []
    for _ in range(100):
        r = c.cmd("FT.CURSOR", "READ", idx, cid)
        if r[0] != "*":
            pages.append(("err", r))
            break
        body = r[1][0][1]
        pages.append((body[0][1], tuple(repr(x) for x in body[1:])))
        cid = r[1][1][1]
        if cid == 0:
            break
    return pages


def summary(pages):
    return [(p[0], len(p[1])) for p in pages], sorted(x for p in pages for x in p[1])


def main():
    rp, dp = int(sys.argv[1]), int(sys.argv[2])
    R, D = Raw(rp), Raw(dp)
    for c in (R, D):
        c.cmd("FT.DROPINDEX", "hc", "DD")
        c.cmd("FT.CREATE", "hc", "PREFIX", 1, "hc:", "SCHEMA", "t", "TEXT", "n", "NUMERIC", "v", "VECTOR", "FLAT", 6,
              "TYPE", "FLOAT32", "DIM", 2, "DISTANCE_METRIC", "L2")
    time.sleep(0.3)
    dr = random.Random(SEED + 99)
    docs = [(" ".join(dr.choice(WORDS) for _ in range(dr.randint(1, 8))), str(i), vec(dr)) for i in range(60)]
    for c in (R, D):
        for i, (t, n, v) in enumerate(docs):
            c.cmd("HSET", "hc:%d" % i, "t", t, "n", n, "v", v)
    time.sleep(1.0)
    checks = fails = 0
    for _ in range(NQ):
        a = opts()
        r, d = R.cmd("FT.HYBRID", "hc", *a), D.cmd("FT.HYBRID", "hc", *a)
        checks += 1
        if r[0] != "*" or d[0] != "*":
            if r != d:
                fails += 1
                print("DIFF", a, "\n   redis :", repr(r)[:300], "\n   dreads:", repr(d)[:300])
            continue
        names_r = [x[1] for x in r[1][0::2]]
        names_d = [x[1] for x in d[1][0::2]]
        if names_r != names_d:
            fails += 1
            print("DIFF shape", a, names_r, names_d)
            continue
        for i in (0, 1):
            checks += 1
            sr = summary(drain(R, "hc", r[1][2 * i + 1][1]))
            sd = summary(drain(D, "hc", d[1][2 * i + 1][1]))
            if sr != sd:
                fails += 1
                print("DIFF", names_r[i], a)
                print("   redis :", sr[0], repr(sr[1])[:500])
                print("   dreads:", sd[0], repr(sd[1])[:500])
            elif VERBOSE:
                print("ok  ", names_r[i], a)
    for c in (R, D):
        c.cmd("FT.DROPINDEX", "hc", "DD")
    print("ft_hybcur_diff: %d checks, %d diffs" % (checks, fails))
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
