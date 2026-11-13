#!/usr/bin/env python3
# Differential test of FT.SEARCH ... WITHSCORES EXPLAINSCORE (F2b) against a
# stock redis:8 (the wire oracle, black box): every scorer over terms, stems,
# unions, intersections, phrases, prefixes, optional terms, TAG / NUMERIC
# filters and `*`, with field weights, in RESP2 and RESP3 — the explanation
# trees must match line for line.
#
#   ft_explain_diff.py <redis_port> <dreads_port> [--seed N] [-v]
import os
import random
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ft_diff import Raw  # noqa: E402

VERBOSE = "-v" in sys.argv
SEED = int(sys.argv[sys.argv.index("--seed") + 1]) if "--seed" in sys.argv else 1
rnd = random.Random(SEED)

WORDS = ["hello", "world", "running", "run", "runs", "fox", "foxes", "peace", "there", "quick", "brown"]
SCORERS = ["BM25STD", "TFIDF", "BM25", "DISMAX", "TFIDF.DOCNORM", "BM25STD.NORM", "BM25STD.TANH",
           "DOCSCORE", "HAMMING"]
QUERIES = ["hello", "hello world", "hello|world", "run", "running", '"hello world"', "@g:{a}", "@n:[1 5]",
           "hel*", "~hello world", "hello @g:{a}", "*", "@t:fox", "fox|@g:{b}", "(hello|fox) world",
           "hello -world", "@u:(quick|brown)", "foxes", "hello ~world", "~(hello world)", "~@n:[1 3] hello",
           "@n:[0 0] hello", "-fox ~world hello", "~hello|fox"]


def doc():
    return {"t": " ".join(rnd.choice(WORDS) for _ in range(rnd.randint(1, 6))),
            "u": " ".join(rnd.choice(WORDS) for _ in range(rnd.randint(0, 4))),
            "g": rnd.choice("abc"), "n": rnd.randint(0, 9)}


DOCS = {"x:%d" % i: doc() for i in range(25)}


def main():
    rp, dp = int(sys.argv[1]), int(sys.argv[2])
    fails = total = 0
    for c in (Raw(rp), Raw(dp)):
        c.cmd("FT.DROPINDEX", "ix")
        for k in DOCS:
            c.cmd("DEL", k)
        assert c.cmd("FT.CREATE", "ix", "PREFIX", 1, "x:", "SCHEMA", "t", "TEXT", "WEIGHT", 2, "u", "TEXT",
                     "g", "TAG", "n", "NUMERIC") == ("+", "OK")
    time.sleep(0.5)
    for c in (Raw(rp), Raw(dp)):
        for k, d in DOCS.items():
            args = []
            for f, v in d.items():
                if v != "":
                    args += [f, v]
            c.cmd("HSET", k, *args)
    time.sleep(0.5)
    for proto in (2, 3):
        R, D = Raw(rp, proto), Raw(dp, proto)
        for sc in SCORERS:
            for q in QUERIES:
                a = ["ix", q, "WITHSCORES", "EXPLAINSCORE", "NOCONTENT", "SCORER", sc, "LIMIT", 0, 50]
                r, d = R.cmd("FT.SEARCH", *a), D.cmd("FT.SEARCH", *a)
                total += 1
                if r == d:
                    if VERBOSE:
                        print("ok  ", proto, sc, q)
                    continue
                fails += 1
                print("DIFF RESP%d %s %s" % (proto, sc, q))
                print("   redis :", repr(r)[:900])
                print("   dreads:", repr(d)[:900])
    r, d = Raw(rp).cmd("FT.SEARCH", "ix", "hello", "EXPLAINSCORE"), Raw(dp).cmd("FT.SEARCH", "ix", "hello", "EXPLAINSCORE")
    total += 1
    if r != d:
        fails += 1
        print("DIFF no WITHSCORES:", r, d)
    if "--keep" not in sys.argv:
        for c in (Raw(rp), Raw(dp)):
            c.cmd("FT.DROPINDEX", "ix")
            for k in DOCS:
                c.cmd("DEL", k)
    print("ft_explain_diff: %d checks, %d diffs" % (total, fails))
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
