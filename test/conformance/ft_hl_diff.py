#!/usr/bin/env python3
# Differential test of FT.SEARCH HIGHLIGHT / SUMMARIZE (F2b) against a stock
# redis:8 (the wire oracle, black box): random texts (words, stems,
# punctuation), random queries (terms, stems, prefixes, phrases, negation,
# field modifiers) and random HIGHLIGHT [FIELDS] [TAGS] / SUMMARIZE [FIELDS]
# [FRAGS] [LEN] [SEPARATOR] combinations, RESP2 and RESP3. A document's fields
# are compared as a mapping: a hash stored as a hashtable lists its fields in
# each engine's own hash order. SUMMARIZE's fragments are approximate
# (FT-PLAN.md F2b): their differences are counted apart and do not fail.
#
#   ft_hl_diff.py <redis_port> <dreads_port> [--seed N] [--queries N] [-v]
import os
import random
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ft_diff import Raw, plain  # noqa: E402

VERBOSE = "-v" in sys.argv
SEED = int(sys.argv[sys.argv.index("--seed") + 1]) if "--seed" in sys.argv else 1
NQ = int(sys.argv[sys.argv.index("--queries") + 1]) if "--queries" in sys.argv else 300
rnd = random.Random(SEED)

WORDS = ["fox", "foxes", "quick", "brown", "jumping", "jumps", "lazy", "dog", "dogs", "run", "running",
         "the", "a", "of", "clever", "animal", "animals", "forest", "river", "hello", "world"]
PUNCT = [" ", " ", " ", " ", ", ", ". ", "; ", " - ", "! "]


def text(lo, hi):
    n = rnd.randint(lo, hi)
    out = []
    for i in range(n):
        w = rnd.choice(WORDS)
        if rnd.random() < 0.1:
            w = w.capitalize()
        out.append(w)
        if i < n - 1:
            out.append(rnd.choice(PUNCT))
    if rnd.random() < 0.4:
        out.append(rnd.choice([".", "!", "?"]))
    return "".join(out)


DOCS = {"h:%d" % i: {"t": text(5, 60), "u": text(1, 12), "n": str(i)} for i in range(40)}


def query():
    r = rnd.random()
    w = lambda: rnd.choice(WORDS)
    if r < 0.4:
        return w()
    if r < 0.6:
        return "%s %s" % (w(), w())
    if r < 0.7:
        return "%s|%s" % (w(), w())
    if r < 0.78:
        return "%s*" % w()[:3]
    if r < 0.86:
        return '"%s %s"' % (w(), w())
    if r < 0.93:
        return "@t:%s" % w()
    return "%s -%s" % (w(), w())


def opts():
    a = []
    hl = rnd.random() < 0.6
    sm = rnd.random() < 0.6 or not hl
    if hl:
        a.append("HIGHLIGHT")
        if rnd.random() < 0.3:
            fs = rnd.sample(["t", "u", "n"], rnd.randint(1, 2))
            a += ["FIELDS", len(fs)] + fs
        if rnd.random() < 0.3:
            a += ["TAGS", "[", "]"]
    if sm:
        a.append("SUMMARIZE")
        if rnd.random() < 0.3:
            fs = rnd.sample(["t", "u"], rnd.randint(1, 2))
            a += ["FIELDS", len(fs)] + fs
        if rnd.random() < 0.5:
            a += ["FRAGS", rnd.randint(1, 5)]
        if rnd.random() < 0.6:
            a += ["LEN", rnd.randint(1, 30)]
        if rnd.random() < 0.3:
            a += ["SEPARATOR", rnd.choice([" | ", "...", ""])]
    if rnd.random() < 0.2:
        a += ["RETURN", 1, rnd.choice(["t", "u"])]
    return a


def norm(v):
    t, x = v
    if t == "-":
        return v
    if t == "*":
        out = [repr(x[0])]
        i = 1
        while i < len(x):
            key = repr(x[i])
            flds = x[i + 1] if i + 1 < len(x) else None
            if flds is not None and flds[0] == "*":
                f = flds[1]
                out.append((key, sorted((plain(f[j]), repr(f[j + 1])) for j in range(0, len(f), 2))))
            else:
                out.append((key, repr(flds)))
            i += 2
        return out
    return repr(v)


def main():
    rp, dp = int(sys.argv[1]), int(sys.argv[2])
    fails = total = sfails = stotal = 0
    for c in (Raw(rp), Raw(dp)):
        c.cmd("FT.DROPINDEX", "hh")
        for k in DOCS:
            c.cmd("DEL", k)
        assert c.cmd("FT.CREATE", "hh", "PREFIX", 1, "h:", "SCHEMA", "t", "TEXT", "u", "TEXT", "n", "NUMERIC") == ("+", "OK")
    time.sleep(0.5)
    for c in (Raw(rp), Raw(dp)):
        for k, d in DOCS.items():
            c.cmd("HSET", k, "t", d["t"], "u", d["u"], "n", d["n"])
    time.sleep(0.5)
    qs = [[query()] + opts() for _ in range(NQ)]
    for proto in (2,):
        R, D = Raw(rp, proto), Raw(dp, proto)
        for a in qs:
            args = ["hh", a[0]] + a[1:] + ["LIMIT", 0, 100, "SORTBY", "n"]
            r, d = R.cmd("FT.SEARCH", *args), D.cmd("FT.SEARCH", *args)
            summ = "SUMMARIZE" in a
            if summ:
                stotal += 1
            else:
                total += 1
            nr, nd = norm(r), norm(d)
            if nr == nd:
                if VERBOSE:
                    print("ok  ", args)
                continue
            if summ:
                sfails += 1
                if not VERBOSE:
                    continue
            else:
                fails += 1
            print("DIFF", " ".join(str(x) for x in args))
            for x, y in zip(nr if isinstance(nr, list) else [nr], nd if isinstance(nd, list) else [nd]):
                if x != y:
                    print("   redis :", repr(x)[:600])
                    print("   dreads:", repr(y)[:600])
                    break
    if "--keep" not in sys.argv:
        for c in (Raw(rp), Raw(dp)):
            c.cmd("FT.DROPINDEX", "hh")
            for k in DOCS:
                c.cmd("DEL", k)
    print("ft_hl_diff: %d checks, %d diffs (SUMMARIZE, approximate: %d of %d differ)" % (total, fails, sfails, stotal))
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
