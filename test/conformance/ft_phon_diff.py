#!/usr/bin/env python3
# Differential test of PHONETIC fields (F2b) against a stock redis:8 (the wire
# oracle, black box): documents of sound-alike names and words in phonetic
# fields (weighted, NOSTEM, French matcher) next to plain ones; queries with
# words, unions, phrases, prefixes, field modifiers, `$phonetic` attributes,
# VERBATIM, synonyms — FT.SEARCH (WITHSCORES, EXPLAINSCORE, scorers) and
# FT.EXPLAIN. (redis:8's FT.INFO num_terms carries over dropped indexes: not
# compared.)
#
#   ft_phon_diff.py <redis_port> <dreads_port> [--seed N] [--queries N] [-v]
import os
import random
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ft_diff import Raw  # noqa: E402

VERBOSE = "-v" in sys.argv
SEED = int(sys.argv[sys.argv.index("--seed") + 1]) if "--seed" in sys.argv else 1
NQ = int(sys.argv[sys.argv.index("--queries") + 1]) if "--queries" in sys.argv else 400
rnd = random.Random(SEED)

WORDS = ["smith", "smyth", "schmidt", "john", "jon", "jean", "thompson", "tomson", "catherine", "kathryn",
         "philip", "filip", "knight", "night", "phone", "fone", "ox", "ochs", "running", "runner", "caesar",
         "sugar", "wright", "right", "write", "xavier", "gnome", "nome", "edge", "laugh", "thumb", "dumb",
         "the", "a", "of", "michael", "mitchell", "hugh", "hue", "shaw", "chau", "zhao", "jose", "hosay",
         "x", "ab", "abby", "abbey", "photo", "foto", "knife", "nife"]
SCORERS = ["BM25STD", "TFIDF", "BM25", "DISMAX", "TFIDF.DOCNORM"]


def text(lo, hi):
    return " ".join(rnd.choice(WORDS) for _ in range(rnd.randint(lo, hi)))


DOCS = {"ph:%d" % i: {"t": text(1, 6), "u": text(0, 4), "v": text(0, 3), "w": text(0, 3)} for i in range(40)}
INDEX = ["ix_ph", "PREFIX", 1, "ph:", "SCHEMA", "t", "TEXT", "PHONETIC", "dm:en", "u", "TEXT", "WEIGHT", 2,
         "PHONETIC", "dm:fr", "v", "TEXT", "w", "TEXT", "NOSTEM", "PHONETIC", "dm:es"]
PLAIN = ["ix_np", "PREFIX", 1, "ph:", "SCHEMA", "t", "TEXT", "u", "TEXT"]


def word():
    return rnd.choice(WORDS)


def atom():
    r = rnd.random()
    if r < 0.45:
        return word()
    if r < 0.6:
        return "@%s:%s" % (rnd.choice(["t", "u", "v", "w", "t|v", "v|u"]), word())
    if r < 0.7:
        return "%s|%s" % (word(), word())
    if r < 0.78:
        return '"%s %s"' % (word(), word())
    if r < 0.84:
        return "%s*" % word()[:3]
    if r < 0.9:
        return "-%s" % word()
    return "~%s" % word()


def query():
    q = " ".join(atom() for _ in range(rnd.randint(1, 3)))
    if rnd.random() < 0.25:
        v = rnd.choice(["true", "false", "1", "0", "maybe"])
        if rnd.random() < 0.5:
            q = "%s=>{$phonetic: %s}" % (word(), v) + ("" if rnd.random() < 0.5 else " " + atom())
        else:
            q = "@%s:%s=>{$phonetic: %s}" % (rnd.choice(["t", "v", "u|v"]), word(), v)
    return q


def main():
    rp, dp = int(sys.argv[1]), int(sys.argv[2])
    fails = total = 0
    for c in (Raw(rp), Raw(dp)):
        for ix in (INDEX[0], PLAIN[0]):
            c.cmd("FT.DROPINDEX", ix)
        for k in DOCS:
            c.cmd("DEL", k)
        assert c.cmd("FT.CREATE", *INDEX) == ("+", "OK")
        assert c.cmd("FT.CREATE", *PLAIN) == ("+", "OK")
        c.cmd("FT.SYNUPDATE", INDEX[0], "g1", "hue", "shaw")
    time.sleep(0.5)
    for c in (Raw(rp), Raw(dp)):
        for k, d in DOCS.items():
            args = []
            for f, v in d.items():
                if v:
                    args += [f, v]
            c.cmd("HSET", k, *args)
    time.sleep(0.5)

    def check(label, *cmd):
        nonlocal fails, total
        total += 1
        r, d = R.cmd(*cmd), D.cmd(*cmd)
        if r == d:
            if VERBOSE:
                print("ok  ", label)
            return
        fails += 1
        print("DIFF", label)
        print("   redis :", repr(r)[:700])
        print("   dreads:", repr(d)[:700])

    R, D = Raw(rp), Raw(dp)
    for _ in range(NQ):
        q = query()
        ix = INDEX[0] if rnd.random() < 0.9 else PLAIN[0]
        extra = []
        if rnd.random() < 0.1:
            extra.append("VERBATIM")
        if rnd.random() < 0.5:
            extra += ["WITHSCORES", "SCORER", rnd.choice(SCORERS)]
            if rnd.random() < 0.4:
                extra.append("EXPLAINSCORE")
        check("SEARCH %s %s %s" % (ix, q, " ".join(extra)), "FT.SEARCH", ix, q, "NOCONTENT", *extra,
              "LIMIT", 0, 100)
        if rnd.random() < 0.3:
            check("EXPLAIN %s %s" % (ix, q), "FT.EXPLAIN", ix, q)
    if "--keep" not in sys.argv:
        for c in (Raw(rp), Raw(dp)):
            for ix in (INDEX[0], PLAIN[0]):
                c.cmd("FT.DROPINDEX", ix)
            for k in DOCS:
                c.cmd("DEL", k)
    print("ft_phon_diff: %d checks, %d diffs" % (total, fails))
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
