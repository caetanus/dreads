#!/usr/bin/env python3
# Differential test of LANGUAGE (F2c) against a stock redis:8 (the wire oracle,
# black box): an index per language over that language's words (from a word
# file per language), documents carrying LANGUAGE_FIELD values (valid, invalid,
# other languages, any case), FT.SEARCH with and without LANGUAGE (and an
# unknown one), FT.EXPLAIN and FT.INFO's default_language / language_field.
#
#   ft_lang_diff.py <redis_port> <dreads_port> <voc dir> [--seed N] [--langs a,b] [-v]
import os
import random
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ft_diff import Raw  # noqa: E402

VERBOSE = "-v" in sys.argv
SEED = int(sys.argv[sys.argv.index("--seed") + 1]) if "--seed" in sys.argv else 1
LANGS = ("arabic armenian basque catalan danish dutch english finnish french german greek hindi hungarian "
         "indonesian irish italian lithuanian nepali norwegian portuguese romanian russian serbian spanish "
         "swedish tamil turkish yiddish").split()
if "--langs" in sys.argv:
    LANGS = sys.argv[sys.argv.index("--langs") + 1].split(",")
rnd = random.Random(SEED)


def words_of(vdir, lang, n=300):
    with open(os.path.join(vdir, lang + ".txt"), encoding="utf-8") as f:
        ws = [w.strip() for w in f if w.strip() and " " not in w.strip()]
    return rnd.sample(ws, min(n, len(ws)))


def main():
    rp, dp, vdir = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
    fails = total = 0
    R, D = Raw(rp), Raw(dp)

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
        print("   redis :", repr(r)[:600])
        print("   dreads:", repr(d)[:600])

    for li, lang in enumerate(LANGS):
        ws = words_of(vdir, lang)
        other = rnd.choice([x for x in LANGS if x != lang])
        ix = "lx_" + lang
        pre = "lx%d:" % li
        for c in (R, D):
            c.cmd("FT.DROPINDEX", ix, "DD")
            assert c.cmd("FT.CREATE", ix, "LANGUAGE", rnd.choice([lang, lang.upper()]), "LANGUAGE_FIELD", "lg",
                         "PREFIX", 1, pre, "SCHEMA", "t", "TEXT") == ("+", "OK")
        time.sleep(0.2)
        docs = []
        for i in range(60):
            t = " ".join(rnd.choice(ws) for _ in range(rnd.randint(1, 5)))
            lg = rnd.choice([None, None, lang, other, other.upper(), "klingon", ""])
            docs.append((pre + str(i), t, lg))
        for c in (R, D):
            for k, t, lg in docs:
                if lg is None:
                    c.cmd("HSET", k, "t", t)
                else:
                    c.cmd("HSET", k, "t", t, "lg", lg)
        time.sleep(0.3)
        total += 1
        info = []
        for c in (R, D):
            x = c.cmd("FT.INFO", ix)[1]
            kv = dict(zip([e[1] for e in x[0::2]], x[1::2]))
            d = kv.get("index_definition") or kv.get(b"index_definition")
            info.append(repr([d[1][i:i + 2] for i in range(0, len(d[1]), 2)
                              if d[1][i][1] in ("default_language", "language_field")]))
        if info[0] != info[1]:
            fails += 1
            print("DIFF INFO", lang, info[0], info[1])
        for _ in range(25):
            q = rnd.choice(ws)
            if rnd.random() < 0.3:
                q = "%s|%s" % (q, rnd.choice(ws))
            extra = []
            r = rnd.random()
            if r < 0.3:
                extra = ["LANGUAGE", other]
            elif r < 0.35:
                extra = ["LANGUAGE", "klingon"]
            check("SEARCH %s %s %s" % (lang, q, extra), "FT.SEARCH", ix, q, "NOCONTENT", "SORTBY", "t",
                  "LIMIT", 0, 100, *extra)
            if rnd.random() < 0.3:
                check("EXPLAIN %s %s" % (lang, q), "FT.EXPLAIN", ix, q, *extra)
        for c in (R, D):
            c.cmd("FT.DROPINDEX", ix, "DD")
    print("ft_lang_diff: %d checks, %d diffs" % (total, fails))
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
