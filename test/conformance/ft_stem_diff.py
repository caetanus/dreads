#!/usr/bin/env python3
# Differential test of the LANGUAGE stemmers (F2c) against a stock redis:8 (the
# wire oracle, black box): redis:8's FT.EXPLAIN of a word shows its stem as
# `+stem(expanded)`; the dreads stemmers run alone through test/stem_driver.d
# (no server needed) over the same words.
#
#   ft_stem_diff.py <redis_port> <language> <words file> <stem driver> [-v] [--max N]
#
# Build the driver:
#   ldc2 -O -I source test/stem_driver.d source/dreads/ftstem.d \
#        source/dreads/fttext.d source/dreads/stem/*.d -of=<driver>
# Words: one per line, lowercase (e.g. the Snowball project's published test
# vocabularies — input words only).
import re
import subprocess
import sys

import redis

VERBOSE = "-v" in sys.argv
MAX = int(sys.argv[sys.argv.index("--max") + 1]) if "--max" in sys.argv else 0
EXP = re.compile(r"^UNION \{\n  (.*)\n  \+(.*)\(expanded\)\n")


def main():
    port, lang, wfile, driver = int(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4]
    words = []
    with open(wfile, encoding="utf-8") as f:
        for line in f:
            w = line.strip()
            if w and " " not in w:
                words.append(w)
    if MAX:
        words = words[:MAX]
    r = redis.Redis(port=port, protocol=2)
    ix = "stemdiff_" + lang
    try:
        r.execute_command("FT.DROPINDEX", ix)
    except redis.ResponseError:
        pass
    r.execute_command("FT.CREATE", ix, "LANGUAGE", lang, "PREFIX", 1, "stemdiff_nodoc:", "SCHEMA", "t", "TEXT")
    oracle = {}
    for i in range(0, len(words), 2000):
        p = r.pipeline(transaction=False)
        chunk = words[i:i + 2000]
        for w in chunk:
            p.execute_command("FT.EXPLAIN", ix, w)
        for w, x in zip(chunk, p.execute(raise_on_error=False)):
            if isinstance(x, Exception):
                continue
            x = x.decode() if isinstance(x, bytes) else x
            m = EXP.match(x)
            if m and m.group(1) == w:
                oracle[w] = m.group(2)
    r.execute_command("FT.DROPINDEX", ix)
    ws = [w for w in words if w in oracle]
    out = subprocess.run([driver, lang], input="\n".join(ws) + "\n", capture_output=True, text=True).stdout
    mine = out.split("\n")
    bad = 0
    for w, m in zip(ws, mine):
        if m != oracle[w]:
            bad += 1
            if VERBOSE or bad <= 30:
                print("DIFF %s: redis %s dreads %s" % (w, oracle[w], m))
    print("ft_stem_diff %s: %d words, %d diffs" % (lang, len(ws), bad))
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
