#!/usr/bin/env python3
# Differential fuzz of the glob syntax (KEYS / SCAN MATCH / PUBSUB CHANNELS / ACL /
# CONFIG GET share one matcher) against a stock redis:8: random patterns over the
# metacharacters `* ? [ ] ^ - \` and a few literals, against a fixed set of keys,
# in database 9 of both servers (FLUSHDB'd). Every KEYS answer must be the same set.
#
#   glob_diff.py <redis_port> <dreads_port> [n_patterns] [-v]
import random
import sys

import redis

R = redis.Redis(port=int(sys.argv[1]), db=9, protocol=2)
D = redis.Redis(port=int(sys.argv[2]), db=9, protocol=2)
N = int(sys.argv[3]) if len(sys.argv) > 3 and sys.argv[3].isdigit() else 4000
VERBOSE = "-v" in sys.argv
rnd = random.Random(42)
LIT = "abc"
META = "*?[]^-\\"
KEYS = set()
for _ in range(400):
    KEYS.add("".join(rnd.choice(LIT + "[]^-\\*?") for _ in range(rnd.randint(0, 5))))
for _ in range(200):
    KEYS.add("".join(rnd.choice(LIT + "Zz09\xff[]-*") for _ in range(rnd.randint(1, 9))))
KEYS |= {"", "a", "b", "-", "]", "[", "^", "\\", "a-c", "a]", "[a]", "\\a", "abc", "aXc", "a\\b"}
for c in (R, D):
    c.flushdb()
    p = c.pipeline(transaction=False)
    for k in KEYS:
        p.set(k, 1)
    p.execute()
PATS = ["a[bc", "a[", "[", "[]", "[]a]", "[^]a]", "[a-]", "[-a]", "[z-a]", "[a-c]", "[^a-c]",
        "\\", "a\\", "\\*", "\\?", "\\[", "[\\]]", "[a\\-c]", "[\\", "[^", "[^]", "*[", "*\\",
        "[a-", "[a-\\]", "[]-a]", "*[]*", "?[^-]", "[[]", "[]]", "[^^]", "[a^]"]
for _ in range(N):
    PATS.append("".join(rnd.choice(LIT + META + META) for _ in range(rnd.randint(1, 7))))
for _ in range(N // 2):  # longer, with bytes past the ASCII range and range ends
    PATS.append("".join(rnd.choice(LIT + META + "Zz09\xff") for _ in range(rnd.randint(4, 14))))
diffs = 0
for pat in PATS:
    a = set(R.keys(pat))
    b = set(D.keys(pat))
    if a != b:
        diffs += 1
        if diffs <= 25 or VERBOSE:
            print("DIFF %r\n   redis only : %s\n   dreads only: %s" % (pat, sorted(a - b)[:6], sorted(b - a)[:6]))
# the other users of the matcher, over a sample of the patterns
SAMPLE = PATS[:40] + rnd.sample(PATS[40:], 160)
checks = 0


def report(kind, pat, a, b):
    global diffs
    if a != b:
        diffs += 1
        print("DIFF %s %r\n   redis : %s\n   dreads: %s" % (kind, pat, sorted(a)[:6], sorted(b)[:6]))


def scan_all(c, pat, fn="scan"):
    out, cur = set(), 0
    while True:
        if fn == "scan":
            cur, ks = c.scan(cur, match=pat, count=50)
        else:
            cur, ks = c.hscan("gh", cur, match=pat, count=50)
            ks = ks.keys()
        out |= set(ks)
        if cur == 0:
            return out


for c in (R, D):
    c.hset("gh", mapping={k: 1 for k in list(KEYS)[:150] if k})
for pat in SAMPLE:
    checks += 2
    report("SCAN", pat, scan_all(R, pat), scan_all(D, pat))
    report("HSCAN", pat, scan_all(R, pat, "hscan"), scan_all(D, pat, "hscan"))
# PSUBSCRIBE delivery and PUBSUB CHANNELS (channels = a sample of the keys)
CH = [k for k in list(KEYS)[:60] if k]
for pat in SAMPLE[:60]:
    got = []
    for c in (R, D):
        ps = c.pubsub()
        ps.psubscribe(pat)
        ps.get_message(timeout=1)
        sub = c.pubsub()
        sub.subscribe(*CH)
        for _ in CH:
            sub.get_message(timeout=1)
        chans = set(c.pubsub_channels(pat))
        for ch in CH:
            c.publish(ch, "x")
        rcv = set()
        while True:
            m = ps.get_message(timeout=0.2)
            if m is None:
                break
            if m["type"] == "pmessage":
                rcv.add(m["channel"])
        ps.close()
        sub.close()
        got.append((rcv, chans))
    checks += 2
    report("PSUBSCRIBE", pat, got[0][0], got[1][0])
    report("PUBSUB CHANNELS", pat, got[0][1], got[1][1])
# ACL key patterns (ACL DRYRUN answers OK or the denial)
for pat in SAMPLE[:60]:
    res = []
    for c in (R, D):
        c.execute_command("ACL", "SETUSER", "globu", "reset", "on", "nopass", "+get", "~" + pat)
        ok = set()
        for k in list(KEYS)[:80]:
            if c.execute_command("ACL", "DRYRUN", "globu", "GET", k) in (b"OK", "OK"):
                ok.add(k)
        c.execute_command("ACL", "DELUSER", "globu")
        res.append(ok)
    checks += 1
    report("ACL ~", pat, res[0], res[1])
for c in (R, D):
    c.flushdb()
print("glob_diff: %d patterns (KEYS) + %d checks (SCAN/HSCAN/PSUBSCRIBE/PUBSUB/ACL), %d differ"
      % (len(PATS), checks, diffs))
sys.exit(1 if diffs else 0)
