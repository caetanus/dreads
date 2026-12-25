#!/usr/bin/env python3
"""BIN DIR PORT. Raft with big writes: many at once replicate, and one that no frame can
carry is refused with an error; the leader stays and the next write goes on."""
import sys, os, time, threading
exec(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "raft_common.py")).read().split("def state(")[0])
MB = 1 << 20
bad = []


def cluster(shards, base):
    ports = [base, base + 1, base + 2]
    ps = []
    dirs = [os.path.join(BASE, "rbig-%d" % p) for p in ports]
    try:
        for i, p in enumerate(ports):
            shutil.rmtree(dirs[i], ignore_errors=True)
            os.makedirs(dirs[i])
            peers = ",".join("%d@127.0.0.1:%d" % (j + 1, q + 100) for j, q in enumerate(ports) if j != i)
            ps.append(subprocess.Popen([BIN, "--port", str(p), "--shards", str(shards), "--dir", dirs[i],
                "--raft-node-id", str(i + 1), "--raft-port", str(p + 100), "--raft-peers", peers],
                stdout=open(dirs[i] + "/log", "w"), stderr=subprocess.STDOUT))
        lead = leader(ports)

        def ck(what, got, ok):
            if not ok:
                bad.append("%d shards: %s: %r" % (shards, what, got))

        def ask(*a):
            c = C(lead)
            c.s.settimeout(20)
            try:
                return c(*a)
            except Exception as e:
                return repr(e)

        res = [None] * 6
        ts = [threading.Thread(target=lambda i=i: res.__setitem__(i, ask("SET", "m%d" % i, "x" * (20 * MB)))) for i in range(6)]
        [t.start() for t in ts]
        [t.join() for t in ts]
        ck("6 x 20 MB at once", res, res == [b"+OK"] * 6)
        r = ask("SET", "big", "x" * (63 * MB))
        ck("63 MB", r, r == b"+OK")
        r = ask("SET", "big", "x" * (70 * MB))
        ck("70 MB", r[:80], b"too large" in r)
        r = ask("EVAL", "return redis.call('SET',KEYS[1],string.rep('y',50*1024*1024))", 1, "scr")
        ck("50 MB in a script", r[:80], b"too large" in r)
        c = C(lead)
        c.s.settimeout(20)
        c("MULTI")
        for i in range(2):
            c("SET", "{t}%d" % i, "x" * (35 * MB))
        r = c("EXEC")
        ck("70 MB in a transaction", r[:80], b"too large" in r)
        r = c("SET", "small", "1")
        ck("the next write", r, r == b"+OK")
        ck("the leader", None, ask("RAFT", "STATUS")[1] == b"leader")
        want = [b":%d" % (20 * MB)] * 6 + [b":%d" % (63 * MB), b":1", b":0", b":0"]
        keys = ["m%d" % i for i in range(6)] + ["big", "small", "scr", "{t}0"]
        for p in ports:
            end = time.time() + 10
            while True:
                got = [C(p)("STRLEN", k) for k in keys]
                if got == want or time.time() > end:
                    break
                time.sleep(.1)
            ck("node %d" % p, got, got == want)
    finally:
        [p.kill() for p in ps]
        [p.wait() for p in ps]
        [shutil.rmtree(d, ignore_errors=True) for d in dirs]


for n, s in enumerate((1, 4)):  # in turn: a cluster holds some GB
    cluster(s, int(sys.argv[3]) + 10 * n)
for b in bad:
    print("  FAIL", b[:300])
print("FAIL" if bad else "ok", "big writes")
sys.exit(bool(bad))
