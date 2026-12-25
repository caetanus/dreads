#!/usr/bin/env python3
"""BIN DIR PORT. FUNCTION LOAD, DELETE and FLUSH survive a restart with AOF, before and
after a rewrite, with 1 and 4 shards, whichever connection they came through."""
import sys, os, time, threading
exec(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "raft_common.py")).read().split("def state(")[0])
LIB = "#!lua name=%s\nredis.register_function('f%s', function() return %d end)"
bad = []
for n, shards in enumerate("14"):
    port, d = PORT + n, os.path.join(BASE, "fnaof-%s" % shards)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)

    def start():
        global sp
        sp = subprocess.Popen([BIN, "--port", str(port), "--shards", shards, "--dir", d, "--appendonly", "yes"],
                              stdout=open(d + "/log", "a"), stderr=subprocess.STDOUT)
        for _ in range(100):
            try:
                return C(port)("PING")
            except OSError:
                time.sleep(.05)

    def ck(what, want):
        got = {k: C(port)("FCALL", "f" + k, 0) for k in ["a", "b", "c", "w"]}
        got = {k: int(v[1:]) for k, v in got.items() if v[:1] == b":"}
        libs = sorted(x[1].decode() for x in C(port)("FUNCTION", "LIST"))
        if got != want or libs != sorted(want):
            bad.append("%s shards, %s: %r %r, not %r" % (shards, what, got, libs, want))

    def again():
        sp.kill(), sp.wait(), start()

    try:
        start()
        for i, k in enumerate("abc"):
            C(port)("FUNCTION", "LOAD", LIB % (k, k, i))
        C(port)("FUNCTION", "LOAD", "REPLACE", LIB % ("b", "b", 9)), C(port)("FUNCTION", "DELETE", "c")
        ts = [threading.Thread(target=lambda t=t: [C(port)("FUNCTION", "LOAD", "REPLACE", LIB % ("w", "w", t * 100 + i)) for i in range(30)]) for t in range(1, 7)]
        [t.start() for t in ts], [t.join() for t in ts]
        want = {"a": 0, "b": 9, "w": int(C(port)("FCALL", "fw", 0)[1:])}
        time.sleep(1.2)
        again(), ck("restart", want)
        C(port)("BGREWRITEAOF"), time.sleep(1.5)
        again(), ck("rewrite and restart", want)
        C(port)("FUNCTION", "DELETE", "a"), time.sleep(1.2)
        del want["a"]
        again(), ck("deleted after it", want)
        C(port)("FUNCTION", "FLUSH"), time.sleep(1.2)
        again(), ck("flushed", {})
    finally:
        sp.kill()
        shutil.rmtree(d, ignore_errors=True)
for b in bad:
    print("  FAIL", b)
print("FAIL" if bad else "ok", "functions in the AOF")
sys.exit(bool(bad))
