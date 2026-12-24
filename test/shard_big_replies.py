#!/usr/bin/env python3
"""Every command that collects replies from other shards, with big ones.

    python3 test/shard_big_replies.py BIN SCRATCH [PORT]

The same commands on 1 and on 4 shards must give the same answers (order aside
where it is free), pipelined among small ones, and big replies to writes must
be in the log before they are sent (kill -9 right after).
"""
import os, shutil, socket, subprocess, sys, time

BIN, BASE = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 17750


class C:
    def __init__(self):
        self.s = socket.create_connection(("127.0.0.1", PORT), 20)
        self.f = self.s.makefile("rb")

    def send(self, *cmds):
        out = b""
        for a in cmds:
            a = [x if isinstance(x, bytes) else str(x).encode() for x in a]
            out += b"*%d\r\n" % len(a) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in a)
        self.s.sendall(out)

    def read(self):
        l = self.f.readline()
        if not l:
            raise EOFError
        if l[:1] == b"$":
            return None if l[1:2] == b"-" else self.f.read(int(l[1:]) + 2)[:-2]
        if l[:1] == b"*":
            return [self.read() for _ in range(int(l[1:]))]
        return l[:-2]

    def many(self, *cmds):
        self.send(*cmds)
        return [self.read() for _ in cmds]

    def __call__(self, *a):
        return self.many(a)[0]


def boot(shards, d):
    p = subprocess.Popen([BIN, "--port", str(PORT), "--shards", shards, "--appendonly", "yes", "--dir", d], stdout=open(d + "/log", "a"), stderr=subprocess.STDOUT)
    for _ in range(300):
        try:
            return p, C()
        except OSError:
            time.sleep(.02)
    raise SystemExit("no server")


SIZES = (10, 4090, 4097, 9000, 130000, 131072, 600000)
val = lambda i: bytes([97 + i % 26]) * SIZES[i % len(SIZES)] + b"%d" % i


def answers(shards):
    d = os.path.join(BASE, "bigreplies-%d-%s" % (PORT, shards))
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    p, c = boot(shards, d)
    r = {}
    try:
        c.many(*[("SET", "k%d" % i, val(i)) for i in range(56)])
        c.many(*[("SET", "name-%s-%d" % ("n" * 40, i), i) for i in range(3000)])
        r["GETs among small ones"] = c.many(*[x for i in range(56) for x in (("GET", "k%d" % i), ("STRLEN", "k%d" % i), ("PING",))])
        r["KEYS"] = sorted(c("KEYS", "name-*"))
        cur, got = b"0", set()
        while True:
            cur, ks = c("SCAN", cur, "COUNT", 2000)
            got |= set(ks)
            if cur == b"0":
                break
        r["SCAN"] = sorted(got)
        r["MULTI/EXEC"] = c.many(("MULTI",), ("GET", "k6"), ("APPEND", "k6", "z"), ("GET", "k6"), ("EXEC",))
        r["scripts"] = [c("EVAL", "return redis.call('GET',KEYS[1])", 1, "k%d" % i) for i in range(28)]
        r["MGET, one slot"] = [c(*["MSET"] + [x for i in range(9) for x in ("{t%d}%d" % (t, i), val(i))]) for t in range(6)] + [
            c(*["MGET"] + ["{t%d}%d" % (t, i) for i in range(9)]) for t in range(6)]
        r["GETRANGE"] = c.many(*[("GETRANGE", "k%d" % i, 1, -2) for i in range(56)])
        c.send(*[("GET", "k%d" % (i % 56)) for i in range(400)])  # a client that leaves in the middle
        c2, c = c, C()
        c2.s.close()
        # the answers of these writes are big: once read, the write is on disk
        r["GETSET"] = c.many(*[("GETSET", "k%d" % i, "new%d" % i) for i in range(56)])
        p.kill()
        p.wait()
        time.sleep(.05)
        p, c = boot(shards, d)
        r["GETSET, after kill -9"] = c.many(*[("GET", "k%d" % i) for i in range(56)])
    finally:
        p.kill()
        p.wait()
        time.sleep(.05)
    return r


one, four, bad = answers("1"), answers("4"), 0
want = [b"new%d" % i for i in range(56)]
for k in one:
    ok = one[k] == four[k] and (k != "GETSET, after kill -9" or four[k] == want)
    bad += not ok
    print(("ok   " if ok else "FAIL ") + k, "" if ok else (str(one[k])[:80], str(four[k])[:80]))
print("FAILS", bad)
sys.exit(1 if bad else 0)
