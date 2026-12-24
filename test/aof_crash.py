#!/usr/bin/env python3
"""What was answered survives kill -9, and a replay rebuilds the same keyspace.

    python3 test/aof_crash.py BIN SCRATCH [PORT] [THREADS] [ROUNDS] [torn|crash|replay]

THREADS: N = --threads N, s1 = a single shard (s2+ refuses the cross-shard MSETs).

torn:   the log ends in half a record, or in garbage; life goes on after it.
crash:  writers, readers and rewrites run flat out, the server is killed, and on
        restart every acknowledged write is there, no counter is behind a value
        somebody READ, and an MSET is there whole or not at all.
replay: writers race FLUSHALL, FLUSHDB, expiry, transactions, blocking pops and
        BGREWRITEAOF; then the load stops, the keyspace is dumped, the server is
        killed, and the restart must rebuild exactly that keyspace.
"""
import os, random, shutil, socket, subprocess, sys, threading, time

BIN, BASE = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 17800
THREADS = sys.argv[4] if len(sys.argv) > 4 else "4"
ROUNDS = int(sys.argv[5]) if len(sys.argv) > 5 else 4
ONLY = sys.argv[6] if len(sys.argv) > 6 else ""
AOF = os.environ.get("AOF", "yes")


class Client:
    def __init__(self):
        self.s = socket.create_connection(("127.0.0.1", PORT))
        self.s.settimeout(20)
        self.f = self.s.makefile("rb")

    def send(self, *cmds):
        out = b""
        for args in cmds:
            args = [str(a).encode() for a in args]
            out += b"*%d\r\n" % len(args) + b"".join(b"$%d\r\n%s\r\n" % (len(a), a) for a in args)
        self.s.sendall(out)

    def __call__(self, *args):
        self.send(args)
        return self.read()

    def read(self):
        line = self.f.readline()
        if not line:
            raise EOFError
        t, v = line[:1], line[1:-2].decode()
        if t == b":":
            return int(v)
        if t in b"+-":
            return v
        if t == b"$":
            if v == "-1":
                return None
            d = self.f.read(int(v) + 2)
            if len(d) != int(v) + 2:
                raise EOFError
            return d[:-2].decode()
        return None if v == "-1" else [self.read() for _ in range(int(v))]


def boot(d):
    # after a kill -9 the kernel takes some ms to undo an io_uring: until then
    # the dead server's port still accepts (and then resets)
    for _ in range(400):
        try:
            socket.create_connection(("127.0.0.1", PORT)).close()
            time.sleep(0.005)
        except OSError:
            break
    p = subprocess.Popen([BIN, "--port", str(PORT), "--shards" if THREADS[0] == "s" else "--threads", THREADS.lstrip("s"), "--appendonly", AOF, "--dir", d],
                         stdout=open(d + "/log", "a"), stderr=subprocess.STDOUT, cwd=d)
    for _ in range(400):
        try:
            c = Client()
            if THREADS[0] != "s" and "threads > 1" not in str(c("EVAL", "return 1", 0)):
                raise SystemExit("this binary does not know --threads")
            return p, c
        except OSError:
            if p.poll() is not None:
                break
            time.sleep(0.05)
    raise RuntimeError("no server: " + open(d + "/log").read()[-300:])


bad = []


def check(name, ok, info=""):
    if not ok:
        bad.append(name)
    print(("ok   " if ok else "FAIL ") + name + ("" if ok else "  " + str(info)), flush=True)


threading.excepthook = lambda a: a.exc_type in (OSError, EOFError, ConnectionResetError, BrokenPipeError) or sys.__excepthook__(*a[:3])


def spawn(fs):
    ts = [threading.Thread(target=f, daemon=True) for f in fs]
    [t.start() for t in ts]
    return ts


def crash(rnd, d):
    p, a = boot(d)
    base = [int(a("GET", "c%d" % i) or 0) for i in range(6)]
    lbase = [a("LLEN", "l%d" % i) for i in range(6)]
    acked, sent = base[:], base[:]
    lacked, lsent = lbase[:], lbase[:]
    seen = [0]
    tot = [0] * 3
    M = 10

    def guard(f):
        def g():
            try:
                f()
            except (OSError, EOFError, ValueError):
                pass
        return g

    def writer(i):
        def f():
            c = Client()
            while True:
                n = 16
                sent[i] += n
                lsent[i] += n
                c.send(*[x for _ in range(n) for x in (("INCR", "c%d" % i), ("RPUSH", "l%d" % i, "v"), ("INCR", "shared"))])
                for _ in range(n):
                    acked[i] = c.read()
                    lacked[i] = c.read()
                    seen[0] = max(seen[0], c.read())
        return guard(f)

    def reader():
        c = Client()
        while True:
            v = int(c("GET", "shared") or 0)
            seen[0] = max(seen[0], v)

    def msetter(i):
        def f():
            c = Client()
            n = int(c("GET", "m%d:0" % i) or 0)
            while True:
                n += 1
                if c("MSET", *sum([["m%d:%d" % (i, k), n] for k in range(M)], [])) == "OK":
                    tot[i] = n
        return guard(f)

    def rewriter():
        c = Client()
        while True:
            c("BGREWRITEAOF")
            time.sleep(0.15)

    spawn([writer(i) for i in range(6)] + [guard(reader)] * 2 + [msetter(i) for i in range(3)]
          + ([guard(rewriter)] if rnd % 2 else []))
    time.sleep(1.5 + random.random() * 0.3)
    p.kill()
    p.wait()
    time.sleep(0.2)
    p, a = boot(d)
    got = [int(a("GET", "c%d" % i) or 0) for i in range(6)]
    lgot = [a("LLEN", "l%d" % i) for i in range(6)]
    sh = int(a("GET", "shared") or 0)
    ms = [set(a("MGET", *["m%d:%d" % (i, k) for k in range(M)])) for i in range(3)]
    n = sum(acked) - sum(base)
    check("crash %d: %d acked counters%s" % (rnd, n, ", rewriting" if rnd % 2 else ""),
          n > 0 and all(acked[i] <= got[i] <= sent[i] for i in range(6)), (acked, got, sent))
    check("crash %d: lists" % rnd, all(lacked[i] <= lgot[i] <= lsent[i] for i in range(6)), (lacked, lgot, lsent))
    check("crash %d: nothing read is lost" % rnd, seen[0] <= sh, (seen[0], sh))
    check("crash %d: MSET whole" % rnd, all(len(s) == 1 for s in ms)
          and all(int(next(iter(ms[i])) or 0) >= tot[i] for i in range(3)), (ms, tot))
    p.kill()
    p.wait()


def dump(c):
    out = {}
    for db in (0, 3):
        c("SELECT", db)
        for k in c("KEYS", "*"):
            t = c("TYPE", k)
            out[db, k] = {"string": lambda: c("GET", k), "list": lambda: c("LRANGE", k, 0, -1),
                          "hash": lambda: sorted(c("HGETALL", k)), "zset": lambda: c("ZRANGE", k, 0, -1, "WITHSCORES"),
                          "none": lambda: None}[t]()
    c("SELECT", 0)
    return out


def replay(rnd, d):
    p, a = boot(d)
    stop = [False]
    errs = []

    def mixed(seed):
        def f():
            r = random.Random(seed)
            c = Client()
            db = 3 if seed % 3 == 0 else 0
            c("SELECT", db)
            while not stop[0]:
                k = lambda p: "%s%d" % (p, r.randrange(300))
                batch = []
                for _ in range(24):
                    batch.append(r.choice([
                        ("SET", k("s"), r.random()), ("INCR", k("n")), ("APPEND", k("a"), "x"), ("RPUSH", k("q"), r.random()),
                        ("LPOP", k("q")), ("HSET", k("h"), r.randrange(9), r.random()), ("ZINCRBY", k("z"), 1.5, r.randrange(9)),
                        ("DEL", k("s"), k("n"), k("a")), ("MSET", k("s"), 1, k("s"), 2, k("n"), 3), ("SET", k("e"), 1, "PX", r.randrange(1, 40)),
                        ("GET", k("e")), ("SET", "big%d" % r.randrange(3), "B" * r.randrange(200000)), ("UNLINK", k("q"), k("h")),
                    ]))
                batch += [("MULTI",), ("INCR", "t{x}"), ("RPUSH", "u{x}", 1), ("EXEC",)]
                batch += [("MULTI",), ("INCR", k("n")), ("APPEND", k("a"), "y"), ("EXEC",)]
                c.send(*batch)
                for _ in batch:
                    x = c.read()
                    if isinstance(x, str) and x.startswith("ERR"):
                        errs.append(x)
        return f

    def flusher():
        c = Client()
        c("SELECT", 3)
        i = 0
        end = time.time() + 2.6  # the last 0.4s of load leave something to compare
        while time.time() < end:
            time.sleep(0.05)
            i += 1
            c(*(("FLUSHALL",) if i % 4 == 0 else ("FLUSHDB",) if i % 4 == 2 else ("BGREWRITEAOF",) if i % 8 == 1 else ("DBSIZE",)))

    def popper(db):
        c = Client()
        c("SELECT", db)
        while not stop[0]:
            n = random.randrange(300)
            x = c(*random.choice([("BLPOP", "q%d" % n, "0.02"), ("BZPOPMIN", "z%d" % n, "0.02"),
                                  ("BLMOVE", "q%d" % n, "q%d" % n, "LEFT", "RIGHT", "0.02"),
                                  ("BLMPOP", "0.02", 1, "q%d" % n, "LEFT", "COUNT", 2)]))
            if isinstance(x, str) and x.startswith(("ERR", "CROSS")):
                errs.append(x)

    ts = spawn([mixed(i) for i in range(8)] + [flusher] + [lambda: popper(0), lambda: popper(3)] * 2)
    time.sleep(3)
    stop[0] = True
    [t.join(20) for t in ts]
    check("replay %d: load finished" % rnd, not any(t.is_alive() for t in ts) and not errs, errs[:3])
    if p.poll() is not None:
        check("replay %d: server alive" % rnd, False, "exit %d" % p.returncode)
        return
    time.sleep(0.4)  # the short TTLs run out
    want = dump(a)
    p.kill()
    p.wait()
    p, a = boot(d)
    got = dump(a)
    diff = [k for k in set(want) | set(got) if want.get(k) != got.get(k)]
    check("replay %d: %d keys rebuilt" % (rnd, len(want)), len(want) > 50 and not diff,
          [(k, str(want.get(k))[:60], str(got.get(k))[:60]) for k in diff[:3]] + [len(diff)])
    p.kill()
    p.wait()


def torn(rnd, d):
    """The log ends in half a record (or in a senseless one): what is written
    after the restart must survive the next one."""
    for how in ("cut", "garbage"):
        shutil.rmtree(d)
        os.makedirs(d)
        p, a = boot(d)
        for i in range(100):
            a("SET", "a%d" % i, i)
        for step in range(3):
            p.kill()
            p.wait()
            log = max((os.path.join(d, x) for x in os.listdir(d) if ".aof" in x and x[-1] in "f123456789"), key=os.path.getsize)
            if how == "cut":
                os.truncate(log, os.path.getsize(log) - 5)
            else:
                open(log, "ab").write(b"\0\0\0\1zzzzzzzzzz")
            p, a = boot(d)
            n = a("DBSIZE")
            for i in range(50):
                a("SET", "b%d:%d" % (step, i), i)
            p.kill()
            p.wait()
            p, a = boot(d)
            got = a("DBSIZE")
            check("torn %d: %s, %d keys" % (step, how, got), got == n + 50 and n >= 99 + 49 * step, (n, got))
        p.kill()
        p.wait()


for name, fn in (("torn", torn), ("crash", crash), ("replay", replay)):
    if ONLY and name != ONLY:
        continue
    d = os.path.join(BASE, "aof-crash-%d-%s" % (PORT, name))
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    for rnd in range(ROUNDS if name != "torn" else 1):
        fn(rnd, d)
print("FAILS", len(bad))
sys.exit(1 if bad else 0)
