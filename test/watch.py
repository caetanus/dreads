#!/usr/bin/env python3
"""WATCH: EXEC must notice every change to a watched key, on whatever shard. And
replies come in the order of the commands.

    python3 test/watch.py BIN SCRATCH [PORT] [MODE,...]

One change at a time over keys of every shard, then a race: many clients
increment counters with WATCH/GET/MULTI/SET/EXEC, and no increment may be lost.
Uses PORT..PORT+9 and PORT+100..PORT+109 (raft).
"""
import os, shutil, socket, subprocess, sys, threading, time

BIN, BASE = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 18700
raft = lambda p: ["--raft-node-id", "1", "--raft-peers", "1=127.0.0.1:%d" % (p + 100), "--raft-port", str(p + 100)]
MODES = {"t4": lambda port: ["--threads", "4"], "1": lambda p: ["--shards", "1"], "4": lambda p: ["--shards", "4"],
         "raft": raft, "raft4": lambda p: ["--shards", "4"] + raft(p)}
N = 24


class C:
    def __init__(self, port):
        self.s = socket.create_connection(("127.0.0.1", port), 20)
        self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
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
            raise EOFError("connection closed")
        if l[:1] == b"$":
            return None if l[1:2] == b"-" else self.f.read(int(l[1:]) + 2)[:-2]
        if l[:1] == b"*":
            return None if l[1:2] == b"-" else [self.read() for _ in range(int(l[1:]))]
        return l[:-2]

    def many(self, *cmds):
        self.send(*cmds)
        return [self.read() for _ in cmds]

    def __call__(self, *a):
        return self.many(a)[0]


def start(mode, port, d):
    p = subprocess.Popen([BIN, "--port", str(port), "--appendonly", "yes", "--dir", d] + MODES[mode](port),
                         stdout=open(d + "/log", "a"), stderr=subprocess.STDOUT)
    for _ in range(500):
        try:
            if C(port)("SET", "up", 1) == b"+OK":
                return p
        except (OSError, EOFError):
            pass
        time.sleep(.02)
    p.kill()
    raise SystemExit("no server")


S = ("SET", "K", "a")
CASES = [  # name, before WATCH, by another client after it, must EXEC abort?
    ("untouched", [S], [], False), ("read", [S], [("GET", "K")], False),
    ("other key written", [S], [("SET", "zz", 1)], False), ("write that did nothing", [S], [("DEL", "nokey")], False),
    ("set", [S], [("SET", "K", "b")], True), ("set to the same", [S], [S], True), ("del", [S], [("DEL", "K")], True),
    ("created", [], [S], True), ("created and deleted", [], [S, ("DEL", "K")], True),
    ("append", [S], [("APPEND", "K", "b")], True), ("incr", [("SET", "K", 1)], [("INCR", "K")], True),
    ("expire", [S], [("EXPIRE", "K", 100)], True), ("hset", [], [("HSET", "K", "f", 1)], True),
    ("push and pop", [("RPUSH", "K", 1)], [("RPUSH", "K", 2), ("RPOP", "K")], True),
    ("mset", [S], [("MSET", "K", "b", "{K}b", "c")], True), ("rename to", [S, ("SET", "{K}b", 1)], [("RENAME", "{K}b", "K")], True),
    ("rename from", [S], [("RENAME", "K", "{K}b")], True), ("copy to", [S, ("SET", "{K}b", 1)], [("COPY", "{K}b", "K", "REPLACE")], True),
    ("sort store", [S, ("RPUSH", "{K}b", 1)], [("SORT", "{K}b", "STORE", "K")], True),
    ("script", [S], [("EVAL", "return redis.call('SET',KEYS[1],'q')", 1, "K")], True),
    ("transaction", [S], [("MULTI",), ("SET", "K", "b"), ("EXEC",)], True),
    ("blocking pop", [("RPUSH", "K", 1, 2)], [("BLPOP", "K", 1)], True),
    ("flushall", [S], [("FLUSHALL",)], True), ("flushdb", [S], [("FLUSHDB",)], True),
    ("ran out", [("SET", "K", "a", "PX", 40)], [("sleep", .06)], True),
    ("ran out: a field", [("HSET", "K", "f", 1, "g", 2), ("HPEXPIRE", "K", 40, "FIELDS", 1, "f")], [("sleep", .06)], True),
    ("ran out: a field, read", [("HSET", "K", "f", 1, "g", 2), ("HPEXPIRE", "K", 40, "FIELDS", 1, "f")], [("sleep", .06), ("HGET", "K", "f")], True),
    ("ran out: the last field", [("HSET", "K", "f", 1), ("HPEXPIRE", "K", 40, "FIELDS", 1, "f")], [("sleep", .06)], True),
]


def one(mode, port, bad):
    a, b = C(port), C(port)
    sub = lambda cmd, k: [x.replace("K", k) if isinstance(x, str) and x in ("K", "{K}b") else x for x in cmd]

    def check(name, got, want):
        if got != want:
            bad.append("%s: %r, not %r" % (name, got, want))

    def script(cmd, k):
        return (cmd[0],) + tuple(cmd[1:3]) + (k,) if cmd[0] == "EVAL" else sub(cmd, k)

    for name, before, after, abort in CASES:
        # threads: no scripts there, and it counts per partition: a change to another
        # key may abort too (never the other way round)
        if mode == "t4" and name in ("script", "write that did nothing", "other key written"):
            continue
        wrong = []
        for i in range(N):
            k = "k%d" % i
            for _ in range(50):
                a("DEL", k, ) , a("DEL", "{%s}b" % k)
                t0 = time.time()
                for x in before:
                    a(*script(x, k))
                check("watch", a("WATCH", k), b"+OK")
                # what runs out in 40 ms must still be there when WATCH is answered: on a
                # busy machine it may not be, and then there is nothing to notice
                if not name.startswith("ran out") or time.time() - t0 < .03:
                    break
                a("UNWATCH")
            else:
                wrong.append("machine too slow for this case")
            for x in after:
                if x[0] == "sleep":
                    if i < 8:
                        time.sleep(x[1])
                else:
                    r = b(*script(x, k))
                    if isinstance(r, bytes) and r[:1] == b"-":
                        wrong.append("%s -> %r" % (x[0], r))
            if name.startswith("ran out") and i >= 8:
                a("UNWATCH")
                continue
            r = a.many(("MULTI",), ("SET", k, "mine"), ("STRLEN", k), ("EXEC",))[-1]
            if (r is None) != abort or (not abort and r != [b"+OK", b":4"]):
                wrong.append(r)
        if wrong:
            bad.append("%s: wrong %d/%d, e.g. %r" % (name, len(wrong), N, wrong[0]))
    ks = ["k%d" % i for i in range(N)]
    a("FLUSHALL")
    # an old watch counts even when the key is watched again; UNWATCH, DISCARD and EXEC forget it
    for k in ks:
        ex = lambda: a.many(("MULTI",), ("SET", k, "mine"), ("EXEC",))[-1]
        a("WATCH", k), b("SET", k, 1), a("WATCH", k)
        check("watched twice", ex(), None)
        check("after EXEC", ex(), [b"+OK"])
        a("WATCH", k), b("SET", k, 1), a("UNWATCH")
        check("unwatch", ex(), [b"+OK"])
        a("WATCH", k), b("SET", k, 1), a("MULTI"), a("DISCARD")
        check("discard", ex(), [b"+OK"])
        a("WATCH", k), a("SET", k, 2)
        check("own write", ex(), None)
        a("WATCH", k)
        check("empty transaction", a.many(("MULTI",), ("EXEC",))[-1], [])
        a("WATCH", k), b("SET", k, 1)
        check("empty transaction, changed", a.many(("MULTI",), ("EXEC",))[-1], None)
        a("WATCH", k), b("SET", k, 1)
        check("eval inside", a.many(("MULTI",), ("EVAL", "return 1", 1, k), ("EXEC",))[-1], None)
    # keys of several shards at once: a change to any of them counts
    for k in ks:
        a("WATCH", *ks), b("SET", k, 5)
        check("many keys", a.many(("MULTI",), ("SET", ks[0], "mine"), ("EXEC",))[-1], None)
    a("WATCH", *ks)
    check("many keys, untouched", a.many(("MULTI",), ("SET", ks[0], "mine"), ("EXEC",))[-1], [b"+OK"])
    # another database
    for k in ks:
        a("SELECT", 3), b("SELECT", 3), a("WATCH", k), b("SET", k, 5)
        check("db 3", a.many(("MULTI",), ("SET", k, "mine"), ("EXEC",))[-1], None)
        a("SELECT", 0), b("SELECT", 0)
    # pipelined behind writes of its own
    for k in ks:
        r = a.many(("SET", k, 1), ("WATCH", k), ("GET", k), ("MULTI",), ("INCR", k), ("EXEC",), ("GET", k))
        check("pipelined", r, [b"+OK", b"+OK", b"1", b"+OK", b"+QUEUED", [b":2"], b"2"])


def order(port, bad):
    """What is answered at once waits for the replies of the commands before it."""
    c = C(port)
    for cmds in [(("MULTI",), ("DISCARD",)), (("WATCH", "x"),), (("UNWATCH",),), (("SELECT", 0),), (("ACL", "WHOAMI"),), (("PUBLISH", "c", "m"),),
                 (("DISCARD",),), (("EXEC",),), (("RESET",),), (("PING",),), (("NOSUCH",),), (("GET",),), (("DBSIZE",),), (("MGET", "a", "b"),), (("CLIENT", "ID"),)]:
        for i in range(12):
            c("SET", "o%d" % i, "v%d" % i)
            r = c.many(("GET", "o%d" % i), *cmds)
            if r[0] != b"v%d" % i:
                bad.append("GET then %s: the first reply was %r" % (cmds[0][0], r[0]))
                break
    # a refused command too
    c("ACL", "SETUSER", "u", "on", ">p", "~*", "+@all", "-dbsize")
    u = C(port)
    u("AUTH", "u", "p")
    for i in range(12):
        r = u.many(("GET", "o%d" % i), ("DBSIZE",), ("GET", "o%d" % i))
        if r[0] != b"v%d" % i or r[2] != r[0] or r[1][:7] != b"-NOPERM":
            bad.append("GET then a refused command: %r" % r)
            break
    # a user limited to some keys gets whole transactions too
    c("ACL", "SETUSER", "u", "resetkeys", "~k*")
    for i in range(N):
        k = "k%d" % i
        u("WATCH", k), c("SET", k, 1)
        if u.many(("MULTI",), ("SET", k, 2), ("EXEC",))[-1] is not None or u.many(("MULTI",), ("SET", k, 2), ("GET", k), ("EXEC",))[-1] != [b"+OK", b"2"]:
            bad.append("limited user, " + k)


def race(port, bad, body, name, secs=2.5):
    """No increment may be lost, and everyone gets through."""
    keys = ["r%d" % i for i in range(6)]
    c = C(port)
    for k in keys:
        c("SET", k, 0)
    done, tries, errs, end = [0] * 12, [0] * 12, [], time.time() + secs

    def work(n):
        try:
            c, k = C(port), keys[n % len(keys)]
            while time.time() < end:
                v = c.many(("WATCH", k), ("GET", k))[1]
                r = c.many(("MULTI",), body(k, int(v) + 1), ("EXEC",))[-1]
                tries[n] += 1
                done[n] += r is not None
        except Exception as e:
            errs.append(repr(e))

    noise = [True]

    def others():  # writes to other keys all the time: they must not starve anyone
        c, i = C(port), 0
        while noise[0]:
            c.many(*[("SET", "n%d" % ((i + j) % 1000), 1) for j in range(20)])
            i += 20

    o = threading.Thread(target=others)
    o.start()
    ts = [threading.Thread(target=work, args=(n,)) for n in range(12)]
    [t.start() for t in ts], [t.join() for t in ts]
    noise[0] = False
    o.join()
    total = sum(int(c("GET", k)) for k in keys)
    if errs or total != sum(done) or min(done) == 0:
        bad.append("race, %s: %d increments done, counters say %d; slowest client %d of %d tries %s" % (
            name, sum(done), total, min(done), tries[done.index(min(done))], errs[:1]))
    return "%s %d/%d" % (name, sum(done), sum(tries))


def run(mode, port):
    d = os.path.join(BASE, "watch-%d" % port)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    p, bad, note = start(mode, port, d), [], []
    try:
        one(mode, port, bad)
        order(port, bad)
        note.append(race(port, bad, lambda k, v: ("SET", k, v), "SET"))
        # what a transaction wrote is there after a kill
        c, ks = C(port), ["d%d" % i for i in range(N)]
        for k in ks:
            c.many(("MULTI",), ("SET", k, "kept"), ("EXEC",))
        p.kill(), p.wait()
        time.sleep(.2)
        p = start(mode, port, d)
        c = C(port)
        lost = sum(c("GET", k) != b"kept" for k in ks)
        if lost:
            bad.append("after kill -9: %d of %d transactions lost" % (lost, N))
    except Exception as e:
        bad.append(repr(e))
    p.kill(), p.wait()
    for b in bad[:40]:
        print("  FAIL %s: %s" % (mode, b[:200]))
    print("%s %s%s" % ("FAIL" if bad else "ok  ", mode, "".join(" (EXECs done/tried: %s)" % n for n in note)), flush=True)
    return not bad


if __name__ == "__main__":
    modes = sys.argv[4].split(",") if len(sys.argv) > 4 else list(MODES)
    if len(modes) == 1:
        sys.exit(not run(modes[0], PORT))
    ps = [subprocess.Popen([sys.executable, __file__, BIN, BASE, str(PORT + i), m]) for i, m in enumerate(modes)]
    sys.exit(any([p.wait() for p in ps]))
