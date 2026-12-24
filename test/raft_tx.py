#!/usr/bin/env python3
"""A transaction acknowledged by a raft leader is on every node, and survives it.

    python3 test/raft_tx.py BIN SCRATCH [PORT] [SHARDS,...]

3 nodes: MULTI/EXEC over keys of every shard (reads, writes, GETEX), and the
commands that change something without being in the write table,
compared on the followers; no node ever shows half of a transaction; clients that
WATCH and add while a follower is wiped and comes back from a snapshot, after which
all nodes have the same counters, and no increment is lost; then the leader is
killed and the new one is asked.
Uses PORT..PORT+2 and +100 for each shard count, 10 ports apart.
"""
import os, shutil, socket, subprocess, sys, threading, time

BIN, BASE = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 18720
N = 48


class C:
    def __init__(self, port):
        self.s = socket.create_connection(("127.0.0.1", port), 10)
        self.f = self.s.makefile("rb")

    def read(self):
        l = self.f.readline()
        if not l:
            raise EOFError
        if l[:1] == b"$":
            return None if l[1:2] == b"-" else self.f.read(int(l[1:]) + 2)[:-2]
        if l[:1] == b"*":
            return None if l[1:2] == b"-" else [self.read() for _ in range(int(l[1:]))]
        return l[:-2]

    def many(self, *cmds):
        self.s.sendall(b"".join(b"*%d\r\n" % len(a) + b"".join(b"$%d\r\n%s\r\n" % (len(str(x)), str(x).encode()) for x in a) for a in cmds))
        return [self.read() for _ in cmds]

    def __call__(self, *a):
        return self.many(a)[0]


def leader(ports, secs=20):
    end = time.time() + secs
    while time.time() < end:
        for p in ports:
            try:
                if C(p)("SET", "up", 1) == b"+OK":
                    return p
            except (OSError, EOFError):
                pass
        time.sleep(.1)
    raise SystemExit("no leader")


def state(port):
    c = C(port)
    return [(c("GET", "t%d" % i), c("GET", "{t%d}n" % i), c("LRANGE", "{t%d}l" % i, 0, -1), c("TTL", "{t%d}x" % i) not in (b":-1", b":-2"),
             c("GET", "p%d" % i)) for i in range(N)]


def halves(ports, lead, bad, secs=2):
    """Both keys are always written together: every node shows them equal."""
    end, seen, torn, errs = time.time() + secs, {p: set() for p in ports}, [], []

    def guard(f, *a):
        try:
            f(*a)
        except Exception as e:
            errs.append(repr(e))

    def write(n):
        c, i = C(lead), 0
        while time.time() < end:
            i += 1
            v = "%d.%d" % (n, i)
            c.many(("MULTI",), ("SET", "{h}a", v), ("SET", "{h}b", v), ("EXEC",))

    def look(p):
        c = C(p)
        while time.time() < end:
            for a, b in c.many(*[("MGET", "{h}a", "{h}b")] * 10):
                seen[p].add(a)
                if a != b:
                    torn.append((p, a, b))

    ts = [threading.Thread(target=guard, args=(write, n)) for n in range(3)] + [threading.Thread(target=guard, args=(look, p)) for p in ports]
    [t.start() for t in ts], [t.join() for t in ts]
    if torn or errs or min(map(len, seen.values())) < 5:
        bad.append("half a transaction seen %d times, e.g. %r; values seen %r %s" % (len(torn), torn[:1], [len(x) for x in seen.values()], errs[:1]))


def across(ports, lead, bad, secs=3):
    """Keys all over the shards: transactions run whole and in one order, WATCH covers all of its keys."""
    ks, acc, errs, end = ["x%d" % i for i in range(12)], ["m%d" % i for i in range(6)], [], time.time() + secs
    moved, c = [0] * 4, C(lead)
    r = c.many(("MULTI",), *[("SET", k, 100) for k in acc], ("LPUSH", acc[0], 1), ("INCRBY", acc[1], 0), ("STRLEN", acc[2]), ("HGETALL", "none"), ("EXEC",))[-1]
    if r != [b"+OK"] * 6 + [b"-WRONGTYPE Operation against a key holding the wrong kind of value", b":100", b":3", []]:
        bad.append("across shards, EXEC: %r" % r)
    c.many(("DEL", "ix"), ("MULTI",), ("FT.CREATE", "ix", "SCHEMA", "t", "TAG"), ("SET", "x", 1), ("SET", "y", 1), ("EXEC",))
    c.many(*[("HSET", "doc%d" % i, "t", "a") for i in range(40)])

    def write(n):
        x = C(lead)
        while time.time() < end:
            r = x.many(("MULTI",), ("PUBLISH", "done", n), *[("APPEND", k, n) for k in ks], ("ZADD", "rl", 1, n), ("PUBLISH", "done", n),
                       ("ZREMRANGEBYSCORE", "rl", 0, 1), ("GEOADD", "g", 1, 1, n), ("HGETALL", "none"), ("EXEC",))[-1]
            told[n] = told.get(n, 0) + 2
            if len(r) != len(ks) + 6 or r[0] != b":1" or r[-4] != b":1" or r[-3] != b":1" or r[-1] != [] or r[1][:1] != b":" or b":0" in r[1:-4]:
                errs.append("EXEC with PUBLISH: %r" % r)
                return

    def listen():
        x = C(lead)
        x("SUBSCRIBE", "done")
        ready.set()
        while True:
            m = x.read()
            if m[2] == b"end":
                return
            heard[m[2].decode()] = heard.get(m[2].decode(), 0) + 1

    told, heard, ready = {}, {}, threading.Event()

    def move(n):
        x, i = C(lead), n
        while time.time() < end:
            i += 1
            a, b = acc[i % 6], acc[(i * 5 + 1 + n) % 6]
            if a == b:
                continue
            _, va, vb = x.many(("WATCH", a, b), ("GET", a), ("GET", b))
            moved[n] += x.many(("MULTI",), ("SET", a, int(va) - 1), ("SET", b, int(vb) + 1), ("EXEC",))[-1] is not None

    def guard(f, *a):
        try:
            f(*a)
        except Exception as e:
            errs.append(repr(e))

    ts = [threading.Thread(target=guard, args=(write, n)) for n in "pqr"] + [threading.Thread(target=guard, args=(move, n)) for n in range(4)]
    ear = threading.Thread(target=guard, args=(listen,))
    ear.start(), ready.wait(5)
    [t.start() for t in ts], [t.join() for t in ts]
    # one that does not run says nothing
    x, y = C(lead), C(lead)
    x.many(("WATCH", "x"), ("GET", "x")), y("SET", "x", 2)
    r = x.many(("MULTI",), ("PUBLISH", "done", "never"), ("SET", "x", 3), ("EXEC",))[-1]
    c("PUBLISH", "done", "end"), ear.join(10)
    if r is not None or told != heard:
        bad.append("PUBLISH in EXEC: sent %r, heard %r; aborted: %r" % (told, heard, r))
    for p in ports:
        for _ in range(50):
            got = C(p).many(*[("GET", k) for k in ks]), C(p).many(*[("GET", k) for k in acc])
            found = C(p)("FT.SEARCH", "ix", "@t:{a}", "LIMIT", 0, 0)
            if len(set(got[0])) == 1 and sum(map(int, got[1])) == 600 and found == [b":40"]:
                break
            time.sleep(.1)
        else:
            bad.append("across shards, node %d: %d orders of the same writes, sum %d of 600, FT.SEARCH %r" % (ports.index(p), len(set(got[0])), sum(map(int, got[1])), found))
    if errs or min(moved) == 0:
        bad.append("across shards: moved %r %s" % (moved, errs[:1]))


def adding(ports, lead, bad, restart, secs=6):
    """WATCH, GET, SET + 1, while a follower loses everything and is given a snapshot."""
    keys, done, errs, end = ["c%d" % i for i in range(5)], [0] * 10, [], time.time() + secs
    c = C(lead)
    for k in keys:
        c("SET", k, 0)

    def work(n):
        try:
            x, k = C(lead), keys[n % len(keys)]
            while time.time() < end:
                v = x.many(("WATCH", k), ("GET", k))[1]
                done[n] += x.many(("MULTI",), ("SET", k, int(v) + 1), ("EXEC",))[-1] is not None
        except Exception as e:
            errs.append(repr(e))

    ts = [threading.Thread(target=work, args=(n,)) for n in range(10)]
    [t.start() for t in ts]
    time.sleep(1)
    restart()
    [t.join() for t in ts]
    want = [b"%d" % sum(done[i::len(keys)]) for i in range(len(keys))]
    got = {}
    for p in ports:
        for _ in range(50):
            got[p] = C(p).many(*[("GET", k) for k in keys])
            if got[p] == want:
                break
            time.sleep(.1)
    if errs or any(g != want for g in got.values()) or min(done) == 0:
        bad.append("WATCH and add: done %r, nodes have %r %s" % (want, list(got.values()), errs[:1]))
    return sum(done)


def run(shards, base):
    ports, ps, bad, n = [base, base + 1, base + 2], {}, [], 0

    def start(p):
        i = ports.index(p)
        d = os.path.join(BASE, "rtx-%d" % p)
        shutil.rmtree(d, ignore_errors=True)
        os.makedirs(d)
        peers = ",".join("%d@127.0.0.1:%d" % (j + 1, q + 100) for j, q in enumerate(ports) if j != i)
        ps[p] = subprocess.Popen([BIN, "--port", str(p), "--shards", shards, "--dir", d, "--raft-node-id", str(i + 1), "--raft-port", str(p + 100),
                                  "--raft-peers", peers], stdout=open(d + "/log", "w"), stderr=subprocess.STDOUT)

    for p in ports:
        start(p)
    try:
        lead = leader(ports)
        c = C(lead)
        for i in range(N):
            k = "{t%d}" % i
            r = c.many(("MULTI",), ("SET", "t%d" % i, "v"), ("INCR", k + "n"), ("GET", k + "n"), ("RPUSH", k + "l", 1, 2, 3),
                       ("SET", k + "x", 1), ("GETEX", k + "x", "EX", 1000), ("EXEC",))[-1]
            want = [b"+OK", b":1", b"1", b":3", b"+OK", b"1"]
            if r != want:
                bad.append("EXEC %d: %r" % (i, r))
            c("SET", "p%d" % i, "v")
        # commands outside the write table that change something all the same
        ev = lambda cmd: ("EVAL", "return redis.call(unpack(ARGV))", 1, cmd[1]) + cmd
        taken = []
        for i in range(N // 4):
            for how in ("plain", "script"):
                s, h, l, z = ["{%s%d}%s" % (how, i, x) for x in "shlz"]
                f = ev if how == "script" else lambda cmd: cmd
                c.many(("SET", s, "v"), ("HSET", h, "f", "v"), ("RPUSH", l, 1, 2, 3, 4), ("ZADD", z, 1, "a", 2, "b"))
                c.many(f(("GETEX", s, "EX", 900)), f(("HGETEX", h, "EX", 900, "FIELDS", 1, "f")), f(("BLPOP", l, 1)), f(("BZPOPMIN", z, 1)))
                c("EVAL", "return redis.call('BLMOVE',KEYS[1],KEYS[2],'LEFT','LEFT',1)", 2, l, l + "d")
                taken.append((s, h, l, z))
        for p in ports:
            x = C(p)
            look = lambda: [(x("TTL", s) > b":800", x("HTTL", h, "FIELDS", 1, "f") > [b":800"], x("LRANGE", l, 0, -1), x("LLEN", l + "d"), x("ZCARD", z)) for s, h, l, z in taken]
            for _ in range(20):
                got = look()
                wrong = [i for i in range(len(taken)) if got[i] != (True, True, [b"3", b"4"], b":1", b":1")]
                if not wrong:
                    break
                time.sleep(.1)
            if wrong:
                bad.append("%s: GETEX HGETEX BLPOP BLMOVE BZPOPMIN, %d of %d differ, e.g. %s %r" % (
                    "leader" if p == lead else "follower", len(wrong), len(taken), taken[wrong[0]][0], got[wrong[0]]))
        want = [(b"v", b"1", [b"1", b"2", b"3"], True, b"v")] * N
        for p in ports:
            for _ in range(30):
                got = state(p)
                if got == want:
                    break
                time.sleep(.1)
            wrong = [i for i in range(N) if got[i] != want[i]]
            if wrong:
                bad.append("%s: %d of %d differ, e.g. %r" % ("leader" if p == lead else "follower", len(wrong), N, got[wrong[0]]))
        halves(ports, lead, bad)
        across(ports, lead, bad)

        def restart():
            p = [p for p in ports if p != lead][0]
            ps[p].kill(), ps[p].wait()
            time.sleep(.3)
            if c("RAFT", "COMPACT") != b"+OK":
                bad.append("RAFT COMPACT refused")
            start(p)
            for _ in range(100):
                try:
                    if C(p)("GET", "c0") is not None:
                        return
                except (OSError, EOFError):
                    pass
                time.sleep(.05)
            bad.append("the wiped follower did not come back")

        n = adding(ports, lead, bad, restart)
        ps[lead].kill(), ps[lead].wait()
        rest = [p for p in ports if p != lead]
        got = state(leader(rest))
        wrong = [i for i in range(N) if got[i] != want[i]]
        if wrong:
            bad.append("after the leader died: %d of %d transactions lost" % (len(wrong), N))
    except Exception as e:
        bad.append(repr(e))
    finally:
        [p.kill() for p in ps.values()], [p.wait() for p in ps.values()]
    for b in bad[:8]:
        print("  FAIL %s shards: %s" % (shards, b[:220]))
    print("%s %s shard(s), %d added" % ("FAIL" if bad else "ok  ", shards, n), flush=True)
    return not bad


if __name__ == "__main__":
    counts = sys.argv[4].split(",") if len(sys.argv) > 4 else ["1", "4"]
    if len(counts) == 1:
        sys.exit(not run(counts[0], PORT))
    ps = [subprocess.Popen([sys.executable, __file__, BIN, BASE, str(PORT + 10 * i), s]) for i, s in enumerate(counts)]
    sys.exit(any([p.wait() for p in ps]))
