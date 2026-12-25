#!/usr/bin/env python3
"""BIN DIR PORT (or PORT,HOW). CLIENT TRACKING: a client that keeps copies is told of every
change to what it read, whoever makes it, however, and on whatever shard; never before the
reply that carried the old value. PORT..PORT+9, +100 (raft)."""
import os, random, shutil, socket, subprocess, sys, threading, time
BIN, BASE, PORT = sys.argv[1], sys.argv[2], int(sys.argv[3])
raft = lambda p: ["--raft-node-id", "1", "--raft-peers", "1=127.0.0.1:%d" % (p + 100), "--raft-port", str(p + 100)]
MODES = {"T4": lambda p: ["--threads", "4"], "1": lambda p: [], "4": lambda p: ["--shards", "4"], "raft": raft, "raft4": lambda p: ["--shards", "4"] + raft(p)}
N = 12


class C:
    def __init__(self, port, resp3=False):
        self.s = socket.create_connection(("127.0.0.1", port), 10)
        self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.f = self.s.makefile("rb")
        self.push = []
        if resp3:
            self("HELLO", "3")

    def one(self):
        l = self.f.readline()
        if not l:
            raise EOFError
        t, v = l[:1], l[1:-2]
        if t == b"$":
            return None if v == b"-1" else self.f.read(int(v) + 2)[:-2]
        if t in b"*~>":
            r = None if v == b"-1" else [self.one() for _ in range(int(v))]
            return (">", r) if t == b">" else r
        if t == b"%":
            return [self.one() for _ in range(2 * int(v))]
        return None if t == b"_" else v if t != b"-" else l[:-2]

    def read(self):
        while True:
            r = self.one()
            if isinstance(r, tuple):
                self.push.append(r[1])
            else:
                return r

    def send(self, *cmds):
        out = b""
        for a in cmds:
            a = [x if isinstance(x, bytes) else str(x).encode() for x in a]
            out += b"*%d\r\n" % len(a) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in a)
        self.s.sendall(out)

    def many(self, *cmds):
        self.send(*cmds)
        return [self.read() for _ in cmds]

    def __call__(self, *a):
        return self.many(a)[0]

    def told(self, wait=.12):
        """keys invalidated, None for all"""
        end = time.time() + wait
        while time.time() < end:
            self("PING")
            time.sleep(.01)
        out = []
        for p in self.push:
            if p[0] == b"invalidate":
                out += [None] if p[1] is None else p[1]
        self.push = []
        return sorted(out, key=lambda x: x or b"")


K = lambda i: b"k%d" % i
WAYS = [  # name, before (key as string), the change
    ("SET", "s", lambda c, k: c("SET", k, "2")),
    ("SET, pipelined", "s", lambda c, k: c.many(("SET", k, "2"), ("GET", k), ("GET", "x"))),
    ("DEL", "s", lambda c, k: c("DEL", k)),
    ("INCR", "s", lambda c, k: c("INCR", k)),
    ("EXPIRE", "s", lambda c, k: c("EXPIRE", k, 100)),
    ("transaction", "s", lambda c, k: c.many(("MULTI",), ("SET", k, "2"), ("EXEC",))),
    ("script", "s", lambda c, k: c("EVAL", "return redis.call('SET',KEYS[1],'2')", 1, k)),
    ("RENAME to", "s", lambda c, k: (c("SET", b"{%s}b" % k, 1), c("RENAME", b"{%s}b" % k, k))),
    ("ran out", "p", lambda c, k: (time.sleep(1.55 if k == K(0) else 0), c("GET", k))),
    ("LPUSH that serves a BLPOP", "l", lambda c, k: c("RPUSH", k, "2")),
]


def cases(port, mode, bad):
    b = C(port)

    def want(what, got, exp):
        if got != exp:
            bad.append("%s: %d of %d: %r" % (what, len(got), len(exp), got[:4]))
    keys = sorted(K(i) for i in range(N))

    def prep(kind):
        b("FLUSHALL")
        for k in keys:
            b(*({"s": ("SET", k, 1), "p": ("SET", k, 1, "PX", 1500), "l": ("RPUSH", k, 1)}[kind]))
    get = lambda c, kind: [c("LRANGE", k, 0, -1) if kind == "l" else c("GET", k) for k in keys]
    for name, kind, change in WAYS:
        if name == "script" and mode == "T4":  # no scripts there
            continue
        prep(kind)
        a = C(port, True)
        a("CLIENT", "TRACKING", "ON")
        get(a, kind)
        want("%s, told too soon" % name, a.told(.02), [])
        for k in keys:
            change(b, k)
        want(name, a.told(), keys)
        for k in keys:  # one-shot: not read again, not told again
            b("SET", k, 3)
        want("%s, again without a read" % name, a.told(.05), [])
        a.s.close()
    # its own writes, with and without NOLOOP; read and written in one pipeline
    for noloop in (False, True):
        prep("s")
        a = C(port, True)
        a("CLIENT", "TRACKING", "ON", *(["NOLOOP"] if noloop else []))
        a.many(*[x for k in keys for x in (("GET", k), ("SET", k, 5))])
        want("own writes%s" % (", NOLOOP" if noloop else ""), a.told(), [] if noloop else keys)
        a.many(*[("GET", k) for k in keys])
        for k in keys:
            b("SET", k, 6)
        want("after own writes%s" % (", NOLOOP" if noloop else ""), a.told(), keys)
    # MGET, transactions and scripts that read
    prep("s")
    a = C(port, True)
    a("CLIENT", "TRACKING", "ON")
    for k in keys:
        a("MGET", k, b"{%s}c" % k)
    for k in keys:
        b("SET", b"{%s}c" % k, 1)
    want("MGET", a.told(), sorted(b"{%s}c" % k for k in keys))
    a.many(*[x for k in keys for x in (("MULTI",), ("GET", k), ("EXEC",))])
    for k in keys:
        b("SET", k, 7)
    want("read in a transaction", a.told(), keys)
    if mode != "T4":
        for k in keys:
            a("EVAL", "return redis.call('GET',KEYS[1])", 1, k)
        want("read by a script, told too soon", a.told(.02), [])
        for k in keys:
            b("SET", k, 7)
        want("read by a script", a.told(), keys)
        a("CLIENT", "TRACKING", "ON", "NOLOOP")
        get(a, "s")
        for k in keys:
            a("EVAL", "return redis.call('SET',KEYS[1],'2')", 1, k)
        want("own script, NOLOOP", a.told(), [])
    a("CLIENT", "TRACKING", "ON")
    # a transaction tells once
    get(a, "s")
    b.many(("MULTI",), *([("SET", b"{k1}%d" % i, 1) for i in range(3)] + [("EXEC",)]))
    a("MGET", *[b"{k1}%d" % i for i in range(3)])
    b.many(("MULTI",), *([("SET", b"{k1}%d" % i, 1) for i in range(3)] + [("EXEC",)]))
    a.told()
    if mode in ("1", "4"):
        a("MGET", *[b"{k1}%d" % i for i in range(3)])
        b.many(("MULTI",), *([("SET", b"{k1}%d" % i, 1) for i in range(3)] + [("EXEC",)]))
        time.sleep(.05), a("PING"), a("PING")
        if mode == "1" and [len(p[1]) for p in a.push] != [3]:
            bad.append("a transaction, one message: %r" % a.push)
        a.push = []
    for how in ("FLUSHALL", "FLUSHDB"):
        prep("s")
        a.told(.05)
        get(a, "s")
        b(how)
        t = a.told()
        if None not in t:
            bad.append("%s: %r" % (how, t))
    # OPTIN, OPTOUT
    prep("s")
    a = C(port, True)
    a("CLIENT", "TRACKING", "ON", "OPTIN")
    get(a, "s")
    for k in keys[:6]:
        a.many(("CLIENT", "CACHING", "YES"), ("GET", k))
    for k in keys:
        b("SET", k, 8)
    want("OPTIN", a.told(), keys[:6])
    # BCAST with prefixes: also what it never read
    a = C(port, True)
    a("CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "k1", "PREFIX", "u")
    for k in keys + [b"u:%d" % i for i in range(8)] + [b"other"]:
        b("SET", k, 9)
    want("BCAST", a.told(), sorted([k for k in keys if k[:2] == b"k1"] + [b"u:%d" % i for i in range(8)]))
    # prefixes add up, and must not overlap
    want("a second PREFIX", [a("CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "v")], [b"OK"])
    for x in ("PREFIX", "vv"), ("PREFIX", "w", "PREFIX", "ww"), ("PREFIX", ""):
        if a("CLIENT", "TRACKING", "ON", "BCAST", *x)[:11] != b"-ERR Prefix":
            bad.append("overlapping prefixes taken: %r" % (x,))
    if a("CLIENT", "TRACKING", "ON")[:4] != b"-ERR":
        bad.append("BCAST switched off without OFF")
    for k in "k1", "v1", "w1":
        b("SET", k, 9)
    want("BCAST, after a second PREFIX", a.told(), [b"k1", b"v1"])
    # REDIRECT to a RESP2 connection, on any thread
    for _ in range(6):
        prep("s")
        r, a = C(port), C(port)
        rid = r("CLIENT", "ID")
        r("SUBSCRIBE", "__redis__:invalidate")
        a("CLIENT", "TRACKING", "ON", "REDIRECT", rid)
        get(a, "s")
        for k in keys:
            b("SET", k, 10)
        got = []
        r.s.settimeout(.3)
        try:
            while len(got) < N:
                got += r.one()[2]
        except OSError:
            pass
        want("REDIRECT", sorted(got), keys)
    # active expiry: nobody sends anything, and it is told all the same
    b("CONFIG", "SET", "active-expire", "yes")
    b("FLUSHALL")
    a = C(port, True)
    a("CLIENT", "TRACKING", "ON")
    for k in keys:
        b("SET", k, 1, "PX", 1000)
    get(a, "s")
    a.s.settimeout(3)
    got = []
    try:
        while len(got) < N:
            x = a.one()
            got += x[1][1]
    except OSError:
        pass
    if mode in MODES:
        want("ran out, nobody reads", sorted(got), keys)
    a = C(port)
    # off
    a("CLIENT", "TRACKING", "OFF")


def limit(port, mode, bad):
    """tracking-table-max-keys: what is forgotten is told, what is not is still known."""
    b, keys = C(port), [b"lim%d" % i for i in range(400)]

    def info(field):
        return int([l for l in b("INFO").split(b"\r\n") if l.startswith(field + b":")][0].split(b":")[1])
    b("FLUSHALL")
    b.many(*[("SET", k, 1) for k in keys])
    a = C(port, True)
    a("CLIENT", "TRACKING", "ON", *(["NOLOOP"] if mode in MODES else []))  # (Valkey does not tell then)
    for lowered in (False, True):
        b("CONFIG", "SET", "tracking-table-max-keys", 4000 if lowered else 40)  # (each thread or shard has its part)
        a.many(*[("GET", k) for k in keys])
        if lowered:
            if info(b"tracking_total_keys") != 400:
                bad.append("under the limit: %d keys known of 400" % info(b"tracking_total_keys"))
            b("CONFIG", "SET", "tracking-table-max-keys", 40)
            a("GET", keys[0])
        got, end = a.told(.2), time.time() + 3
        while info(b"tracking_total_keys") > 40 and time.time() < end:
            got += a.told(.1)
        got += a.told(.1)
        left = info(b"tracking_total_keys")
        if left > 40 or left == 0 or len(set(got)) < 360 or info(b"tracking_total_items") != left:
            bad.append("limit%s: %d keys known, %d told" % (" lowered" if lowered else "", left, len(set(got))))
        b.many(*[("SET", k, 2) for k in keys])
        rest = a.told(.2)
        if len(rest) != left or set(got) | set(rest) != set(keys):
            bad.append("limit%s: %d known, then %d told" % (" lowered" if lowered else "", left, len(rest)))
    b("CONFIG", "SET", "tracking-table-max-keys", 1000000)
    if mode in MODES:  # readers that left do not pile up on a key nobody writes
        for _ in range(300):
            x = C(port)
            x.many(("HELLO", 3), ("CLIENT", "TRACKING", "ON"), ("GET", keys[0]))
            x.s.close()
        if info(b"tracking_total_items") > 150:
            bad.append("%d readers known, all but one gone" % info(b"tracking_total_items"))


def race(port, mode, bad):
    """A copy kept by the rules of the protocol is never older than the last change."""
    stop, nk = time.time() + 2.5, 6

    def write(seed):
        c, r = C(port), random.Random(seed)
        while time.time() < stop:
            c.many(*[("INCR", "r%d" % r.randrange(nk)) for _ in range(r.choice((1, 1, 4)))])
            time.sleep(r.random() * .002)

    def cache(seed):
        try:
            c, r, copy = C(port, True), random.Random(seed), {}
            c("CLIENT", "TRACKING", "ON")

            def one():  # replies and pushes in the order they came
                x = c.one()
                if isinstance(x, tuple):
                    for k in x[1][1] or []:
                        copy.pop(k, None)
                    return False
                return x
            n = 0
            while time.time() < stop or n % 2:
                ks = [b"r%d" % r.randrange(nk) for _ in range(r.choice((1, 2, 5)))]
                c.send(*[("GET", k) for k in ks])
                for k in ks:
                    x = one()
                    while x is False:
                        x = one()
                    copy[k] = x
                n += 1
                if time.time() >= stop:
                    break
            time.sleep(.5)
            c.send(("PING",))
            while one() is False:
                pass
            now = C(port)
            for k, v in copy.items():
                w = now("GET", k)
                if v != w:
                    bad.append("race: a copy of %s says %s, the key %s" % (k.decode(), v, w))
            total[0] += n
        except Exception as e:
            bad.append("race: %r" % e)
    total = [0]
    t = [threading.Thread(target=write, args=(i,)) for i in range(3)] + [threading.Thread(target=cache, args=(9 + i,)) for i in range(8)]
    [x.start() for x in t], [x.join() for x in t]
    return total[0]


def run(mode, port, external=False):
    bad, p, n = [], None, 0
    d = os.path.join(BASE, "trk-%d" % port)
    if not external:
        shutil.rmtree(d, ignore_errors=True)
        os.makedirs(d)
        p = subprocess.Popen([BIN, "--port", str(port), "--dir", d, "--appendonly", "no"] + MODES[mode](port),
                             stdout=open(d + "/log", "w"), stderr=subprocess.STDOUT)
    try:
        for _ in range(200):
            try:
                if C(port)("SET", "up", 1) == b"OK":
                    break
            except (OSError, EOFError):
                pass
            time.sleep(.03)
        cases(port, mode, bad)
        limit(port, mode, bad)
        n = race(port, mode, bad)
        if p and p.poll() is not None:
            bad.append("the server died: %d" % p.returncode)
    except Exception as e:
        bad.append(repr(e))
    if p:
        p.kill(), p.wait()
        shutil.rmtree(d, ignore_errors=True)
    for b in bad[:45]:
        print("  FAIL %s: %s" % (mode, b[:180]))
    print("%s %s (%d rounds of reads)" % ("FAIL" if bad else "ok  ", mode, n), flush=True)
    return not bad


if __name__ == "__main__":
    if len(sys.argv) > 4:
        sys.exit(not run(sys.argv[4], PORT, sys.argv[4] not in MODES))
    ps = [subprocess.Popen([sys.executable, __file__, BIN, BASE, str(PORT + i), m]) for i, m in enumerate(MODES)]
    sys.exit(any([p.wait() for p in ps]))
