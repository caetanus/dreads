#!/usr/bin/env python3
"""Blocking commands on a raft cluster: what the leader hands out is gone everywhere.

    python3 test/raft_blocking.py BIN SCRATCH [PORT] [SHARDS,...]

3 nodes. Every command of the family with data ready, waiting for it, inside
MULTI and timing out, followers compared with the leader; the replies must be
those of a single server; a crowd of consumers gets each item once; the leader is
killed and no item comes back. Uses PORT..PORT+3 and +100, 10 ports apart per
shard count.
"""
import os, shutil, socket, subprocess, sys, threading, time

BIN, BASE = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 18750
N = 5  # keys per case, so that several shards own some


class C:
    def __init__(self, port, resp=2):
        self.s = socket.create_connection(("127.0.0.1", port), 10)
        self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.f = self.s.makefile("rb")
        if resp == 3:
            self("HELLO", 3)

    def send(self, *cmds):
        self.s.sendall(b"".join(b"*%d\r\n" % len(a) + b"".join(b"$%d\r\n%s\r\n" % (len(str(x)), str(x).encode()) for x in a) for a in cmds))

    def read(self):
        l = self.f.readline()
        if not l:
            raise EOFError("closed")
        t = l[:1]
        if t == b"_" or l[1:3] == b"-1" and t in b"$*":
            return l[:-2]
        if t == b"$":
            return self.f.read(int(l[1:]) + 2)[:-2]
        if t in b"*~>":
            return [self.read() for _ in range(int(l[1:]))]
        if t == b"%":
            return {str(self.read()): self.read() for _ in range(int(l[1:]))}
        return l[:-2]

    def many(self, *cmds):
        self.send(*cmds)
        return [self.read() for _ in cmds]

    def __call__(self, *a):
        return self.many(a)[0]


def boot(port, shards, nid=0, peers=None):
    d = os.path.join(BASE, "rbl-%d" % port)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    a = [BIN, "--port", str(port), "--shards", shards, "--dir", d]
    if peers:
        a += ["--raft-node-id", str(nid), "--raft-port", str(port + 100), "--raft-peers", peers]
    return subprocess.Popen(a, stdout=open(d + "/log", "w"), stderr=subprocess.STDOUT)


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


LIST = lambda k: [("RPUSH", k, 1, 2, 3)]
ZSET = lambda k: [("ZADD", k, 1.5, "a", 2, "b", 3, "c")]
STREAM = lambda k: [("XADD", k, "1-1", "f", "v"), ("XADD", k, "1-2", "f", "w")]
CASES = {
    "BLPOP": (LIST, lambda k, t: ("BLPOP", k, t)), "BRPOP": (LIST, lambda k, t: ("BRPOP", "{%s}none" % k, k, t)),
    "BLMOVE": (LIST, lambda k, t: ("BLMOVE", k, "{%s}d" % k, "LEFT", "RIGHT", t)), "BRPOPLPUSH": (LIST, lambda k, t: ("BRPOPLPUSH", k, "{%s}d" % k, t)),
    "BLMPOP": (LIST, lambda k, t: ("BLMPOP", t, 2, "{%s}none" % k, k, "LEFT", "COUNT", 2)), "BZPOPMIN": (ZSET, lambda k, t: ("BZPOPMIN", k, t)),
    "BZPOPMAX": (ZSET, lambda k, t: ("BZPOPMAX", k, t)), "BZMPOP": (ZSET, lambda k, t: ("BZMPOP", t, 1, k, "MIN")),
    "XREADGROUP": (STREAM, lambda k, t: ("XREADGROUP", "GROUP", "g", "me", "COUNT", 1, "BLOCK", int(t * 1000), "STREAMS", k, ">")),
}


def script(port, resp, on=lambda name: None):
    """Everything a client sees, case by case: the same on a cluster and alone."""
    a, w, out = C(port, resp), C(port, resp), {}
    for name, (data, cmd) in CASES.items():
        for how in ("ready", "waited", "multi", "nothing"):
            got = []
            for i in range(N):
                k = "%s:%s:%d:%d" % (name, how, resp, i)
                if name == "XREADGROUP":
                    a("XGROUP", "CREATE", k, "g", 0, "MKSTREAM")
                if how in ("ready", "multi"):
                    a.many(*data(k))
                if how == "ready":
                    got.append(w(*cmd(k, 5)))
                elif how == "multi":
                    got.append(w.many(("MULTI",), cmd(k, 5), cmd(k, 5), ("EXEC",))[-1])
                elif how == "nothing":
                    t = time.time()
                    got.append(w(*cmd(k, .05)))
                    got.append(.03 < time.time() - t < 2)
                else:
                    w.send(("SET", "before", i), cmd(k, 5), ("GET", "before"))
                    time.sleep(.03)
                    t = time.time()
                    a.many(*data(k))
                    got.append([w.read(), w.read(), w.read(), time.time() - t < 2])
            out[name, how] = got
    out["errors", ""] = [w(*c) for c in [("BLPOP", "x"), ("BLPOP", "x", "y"), ("BLPOP", "x", -1), ("BLMPOP", 1, 0, "x", "LEFT"), ("BLMPOP", 1, 1, "x", "UP"),
                                         ("BLMOVE", "x", "x", "UP", "LEFT", 1), ("XREADGROUP", "GROUP", "g", "c", "BLOCK", 10, "STREAMS", "x", ">"),
                                         ("BZPOPMIN", "BLPOP:ready:%d:0" % resp, 1)]]
    # CLIENT UNBLOCK reaches a waiter
    got = []
    for i in range(N):
        me = int(w("CLIENT", "ID")[1:])
        w.send(("BLPOP", "never%d" % i, 5))
        time.sleep(.03)
        got += [a("CLIENT", "UNBLOCK", me, "ERROR"), w.read()]
    out["unblock", ""] = got
    return out


def state(port, resp):
    c, out = C(port), {}
    for name in CASES:
        for how in ("ready", "waited", "multi", "nothing"):
            for i in range(N):
                k = "%s:%s:%d:%d" % (name, how, resp, i)
                if name == "XREADGROUP":
                    v = c.many(("XPENDING", k, "g"), ("XPENDING", k, "g", "-", "+", 9))
                    v = [v[0], [(e[0], e[1], e[3]) for e in v[1]]]
                elif name[1] == "Z":
                    v = c("ZRANGE", k, 0, -1)
                else:
                    v = c.many(("LRANGE", k, 0, -1), ("LRANGE", "{%s}d" % k, 0, -1))
                out[k] = v
    return out


def crowd(port, secs=2.5):
    """12 consumers on 4 lists, 4 producers: each item once. -> (pushed, taken, errors)"""
    stop, taken, pushed, errs = [False], [[] for _ in range(12)], [0] * 4, []

    def eat(n):
        try:
            c = C(port)
            while not stop[0]:
                r = c("BLPOP", "q%d" % (n % 4), .2)
                if isinstance(r, list):
                    taken[n].append(r[1])
                elif r != b"*-1":
                    errs.append(r)
                    return
        except Exception as e:
            errs.append(repr(e))

    def feed(n):
        c, end = C(port), time.time() + secs
        while time.time() < end:
            c("RPUSH", "q%d" % n, *["%d:%d" % (n, pushed[n] + j) for j in range(3)])
            pushed[n] += 3

    ts = [threading.Thread(target=eat, args=(n,)) for n in range(12)] + [threading.Thread(target=feed, args=(n,)) for n in range(4)]
    [t.start() for t in ts], [t.join() for t in ts[12:]]
    c, end = C(port), time.time() + 5
    while time.time() < end and any(c("LLEN", "q%d" % i) != b":0" for i in range(4)):
        time.sleep(.05)
    stop[0] = True
    [t.join() for t in ts]
    return sorted("%d:%d" % (n, j) for n in range(4) for j in range(pushed[n])), sorted(x.decode() for t in taken for x in t), errs


def run(shards, base):
    ports, bad = [base, base + 1, base + 2], []
    peers = lambda i: ",".join("%d@127.0.0.1:%d" % (j + 1, q + 100) for j, q in enumerate(ports) if j != i)
    ps = {p: boot(p, shards, i + 1, peers(i)) for i, p in enumerate(ports)}
    ps[base + 3] = boot(base + 3, "1")
    try:
        leader([base + 3])
        lead = leader(ports)
        rest = [p for p in ports if p != lead]
        for resp in (2, 3):
            got, want = script(lead, resp), script(base + 3, resp)
            for k in want:
                if got[k] != want[k]:
                    bad.append("RESP%d %s %s: %r\n        alone: %r" % (resp, k[0], k[1], got[k][:2] if k[1] else got[k], want[k][:2] if k[1] else want[k]))
            want = state(lead, resp)
            for p in rest:
                for _ in range(20):
                    f = state(p, resp)
                    if f == want:
                        break
                    time.sleep(.1)
                wrong = [k for k in want if f[k] != want[k]]
                if wrong:
                    bad.append("follower: %d of %d keys differ, e.g. %s %r, leader %r" % (len(wrong), len(want), wrong[0], f[wrong[0]], want[wrong[0]]))
            alone = state(base + 3, resp)
            wrong = [k for k in want if alone[k] != want[k]]
            if wrong:
                bad.append("%d keys unlike a single server's, e.g. %s %r, not %r" % (len(wrong), wrong[0], want[wrong[0]], alone[wrong[0]]))
        for c in (("BLPOP", "x", .1), ("BZPOPMIN", "x", .1), ("XREADGROUP", "GROUP", "g", "c", "BLOCK", 10, "STREAMS", "x", ">")):
            r = C(rest[0])(*c)
            if not r[:9] == b"-READONLY":
                bad.append("%s on a follower: %r" % (c[0], r))
        pushed, taken, errs = crowd(lead)
        if pushed != taken or errs:
            bad.append("crowd: %d pushed, %d taken (%d different) %r" % (len(pushed), len(taken), len(set(taken)), errs[:2]))
        ps[lead].kill(), ps[lead].wait()
        new = leader(rest)
        back = [C(new)("LLEN", "q%d" % i) for i in range(4)]
        if back != [b":0"] * 4:
            bad.append("after the leader died items came back: %r" % back)
    except Exception as e:
        bad.append(repr(e))
    finally:
        [p.kill() for p in ps.values()], [p.wait() for p in ps.values()]
    for b in bad[:14]:
        print("  FAIL %s shards: %s" % (shards, b[:420]))
    print("%s %s shard(s)%s" % ("FAIL" if bad else "ok  ", shards, "" if bad else ", %d items through the crowd" % len(taken)), flush=True)
    return not bad


if __name__ == "__main__":
    counts = sys.argv[4].split(",") if len(sys.argv) > 4 else ["1", "4"]
    if len(counts) == 1:
        sys.exit(not run(counts[0], PORT))
    ps = [subprocess.Popen([sys.executable, __file__, BIN, BASE, str(PORT + 10 * i), s]) for i, s in enumerate(counts)]
    sys.exit(any([p.wait() for p in ps]))
