#!/usr/bin/env python3
# V4 (VECTOR-PLAN.md): vector sets under raft. The raft log carries the RAW write
# and every replica re-executes it, so the HNSW graph is only correct if VADD /
# VREM are pure functions of (state, args): the three replicas must hold
# byte-identical rows AND byte-identical graphs.
#
#   test/vector_raft_determinism.py <dreads-binary> <scratch-dir> [shards]
#
# Boots a 3-node cluster, drives a mixed workload (q8 / f32 / bin / REDUCE,
# updates, removals, attributes) at the leader, waits for the followers, then
# compares VINFO (minus vset-uid), VEMB RAW, VLINKS WITHSCORES, VGETATTR and VSIM
# answers on every node. No dependencies (raw RESP).
import os, random, shutil, socket, struct, subprocess, sys, time

BIN, BASE = sys.argv[1], sys.argv[2]
SHARDS = int(sys.argv[3]) if len(sys.argv) > 3 else 1
PORTS = {1: 7501, 2: 7502, 3: 7503}
RPORTS = {1: 17501, 2: 17502, 3: 17503}


class C:
    def __init__(self, port):
        self.s = socket.create_connection(("127.0.0.1", port))
        self.s.settimeout(20)
        self.buf = b""

    def send(self, *args):
        out = [b"*%d\r\n" % len(args)]
        for a in args:
            a = a if isinstance(a, bytes) else str(a).encode()
            out.append(b"$%d\r\n%s\r\n" % (len(a), a))
        self.s.sendall(b"".join(out))

    def line(self):
        while b"\r\n" not in self.buf:
            d = self.s.recv(1 << 16)
            if not d:
                raise ConnectionError("closed")
            self.buf += d
        i = self.buf.index(b"\r\n")
        l, self.buf = self.buf[:i], self.buf[i + 2:]
        return l

    def take(self, n):
        while len(self.buf) < n + 2:
            self.buf += self.s.recv(1 << 16)
        d, self.buf = self.buf[:n], self.buf[n + 2:]
        return d

    def read(self):
        t = self.line()
        k, r = t[:1], t[1:]
        if k in (b"+", b"-", b":"):
            return t
        if k == b"$":
            n = int(r)
            return None if n < 0 else self.take(n)
        if k == b"*":
            n = int(r)
            return None if n < 0 else [self.read() for _ in range(n)]
        raise ValueError(t)

    def cmd(self, *a):
        self.send(*a)
        return self.read()


def fp32(v):
    return struct.pack("<%df" % len(v), *v)


procs = []


def boot():
    shutil.rmtree(os.path.join(BASE, "vraft"), ignore_errors=True)
    for nid in (1, 2, 3):
        d = os.path.join(BASE, "vraft", "n%d" % nid)
        os.makedirs(d)
        peers = ",".join("%d@127.0.0.1:%d" % (p, RPORTS[p]) for p in (1, 2, 3) if p != nid)
        conf = os.path.join(d, "n.conf")
        with open(conf, "w") as f:
            f.write("port %d\ndir %s\nraft-node-id %d\nraft-peers %s\nraft-port %d\n"
                    "shards %d\n" % (PORTS[nid], d, nid, peers, RPORTS[nid], SHARDS))
        procs.append(subprocess.Popen([BIN, conf], stdout=open(os.path.join(d, "out.log"), "w"),
                                      stderr=subprocess.STDOUT))
    deadline = time.time() + 20
    while time.time() < deadline:
        for nid in (1, 2, 3):
            try:
                st = C(PORTS[nid]).cmd("RAFT", "STATUS")
                if isinstance(st, list) and len(st) > 1 and st[1] == b"leader":
                    return nid
            except OSError:
                pass
        time.sleep(0.3)
    raise RuntimeError("no leader")


def workload(c):
    rnd = random.Random(42)
    keys = [("{v}q8", []), ("{v}f32", ["NOQUANT"]), ("{v}bin", ["BIN"]), ("{v}red", None)]
    sent = 0
    for i in range(1500):
        for key, opt in keys:
            v = [rnd.gauss(0, 1) for _ in range(24)]
            e = "e%d" % (i % 900)  # ~40% are updates of a live element
            if opt is None:
                c.send("VADD", key, "REDUCE", 8, "FP32", fp32(v), e, "SETATTR", '{"i":%d}' % i)
            else:
                c.send("VADD", key, "FP32", fp32(v), e, *opt, "M", 8)
            sent += 1
            if i % 4 == 0:
                c.send("VREM", key, "e%d" % rnd.randrange(900))
                sent += 1
            if i % 9 == 0:
                c.send("VSETATTR", key, "e%d" % rnd.randrange(900), '{"z":%d}' % i)
                sent += 1
        if sent > 2000:
            for _ in range(sent):
                r = c.read()
                if isinstance(r, bytes) and r.startswith(b"-"):
                    raise RuntimeError("write error: %r" % r)
            sent = 0
    for _ in range(sent):
        c.read()
    return [k for k, _ in keys]


def snapshot(port, keys):
    c = C(port)
    out = []
    for k in keys:
        info = c.cmd("VINFO", k)
        if info is None:
            out.append((k, None))
            continue
        d = dict(zip(info[::2], info[1::2]))
        d.pop(b"+vset-uid", None)
        names = sorted(c.cmd("VRANGE", k, "-", "+", -1))
        rows = []
        for e in names:
            rows.append((e, c.cmd("VEMB", k, e, "RAW"), c.cmd("VLINKS", k, e, "WITHSCORES"),
                         c.cmd("VGETATTR", k, e)))
        q = [0.1 * j for j in range(8 if k.endswith("red") else 24)]
        sims = c.cmd("VSIM", k, "FP32", fp32(q), "COUNT", 25, "WITHSCORES")
        out.append((k, sorted(d.items()), rows, sims))
    return out


try:
    leader = boot()
    keys = workload(C(PORTS[leader]))
    # wait until every follower reports the leader's cardinalities
    want = [C(PORTS[leader]).cmd("VCARD", k) for k in keys]
    deadline = time.time() + 30
    while time.time() < deadline:
        if all([C(PORTS[n]).cmd("VCARD", k) for k in keys] == want for n in (1, 2, 3)):
            break
        time.sleep(0.5)
    time.sleep(1.0)
    ref = snapshot(PORTS[leader], keys)
    ok = True
    for nid in (1, 2, 3):
        if nid == leader:
            continue
        got = snapshot(PORTS[nid], keys)
        if got != ref:
            ok = False
            for (a, b) in zip(ref, got):
                if a != b:
                    print("  node %d differs on %s" % (nid, a[0]))
    print("shards=%d leader=n%d cards=%s" % (SHARDS, leader, [int(w[1:]) for w in want]))
    print("vector raft determinism: %s" % ("PASS (3 replicas byte-identical: rows, graph, attrs, VSIM)"
                                           if ok else "FAIL"))
    sys.exit(0 if ok else 1)
finally:
    for p in procs:
        p.kill()
