#!/usr/bin/env python3
"""Pipelines of a raft leader: every reply in its place, every command after the ones before it.

    python3 test/raft_pipeline.py BIN SCRATCH [PORT] [SHARDS,...]

3 nodes. Clients on every shard send random pipelines (writes, reads, MULTI, errors,
CLIENT REPLY SKIP, RESP2 and RESP3), each over keys of its own, and compare with a
model; then the followers must have what the model has. Uses PORT..PORT+2 and +100
for each shard count, 10 ports apart.
"""
import os, random, sys, threading
exec(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "raft_common.py")).read().split("def state(")[0])
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 19100


class R(C):
    def read(self):
        l = self.f.readline()
        if not l:
            raise EOFError
        if l[:1] == b"_":
            return None
        if l[:1] == b"%":
            return dict((self.read(), self.read()) for _ in range(int(l[1:])))
        if l[:1] == b"$":
            return None if l[1:2] == b"-" else self.f.read(int(l[1:]) + 2)[:-2]
        if l[:1] == b"*":
            return None if l[1:2] == b"-" else [self.read() for _ in range(int(l[1:]))]
        return l[:-2]


def client(port, n, end, out):
    rnd, c, m, count = random.Random(n), R(port), {}, 0
    resp3 = n % 2
    if resp3:
        c("HELLO", 3)
    keys = ["p%d:%d" % (n, i) for i in range(8)]

    def one(inside=False):
        k, how = rnd.choice(keys), rnd.random()
        v = m.get(k)
        if how < .35:
            m[k] = b"%d" % rnd.randrange(1000)
            return ("SET", k, m[k].decode()), b"+OK"
        if how < .5 and len(v or b"") < 100:
            m[k] = b"%d" % (int(v or 0) + 1)
            return ("INCR", k), b":" + m[k]
        if how < .55:
            m.pop(k, None)
            return ("DEL", k), b":%d" % (v is not None)
        if how < .6:
            return ("GETEX", k, "EX", 1000), v
        if how < .62:
            m[k] = b"x" * 30000 if rnd.random() < .2 else b"7"
            return ("SET", k, m[k].decode()), b"+OK"
        if how < .65 and v is not None and len(v) < 100:
            return ("LPUSH", k, 1), Err
        if how < .7 and not inside:
            return ("PING",), b"+PONG"
        if how < .73 and not inside:
            return ("NOSUCH",), Err
        return ("GET", k), v

    while time.time() < end:
        cmds, want = [], []
        for _ in range(rnd.choice((1, 3, 20, 200))):
            if rnd.random() < .03:
                inner = [one(True) for _ in range(3)]
                cmds += [("MULTI",)] + [x[0] for x in inner] + [("EXEC",)]
                want += [b"+OK"] + [b"+QUEUED"] * 3 + [[x[1] for x in inner]]
            else:
                skip = rnd.random() < .03
                if skip:
                    cmds.append(("CLIENT", "REPLY", "SKIP"))
                x = one()
                cmds.append(x[0])
                if not skip:
                    want.append(x[1])
        cmds, want = cmds + [("ECHO", "end")], want + [b"end"]
        c.s.sendall(b"".join(b"*%d\r\n" % len(a) + b"".join(b"$%d\r\n%s\r\n" % (len(str(x)), str(x).encode()) for x in a) for a in cmds))
        for i, w in enumerate(want):
            g = c.read()
            if not same(g, w):
                out["bad"].append("client %d, reply %d of %d: %.60r, not %.60r" % (n, i, len(want), g, w))
                return
        count += len(cmds)
    out["n"] += count
    out["model"].update({k: m.get(k) for k in keys})


Err = object()


def same(g, w):
    if isinstance(w, list):
        return isinstance(g, list) and len(g) == len(w) and all(map(same, g, w))
    return g[:1] == b"-" if w is Err and isinstance(g, bytes) else g == w


def run(shards, base, secs=6):
    ports, ps, out = [base, base + 1, base + 2], [], {"bad": [], "n": 0, "model": {}}
    bad = out["bad"]
    for i, p in enumerate(ports):
        d = os.path.join(BASE, "rpipe-%d" % p)
        shutil.rmtree(d, ignore_errors=True)
        os.makedirs(d)
        peers = ",".join("%d@127.0.0.1:%d" % (j + 1, q + 100) for j, q in enumerate(ports) if j != i)
        ps.append(subprocess.Popen([BIN, "--port", str(p), "--shards", shards, "--dir", d, "--raft-node-id", str(i + 1), "--raft-port", str(p + 100),
                                    "--raft-peers", peers], stdout=open(d + "/log", "w"), stderr=subprocess.STDOUT))
    try:
        lead, end = leader(ports), time.time() + secs

        def guard(n):
            try:
                client(lead, n, end, out)
            except Exception as e:
                bad.append("client %d: %.150r" % (n, e))

        ts = [threading.Thread(target=guard, args=(n,)) for n in range(12)]
        [t.start() for t in ts], [t.join() for t in ts]
        want = out["model"]
        for p in ports:
            x = C(p)
            for _ in range(50):
                got = {k: x("GET", k) for k in want}
                if got == want:
                    break
                time.sleep(.1)
            if got != want:
                bad.append("%s: %d of %d keys differ" % ("leader" if p == lead else "follower", sum(got[k] != want[k] for k in want), len(want)))
    except Exception as e:
        bad.append(repr(e))
    finally:
        [p.kill() for p in ps], [p.wait() for p in ps]
    for b in bad[:6]:
        print("  FAIL %s shards: %s" % (shards, b[:220]))
    print("%s %s shard(s), %d commands" % ("FAIL" if bad else "ok  ", shards, out["n"]), flush=True)
    return not bad


if __name__ == "__main__":
    counts = sys.argv[4].split(",") if len(sys.argv) > 4 else ["1", "4"]
    if len(counts) == 1:
        sys.exit(not run(counts[0], PORT))
    ps = [subprocess.Popen([sys.executable, __file__, BIN, BASE, str(PORT + 10 * i), s]) for i, s in enumerate(counts)]
    sys.exit(any([p.wait() for p in ps]))
