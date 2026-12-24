#!/usr/bin/env python3
"""A transaction acknowledged by a raft leader is on every node, and survives it.

    python3 test/raft_tx.py BIN SCRATCH [PORT] [SHARDS,...]

3 nodes: MULTI/EXEC over keys of every shard (reads, writes, GETEX),
compared on the followers; then the leader is killed and the new one is asked.
Uses PORT..PORT+2 and +100 for each shard count, 10 ports apart.
"""
import os, shutil, socket, subprocess, sys, time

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


def run(shards, base):
    ports, ps, bad = [base, base + 1, base + 2], {}, []
    for i, p in enumerate(ports):
        d = os.path.join(BASE, "rtx-%d" % p)
        shutil.rmtree(d, ignore_errors=True)
        os.makedirs(d)
        peers = ",".join("%d@127.0.0.1:%d" % (j + 1, q + 100) for j, q in enumerate(ports) if j != i)
        ps[p] = subprocess.Popen([BIN, "--port", str(p), "--shards", shards, "--dir", d, "--raft-node-id", str(i + 1), "--raft-port", str(p + 100),
                                  "--raft-peers", peers], stdout=open(d + "/log", "w"), stderr=subprocess.STDOUT)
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
    print("%s %s shard(s)" % ("FAIL" if bad else "ok  ", shards), flush=True)
    return not bad


if __name__ == "__main__":
    counts = sys.argv[4].split(",") if len(sys.argv) > 4 else ["1", "4"]
    if len(counts) == 1:
        sys.exit(not run(counts[0], PORT))
    ps = [subprocess.Popen([sys.executable, __file__, BIN, BASE, str(PORT + 10 * i), s]) for i, s in enumerate(counts)]
    sys.exit(any([p.wait() for p in ps]))
