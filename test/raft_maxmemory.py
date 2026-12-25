#!/usr/bin/env python3
"""maxmemory on a raft group: the memory stays near the limit, the nodes stay equal.

    python3 test/raft_maxmemory.py BIN SCRATCH [PORT] [CASE,...]

3 nodes written far past the limit. With an eviction policy no write is refused,
every node drops the same keys, and copies made of a key that is being evicted are
the same everywhere; with noeviction writes are refused with OOM, DEL still works
and makes room. Cases: SHARDS:POLICY. Uses PORT..PORT+2 and +100, 10 ports apart.
"""
import os, shutil, subprocess, sys, threading, time

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
ARGS = sys.argv[1:]
BIN, BASE = os.path.abspath(ARGS[0]), os.path.abspath(ARGS[1])
PORT = int(ARGS[2]) if len(ARGS) > 2 else 19700
from raft_common import C, leader

LIMIT = 48 << 20


def info(c, field):
    for l in c("INFO").decode(errors="replace").splitlines():
        if l.startswith(field + ":"):
            return int(l.split(":")[1])
    return -1


def everything(port):
    c, out = C(port), {}
    keys = sorted(c("KEYS", "*"))
    for i in range(0, len(keys), 500):
        part = [k.decode() for k in keys[i:i + 500]]
        for k, v in zip(part, c.many(*[("GET", k) for k in part])):
            out[k] = v
    return out


def run(case, base):
    shards, policy = case.split(":")
    ports, ps, bad = [base, base + 1, base + 2], [], []
    for i, p in enumerate(ports):
        d = os.path.join(BASE, "rmm-%d" % p)
        shutil.rmtree(d, ignore_errors=True)
        os.makedirs(d)
        peers = ",".join("%d@127.0.0.1:%d" % (j + 1, q + 100) for j, q in enumerate(ports) if j != i)
        ps.append(subprocess.Popen([BIN, "--port", str(p), "--shards", shards, "--dir", d, "--raft-node-id", str(i + 1), "--raft-port", str(p + 100),
                                    "--raft-peers", peers], stdout=open(d + "/log", "w"), stderr=subprocess.STDOUT))
    try:
        lead = leader(ports)
        for p in ports:
            C(p)("CONFIG", "SET", "maxmemory-policy", policy), C(p)("CONFIG", "SET", "active-eviction", "yes")
            if C(p)("CONFIG", "SET", "maxmemory", LIMIT) != b"+OK":
                bad.append("CONFIG SET maxmemory refused")
        oom, errs, sent, peak = [0] * 4, [], [0] * 4, 0

        def write(n):
            try:
                c, v = C(lead), "x" * 1000
                for b in range(130):
                    # a counter and a copy of an older key: what they find must be the same on all nodes
                    old = "{%d}k%d.%d" % (b // 2, n, b // 2 * 200)
                    r = c.many(*[("SET", "{%d}k%d.%d" % (b, n, b * 200 + i), "%d:%s" % (b, v)) for i in range(200)],
                               ("INCR", "{%d}n%d" % (b % 90, n)), ("COPY", old, old + "c"))
                    sent[n] += 200
                    oom[n] += sum(x[:4] == b"-OOM" for x in r)
                    other = [x for x in r if x[:1] == b"-" and x[:4] != b"-OOM"]
                    if other:
                        errs.append(other[0])
                        return
            except Exception as e:
                errs.append(repr(e))

        ts = [threading.Thread(target=write, args=(n,)) for n in range(4)]
        t0 = time.time()
        [t.start() for t in ts]
        eyes = [C(p) for p in ports]
        while any(t.is_alive() for t in ts):
            peak = max([peak] + [info(e, "used_memory") for e in eyes])
            time.sleep(.05)
        took = time.time() - t0
        if errs:
            bad.append("errors: %r" % errs[:2])
        for _ in range(60):
            time.sleep(.25)
            sizes = [e("DBSIZE") for e in eyes]
            if len(set(sizes)) == 1 and sizes == [e("DBSIZE") for e in eyes]:
                break
        got = [everything(p) for p in ports]
        diff = [len(set(got[0].items()) ^ set(g.items())) for g in got[1:]]
        used = [info(e, "used_memory") for e in eyes]
        if any(diff):
            bad.append("nodes differ: %r keys, of %r" % (diff, [len(g) for g in got]))
        if max(used + [peak]) > LIMIT * 1.5:
            bad.append("limit %d MB: peak %d MB, at the end %r MB" % (LIMIT >> 20, peak >> 20, [u >> 20 for u in used]))
        if policy == "noeviction":
            if sum(oom) == 0:
                bad.append("no write was refused")
            c = C(lead)
            ks = list(got[0])[:len(got[0]) // 2]
            if any(x[:1] == b"-" for x in c.many(*[("DEL", k) for k in ks])):
                bad.append("DEL refused")
            time.sleep(.5)
            if c("SET", "room", "x" * 1000) != b"+OK":
                bad.append("still refused after DEL")
        else:
            if sum(oom):
                bad.append("%d writes refused" % sum(oom))
            if min(used) < LIMIT * .5:
                bad.append("too much was evicted: %r MB left" % [u >> 20 for u in used])
        if [p.poll() for p in ps] != [None] * 3:
            bad.append("a node died")
        print("%s %s: %d keys sent, %d left, %d refused, peak %d MB of %d, %.1f s" % ("FAIL" if bad else "ok  ", case, sum(sent), len(got[0]), sum(oom), peak >> 20, LIMIT >> 20, took), flush=True)
    finally:
        for p in ps:
            p.kill()
        for p in ps:
            p.wait()
    for b in bad:
        print("  FAIL %s: %s" % (case, b), flush=True)
    return not bad


if __name__ == "__main__":
    cases = ARGS[3].split(",") if len(ARGS) > 3 else ["1:allkeys-lru", "4:allkeys-lru", "1:noeviction", "4:noeviction"]
    if len(cases) == 1:
        sys.exit(not run(cases[0], PORT))
    qs = [subprocess.Popen([sys.executable, __file__, BIN, BASE, str(PORT + 10 * i), s]) for i, s in enumerate(cases)]
    sys.exit(any([q.wait() for q in qs]))
