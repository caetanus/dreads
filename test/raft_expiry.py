#!/usr/bin/env python3
"""Keys that run out while clients write: no write lost, no client stuck.

    python3 test/raft_expiry.py BIN SCRATCH [PORT] [SHARDS,...]

3 raft nodes. Every shard proposes the removal of its own keys, at the same time
as the clients' writes. Afterwards the three nodes must hold the same (a write to
a key just as its time ran out is not removed with it), who listens for expired
keys must have heard, and scripts uploaded through any shard must be on all of them. PORT..PORT+2 and +100
for each shard count, 10 ports apart.
"""
import os, sys, threading
sys.argv[3:3] = [] if len(sys.argv) > 3 else ["21700"]
exec(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "raft_common.py")).read().split("def state(")[0])


def run_exp(shards, base, secs=8):
    ports, ps, bad = [base, base + 1, base + 2], {}, []
    for i, p in enumerate(ports):
        d = os.path.join(BASE, "rexp-%d" % p)
        shutil.rmtree(d, ignore_errors=True)
        os.makedirs(d)
        peers = ",".join("%d@127.0.0.1:%d" % (j + 1, q + 100) for j, q in enumerate(ports) if j != i)
        ps[p] = subprocess.Popen([BIN, "--port", str(p), "--shards", shards, "--dir", d, "--raft-node-id", str(i + 1), "--raft-port", str(p + 100),
                                  "--raft-peers", peers], stdout=open(d + "/log", "w"), stderr=subprocess.STDOUT)
    try:
        lead = leader(ports)
    except SystemExit:
        [x.kill() for x in ps.values()]
        raise
    acked, end = [0] * 12, time.time() + secs
    again = {}

    def renew(i):  # set again right when it runs out, while others look at it
        try:
            c, d, n = C(lead), C(lead), 0
            while time.time() < end:
                ks = ["r%d:%d:%d" % (i, n, j) for j in range(16)]
                c.many(*[("SET", k, "old", "PX", 5) for k in ks])
                time.sleep(.0045)
                d.s.sendall(b"".join(b"*2\r\n$3\r\nGET\r\n$%d\r\n%s\r\n" % (len(k), k.encode()) for k in ks * 4))
                r = c.many(*[("SET", k, "new") for k in ks])
                again.update((k, 1) for k, x in zip(ks, r) if x == b"+OK")
                [d.read() for _ in ks * 4]
                n += 1
        except Exception as e:
            bad.append("renew: %r" % e)

    def work(i):
        n = 0
        try:
            c = C(lead)
            while time.time() < end:
                r = c.many(*([("SET", "x%d:%d:%d" % (i, n, j), 1, "PX", 1 + j % 40) for j in range(40)] + [("INCR", "n%d:%d" % (i, j)) for j in range(8)]
                             + [("GET", "x%d:%d:%d" % (i, n - 1, j)) for j in range(40)]))
                n += 1
                if r[40:48] != [b":%d" % n] * 8 or r[:40] != [b"+OK"] * 40:
                    raise ValueError("round %d: %r" % (n, r[38:48]))
                acked[i] = n
        except Exception as e:
            bad.append("client %d after %d rounds: %r" % (i, n, e))

    try:
        C(lead)("CONFIG", "SET", "notify-keyspace-events", "Ex")
        ear = C(lead)
        ear("PSUBSCRIBE", "__keyevent@0__:expired")
        heard = set()

        def listen():
            try:
                while True:
                    heard.add(ear.read()[-1])
            except (OSError, EOFError, ValueError):
                pass

        ear.s.settimeout(30)
        threading.Thread(target=listen, daemon=True).start()
        t = [threading.Thread(target=work, args=(i,)) for i in range(12)] + [threading.Thread(target=renew, args=(i,)) for i in range(2)]
        [x.start() for x in t], [x.join() for x in t]
        try:
            shas = [C(lead)("SCRIPT", "LOAD", "return %d" % i).decode() for i in range(12)]
        except Exception as e:
            shas = []
            bad.append("script load: %r" % e)
        time.sleep(1.5)
        for p in ports:
            if ps[p].poll() is not None:
                bad.append("node %d is dead: %s" % (p, ps[p].returncode))
                continue
            c = C(p)
            got = [[int(c("GET", "n%d:%d" % (i, j)) or 0) for j in range(8)] for i in range(12)]
            if got != [[a] * 8 for a in acked]:
                bad.append("node %d: counters %r, acknowledged %r" % (p, got[:2], acked[:2]))
            ks = sorted(again)
            lost = sum(c("GET", k) != b"new" for k in ks)
            if lost or not ks:
                bad.append("node %d: %d of %d keys written again are gone" % (p, lost, len(ks)))
            if shas and c("SCRIPT", "EXISTS", *shas) != [b":1"] * 12:
                bad.append("node %d: scripts missing" % p)
        if ps[lead].poll() is None:
            c = C(lead)
            c("SET", "last", 1, "PX", 1), time.sleep(.02), c("GET", "last"), time.sleep(1)
            left = [C(p)("DBSIZE") for p in ports]
            if len(set(left)) != 1:
                bad.append("the nodes hold %r keys" % left)
            if b"last" not in heard or len(heard) < 100:
                bad.append("keys heard to run out: %d, the last one %s" % (len(heard), b"last" in heard))
    finally:
        [x.kill() for x in ps.values()]
    for b in bad[:12]:
        print("  FAIL %s shards: %s" % (shards, b[:260]))
    print("%s %s shards, %d rounds" % ("FAIL" if bad else "ok  ", shards, sum(acked)), flush=True)
    return not bad


if __name__ == "__main__":
    todo = sys.argv[4].split(",") if len(sys.argv) > 4 else ["1", "4"]
    if len(todo) == 1:
        sys.exit(not run_exp(todo[0], PORT))
    ps_ = [subprocess.Popen([sys.executable, __file__, BIN, BASE, str(PORT + 10 * i), n]) for i, n in enumerate(todo)]
    sys.exit(any([p.wait() for p in ps_]))
