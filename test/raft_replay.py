#!/usr/bin/env python3
"""A new leader with a long log to apply stays the leader while it applies it.

    python3 test/raft_replay.py BIN SCRATCH [PORT] [SHARDS,...]

3 nodes and a log of 800000 writes. The leader freezes, the two others are killed and
come back: one is elected with the whole log to apply. It must not go silent meanwhile
(the other would depose it, and begin again): one leader, that answers, with all of the
data. Uses PORT..PORT+2 and +100 for each shard count, 10 ports apart.
"""
import os, signal, sys, threading
exec(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "raft_common.py")).read().split("def state(")[0])
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 20900
CLIENTS, ROUNDS, KEYS = 20, 40, 200


def run(shards, base):
    ports, bad = [base, base + 1, base + 2], []

    def up(i):
        d = os.path.join(BASE, "rrep-%d" % ports[i])
        os.makedirs(d, exist_ok=True)
        peers = ",".join("%d@127.0.0.1:%d" % (j + 1, q + 100) for j, q in enumerate(ports) if j != i)
        return subprocess.Popen([BIN, "--port", str(ports[i]), "--shards", shards, "--dir", d, "--raft-node-id", str(i + 1), "--raft-port",
                                 str(ports[i] + 100), "--raft-peers", peers], stdout=open(d + "/log", "a"), stderr=subprocess.STDOUT)

    for p in ports:
        shutil.rmtree(os.path.join(BASE, "rrep-%d" % p), ignore_errors=True)
    ps = [up(i) for i in range(3)]
    leaders, first = [], None
    try:
        lead = leader(ports)

        def write(n):
            c = C(lead)
            c.s.settimeout(60)
            for r in range(ROUNDS):
                if set(c.many(*[("SET", "k%d:%d" % (n, i % KEYS), r * 1000 + i) for i in range(1000)])) != {b"+OK"}:
                    bad.append("a write was refused")

        ts = [threading.Thread(target=write, args=(n,)) for n in range(CLIENTS)]
        [t.start() for t in ts], [t.join() for t in ts]
        others = [i for i in range(3) if ports[i] != lead]
        ps[ports.index(lead)].send_signal(signal.SIGSTOP)
        [ps[i].kill() for i in others], [ps[i].wait() for i in others]
        t0 = time.time()
        for i in others:
            ps[i] = up(i)
        while time.time() - t0 < 30 and first is None:
            for i in others:
                try:
                    c = C(ports[i])
                    if c("RAFT", "STATUS")[1] == b"leader" and i + 1 not in leaders:
                        leaders.append(i + 1)
                    if i + 1 in leaders and c("SET", "after", 1) == b"+OK":
                        first = time.time() - t0
                        break
                except (OSError, EOFError):
                    pass
            time.sleep(.02)
        if first is None:
            bad.append("no leader answered in 30 s")
        elif len(leaders) != 1:
            bad.append("%d leaders one after the other before the first answer" % len(leaders))
        else:
            got = C(ports[leaders[0] - 1]).many(*[("GET", "k%d:%d" % (n, i)) for n in range(CLIENTS) for i in range(KEYS)])
            wrong = sum(g != b"%d" % ((ROUNDS - 1) * 1000 + 1000 - KEYS + i % KEYS) for i, g in enumerate(got))
            if wrong:
                bad.append("%d keys are not as written" % wrong)
    except (Exception, SystemExit) as e:
        bad.append(repr(e))
    finally:
        [p.kill() for p in ps], [p.wait() for p in ps]
    for b in bad[:4]:
        print("  FAIL %s shards: %s" % (shards, b))
    print("%s %s shard(s), first write answered after %s s" % ("FAIL" if bad else "ok  ", shards, "%.1f" % first if first else "-"), flush=True)
    return not bad


if __name__ == "__main__":
    counts = sys.argv[4].split(",") if len(sys.argv) > 4 else ["1", "4"]
    if len(counts) == 1:
        sys.exit(not run(counts[0], PORT))
    qs = [subprocess.Popen([sys.executable, __file__, BIN, BASE, str(PORT + 10 * i), s]) for i, s in enumerate(counts)]
    sys.exit(any([q.wait() for q in qs]))
