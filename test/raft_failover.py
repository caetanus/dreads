#!/usr/bin/env python3
"""The leader freezes under load (a stuck disk, a paused machine): another takes over.

    python3 test/raft_failover.py BIN SCRATCH [PORT] [SHARDS,...]

3 nodes, clients sending deep pipelines of SETs to the leader. It is stopped (SIGSTOP)
for 3 s, then goes on; four times, whoever leads. The last time what
it had sent is lost (the others are killed and come back) and they drop the log it
missed: it returns from a snapshot. Every command sent gets a reply, OK
or an error; no write answered with OK is lost; the three nodes end up the same, and
still take writes. Uses PORT..PORT+2 and +100 for each shard count, 10 ports apart.
"""
import os, signal, sys, threading
exec(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "raft_common.py")).read().split("def state(")[0])
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 19160
CONNS, DEPTH, KEYS = 40, 200, 64


def client(port, n, turn, acked, bad):
    """Key j gets growing numbers; acked[n][j] = the last one answered with OK."""
    c, i, sent, got = C(port), turn * 10**8, 0, 0
    c.s.settimeout(45)  # the leader may be frozen for 28 s
    try:
        while True:
            batch = range(i, i + DEPTH)
            sent, got = DEPTH, 0
            c.s.sendall(b"".join(b"*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$%d\r\n%d\r\n" % (len(k), k, len(str(x)), x) for x in batch for k in (b"fo%d:%d" % (n, x % KEYS),)))
            failed = False
            for x in batch:
                r = c.read()
                got += 1
                if r == b"+OK":
                    acked[n][x % KEYS] = x
                else:
                    failed = True
            if failed:
                return
            i += DEPTH
    except (OSError, EOFError) as e:
        bad.append("client %d: %d of %d replies, then %r" % (n, got, sent, e))


def run(shards, base):
    ports, ps, bad, total, waits, froze = [base, base + 1, base + 2], [], [], 0, [], 0
    acked = [[-1] * KEYS for _ in range(CONNS)]

    def up(i):
        p, d = ports[i], os.path.join(BASE, "rfail-%d" % ports[i])
        peers = ",".join("%d@127.0.0.1:%d" % (j + 1, q + 100) for j, q in enumerate(ports) if j != i)
        return subprocess.Popen([BIN, "--port", str(p), "--shards", shards, "--dir", d, "--raft-node-id", str(i + 1), "--raft-port", str(p + 100),
                                 "--raft-peers", peers], stdout=open(d + "/log", "a"), stderr=subprocess.STDOUT)

    for i, p in enumerate(ports):
        shutil.rmtree(os.path.join(BASE, "rfail-%d" % p), ignore_errors=True)
        os.makedirs(os.path.join(BASE, "rfail-%d" % p))
        ps.append(up(i))
    try:
        for turn in range(4):
            lead = leader(ports)
            ts = [threading.Thread(target=client, args=(lead, n, turn, acked, bad), daemon=True) for n in range(CONNS)]
            [t.start() for t in ts]
            time.sleep(1.5)
            old, t0 = ps[ports.index(lead)], time.time()
            if turn == 3: # what comes now is in the leader's log only
                others = [p for p in ps if p is not old]
                [p.send_signal(signal.SIGSTOP) for p in others]
                time.sleep(.3)
            old.send_signal(signal.SIGSTOP)
            try:
                if turn == 3:
                    [p.kill() for p in others], [p.wait() for p in others]
                    ps = [p if p is old else up(i) for i, p in enumerate(ps)]
                new = leader([p for p in ports if p != lead], 8)
                waits.append(time.time() - t0)
                if turn == 3:
                    c, end = C(new), time.time() + 20
                    for _ in range(20):
                        c.many(*[("SET", "small", 1)] * 1000)
                    while time.time() < end and not all(os.path.exists(f) and os.path.getmtime(f) > t0 for p in ports if p != lead
                                                        for f in [os.path.join(BASE, "rfail-%d" % p, "dreads.aof.raft.raftsnap")]):
                        c.many(*[("SET", "big%d" % i, "x" * 100000) for i in range(100)])
                time.sleep(max(0, 3 - (time.time() - t0)))
            finally:
                old.send_signal(signal.SIGCONT)
                froze = time.time() - t0
            end = time.time() + 10
            [t.join(max(0, end - time.time())) for t in ts]
            if any(t.is_alive() for t in ts):
                bad.append("turn %d: %d clients still waiting 10 s after it went on" % (turn, sum(t.is_alive() for t in ts)))
                break
            want = ["fo%d:%d" % (n, j) for n in range(CONNS) for j in range(KEYS)]
            flat = [a for x in acked for a in x]
            for _ in range(100):
                vals = [C(p).many(*[("GET", k) for k in want]) for p in ports]
                if vals[0] == vals[1] == vals[2]:
                    break
                time.sleep(.1)
            else:
                bad.append("turn %d: the nodes differ in %d keys" % (turn, sum(len({v[i] for v in vals}) > 1 for i in range(len(want)))))
            for p, v in zip(ports, vals):
                lost = sum(int(g if g is not None else -1) < a for g, a in zip(v, flat))
                if lost:
                    bad.append("turn %d, %s: %d keys older than their last OK" % (turn, "old leader" if p == lead else "new leader" if p == new else "follower", lost))
            total += sum(a > turn * 10**8 for a in flat)
            if bad:
                break
    except (Exception, SystemExit) as e:
        bad.append(repr(e))
    finally:
        [p.kill() for p in ps], [p.wait() for p in ps]
    if not bad and total < CONNS:
        bad.append("the clients wrote nothing")
    for b in bad[:6]:
        print("  FAIL %s shards: %s" % (shards, b[:220]))
    print("%s %s shard(s), new leader after %s s, frozen at most %.1f s" % ("FAIL" if bad else "ok  ", shards, " ".join("%.1f" % w for w in waits), froze), flush=True)
    return not bad


if __name__ == "__main__":
    counts = sys.argv[4].split(",") if len(sys.argv) > 4 else ["1", "4"]
    if len(counts) == 1:
        sys.exit(not run(counts[0], PORT))
    ps = [subprocess.Popen([sys.executable, __file__, BIN, BASE, str(PORT + 10 * i), s]) for i, s in enumerate(counts)]
    sys.exit(any([p.wait() for p in ps]))
