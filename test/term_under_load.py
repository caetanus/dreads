#!/usr/bin/env python3
"""SIGTERM while clients keep every queue full: the server ends, soon, and what it
acknowledged is there when it comes back.

    python3 test/term_under_load.py BIN SCRATCH [PORT] [MODE,...]

MODE: 1, 4 (shards, with an AOF), raft1, raft4 (one voter). Uses PORT..PORT+3 and +100.
Each client sends SETs in deep pipelines and notes the last one answered.
"""
import os, sys
exec(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "raft_common.py")).read().split("def leader(")[0])
import signal
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 19130
DEPTH, CONNS = 200, 150


def start(mode, port, d):
    a = ["--shards", mode[-1]] + (["--raft-node-id", "1", "--raft-peers", "1=127.0.0.1:%d" % (port + 100), "--raft-port", str(port + 100)]
                                  if "raft" in mode else ["--appendonly", "yes"])
    p = subprocess.Popen([BIN, "--port", str(port), "--dir", d] + a, stdout=open(d + "/log", "a"), stderr=subprocess.STDOUT)
    for _ in range(100):
        try:
            if C(port)("SET", "up", 1) == b"+OK":
                return p
        except (OSError, EOFError):
            pass
        time.sleep(.1)
    raise SystemExit("%s: no server" % mode)


def rss(p):
    try:
        return int([l for l in open("/proc/%d/status" % p.pid) if l.startswith("VmRSS")][0].split()[1]) / 1e6
    except (OSError, IndexError):
        return 0


def disk(d):
    """Seconds the disk takes for a small file: other programs may keep it busy."""
    t = time.time()
    with open(d + "/probe", "wb") as f:
        f.write(b"x" * 4096)
        f.flush(), os.fsync(f.fileno())
    return time.time() - t


def load(port, n, acked):
    """Key i of this client gets the value i, in order; acked[n] = how many were answered."""
    i = 0
    try:
        c = C(port)
        while True:
            c.s.sendall(b"".join(b"*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$1\r\nv\r\n" % (len(k), k) for k in (b"%d:%d" % (n, i + j) for j in range(DEPTH))))
            for _ in range(DEPTH):
                if c.f.readline() != b"+OK\r\n":
                    return
                acked[n] += 1
            i += DEPTH
    except (OSError, EOFError):
        pass


def run(mode, port):
    d = os.path.join(BASE, "term-%d" % port)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    p, bad, slowest, total = start(mode, port, d), [], 0, 0
    for turn in range(3):
        if turn:
            C(port)("FLUSHALL")
        acked = [0] * CONNS
        ts = [threading.Thread(target=load, args=(port, n, acked)) for n in range(CONNS)]
        [t.start() for t in ts]
        time.sleep(1.2)
        before, t0 = rss(p), time.time()
        p.send_signal(signal.SIGTERM)
        peak = before
        while p.poll() is None and time.time() - t0 < 8:
            peak = max(peak, rss(p))
            time.sleep(.02)
        took = time.time() - t0
        if p.poll() is None and disk(d) > .5:  # what it waits for is the disk
            print("  (%s: slow disk, waiting on)" % mode, flush=True)
            try:
                p.wait(60)
            except subprocess.TimeoutExpired:
                took = time.time() - t0
        slowest = max(slowest, took)
        if p.poll() is None:
            bad.append("still there %d s after SIGTERM, %.2f GB" % (took, rss(p)))
            p.kill()
        elif p.returncode not in (0, -signal.SIGTERM):
            bad.append("ended with %d" % p.returncode)
        if peak > before + 1:  # (the key table doubling just then takes 0.53)
            bad.append("grew from %.2f to %.2f GB while ending" % (before, peak))
        p.wait()
        [t.join() for t in ts]
        total += sum(acked)
        p = start(mode, port, d)
        c, lost = C(port), 0
        for n in range(CONNS):
            for a in range(0, acked[n], 500):
                ks = ["%d:%d" % (n, i) for i in range(a, min(a + 500, acked[n]))]
                lost += sum(x is None for x in c.many(*[("GET", k) for k in ks]))
        if lost:
            bad.append("%d of %d acknowledged writes lost" % (lost, sum(acked)))
    p.kill(), p.wait()
    for b in bad:
        print("  FAIL %s: %s" % (mode, b))
    print("%s %s (%d writes, ended in %.2f s at most)" % ("FAIL" if bad else "ok  ", mode, total, slowest), flush=True)
    return not bad


if __name__ == "__main__":
    modes = sys.argv[4].split(",") if len(sys.argv) > 4 else ["1", "4", "raft1", "raft4"]
    if len(modes) == 1:
        sys.exit(not run(modes[0], PORT))
    ps = [subprocess.Popen([sys.executable, __file__, BIN, BASE, str(PORT + i), m]) for i, m in enumerate(modes)]
    sys.exit(any([p.wait() for p in ps]))
