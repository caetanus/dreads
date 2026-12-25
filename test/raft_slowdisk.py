#!/usr/bin/env python3
"""The leader's disk stops answering: for a moment nobody notices, for long another leads.

    python3 test/raft_slowdisk.py BIN SCRATCH [PORT] [SHARDS,...]

3 nodes under writes; the fdatasync of one waits as long as a file exists (LD_PRELOAD).
2.5 s: the leader and its term stay, and what the followers have on disk is committed.
For good: another takes over, takes writes, and all end up the same. No write answered
with OK is lost. Uses PORT..PORT+2 and +100 for each shard count, 10 ports apart.
"""
import os, sys, threading
exec(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "raft_common.py")).read().split("def state(")[0])
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 21040
SHIM = """#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdlib.h>
#include <unistd.h>
int fdatasync(int fd) {
    static int (*real)(int);
    const char *f = getenv("STUCK_FILE");
    while (f && access(f, F_OK) == 0) usleep(5000);
    if (!real) real = (int (*)(int)) dlsym(RTLD_NEXT, "fdatasync");
    return real(fd);
}
"""


def run(shards, base):
    ports, ps, bad = [base, base + 1, base + 2], [], []
    stuck = [os.path.join(BASE, "rdisk-%d.stuck" % p) for p in ports]
    for i, p in enumerate(ports):
        d = os.path.join(BASE, "rdisk-%d" % p)
        shutil.rmtree(d, ignore_errors=True)
        os.makedirs(d)
        if os.path.exists(stuck[i]):
            os.unlink(stuck[i])
        peers = ",".join("%d@127.0.0.1:%d" % (j + 1, q + 100) for j, q in enumerate(ports) if j != i)
        ps.append(subprocess.Popen([BIN, "--port", str(p), "--shards", shards, "--dir", d, "--raft-node-id", str(i + 1), "--raft-port", str(p + 100),
                                    "--raft-peers", peers], stdout=open(d + "/log", "w"), stderr=subprocess.STDOUT,
                                   env=dict(os.environ, LD_PRELOAD=os.path.join(BASE, "stuck.so"), STUCK_FILE=stuck[i])))
    acked, stop = [0] * 8, [False]
    slow = [0.0]

    def writes(n, port):
        c = C(port)
        c.s.settimeout(40)
        try:
            while not stop[0]:
                t = time.time()
                r = c("SET", "k%d" % n, acked[n] + 1)
                slow[0] = max(slow[0], time.time() - t)
                if r != b"+OK":
                    return
                acked[n] += 1
        except (OSError, EOFError) as e:
            bad.append("client: %r" % e)

    def check(what):
        for _ in range(100):
            got = [[int(x or 0) for x in C(p).many(*[("GET", "k%d" % n) for n in range(8)])] for p in ports]
            if got[0] == got[1] == got[2]:
                break
            time.sleep(.1)
        if not got[0] == got[1] == got[2] or any(g < a for g, a in zip(got[0], acked)):
            bad.append("%s: acked %r, nodes have %r" % (what, acked, got))
        return got[0]

    try:
        lead = leader(ports)
        i = ports.index(lead)
        ts = [threading.Thread(target=writes, args=(n, lead)) for n in range(8)]
        [t.start() for t in ts], time.sleep(.5)
        open(stuck[i], "w").close()
        who, end = set(), time.time() + 2.5
        while time.time() < end:
            who |= {p for p in ports if C(p)("RAFT", "STATUS")[1] == b"leader"}
            time.sleep(.05)
        os.unlink(stuck[i])
        said = time.time() - end
        if said > .5:
            bad.append("a short stop: a node took %.1f s to answer" % said)
        time.sleep(.7)
        n0 = sum(acked)
        time.sleep(.3)
        who |= {p for p in ports if C(p)("RAFT", "STATUS")[1] == b"leader"}
        if who != {lead} or sum(acked) == n0:
            bad.append("a short stop: leaders %r, was %d; %d writes after it" % (who, lead, sum(acked) - n0))
        stop[0] = True
        [t.join() for t in ts]
        check("a short stop")

        stop[0] = False
        ts = [threading.Thread(target=writes, args=(n, lead)) for n in range(8)]
        [t.start() for t in ts], time.sleep(.3)
        open(stuck[i], "w").close()
        t0, others = time.time(), [p for p in ports if p != lead]
        new = None
        while new is None and time.time() - t0 < 15:
            for p in others:
                if C(p)("RAFT", "STATUS")[1] == b"leader":
                    new = p
            time.sleep(.05)
        took = time.time() - t0
        if new is None:
            bad.append("stuck for good: nobody took over")
        elif C(new)("SET", "after", 1) != b"+OK":
            bad.append("the new leader takes no writes")
        os.unlink(stuck[i])
        stop[0] = True
        [t.join(40) for t in ts]
        if any(t.is_alive() for t in ts):
            bad.append("a client was never answered")
        check("stuck for good")
        if [p.poll() for p in ps] != [None] * 3:
            bad.append("a node died")
    except (Exception, SystemExit) as e:
        bad.append(repr(e))
        took = 0
    finally:
        stop[0] = True
        [p.kill() for p in ps], [p.wait() for p in ps]
        [os.unlink(f) for f in stuck if os.path.exists(f)]
    for b in bad[:5]:
        print("  FAIL %s shards: %s" % (shards, b[:400]))
    print("%s %s shard(s), %d writes, slowest %.1f s; another leads after %.1f s" % ("FAIL" if bad else "ok  ", shards, sum(acked), slow[0], took), flush=True)
    return not bad


if __name__ == "__main__":
    counts = sys.argv[4].split(",") if len(sys.argv) > 4 else ["1", "4"]
    if len(counts) == 1:
        sys.exit(not run(counts[0], PORT))
    os.makedirs(BASE, exist_ok=True)
    open(os.path.join(BASE, "stuck.c"), "w").write(SHIM)
    if subprocess.call(["cc", "-shared", "-fPIC", "-o", os.path.join(BASE, "stuck.so"), os.path.join(BASE, "stuck.c")]):
        sys.exit("no C compiler")
    qs = [subprocess.Popen([sys.executable, __file__, BIN, BASE, str(PORT + 10 * i), s]) for i, s in enumerate(counts)]
    sys.exit(any([q.wait() for q in qs]))
