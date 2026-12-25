#!/usr/bin/env python3
"""A slow disk does not keep the nodes from electing a leader.

    python3 test/raft_election.py BIN SCRATCH [PORT] [SHARDS,...]

3 nodes whose every fsync and fdatasync takes 0.3 s (LD_PRELOAD). The leader is killed and
comes back, a few times: another leads soon, and a node syncs its vote about once for each
term (it was three times, and the elections timed out waiting for each other). A failed
sync of the vote stops the node: it may not vote twice. Uses PORT..PORT+2 and +100 for each
shard count, 10 ports apart.
"""
import os, sys
exec(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "raft_common.py")).read().split("def state(")[0])
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 21900
ROUNDS, DELAY, LIMIT = 4, "300000", 15.0
SHIM = """#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <unistd.h>
static int slow(const char *name, int fd) {
    char p[64], f[512];
    const char *bad = getenv("BAD_FILE");
    snprintf(p, sizeof p, "/proc/self/fd/%d", fd);
    ssize_t n = readlink(p, f, sizeof f - 1);
    f[n > 0 ? n : 0] = 0;
    if (bad && access(bad, F_OK) == 0 && strstr(f, "raftmeta")) { errno = EIO; return -1; }
    if (strstr(f, "raftmeta")) {
        FILE *c = fopen(getenv("COUNT_FILE"), "a");
        fputc('.', c), fclose(c);
    }
    usleep(atoi(getenv("SYNC_US")));
    return ((int (*)(int)) dlsym(RTLD_NEXT, name))(fd);
}
int fsync(int fd) { return slow("fsync", fd); }
int fdatasync(int fd) { return slow("fdatasync", fd); }
"""


def term(p):
    return int.from_bytes(open(os.path.join(BASE, "relec-%d" % p, "dreads.aof.raft.raftmeta"), "rb").read(8), "little")


def run(shards, base):
    ports, ps, bad, took, terms, syncs, last = [base, base + 1, base + 2], [], [], [], [], 0, 0
    flag = os.path.join(BASE, "relec-%d.bad" % base)
    os.path.exists(flag) and os.unlink(flag)

    def up(i):
        p = ports[i]
        d = os.path.join(BASE, "relec-%d" % p)
        peers = ",".join("%d@127.0.0.1:%d" % (j + 1, q + 100) for j, q in enumerate(ports) if j != i)
        return subprocess.Popen([BIN, "--port", str(p), "--shards", shards, "--dir", d, "--raft-node-id", str(i + 1), "--raft-port", str(p + 100),
                                 "--raft-peers", peers], stdout=open(d + "/log", "a"), stderr=subprocess.STDOUT,
                                env=dict(os.environ, LD_PRELOAD=os.path.join(BASE, "slowsync.so"), SYNC_US=DELAY, BAD_FILE=flag, COUNT_FILE=os.path.join(d, "syncs")))

    for i, p in enumerate(ports):
        d = os.path.join(BASE, "relec-%d" % p)
        shutil.rmtree(d, ignore_errors=True)
        os.makedirs(d)
        ps.append(up(i))
    try:
        lead = leader(ports, 40)
        for turn in range(ROUNDS):
            before, i, t = term(lead), ports.index(lead), time.time()
            ps[i].kill(), ps[i].wait()
            lead = leader([p for p in ports if p != ports[i]], 40)
            took.append(time.time() - t), terms.append(term(lead) - before)
            if C(lead)("SET", "k", turn) != b"+OK":
                bad.append("turn %d: the new leader takes no writes" % turn)
            ps[i] = up(i)
            time.sleep(1.2)
        if max(took) > LIMIT:
            bad.append("a new leader took up to %.1f s" % max(took))
        syncs, last = sum(os.path.getsize(os.path.join(BASE, "relec-%d" % p, "syncs")) for p in ports), term(lead)
        if syncs > 1.5 * 3 * last:
            bad.append("%d syncs of the vote in %d terms" % (syncs, last))
        # the vote cannot be written: a node that goes on could vote for two in one term
        open(flag, "w").close()
        i = ports.index(leader(ports, 40))
        ps[i].kill(), ps[i].wait()
        end = time.time() + 10
        while time.time() < end and all(p.poll() is None for j, p in enumerate(ps) if j != i):
            time.sleep(.05)
        if all(p.poll() is None for j, p in enumerate(ps) if j != i):
            bad.append("votes that cannot be written are given all the same")
    except (Exception, SystemExit) as e:
        bad.append(repr(e))
    finally:
        [p.kill() for p in ps], [p.wait() for p in ps]
    for b in bad:
        print("  FAIL %s shards: %s" % (shards, b))
    print("%s %s shard(s), new leader after %s s, terms %s, %s syncs of the vote in %s terms" % ("FAIL" if bad else "ok  ", shards, " ".join("%.1f" % t for t in took), terms, syncs, last))
    return not bad


if __name__ == "__main__":
    os.makedirs(BASE, exist_ok=True)
    src, so = os.path.join(BASE, "slowsync.c"), os.path.join(BASE, "slowsync.so")
    open(src, "w").write(SHIM)
    subprocess.run(["cc", "-shared", "-fPIC", "-o", so, src, "-ldl"], check=True)
    want = sys.argv[4].split(",") if len(sys.argv) > 4 else ["1", "4"]
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor() as ex:
        sys.exit(not all(list(ex.map(lambda x: run(x[1], PORT + 10 * x[0]), enumerate(want)))))
