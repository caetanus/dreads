#!/usr/bin/env python3
# Regression: raft snapshots must carry and restore the WHOLE keyspace.
#
# Three data-loss bugs this pins:
#   1. boot: a stored snapshot is "committed and applied state" to the raft node,
#      but nothing loaded it into the keyspace, so a node that had compacted came
#      back with only its post-compaction writes (50/650 keys, any shard count);
#   2. --shards > 1, producing: the snapshot dumped gDbs, which is not where a
#      sharded keyspace lives — the snapshot was EMPTY;
#   3. --shards > 1, installing: it was applied into gDbs, which a sharded server
#      never reads — a follower catching up by InstallSnapshot had 0/600 keys.
#
#   test/raft_snapshot.py <dreads-binary> <scratch-dir>
#
# For --shards 1 and 4: (a) compact, write more, restart the whole cluster;
# (b) wipe a follower, write, compact, bring it back (InstallSnapshot).
import os, shutil, socket, subprocess, sys, time

BIN, BASE = sys.argv[1], sys.argv[2]
PORTS = {1: 7621, 2: 7622, 3: 7623}
RPORTS = {1: 26621, 2: 26622, 3: 26623}  # 17603 is taken by Dropbox on this box


def cmd(port, *args):
    s = socket.create_connection(("127.0.0.1", port))
    s.settimeout(10)
    out = [b"*%d\r\n" % len(args)]
    for a in args:
        a = str(a).encode()
        out.append(b"$%d\r\n%s\r\n" % (len(a), a))
    s.sendall(b"".join(out))
    r = b""
    while not r.endswith(b"\r\n"):
        r += s.recv(4096)
    s.close()
    return r


class Cluster:
    def __init__(self, shards):
        self.shards = shards
        self.root = os.path.join(BASE, "raftsnap")
        shutil.rmtree(self.root, ignore_errors=True)
        self.procs = {}
        for n in (1, 2, 3):
            os.makedirs(self.dir(n))
            peers = ",".join("%d@127.0.0.1:%d" % (p, RPORTS[p]) for p in (1, 2, 3) if p != n)
            with open(self.conf(n), "w") as f:
                f.write("port %d\ndir %s\nraft-node-id %d\nraft-peers %s\nraft-port %d\nshards %d\n"
                        % (PORTS[n], self.dir(n), n, peers, RPORTS[n], shards))
        for n in (1, 2, 3):
            self.start(n)

    def dir(self, n):
        return os.path.join(self.root, "n%d" % n)

    def conf(self, n):
        return os.path.join(self.root, "n%d.conf" % n)

    def start(self, n):
        self.procs[n] = subprocess.Popen([BIN, self.conf(n)], stdout=subprocess.DEVNULL,
                                         stderr=subprocess.DEVNULL)

    def stop(self, n):
        self.procs[n].kill()
        self.procs[n].wait()

    def leader(self):
        deadline = time.time() + 20
        while time.time() < deadline:
            for n in (1, 2, 3):
                try:
                    # role field, not the word: a follower's reply names "leader" too
                    if b"role\r\n$6\r\nleader" in cmd(PORTS[n], "RAFT", "STATUS"):
                        return n
                except OSError:
                    pass
            time.sleep(0.3)
        raise RuntimeError("no leader")

    def present(self, n, upto):
        return sum(cmd(PORTS[n], "EXISTS", "k%d" % i) == b":1\r\n" for i in range(upto))

    def close(self):
        for p in self.procs.values():
            p.kill()
        for p in self.procs.values():
            p.wait() # free the ports before the next cluster binds them
        time.sleep(0.5)


def settle(c, upto):
    deadline = time.time() + 30
    while time.time() < deadline:
        try:
            if all(c.present(n, upto) == upto for n in (1, 2, 3)):
                return
        except OSError:
            pass
        time.sleep(0.5)


failed = 0
for shards in (1, 4):
    # (a) compact, write more, restart everything
    c = Cluster(shards)
    try:
        L = c.leader()
        for i in range(600):
            cmd(PORTS[L], "SET", "k%d" % i, "v")
        settle(c, 600)
        assert cmd(PORTS[L], "RAFT", "COMPACT") == b"+OK\r\n"
        for i in range(600, 650):
            cmd(PORTS[L], "SET", "k%d" % i, "v")
        settle(c, 650)
        for n in (1, 2, 3):
            c.stop(n)
        for n in (1, 2, 3):
            c.start(n)
        c.leader()
        settle(c, 650)
        got = [c.present(n, 650) for n in (1, 2, 3)]
        ok = got == [650, 650, 650]
        failed += not ok
        print("  %s  shards=%d restart after compaction: %s / 650" % ("PASS" if ok else "FAIL", shards, got))
    finally:
        c.close()
    # (b) a wiped follower catches up by InstallSnapshot
    c = Cluster(shards)
    try:
        L = c.leader()
        for i in range(300):
            cmd(PORTS[L], "SET", "k%d" % i, "v")
        victim = [n for n in (1, 2, 3) if n != L][0]
        c.stop(victim)
        shutil.rmtree(c.dir(victim))
        os.makedirs(c.dir(victim))
        for i in range(300, 600):
            cmd(PORTS[L], "SET", "k%d" % i, "v")
        assert cmd(PORTS[L], "RAFT", "COMPACT") == b"+OK\r\n"
        c.start(victim)
        settle(c, 600)
        got = [c.present(n, 600) for n in (1, 2, 3)]
        ok = got == [600, 600, 600]
        failed += not ok
        print("  %s  shards=%d wiped follower via InstallSnapshot: %s / 600"
              % ("PASS" if ok else "FAIL", shards, got))
    finally:
        c.close()
shutil.rmtree(os.path.join(BASE, "raftsnap"), ignore_errors=True)
print("raft snapshot: %s" % ("PASS" if not failed else "%d FAILED" % failed))
sys.exit(1 if failed else 0)
