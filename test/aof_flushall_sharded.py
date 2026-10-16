#!/usr/bin/env python3
# Regression: a FLUSHALL in the AOF history must replay correctly under sharding,
# including when the shard count changes between restarts (relayout).
#
# Two bugs this pins (both silent DATA LOSS on restart):
#   * same shard count: every shard file is loaded on the main thread; FLUSHALL
#     clears siblingDb() = the tShard's dbs, and tShard stayed 0, so replaying
#     shard i's FLUSHALL wiped what shard 0 had already loaded (9/40 keys lost
#     at --shards 4). Fixed by impersonating shard i during its load pass.
#   * relayout (N -> M): every old file is replayed into each new shard; old
#     file j's FLUSHALL erased keys from the OTHER old files too (29/40 lost at
#     4 -> 2). Fixed by flushing only keys whose OLD owner was j.
#
#   test/aof_flushall_sharded.py <dreads-binary> <scratch-dir> [port]
#
# Boots the binary itself for every (from, to) shard pair. No dependencies.
import os, shutil, socket, subprocess, sys, time

BIN, BASE = sys.argv[1], sys.argv[2]
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 7399
PAIRS = [(1, 1), (4, 4), (8, 8), (4, 2), (2, 4), (4, 1), (1, 4), (8, 3), (3, 8)]


def cmd(*args):
    s = socket.create_connection(("127.0.0.1", PORT))
    s.settimeout(10)
    out = [b"*%d\r\n" % len(args)]
    for a in args:
        a = str(a).encode()
        out.append(b"$%d\r\n%s\r\n" % (len(a), a))
    s.sendall(b"".join(out))
    r = s.recv(4096)
    s.close()
    return r


def boot(shards, d):
    p = subprocess.Popen([BIN, "--port=%d" % PORT, "--shards=%d" % shards,
                          "--appendonly=yes", "--dir=" + d],
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(50):
        try:
            if cmd("PING").startswith(b"+PONG"):
                return p
        except OSError:
            time.sleep(0.1)
    p.kill()
    raise RuntimeError("dreads did not start")


def kill(p):
    time.sleep(1.2)  # > everysec fsync
    p.kill()
    p.wait()


failed = 0
for a, b in PAIRS:
    d = os.path.join(BASE, "aofflush")
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    p = boot(a, d)
    for i in range(40):
        cmd("SET", "pre%d" % i, "x")
        cmd("HSET", "preh%d" % i, "f", "y" * 100)
    cmd("FLUSHALL")
    for i in range(40):
        cmd("SET", "k%d" % i, "v%d" % i)
        cmd("HSET", "h%d" % i, "f", "z" * 100)
    kill(p)
    p = boot(b, d)
    post = sum(cmd("EXISTS", "k%d" % i) == b":1\r\n" for i in range(40)) \
        + sum(cmd("EXISTS", "h%d" % i) == b":1\r\n" for i in range(40))
    pre = sum(cmd("EXISTS", "pre%d" % i) == b":1\r\n" for i in range(40)) \
        + sum(cmd("EXISTS", "preh%d" % i) == b":1\r\n" for i in range(40))
    p.kill()
    p.wait()
    ok = post == 80 and pre == 0
    failed += not ok
    print("  %s  shards %d -> %d: post-flush %d/80 kept, pre-flush %d/80 resurrected"
          % ("PASS" if ok else "FAIL", a, b, post, pre))
shutil.rmtree(os.path.join(BASE, "aofflush"), ignore_errors=True)
print("aof flushall sharded: %s" % ("PASS" if not failed else "%d FAILED" % failed))
sys.exit(1 if failed else 0)
