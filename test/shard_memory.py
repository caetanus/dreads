#!/usr/bin/env python3
"""Big values crossing shards arrive whole and do not stay behind in memory.

    python3 test/shard_memory.py BIN SCRATCH [PORT] [SHARDS]
(tN = --threads N)

Reads and writes of 1 MB, 100 KB and 5 KB values through every shard, more of
them than a ring between two shards has slots, checked byte by byte.
"""
import hashlib, os, shutil, socket, subprocess, sys, time

BIN, BASE = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 17740
SHARDS, LIMIT = sys.argv[4] if len(sys.argv) > 4 else "3", 200  # MB above the start


def cmd(*a):
    a = [x if isinstance(x, bytes) else str(x).encode() for x in a]
    return b"*%d\r\n" % len(a) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in a)


def read(c, n):
    b = bytearray(n)
    v, at = memoryview(b), 0
    while at < n:
        k = c.recv_into(v[at:])
        assert k, "closed"
        at += k
    return b


d = os.path.join(BASE, "shmem-%d" % PORT)
shutil.rmtree(d, ignore_errors=True)
os.makedirs(d)
srv = subprocess.Popen([BIN, "--port", str(PORT), "--threads" if SHARDS[0] == "t" else "--shards", SHARDS.lstrip("t"), "--dir", d], stdout=open(d + "/log", "w"), stderr=subprocess.STDOUT)
rss = lambda: int([l for l in open("/proc/%d/status" % srv.pid) if "VmRSS" in l][0].split()[1]) // 1024
bad = fat = 0
try:
    for _ in range(300):
        try:
            c = socket.create_connection(("127.0.0.1", PORT), 20)
            break
        except OSError:
            time.sleep(.02)
    time.sleep(.3)
    start = rss()
    for size, laps in ((1000000, 3000), (100000, 9000), (5000, 12000)):
        vals = [bytes([i]) + os.urandom(1 << 10) * (size // 1024) for i in range(4)]
        n = 0
        for lap in range(laps // 12):
            keys = [(lap + i) % 7 for i in range(4)]
            for k, v in zip(keys, vals):
                c.sendall(cmd("SET", "k%d" % k, v))
            assert read(c, 20) == b"+OK\r\n" * 4
            c.sendall(b"".join(cmd("GET", "k%d" % k) for k in keys * 2))
            for v in vals * 2:
                want = b"$%d\r\n%s\r\n" % (len(v), v)
                if read(c, len(want)) != want:
                    bad += 1
        for i, v in enumerate(vals):
            c.sendall(cmd("SET", "{%d}%d" % (size, i), v))
        assert read(c, 20) == b"+OK\r\n" * 4
        c.sendall(cmd("MGET", *["{%d}%d" % (size, i) for i in range(4)]))
        want = b"*4\r\n" + b"".join(b"$%d\r\n%s\r\n" % (len(v), v) for v in vals)
        bad += read(c, len(want)) != want
        up = rss() - start
        ok = not bad and up < LIMIT
        fat += up >= LIMIT
        print("%s %s shards, %7d bytes: wrong %d, memory +%d MB" % ("ok  " if ok else "FAIL", SHARDS, size, bad, up), flush=True)
finally:
    srv.terminate()
    srv.wait(10)
sys.exit(1 if bad or fat or srv.returncode else 0)
