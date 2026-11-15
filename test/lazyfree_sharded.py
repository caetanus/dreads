#!/usr/bin/env python3
# Regression: lazyfree-lazy-server-del under --shards > 1.
#
# One __gshared LazyFree used to serve every shard: shards 1..N pushed into an
# SPSC ring as extra producers, and shard 0 deallocated THEIR blocks into ITS
# KeyspaceAllocator -> AllocatorList ownership assert, server dead within a few
# hundred UNLINKs. Fixed by a per-shard (TLS) LazyFree drained on its own shard.
#
#   ./bin/dreads --port 7396 --shards 4 --lazyfree-lazy-server-del yes &
#   test/lazyfree_sharded.py 7396
#
# Big lists — and big vector sets (HNSW link blocks are a pointer chase too) —
# (>= LAZYFREE_MIN_ELEMS) on keys spread over every shard, UNLINKed from 8
# concurrent connections. Passes iff the server survives and used_memory returns
# to its starting level (give or take table capacity). No dependencies (raw RESP).
import socket, sys, threading, time

PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 7396
THREADS, ROUNDS, ELEMS = 8, 200, 1000


def conn():
    s = socket.create_connection(("127.0.0.1", PORT))
    s.settimeout(20)
    return s


def enc(*args):
    out = [b"*%d\r\n" % len(args)]
    for a in args:
        a = a if isinstance(a, bytes) else str(a).encode()
        out.append(b"$%d\r\n%s\r\n" % (len(a), a))
    return b"".join(out)


def read_line(s, buf):
    while b"\r\n" not in buf[0]:
        d = s.recv(65536)
        if not d:
            raise ConnectionError("server closed")
        buf[0] += d
    i = buf[0].index(b"\r\n")
    line, buf[0] = buf[0][:i], buf[0][i + 2:]
    return line


_info = []


def used_memory():
    # one connection for every reading: under --shards INFO's used_memory is
    # the serving shard's allocator, and each shard has its own baseline
    if not _info:
        _info.append(conn())
    s = _info[0]
    s.sendall(enc("INFO", "memory"))
    buf = [b""]
    n = int(read_line(s, buf)[1:])
    while len(buf[0]) < n + 2:
        buf[0] += s.recv(65536)
    for line in buf[0][:n].decode().splitlines():
        if line.startswith("used_memory:"):
            return int(line.split(":")[1])
    raise RuntimeError("no used_memory")


errors = []


def worker(t):
    try:
        s = conn()
        buf = [b""]
        vals = [b"x" * 40] * ELEMS
        for i in range(ROUNDS):
            k = "lz:%d:%d" % (t, i % 7)
            s.sendall(enc("RPUSH", k, *vals) + enc("UNLINK", k))
            read_line(s, buf)
            read_line(s, buf)
        # vector sets: 600 elements (> the 512 offload gate), pipelined
        for i in range(ROUNDS // 20):
            k = "lzv:%d:%d" % (t, i % 3)
            out = b"".join(enc("VADD", k, "VALUES", 4, (j % 7) + 1, j % 5, t + 1, i + 1,
                               "e%d" % j) for j in range(600))
            s.sendall(out + enc("UNLINK", k))
            for _ in range(601):
                r = read_line(s, buf)
                if r.startswith(b"-"):
                    raise RuntimeError(r.decode())
        s.close()
    except Exception as e:  # noqa: BLE001 — any failure is the finding
        errors.append(repr(e))


def burst():
    th = [threading.Thread(target=worker, args=(t,)) for t in range(THREADS)]
    for x in th:
        x.start()
    for x in th:
        x.join()
    time.sleep(1.5)  # > the 200 ms per-shard reclaim tick


m0 = m1 = None
try:
    burst()  # warm-up: fixes the per-shard baseline
    m0 = used_memory()
    burst()
    m1 = used_memory()
except Exception as e:  # noqa: BLE001 — a dead server lands here
    errors.append("server: %r" % e)
# (the keyspace tables keep the capacity of a burst's peak of live keys — a
# few 104-byte slots more or less from one burst to the next; a lost teardown
# would be megabytes: 1000 elements x 40 bytes x 200 rounds per thread)
ok = not errors and m0 is not None and m1 is not None and m1 - m0 <= 65536
print("lazyfree sharded: %s  (used_memory %s -> %s, errors=%d %s)"
      % ("PASS" if ok else "FAIL", m0, m1, len(errors), errors[:2]))
sys.exit(0 if ok else 1)
