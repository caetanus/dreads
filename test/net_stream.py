#!/usr/bin/env python3
"""The byte stream survives any mix of sizes and speeds, on any event driver.

    python3 test/net_stream.py BIN SCRATCH [PORT] [SHARDS,...]
(tN = --threads N)

32 connections, each going back and forth between runs of tiny commands and runs
of big ones (the io_uring driver changes how it receives and sends at 16 KB),
cut at random places, read slowly now and then; ECHO, SET and GET of random
bytes, all checked. Then clients that half-close or vanish in the middle.
"""
import multiprocessing, os, random, shutil, socket, subprocess, sys, time

BIN, BASE = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 17730
SHARDS = (sys.argv[4] if len(sys.argv) > 4 else "1,3").split(",")
SECS, mp = 6, multiprocessing.get_context("fork")


def cmd(*a):
    a = [x if isinstance(x, bytes) else str(x).encode() for x in a]
    return b"*%d\r\n" % len(a) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in a)


def read(c, n):
    b = bytearray()
    while len(b) < n:
        x = c.recv(min(n - len(b), 1 << 20))
        if not x:
            raise EOFError("closed after %d of %d" % (len(b), n))
        b += x
    return b


def worker(w, q):
    rnd, n, moved = random.Random(w), 0, 0
    try:
        cs = [socket.create_connection(("127.0.0.1", PORT), 20) for _ in range(4)]
        blob, end = rnd.randbytes(1 << 20), time.time() + SECS
        while time.time() < end:
            for i, c in enumerate(cs):
                size = rnd.choice((8, 60, 1500, 5000, 16000, 17000, 70000, 400000))
                out, want = [], []
                for k in range(rnd.randrange(1, 200 if size < 100 else 12 if size < 20000 else 4)):
                    at = rnd.randrange(len(blob) - size)
                    v = blob[at:at + rnd.randrange(size)]
                    bulk = b"$%d\r\n%s\r\n" % (len(v), v)
                    if rnd.random() < .5:
                        out.append(cmd("ECHO", v)); want.append(bulk)
                    else:
                        out += [cmd("SET", "w%d:%d:%d" % (w, i, k), v), cmd("GET", "w%d:%d:%d" % (w, i, k))]
                        want += [b"+OK\r\n", bulk]
                out, want = b"".join(out), b"".join(want)
                if rnd.random() < .3:
                    cut = rnd.randrange(len(out))
                    c.sendall(out[:cut])
                    time.sleep(rnd.random() * .003)
                    out = out[cut:]
                c.sendall(out)
                if rnd.random() < .05:
                    time.sleep(.05)
                if read(c, len(want)) != want:
                    raise ValueError("wrong bytes, size %d" % size)
                n += 1
                moved += len(want)
        # everything sent before a half-close is answered
        for c in cs:
            c.sendall(cmd("ECHO", blob[:300000]) * 3)
            c.shutdown(socket.SHUT_WR)
            assert read(c, 3 * (300000 + 11)) == (b"$300000\r\n" + blob[:300000] + b"\r\n") * 3
            assert c.recv(1) == b"", "not closed"
        for _ in range(20):  # gone in the middle of a big command, or of a big reply
            c = socket.create_connection(("127.0.0.1", PORT), 20)
            m = cmd("ECHO", blob[:400000]) * 4
            c.sendall(m[:rnd.randrange(len(m))])
            c.settimeout(.02)  # (there may be no whole command to answer)
            try:
                c.recv(rnd.randrange(1, 9999))
            except TimeoutError:
                pass
            c.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, b"\1\0\0\0\0\0\0\0")
            c.close()
        q.put((n, moved, None))
    except Exception as e:
        q.put((n, moved, repr(e)))


bad = 0
for shards in SHARDS:
    d = os.path.join(BASE, "netstream-%d" % PORT)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    srv = subprocess.Popen([BIN, "--port", str(PORT), "--threads" if shards[0] == "t" else "--shards", shards.lstrip("t"), "--dir", d], stdout=open(d + "/log", "w"), stderr=subprocess.STDOUT)
    try:
        for _ in range(300):
            try:
                socket.create_connection(("127.0.0.1", PORT)).close()
                break
            except OSError:
                time.sleep(.02)
        q = mp.Queue()
        ps = [mp.Process(target=worker, args=(w, q)) for w in range(8)]
        [p.start() for p in ps]
        r = [q.get(timeout=90) for _ in ps]
        c = socket.create_connection(("127.0.0.1", PORT), 5)
        c.sendall(b"PING\r\n")
        alive = c.recv(9) == b"+PONG\r\n"
        errs = [x[2] for x in r if x[2]]
        ok = alive and not errs
        bad += not ok
        print("%s %s shard(s): %d batches, %d MB checked, errors %s" % ("ok  " if ok else "FAIL", shards, sum(x[0] for x in r), sum(x[1] for x in r) >> 20, errs[:3]), flush=True)
    finally:
        srv.terminate()
        srv.wait(15)
    bad += srv.returncode != 0
sys.exit(1 if bad else 0)
