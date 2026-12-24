#!/usr/bin/env python3
"""CLIENT REPLY OFF / SKIP silence exactly the right replies, wherever they come from.

    python3 test/reply_suppress.py BIN SCRATCH [PORT]

Random pipelines with SKIP, OFF and ON in the middle, small and big values, sent
in one or several pieces. What must come back is computed here; 1 and 4 shards,
4 threads, and a raft node alone (whose writes answer at the commit).
"""
import os, random, shutil, socket, subprocess, sys, time

BIN, BASE = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 17780
MODES = {"1 shard": ["--shards", "1"], "4 shards": ["--shards", "4"], "4 threads": ["--threads", "4"],
         "raft": ["--raft-node-id", "1", "--raft-peers", "1=127.0.0.1:%d" % (PORT + 100), "--raft-port", str(PORT + 100)]}


def enc(*a):
    a = [x if isinstance(x, bytes) else str(x).encode() for x in a]
    return b"*%d\r\n" % len(a) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in a)


bulk = lambda v: b"$-1\r\n" if v is None else b"$%d\r\n%s\r\n" % (len(v), v)


def pipeline(rnd, db):
    """-> (bytes to send, bytes expected)"""
    out, want, off, skip = [], [], False, False
    for _ in range(rnd.randrange(1, 60)):
        k = "k%d" % rnd.randrange(40)
        what = rnd.choice(("get", "get", "set", "strlen", "getset", "ping", "dbsize", "skip", "skip", "off", "on"))
        if what in ("skip", "off", "on"):
            out.append(enc("CLIENT", "REPLY", what))
            if what == "skip":
                skip = skip or not off
            else:
                off = what == "off"
                if what == "on":
                    skip = False
                    want.append(b"+OK\r\n")
            continue
        old = db.get(k)
        v = b"%d" % rnd.randrange(10**6) * rnd.choice((1, 1, 1, 30, 900, 30000))
        if what == "get":
            out.append(enc("GET", k)); r = bulk(old)
        elif what == "set":
            out.append(enc("SET", k, v)); r = b"+OK\r\n"; db[k] = v
        elif what == "getset":
            out.append(enc("GETSET", k, v)); r = bulk(old); db[k] = v
        elif what == "strlen":
            out.append(enc("STRLEN", k)); r = b":%d\r\n" % len(old or b"")
        elif what == "dbsize":
            out.append(enc("DBSIZE")); r = b":%d\r\n" % len(db)
        else:
            out.append(enc("PING")); r = b"+PONG\r\n"
        if not off and not skip:
            want.append(r)
        skip = False
    out.append(enc("CLIENT", "REPLY", "ON") + enc("ECHO", "end"))
    want.append(b"+OK\r\n" + bulk(b"end"))
    return b"".join(out), b"".join(want)


bad = 0
for name, args in MODES.items():
    d = os.path.join(BASE, "suppress-%d" % PORT)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    srv = subprocess.Popen([BIN, "--port", str(PORT), "--dir", d] + args, stdout=open(d + "/log", "w"), stderr=subprocess.STDOUT, cwd=d)
    n, err = 0, ""
    try:
        for _ in range(500):
            try:
                c = socket.create_connection(("127.0.0.1", PORT), 5)
                c.sendall(enc("SET", "probe", 1) + enc("DEL", "probe"))
                if c.recv(99).startswith(b"+OK"):
                    time.sleep(.1)
                    c.close()
                    break
            except OSError:
                pass
            time.sleep(.02)
        c, rnd, db, end = socket.create_connection(("127.0.0.1", PORT), 5), random.Random(7), {}, time.time() + 6
        while time.time() < end and not err:
            out, want = pipeline(rnd, db)
            for i in range(0, len(out), size := rnd.choice((1 << 30, 5000, 97 if len(out) < 9000 else 40000))):
                c.sendall(out[i:i + size])
            got = b""
            try:
                while len(got) < len(want):
                    x = c.recv(1 << 20)
                    if not x:
                        break
                    got += x
            except TimeoutError:
                pass
            n += 1
            if got != want:
                at = next((i for i, (a, b) in enumerate(zip(got, want)) if a != b), min(len(got), len(want)))
                err = "pipeline %d, byte %d: got %r, want %r" % (n, at, got[max(0, at - 9):at + 30], want[max(0, at - 9):at + 30])
    except (OSError, EOFError) as e:
        err = repr(e)
    finally:
        srv.terminate()
        srv.wait(20)
    bad += err != "" or n < 50
    print("%s %s: %d pipelines %s" % ("FAIL" if err or n < 50 else "ok  ", name, n, err), flush=True)
print("FAILS", bad)
sys.exit(1 if bad else 0)
