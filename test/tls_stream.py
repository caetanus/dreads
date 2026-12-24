#!/usr/bin/env python3
"""TLS bytes come out whole and in order, and sessions leave nothing behind.

    python3 test/tls_stream.py BIN SCRATCH [PORT]

TLS 1.2 and 1.3: pipelines with replies of 1 byte to 3 MB, big SETs, a slow
reader, pub/sub pushes between replies; garbage, clients that leave in the
handshake or in the middle of a reply; then memory after thousands of sessions.
"""
import os, random, shutil, socket, ssl, subprocess, sys, threading, time

BIN, BASE = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 17970
bad = []


def ctx(v=None):
    c = ssl._create_unverified_context()
    if v:
        c.minimum_version = c.maximum_version = v
    return c


def conn(c=None, port=PORT + 1):
    return (c or ctx()).wrap_socket(socket.create_connection(("127.0.0.1", port)))


def read(c, n):
    b = bytearray()
    while len(b) < n:
        x = c.recv(min(1 << 18, n - len(b)))
        if not x:
            raise EOFError("closed after %d of %d" % (len(b), n))
        b += x
    return bytes(b)


def cmd(*a):
    a = [x if isinstance(x, bytes) else str(x).encode() for x in a]
    return b"*%d\r\n" % len(a) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in a)


def check(name, f):
    try:
        r = f()
        ok = r is None or r is True
    except Exception as e:
        ok, r = False, repr(e)
    print("ok  " if ok else "FAIL", name, "" if ok else r, flush=True)
    if not ok:
        bad.append(name)


def rss(p):
    return int([l for l in open("/proc/%d/status" % p.pid) if l.startswith("VmRSS")][0].split()[1]) // 1024


def pipeline(v):
    rnd, c = random.Random(7), conn(ctx(v))
    vals = [rnd.randbytes(n) for n in (1, 100, 16383, 16384, 16385, 70000, 1 << 20, 3 << 20)]
    for i, x in enumerate(vals):
        c.sendall(cmd("SET", "v%d" % i, x))
        assert read(c, 5) == b"+OK\r\n"
    for lap in range(6):
        ks = [rnd.randrange(len(vals)) for _ in range(20)]
        c.sendall(b"".join(cmd("GET", "v%d" % k) for k in ks))
        if lap == 3:
            time.sleep(.5)  # the server meets a full socket
        for k in ks:
            want = b"$%d\r\n%s\r\n" % (len(vals[k]), vals[k])
            assert read(c, len(want)) == want, "wrong bytes"


def pushes():
    c, w = conn(), conn()
    c.sendall(cmd("SUBSCRIBE", "ch"))
    head = read(c, len(b"*3\r\n$9\r\nsubscribe\r\n$2\r\nch\r\n:1\r\n"))
    n, body = 400, b"m" * 20000

    def pub():
        for _ in range(n):
            w.sendall(cmd("PUBLISH", "ch", body))
            read(w, 4)

    t = threading.Thread(target=pub)
    t.start()
    one = b"*3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$20000\r\n" + body + b"\r\n"
    for _ in range(n):
        assert read(c, len(one)) == one
    t.join()


def rude():
    for i in range(300):
        s = socket.create_connection(("127.0.0.1", PORT + 1))
        if i % 3 == 0:
            s.sendall(os.urandom(300))
        elif i % 3 == 1:
            s.sendall(b"\x16\x03\x01\x02\x00\x01\x00")  # part of a ClientHello
        s.close()
    for _ in range(60):
        c = conn()
        c.sendall(cmd("GET", "v7") * 5)
        c.recv(100)
        c.close()
    c = conn()
    c.sendall(b"PING\r\n")
    assert read(c, 7) == b"+PONG\r\n"


def leaks(p):
    x = ctx()

    def lap(n):
        for _ in range(n):
            c = conn(x)
            c.sendall(cmd("GET", "v5"))
            read(c, 70010)
            c.close()
        time.sleep(.3)
        return rss(p)

    a = lap(4000)  # (the rings between shards keep a buffer per slot: let them all fill)
    b = lap(1500)
    return b - a < 12 or "RSS %d -> %d MB over 1500 sessions" % (a, b)


def mqtt():
    c = conn(port=PORT + 3)
    c.sendall(b"\x10\x0d\x00\x04MQTT\x04\x02\x00\x3c\x00\x01a")
    assert read(c, 4) == b"\x20\x02\x00\x00"
    c.sendall(b"\x82\x06\x00\x01\x00\x01t\x00")
    assert read(c, 5)[:2] == b"\x90\x03"
    n = 100000
    rem = 3 + n
    pub = b"\x30" + bytes([rem & 127 | 128, rem >> 7 & 127 | 128, rem >> 14]) + b"\x00\x01t" + os.urandom(n)
    c.sendall(pub)
    assert read(c, len(pub)) == pub


for shards in ("1", "3"):
    d = os.path.join(BASE, "tlsstream")
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", d + "/k.pem", "-out", d + "/c.pem",
                    "-days", "2", "-subj", "/CN=localhost"], stderr=subprocess.DEVNULL, check=True)
    p = subprocess.Popen([BIN, "--port", str(PORT), "--shards", shards, "--tls-port", str(PORT + 1), "--mqtt-port", str(PORT + 2),
                          "--mqtt-tls-port", str(PORT + 3), "--tls-cert-file", d + "/c.pem", "--tls-key-file", d + "/k.pem",
                          "--dir", d], stdout=open(d + "/log", "w"), stderr=subprocess.STDOUT, cwd=d)
    try:
        for _ in range(300):
            try:
                conn(port=PORT + 3).close()
                break
            except OSError:
                time.sleep(.02)
        s = " (%s shards)" % shards
        check("pipeline, TLS 1.3" + s, lambda: pipeline(ssl.TLSVersion.TLSv1_3))
        check("pipeline, TLS 1.2" + s, lambda: pipeline(ssl.TLSVersion.TLSv1_2))
        check("pub/sub pushes" + s, pushes)
        check("MQTT over TLS" + s, mqtt)
        check("rude clients" + s, rude)
        check("memory" + s, lambda: leaks(p))
    finally:
        p.terminate()
        p.wait(10)
    if p.returncode:
        bad.append("exit code")
print("FAILS", len(bad), bad)
sys.exit(1 if bad else 0)
