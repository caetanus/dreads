#!/usr/bin/env python3
"""BIN DIR PORT (+1 the dashboard). With 1 and 4 shards, and 4 threads, the dashboard counts every key and
command, reads and writes the keys clients see, and what it wrote is there after a restart;
a raft follower refuses its writes; PUBSUB TAP polled by several clients amid publishes on
every shard shows the messages and does not crash the server."""
import base64, json, os, shutil, socket, subprocess, sys, threading, time, urllib.request
exec(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "raft_common.py")).read().split("def state(")[0])


def enc(*a):
    a = [x if isinstance(x, bytes) else str(x).encode() for x in a]
    return b"*%d\r\n" % len(a) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in a)


def con(p):
    return socket.create_connection(("127.0.0.1", p), 5)


def panel(p, *a):
    return urllib.request.urlopen(urllib.request.Request("http://127.0.0.1:%d/api/exec" % (p + 1), enc(*a)), timeout=5).read()


def metrics(p, sec):
    s = con(p + 1)
    s.sendall(b"GET /ws HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: "
              + base64.b64encode(b"0" * 16) + b"\r\nSec-WebSocket-Version: 13\r\n\r\n")
    end, b = time.time() + sec, b""
    while time.time() < end:
        b += s.recv(65536)
    return json.JSONDecoder().raw_decode(b[b.rfind(b'{"t"'):].decode("latin1"))[0]


def start(p, shards, d, *x):
    os.makedirs(d, exist_ok=True)
    how = ["--threads", shards[1:]] if shards[0] == "T" else ["--shards", shards]
    return subprocess.Popen([BIN, "--port", str(p), *how, "--dir", d, "--dashboard", "yes", "--dashboard-write", "yes",
                             "--dashboard-interval", "100", *x], stdout=open(d + "/log", "a"), stderr=subprocess.STDOUT)


def run(shards, p):
    d, bad = os.path.join(BASE, "dsh-%d" % p), []

    def want(what, got, exp):
        if got != exp:
            bad.append("%s: %r, not %r" % (what, got, exp))
    shutil.rmtree(d, ignore_errors=True)
    srv = start(p, shards, d, "--appendonly", "yes")
    f = None
    try:
        time.sleep(1)
        cs = [C(p) for _ in range(8)]  # on several threads
        for i in range(400):
            cs[i % 8]("SET", "k%d" % i, i)
            cs[i % 8]("RPUSH", "l%d" % (i % 10), i)
        s = con(p)
        s.sendall(enc("SUBSCRIBE", "c")); s.recv(100)
        for i in range(50):
            cs[i % 8]("PUBLISH", "c", "x")
        m = metrics(p, .8)
        want("keys", (m["keys"], m["db"][0]), (410, 410))
        want("commands", (m["str"], m["list"], m["pub"], m["channels"]), (400, 400, 50, 1))
        if m["cmds"] < 850 or m["clients"] < 9:
            bad.append("commands and clients: %d, %d" % (m["cmds"], m["clients"]))
        want("GET", [panel(p, "GET", "k%d" % i) for i in range(20)], [enc(i)[4:] for i in range(20)])
        want("SET", {panel(p, "SET", "p%d" % i, i) for i in range(20)}, {b"+OK\r\n"})
        want("SET, seen by a client", [cs[0]("GET", "p%d" % i) for i in range(20)], [b"%d" % i for i in range(20)])
        want("DBSIZE", panel(p, "DBSIZE"), b":430\r\n")
        want("BLPOP of nothing", panel(p, "BLPOP", "nothing", "0"), b"*-1\r\n")
        want("LLEN, TYPE", (panel(p, "LLEN", "l3"), panel(p, "TYPE", "l3")), (b":40\r\n", b"+list\r\n"))
        want("EVAL", panel(p, "EVAL", "return redis.call('GET',KEYS[1])", "1", "k7"),
             b"-ERR this command is not supported with threads > 1\r\n" if shards[0] == "T" else b"$1\r\n7\r\n")
        want("PUBSUB", panel(p, "PUBSUB", "NUMSUB", "c"), b"*2\r\n$1\r\nc\r\n:1\r\n")
        s.close()
        # the tap, with nobody subscribed
        time.sleep(.2)
        panel(p, "PUBSUB", "TAP")
        for i in range(8):
            cs[i]("PUBLISH", "tap", "m%d" % i)
        time.sleep(.2)
        want("tap", panel(p, "PUBSUB", "TAP").count(b"tap"), 8)
        end = time.time() + 4

        def pub(i):
            try:
                c, b = con(p), b"".join(enc("PUBLISH", "ch%d" % i, "x" * (20 + j)) for j in range(200))
                while time.time() < end:
                    c.sendall(b)
                    n = 0
                    while n < 800:
                        n += len(c.recv(65536))
            except OSError:
                pass
        t = [threading.Thread(target=pub, args=(i,)) for i in range(8)]
        [x.start() for x in t]
        while time.time() < end and srv.poll() is None:
            for c in cs:
                try:
                    c("PUBSUB", "TAP")
                except Exception:
                    pass
            time.sleep(.02)
        [x.join(5) for x in t]
        if srv.poll() is not None:
            bad.append("the server died with PUBSUB TAP: %d" % srv.returncode)
        else:
            srv.terminate()
            srv.wait()
        srv = start(p, shards, d, "--appendonly", "yes")
        time.sleep(1)
        want("after a restart", [panel(p, "GET", "p%d" % i) for i in range(20)], [enc(i)[4:] for i in range(20)])
        if shards[0] == "T":  # (no raft)
            return finish(shards, bad)
        # a follower with nobody to follow
        f = start(p + 5, shards, d + "f", "--raft-node-id", "1", "--raft-port", str(p + 105), "--raft-peers", "2@127.0.0.1:%d" % (p + 106))
        time.sleep(1)
        got = panel(p + 5, "SET", "a", "1")
        if not got.startswith(b"-READONLY"):
            bad.append("SET on a follower: %r" % got)
    finally:
        for x in (srv, f):
            if x:
                x.kill()
                x.wait()
        shutil.rmtree(d, ignore_errors=True)
        shutil.rmtree(d + "f", ignore_errors=True)
    return finish(shards, bad)


def finish(shards, bad):
    for b in bad:
        print("  FAIL %s shards: %s" % (shards, b[:250]))
    print("%s %s shards" % ("FAIL" if bad else "ok  ", shards), flush=True)
    return not bad


if len(sys.argv) > 4:
    sys.exit(not run(sys.argv[4], PORT))
r = [subprocess.Popen([sys.executable, __file__, BIN, BASE, str(PORT + 20 * i), n]) for i, n in enumerate(("1", "4", "T4"))]
sys.exit(any([x.wait() for x in r]))
