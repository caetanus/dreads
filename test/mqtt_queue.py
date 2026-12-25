#!/usr/bin/env python3
"""BIN DIR PORT [MODE,...]. What a persistent MQTT session is owed (raw sockets, so that nothing is
acknowledged behind our back): QoS 1 and 2 messages not acknowledged go again, marked, in the
order they went, with their topic though they went under an alias; a PUBREL goes again; what was
published while the client was away comes after, all of it and in order, though it is more than
the send window, with its subscription identifier and what is left of its expiry. The same when
the server was stopped (SIGTERM) in between, 1 and 4 shards, or the raft leader was; and with
--mqtt-durable-queue yes when it was killed (SIGKILL).
PORT + 20 for each mode (+10 MQTT), raft PORT+160..162, PORT+180..182 (+10 MQTT, +100 raft)."""
import os, shutil, signal, socket, struct, subprocess, sys, time
from concurrent.futures import ThreadPoolExecutor
BIN, BASE, PORT = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), int(sys.argv[3])
N = 5000  # (the window is 1024)


def vi(n):
    o = b""
    while True:
        x, n = n & 127, n >> 7
        o += bytes([x | 128 if n else x])
        if not n:
            return o


def st(s):
    return struct.pack(">H", len(s)) + s


class C:
    def __init__(s, p, cid, clean=False, exp=1000, alias=0, window=0):
        for _ in range(150):
            try:
                s.s, s.buf = socket.create_connection(("127.0.0.1", p + 10), 5), b""
                pr = b"\x11" + struct.pack(">I", exp) + (b"\x22" + struct.pack(">H", alias) if alias else b"") + (b"\x21" + struct.pack(">H", window) if window else b"")
                s.send(0x10, st(b"MQTT") + bytes([5, 2 if clean else 0, 0, 0]) + vi(len(pr)) + pr + st(cid))
                h, x = s.rd(12)
                s.present, s.rels = bool(x[0]), []
                if h != 0x20:
                    raise SystemExit("before the CONNACK: %x" % h)
                return
            except (OSError, EOFError):
                time.sleep(.1)
        raise SystemExit("no MQTT")

    def send(s, h, b):
        s.s.sendall(bytes([h]) + vi(len(b)) + b)

    def rd(s, t=5):
        s.s.settimeout(t)
        while True:
            n = m = 0
            for i in range(1, min(len(s.buf), 5)):
                n |= (s.buf[i] & 127) << m
                m += 7
                if s.buf[i] < 128:
                    if len(s.buf) > i + n:
                        h, x, s.buf = s.buf[0], s.buf[i + 1:i + 1 + n], s.buf[i + 1 + n:]
                        return h, x
                    break
            x = s.s.recv(1 << 20)
            if not x:
                raise EOFError
            s.buf += x

    def sub(s, f, q, sid=0):
        pr = b"\x0b" + vi(sid) if sid else b""
        s.send(0x82, struct.pack(">H", 1) + vi(len(pr)) + pr + st(f) + bytes([q]))
        s.rd()
        return s

    def pub(s, t, vs, q=1, pr=b""):
        for k in range(0, len(vs), 500):
            part = vs[k:k + 500]
            b = [st(t) + struct.pack(">H", i + 1) + vi(len(pr)) + pr + v for i, v in enumerate(part)]
            s.s.sendall(b"".join(bytes([0x30 | q << 1]) + vi(len(x)) + x for x in b))
            for i in range(len(part)):
                s.rd()
                if q == 2:
                    s.send(0x62, struct.pack(">H", i + 1))
                    s.rd()

    def get(s, n=1 << 30, ack=False, t=.5):
        """[(topic, payload, packet id, sent again?, properties)]"""
        r = []
        try:
            while len(r) < n:
                h, x = s.rd(t)
                if h >> 4 == 6:
                    s.rels.append(struct.unpack(">H", x[:2])[0])
                if h >> 4 != 3:
                    continue
                k = 2 + struct.unpack(">H", x[:2])[0]
                top, pid = x[2:k], 0
                if h & 6:
                    pid = struct.unpack(">H", x[k:k + 2])[0]
                    k += 2
                r.append((top, x[k + 1 + x[k]:], pid, bool(h & 8), x[k + 1:k + 1 + x[k]]))
                if ack:
                    s.send(0x40, struct.pack(">H", pid))
        except (TimeoutError, OSError, EOFError):
            pass
        return r

    def cut(s):
        s.s.close()
        time.sleep(.2)


def run(p, stop, bad):
    """`stop` gives the server's port again after what is to happen in between."""
    def want(name, got, exp):
        if got != exp:
            bad.append("%s: got %s, want %s" % (name, str(got)[:300], str(exp)[:200]))

    nums = lambda a, b: [b"%d" % i for i in range(a, b)]
    a = C(p, b"pub", True, 0)
    c = C(p, b"order", alias=10).sub(b"o/#", 1)
    a.pub(b"o/x", nums(0, 60))
    first = c.get(60)
    want("under an alias", (len(first), sum(m[0] == b"" for m in first)), (60, 59))
    for m in first[:10] + first[20:30]:
        c.send(0x40, struct.pack(">H", m[2]))
    c.cut()
    a.pub(b"o/x", nums(60, 60 + N))
    d = C(p, b"half").sub(b"h/#", 2)
    a.pub(b"h/x", nums(0, 6), 2)
    six = d.get(6)
    for m in six[1:4]:
        d.send(0x50, struct.pack(">H", m[2]))
    time.sleep(.2)
    d.cut()
    e = C(p, b"props").sub(b"p/#", 1, sid=77)
    e.cut()
    a.pub(b"p/x", [b"long"], 1, b"\x02" + struct.pack(">I", 500) + b"\x26" + st(b"k") + st(b"v"))
    a.pub(b"p/x", [b"brief"], 1, b"\x02" + struct.pack(">I", 1))
    a.pub(b"p/x", [b"last"])
    f = C(p, b"small", window=5).sub(b"s/#", 1)
    a.pub(b"s/x", nums(0, 40))  # 5 on their way, 35 wait
    want("window of 5", len(f.get(6)), 5)
    p = stop()

    time.sleep(1.2)
    c = C(p, b"order", alias=10)
    again = c.get(40 + N, ack=True, t=3)
    left = [b"%d" % i for i in list(range(10, 20)) + list(range(30, 60 + N))]
    want("order", [m[1] for m in again] == left or [m[1] for m in again][:60], True)
    want("marked and with a topic", {(m[3], m[0]) for m in again[:40]}, {(True, b"o/x")})
    want("the same ids", [m[2] for m in again[:40]], [m[2] for m in first[10:20] + first[30:]])
    want("those that waited", {(m[3], m[0], m[2] > 0) for m in again[40:]}, {(False, b"o/x", True)})
    c.cut()
    c = C(p, b"order")
    want("all acknowledged", c.get(), [])
    c.cut()
    a = C(p, b"pub", True, 0)
    for i in range(40):  # back at once, through any shard: always the session as it is now
        c.s.close()
        time.sleep(.03)
        a.pub(b"o/x", [b"again %d" % i])
        c = C(p, b"order")
        r = c.get(1, ack=True, t=3) + c.get(1, t=.02)
        if [m[:2] for m in r] != [(b"o/x", b"again %d" % i)]:
            want("return %d" % i, r, "one message")
            break
    c.cut()
    d = C(p, b"half")
    r = d.get()
    want("QoS 2 not received", [(m[1], m[2], m[3]) for m in r], [(m[1], m[2], True) for m in six if m not in six[1:4]])
    want("PUBREL", d.rels, [m[2] for m in six[1:4]])
    d.cut()
    e = C(p, b"props")
    r = e.get(ack=True)
    want("expired", [m[1] for m in r], [b"long", b"last"])
    sids, exps = [b"\x0b\x4d" in m[4] for m in r], [struct.unpack(">I", m[4][m[4].index(b"\2") + 1:][:4])[0] for m in r[:1] if b"\2" in m[4]]
    want("subscription identifiers", sids, [True, True])
    want("what is left", 440 <= exps[0] <= 499 if exps else None, True)
    want("the publisher's properties", b"\x26" + st(b"k") + st(b"v") in r[0][4] if r else None, True)
    e.cut()
    f = C(p, b"small", window=5)
    got = f.get(5)
    want("still a window of 5", len(got + f.get(1)), 5)
    [f.send(0x40, struct.pack(">H", m[2])) for m in got]
    want("the rest", [m[1] for m in got + f.get(35, ack=True)], nums(0, 40))
    f.cut()


def server(p, d, *more):
    os.makedirs(d, exist_ok=True)
    return subprocess.Popen([BIN, "--port", str(p), "--dir", d, "--appendonly", "yes", "--mqtt-port", str(p + 10), *more], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def one(mode, p):
    n, stops, kills = mode[0], mode.endswith("stop"), mode.endswith("kill")
    more = ["--shards", n] + (["--mqtt-durable-queue", "yes"] if kills else [])
    d, bad = os.path.join(BASE, "mqq" + mode), []
    shutil.rmtree(d, True)
    s = [server(p, d, *more)]

    def stop():
        if stops or kills:
            time.sleep(.5 if kills else 0)  # (it is written some times a second)
            t = time.time()
            s[0].send_signal(signal.SIGKILL if kills else signal.SIGTERM)
            s[0].wait(20)
            if time.time() - t > 3:
                bad.append("stopping took %.1f s" % (time.time() - t))
            s[0] = server(p, d, *more)
        return p
    try:
        run(p, stop, bad)
    finally:
        s[0].kill()
        s[0].wait()
    return bad


def raft(mode, _):
    kills = mode.endswith("kill")
    ports, bad, ps = [PORT + (180 if kills else 160) + i for i in range(3)], [], {}
    shutil.rmtree(os.path.join(BASE, "mqq" + mode), True)

    def leader():
        for _ in range(100):
            for q in ports:
                if ps[q].poll() is None:
                    try:
                        with socket.create_connection(("127.0.0.1", q + 10), 1) as x:
                            x.sendall(b"\x10\x0d\0\4MQTT\4\2\0\0\0\1w")
                            x.settimeout(3)
                            if x.recv(4):  # (only the leader serves)
                                return q
                    except OSError:
                        pass
            time.sleep(.1)
        raise SystemExit("no leader")

    try:
        for i, q in enumerate(ports):
            ps[q] = server(q, os.path.join(BASE, "mqq" + mode, str(i)), "--raft-node-id", str(i + 1), "--raft-port", str(q + 100),
                           "--raft-peers", ",".join("%d@127.0.0.1:%d" % (j + 1, x + 100) for j, x in enumerate(ports) if j != i), *(["--mqtt-durable-queue", "yes"] if kills else []))
        a = leader()

        def stop():
            time.sleep(.5 if kills else 0)
            ps[a].send_signal(signal.SIGKILL if kills else signal.SIGTERM)
            ps[a].wait(20)
            return leader()

        run(a, stop, bad)
    finally:
        [(x.kill(), x.wait()) for x in ps.values()]
    return bad


def go(x):
    try:
        return x[1], (raft if x[1][:4] == "raft" else one)(x[1], PORT + 20 * x[0])
    except (Exception, SystemExit) as e:
        return x[1], ["%s: %s" % (type(e).__name__, e)]


MODES = sys.argv[4].split(",") if len(sys.argv) > 4 else ["1", "4", "1stop", "4stop", "1kill", "4kill", "raft", "raftkill"]
with ThreadPoolExecutor(8) as ex:
    rc = 0
    for mode, bad in ex.map(go, enumerate(MODES)):
        print("ok  " if not bad else "FAIL", mode, *bad[:9], sep="\n       " if bad else " ")
        rc |= bool(bad)
sys.exit(rc)
