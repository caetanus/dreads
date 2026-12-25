#!/usr/bin/env python3
"""BIN DIR PORT [MODE,...]. What MQTT promises to keep is there after a kill -9 or a stop (1 and
4 shards, with a rewrite of the log) and on the next raft leader: retained messages as they were
last (value, QoS, properties, what is left of their expiry; not the deleted ones), and the
sessions of clients that were connected or away, with their subscriptions, so that what is
published before a client returns is delivered when it does. Ended sessions are not there, and a
client that returns through another shard keeps its session after its old connection has ended.
PORT + 20 for each mode (+10 MQTT), raft PORT+120..122 and PORT+243..245 (+10 MQTT, +100 raft)."""
import os, shutil, subprocess, sys, threading, time
from concurrent.futures import ThreadPoolExecutor
try:
    import paho.mqtt.client as mq
    from paho.mqtt.enums import CallbackAPIVersion
    from paho.mqtt.packettypes import PacketTypes
    from paho.mqtt.properties import Properties
    from paho.mqtt.subscribeoptions import SubscribeOptions
except ImportError as e:
    print("ok   skipped:", e)
    sys.exit(0)
BIN, BASE, PORT = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), int(sys.argv[3])


class Client:
    def __init__(self, p, cid, keep=0, v5=True, tries=100, will=None):
        """keep: the session's interval in s, 0 = a clean session."""
        self.got, self.up, self.acks, self.lock = [], threading.Event(), set(), threading.Condition()
        self.c = c = mq.Client(CallbackAPIVersion.VERSION2, client_id=cid, protocol=mq.MQTTv5 if v5 else mq.MQTTv311, **({} if v5 else {"clean_session": not keep}))
        c.on_connect = lambda c, u, f, r, pr: (setattr(self, "present", f.session_present), self.up.set())
        c.on_message = lambda c, u, m: self.got.append(m)
        c.on_subscribe = c.on_unsubscribe = lambda c, u, mid, *a: self.ack(mid)
        if will:
            c.will_set(will[0], will[1], 1, True)
        more = {}
        if v5:
            more = {"clean_start": not keep, "properties": Properties(PacketTypes.CONNECT)}
            more["properties"].SessionExpiryInterval = keep
        for _ in range(tries):
            try:
                c.connect("127.0.0.1", p + 10, 60, **more)
                c.loop_start()
                if self.up.wait(12 if tries > 1 else 1):
                    return
                c.loop_stop()
            except OSError:
                pass
            time.sleep(.1)
        raise SystemExit("no MQTT")

    def ack(self, mid):
        with self.lock:
            self.acks.add(mid)
            self.lock.notify_all()

    def wait(self, r):
        with self.lock:
            assert self.lock.wait_for(lambda: r[1] in self.acks, 10), "no ack"
        return self

    def sub(self, *a, **k):
        return self.wait(self.c.subscribe(*a, **k))

    def unsub(self, t):
        return self.wait(self.c.unsubscribe(t))

    def pub(self, t, v, qos=1, retain=True, **pr):
        q = None
        if pr:
            q = Properties(PacketTypes.PUBLISH)
            for k, x in pr.items():
                setattr(q, k, x)
        self.c.publish(t, v, qos, retain, **({"properties": q} if q else {})).wait_for_publish(10)
        return self

    def bye(self):
        self.c.disconnect()
        self.c.loop_stop()

    def cut(self):
        self.c._sock_close() if hasattr(self.c, "_sock_close") else self.c.socket().close()
        self.c.loop_stop()


def make(p):
    a = Client(p, "maker")
    for i in range(30):
        a.pub("r/%d" % i, b"old").pub("r/%d" % i, b"v%d" % i, i % 3)
    a.pub("r/deleted", b"x").pub("r/deleted", b"").pub("r/again", b"x").pub("r/again", b"").pub("r/again", b"back")
    a.pub("r/props", b"p", 2, ContentType="text/x", UserProperty=[("k", "v")]).pub("r/expires", b"e", MessageExpiryInterval=1000).pub("r/expired", b"e", MessageExpiryInterval=2)
    a.pub("r/bin", bytes(range(256)) * 40)
    w = Client(p, "willing", will=("r/will", b"w"))
    w.cut()
    cs = [Client(p, "f%d" % i) for i in range(5)]  # one topic from every shard at once
    ts = [threading.Thread(target=lambda c=c, i=i: [c.pub("r/race", b"%d.%d" % (i, k)) for k in range(40)]) for i, c in enumerate(cs)]
    [t.start() for t in ts], [t.join() for t in ts], [c.bye() for c in cs]
    # sessions: one that is connected when the server dies, others that are away
    keep = [Client(p, "here", 1000).sub("s/here", 1)]
    Client(p, "away", 1000).sub([("s/a/+", 1), ("s/b", 0), ("s/no", 1)]).unsub("s/no").sub("s/b", 1).bye()
    Client(p, "three", 1000, v5=False).sub("s/3", 1).bye()
    Client(p, "opts", 1000).sub([("s/o", SubscribeOptions(qos=1, retainAsPublished=True))]).sub("$share/g/s/shared", 1).bye()
    Client(p, "ended", 1000).sub("s/e", 1).bye(), Client(p, "ended").bye()
    Client(p, "short", 1).sub("s/s", 1).bye()
    Client(p, "roams", 1000).sub("s/roams", 1).bye()
    for i in range(12):  # through some other shard, sooner or later; some with the old one still connected
        r = Client(p, "roams", 1000)
        if not r.present:
            raise SystemExit("roams: its session was not there on return %d" % i)
        if i % 3 == 0:
            Client(p, "roams", 1000).bye()
            r.c.loop_stop()
        else:
            r.bye() if i % 3 == 1 else r.cut()
        time.sleep(.05)
    time.sleep(1.5)  # the old connections have ended by now
    return keep, retained(p)


def retained(p):
    c = Client(p, "reads").sub("r/#", 2)
    time.sleep(.4)
    r = {m.topic: (m.payload, m.qos, str(getattr(m.properties, "ContentType", "")) + str(getattr(m.properties, "UserProperty", ""))) for m in c.got}
    left = [m.properties.MessageExpiryInterval for m in c.got if m.topic == "r/expires"]
    c.bye()
    return r, left


def check(p, was, bad, when):
    def want(name, got, exp):
        if got != exp:
            bad.append("%s, %s: got %s, want %s" % (when, name, got, exp))

    now, left = retained(p)
    want("retained", sorted(now), sorted(t for t in was[0] if t != "r/expired"))
    want("retained values", [t for t in now if now[t] != was[0].get(t)], [])
    if not (left and 900 < left[0] <= was[1][0] <= 1000):
        bad.append("%s: expiry was %s, is %s" % (when, was[1], left))
    a = Client(p, "sender")
    for t in ("s/here", "s/a/1", "s/a/2", "s/b", "s/no", "s/3", "s/o", "s/shared", "s/e", "s/s", "s/roams"):
        a.pub(t, t.encode(), 1, False)
    time.sleep(.2)
    for cid, keep, exp in (("here", 1000, ["s/here"]), ("away", 1000, ["s/a/1", "s/a/2", "s/b"]), ("three", 1000, ["s/3"]), ("opts", 1000, ["s/o", "s/shared"]),
                           ("ended", 1000, None), ("short", 1, None), ("roams", 1000, ["s/roams"])):
        c = Client(p, cid, keep, v5=cid != "three")
        time.sleep(.3)
        want("session of " + cid, (c.present, sorted(m.topic for m in c.got if m.qos == 1)), (exp is not None, exp or []))
        if exp:  # and it is subscribed, not only given what waited
            c.got.clear()
            a.pub(exp[0], b"live", 1, False)
            time.sleep(.15)
            want("live to " + cid, [m.payload for m in c.got], [b"live"])
        c.c.disconnect() if exp else c.c.disconnect(properties=ends()), c.c.loop_stop()
    a.bye()


def ends():
    q = Properties(PacketTypes.DISCONNECT)
    q.SessionExpiryInterval = 0
    return q


def server(p, d, *more):
    os.makedirs(d, exist_ok=True)
    return subprocess.Popen([BIN, "--port", str(p), "--dir", d, "--appendonly", "yes", "--mqtt-port", str(p + 10), *more], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def one(mode, p):
    d, bad = os.path.join(BASE, "mqtt" + mode), []
    shutil.rmtree(d, True)
    s = server(p, d, "--shards", mode)
    try:
        keep, was = make(p)
        for when in ("killed", "killed after a rewrite", "stopped"):
            if "rewrite" in when:
                subprocess.run([sys.executable, "-c", "import socket,sys;s=socket.create_connection(('127.0.0.1',%d));s.sendall(b'BGREWRITEAOF\\r\\n');s.recv(99)" % p])
            time.sleep(1.3)
            [k.c.loop_stop() for k in keep]
            s.terminate() if when == "stopped" else s.kill()
            s.wait()
            time.sleep(.8)  # ("short" and "r/expired" have had their time)
            s = server(p, d, "--shards", mode)
            check(p, was, bad, when)
            keep = [Client(p, "here", 1000)]
    finally:
        s.kill()
        s.wait()
    return bad


def raft(mode, p):
    ports, bad, ps = [PORT + 120 + i for i in range(3)] if mode == "raft" else [PORT + 243 + i for i in range(3)], [], {}

    def start(i):
        q = ports[i]
        ps[q] = server(q, os.path.join(BASE, "m" + mode, str(i)), "--shards", "4" if mode == "raft4" else "1", "--raft-node-id", str(i + 1), "--raft-port", str(q + 100),
                       "--raft-peers", ",".join("%d@127.0.0.1:%d" % (j + 1, x + 100) for j, x in enumerate(ports) if j != i))

    def leader():
        for _ in range(100):
            for q in ports:
                if ps[q].poll() is None:
                    try:
                        Client(q, "who", tries=1).bye()
                        return q  # (only the leader serves)
                    except (Exception, SystemExit):
                        pass
            time.sleep(.1)
        raise SystemExit("no leader")

    shutil.rmtree(os.path.join(BASE, "m" + mode), True)
    try:
        [start(i) for i in range(3)]
        a = leader()
        keep, was = make(a)
        [k.c.loop_stop() for k in keep]
        ps[a].kill(), ps[a].wait()
        check(leader(), was, bad, "leader killed")
    finally:
        [(x.kill(), x.wait()) for x in ps.values()]
    return bad


def go(x):
    i, mode = x
    try:
        return mode, (raft if mode.startswith("raft") else one)(mode, PORT + 20 * i)
    except (Exception, SystemExit) as e:
        return mode, ["%s: %s" % (type(e).__name__, e)]


MODES = sys.argv[4].split(",") if len(sys.argv) > 4 else ["1", "4", "raft", "raft4"]
with ThreadPoolExecutor(8) as ex:
    rc = 0
    for mode, bad in ex.map(go, enumerate(MODES)):
        print("ok  " if not bad else "FAIL", mode, *bad[:8], sep="\n       " if bad else " ")
        rc |= bool(bad)
sys.stdout.flush()
os._exit(rc)
