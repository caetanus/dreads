#!/usr/bin/env python3
"""BIN DIR PORT [MODE,...]. Durable AMQP queues, exchanges and the bindings between them, with
their arguments, are there after a kill -9 (1 and 4 shards, with a rewrite of the log, twice in
a row) and on the next raft leader, before any client is served and on every shard; what was
deleted, unbound, exclusive or not durable is not, and clients that declare at the same time
from different shards leave no more than what the server itself knows.
PORT + 20 for each mode (+10 AMQP), raft PORT+120..122 and PORT+243..245 (+10 AMQP, +100 raft)."""
import logging, os, shutil, socket, subprocess, sys, threading, time
from concurrent.futures import ThreadPoolExecutor
try:
    import pika
except ImportError as e:
    print("ok   skipped:", e)
    sys.exit(0)
logging.disable(logging.CRITICAL)
BIN, BASE, PORT = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), int(sys.argv[3])


def chan(p, tries=100):
    for _ in range(tries):
        try:
            return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", p + 10, socket_timeout=5)).channel()
        except Exception:
            time.sleep(.1)
    raise SystemExit("no AMQP")


def resp(p, *cmds):
    s = socket.create_connection(("127.0.0.1", p), 5)
    s.sendall(b"".join(b"*%d\r\n" % len(c) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in (str(a).encode() for a in c)) for c in cmds))
    time.sleep(.3)
    r = s.recv(1 << 20).decode("latin1")
    s.close()
    return r


def make(p):
    c = chan(p)
    for x, t, d, a in (("top", "topic", True, {}), ("hdr", "headers", True, {}), ("inner", "fanout", True, {}), ("dlx", "direct", True, {}),
                       ("alt", "fanout", True, {}), ("withalt", "direct", True, {"alternate-exchange": "alt"}), ("gone.x", "fanout", True, {}), ("temp.x", "fanout", False, {})):
        c.exchange_declare(x, t, durable=d, arguments=a)
    for q, a in (("one", {}), ("two", {}), ("h", {}), ("dead", {}), ("alts", {}), ("in", {}), ("gone", {}), ("unbound", {}), ("both", {}),
                 ("max", {"x-max-length": 2, "x-overflow": "reject-publish"}), ("ttl", {"x-message-ttl": 1, "x-dead-letter-exchange": "dlx", "x-dead-letter-routing-key": "k"}),
                 ("prio", {"x-max-priority": 3}), ("late", {})):
        c.queue_declare(q, durable=True, arguments=a)
    c.queue_declare("temp"), c.queue_declare("mine", durable=True, exclusive=True), c.queue_declare("again", durable=True)
    b = c.queue_bind
    b("one", "top", "a.*"), b("two", "top", "#.z"), b("one", "amq.topic", "w.#"), b("dead", "dlx", "k"), b("alts", "alt"), b("in", "inner"), b("temp", "top", "#")
    b("h", "hdr", "", {"x-match": "all", "k": "v", "n": 3}), b("h", "hdr", "", {"x-match": "any", "o": "1"}), b("one", "temp.x"), b("one", "gone.x")
    b("gone", "top", "g"), b("unbound", "top", "u"), b("both", "top", "x"), b("both", "top", "y")
    c.exchange_bind("inner", "top", "e.*"), c.exchange_bind("gone.x", "top", "#"), c.exchange_bind("alt", "top", "never"), c.exchange_unbind("alt", "top", "never")
    c.queue_unbind("unbound", "top", "u"), c.queue_unbind("both", "top", "y"), c.queue_delete("gone"), c.exchange_delete("gone.x")
    c.queue_delete("again"), c.queue_declare("again", durable=True, arguments={"x-max-length": 1}), c.queue_bind("again", "top", "again")
    # the same names from many connections, so from every shard, at once
    def fight(i):
        d = chan(p)
        conn = d.connection
        for k in range(30):
            q = "race%d" % (k % 5)
            try:
                d.queue_declare(q, durable=True), d.queue_bind(q, "top", q), d.queue_delete("race%d" % ((k + i) % 5))
            except pika.exceptions.ChannelClosedByBroker:  # (another one deleted it meanwhile)
                d = conn.channel()
    ts = [threading.Thread(target=fight, args=(i,)) for i in range(6)]
    [t.start() for t in ts], [t.join() for t in ts]
    return known(p), c


def there(p, what, name):
    c = chan(p)
    try:
        c.queue_declare(name, passive=True) if what == "q" else c.exchange_declare(name, passive=True)
        c.connection.close()
        return True
    except Exception:
        return False


def known(p):
    return [q for q in ("race%d" % i for i in range(5)) if there(p, "q", q)]


def routed(p, ex, key, headers=None, prio=None):
    """Who gets it, asked on a connection (so a shard) of its own."""
    c = chan(p)
    c.confirm_delivery()
    try:
        c.basic_publish(ex, key, b"m", pika.BasicProperties(headers=headers, priority=prio), mandatory=True)
    except pika.exceptions.UnroutableError:
        return []
    except pika.exceptions.NackError:
        return ["nack"]
    except Exception as e:
        return [str(e)[:40]]
    time.sleep(.15)
    got = [q for q in ("one", "two", "h", "dead", "alts", "in", "unbound", "both", "max", "prio", "again") if c.basic_get(q, True)[0]]
    c.connection.close()
    return got


def check(p, races, bad, when):
    def want(name, got, exp):
        if got != exp:
            bad.append("%s, %s: got %s, want %s" % (when, name, got, exp))

    chan(p).connection.close()  # (served from now on, and so all is known)
    want("gone", [q for q in ("gone", "temp", "mine") if there(p, "q", q)] + [x for x in ("gone.x", "temp.x") if there(p, "x", x)], [])
    want("raced", known(p), races)
    for ex, key, h, exp in (("top", "a.b", None, ["one"]), ("top", "a.z", None, ["one", "two"]), ("top", "e.q", None, ["in"]), ("top", "u", None, []),
                            ("top", "g", None, []), ("top", "x", None, ["both"]), ("top", "y", None, []), ("top", "never", None, []), ("top", "again", None, ["again"]),
                            ("amq.topic", "w.1", None, ["one"]), ("withalt", "none", None, ["alts"]), ("hdr", "", {"k": "v", "n": 3}, ["h"]), ("hdr", "", {"k": "v"}, []),
                            ("hdr", "", {"o": "1"}, ["h"]), ("", "ttl", None, ["dead"]), ("", "late", None, [])):
        want("%s %s %s" % (ex, key, h), routed(p, ex, key, h), exp)
    c = chan(p)
    c.confirm_delivery()
    for i in range(4):
        try:
            c.basic_publish("", "max", b"%d" % i)
        except pika.exceptions.NackError:
            pass
        c.basic_publish("", "prio", b"%d" % i, pika.BasicProperties(priority=i))
    want("max-length", c.queue_declare("max", passive=True).method.message_count, 2)
    want("priorities", [c.basic_get("prio", True)[2] for _ in range(4)], [b"3", b"2", b"1", b"0"])
    c.queue_purge("max")
    # and it is the same queue to who declares it again, not to who declares another
    c.queue_declare("max", durable=True, arguments={"x-max-length": 2, "x-overflow": "reject-publish"})
    try:
        c.queue_declare("one", durable=False)
        bad.append(when + ": declared again as not durable")
    except pika.exceptions.ChannelClosedByBroker:
        pass


def server(p, d, *more):
    os.makedirs(d, exist_ok=True)
    return subprocess.Popen([BIN, "--port", str(p), "--dir", d, "--appendonly", "yes", "--amqp-port", str(p + 10), "--amqp-db", "5", *more], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def one(mode, p):
    d, bad = os.path.join(BASE, "topo" + mode), []
    shutil.rmtree(d, True)
    s = server(p, d, "--shards", mode)
    try:
        races, keep = make(p)
        for when in ("killed", "killed again", "killed after a rewrite", "stopped"):
            if "rewrite" in when:
                resp(p, ("BGREWRITEAOF",))
            time.sleep(1.3)
            size = lambda: sum(os.path.getsize(os.path.join(d, f)) for f in os.listdir(d))
            s.terminate() if when == "stopped" else s.kill()
            s.wait()
            s = server(p, d, "--shards", mode)
            check(p, races, bad, when)
        c = chan(p)  # declaring again what is there writes nothing
        time.sleep(1.2)
        n = size()
        for _ in range(50):
            c.queue_declare("ttl", durable=True, arguments={"x-message-ttl": 1, "x-dead-letter-exchange": "dlx", "x-dead-letter-routing-key": "k"})
            c.exchange_declare("top", "topic", durable=True), c.queue_bind("one", "top", "a.*")
        time.sleep(1.2)
        if size() != n:
            bad.append("declaring again wrote %d bytes" % (size() - n))
        for q in ["one", "two", "h", "dead", "alts", "in", "unbound", "both", "max", "ttl", "prio", "late", "again"] + races:
            c.queue_delete(q)
        for x in ("top", "hdr", "inner", "dlx", "alt", "withalt"):
            c.exchange_delete(x)
        left = resp(p, ("SELECT", 5), ("HGETALL", "amq.topology"))
        if left != "+OK\r\n*0\r\n":
            bad.append("all deleted, but there is %r" % left[:300])
    finally:
        s.kill()
        s.wait()
    return bad


def raft(mode, p):
    ports, bad, ps = [PORT + 80 + i for i in range(3)] if mode == "raft" else [PORT + 180 + 3 + i for i in range(3)], [], {}

    def start(i):
        q = ports[i]
        ps[q] = server(q, os.path.join(BASE, mode, str(i)), "--shards", "4" if mode == "raft4" else "1", "--raft-node-id", str(i + 1), "--raft-port", str(q + 100),
                       "--raft-peers", ",".join("%d@127.0.0.1:%d" % (j + 1, x + 100) for j, x in enumerate(ports) if j != i))

    def leader():
        for _ in range(100):
            for q in ports:
                if ps[q].poll() is None:
                    try:
                        chan(q, 1).connection.close()
                        return q  # (only the leader serves)
                    except (Exception, SystemExit):
                        pass
            time.sleep(.1)
        raise SystemExit("no leader")

    shutil.rmtree(os.path.join(BASE, mode), True)
    try:
        [start(i) for i in range(3)]
        a = leader()
        races, keep = make(a)
        ps[a].kill(), ps[a].wait()
        b = leader()
        check(b, races, bad, "leader killed")
        c = chan(b)
        c.queue_delete("two"), c.queue_declare("new", durable=True)
        start(ports.index(a))  # it comes back, and leads again: what it knew is old
        time.sleep(2)
        for _ in range(6):
            l = leader()
            if l == a:
                break
            ps[l].kill(), ps[l].wait()
            leader()
            start(ports.index(l))
            time.sleep(1.5)
        else:
            print("     (%s: the first leader never led again)" % mode)
        l = leader()
        if [there(l, "q", "two"), there(l, "q", "new")] != [False, True]:
            bad.append("the next leader knows old things")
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
        print("ok  " if not bad else "FAIL", mode, *bad[:6])
        rc |= bool(bad)
sys.exit(rc)
