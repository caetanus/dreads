#!/usr/bin/env python3
"""BIN DIR PORT [MODE,...]. `amqp-durable-unacked yes`: what a consumer got and did not ack is
back in its queue, in order and marked redelivered, after a kill -9 (1 and 4 shards, with and
without a rewrite of the log meanwhile) and, in raft, when the leader is killed; what it acked,
rejected or what went with its queue is not; and once all is settled nothing of it stays.
"off" is the option off: those are lost, or this test would not tell.
PORT + 20 for each mode (+10 AMQP), raft PORT+80..82 (+100 raft, +10 AMQP)."""
import logging, os, shutil, socket, subprocess, sys, time
from concurrent.futures import ThreadPoolExecutor
try:
    import pika
except ImportError as e:
    print("ok   skipped:", e)
    sys.exit(0)
logging.disable(logging.CRITICAL)
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../conformance/amqp10-interop"))
from a10client import A10, described, frame, perf_list, u32
BIN, BASE, PORT = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), int(sys.argv[3])
N, DB = 300, 5  # (a database RESP can look into)
QS = {"plain": {}, "a{}b}c": {}, "{tag}x": {}, "prio": {"x-max-priority": 3}, "dlx": {"x-dead-letter-exchange": "", "x-dead-letter-routing-key": "dead"}}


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
    time.sleep(.2)
    r = s.recv(1 << 20).decode("latin1")
    s.close()
    return r


def declare(ch):
    ch.queue_declare("dead", durable=True)
    for q, a in QS.items():
        ch.queue_declare(q, durable=True, arguments=a)


def fill(ch):
    ch.confirm_delivery()
    for q in QS:
        for i in range(N):
            ch.basic_publish("", q, b"%d" % i, pika.BasicProperties(priority=i % 3 if q == "prio" else None))


def hold(p):
    """Per queue: what is still owed to a consumer."""
    keep, owed = [], {}
    again = owed.setdefault('again', {})
    for q in QS:
        ch, got = chan(p), []
        ch.basic_qos(prefetch_count=90)
        ch.basic_consume(q, lambda c, m, h, b, got=got: got.append((m.delivery_tag, int(b))))
        end = time.time() + 5
        while len(got) < 90 and time.time() < end:
            ch.connection.process_data_events(.02)
        own = got[:90]
        for t, b in own[10:40:3]:
            ch.basic_ack(t)
        ch.basic_ack(own[4][0], multiple=True)
        ch.basic_nack(own[50][0], requeue=False)
        ch.basic_nack(own[51][0], requeue=True)
        ch.connection.process_data_events(.05)
        gone = {b for _, b in own[10:40:3]} | {b for _, b in own[:5]} | {own[50][1]}
        again[q] = {own[51][1]}  # (it was out once more, after others)
        g = chan(p)
        m, h, b = g.basic_get(q)
        again[q].add(int(b))  # (another connection's: nothing says which of the two gives back first)
        keep += [ch, g]
        owed[q] = (set(range(N)) - gone, {b for _, b in own} - gone | {int(b)})
    return keep, owed


def hold10(p, ch):
    """The same over AMQP 1.0: of 10 delivered 0..4 are accepted, 8 is rejected, 5 is released."""
    ch.queue_declare("ten", durable=True)
    [ch.basic_publish("", "ten", b"%d" % i) for i in range(40)]
    a = A10(port=p + 10)
    a.attach_receiver("ten", 10)
    ids = []
    for _ in range(10):
        a.recv_message()
        ids.append(a.last_did)
    for first, last, state in ((0, 4, 0x24), (8, 8, 0x25), (5, 5, 0x26)):
        a.s.sendall(frame(0, 0, perf_list(0x15, [b"\x41", u32(ids[first]), u32(ids[last]), b"\x41", described(state, b"\x45")])))
    time.sleep(.2)
    return a


def rest(p, q):
    ch, out = chan(p), []
    while True:
        m, h, b = ch.basic_get(q)
        if m is None:
            ch.connection.close()
            return out
        out.append((int(b), m.redelivered))
        ch.basic_ack(m.delivery_tag)


def check(p, owed, bad, what):
    declare(chan(p))
    again = owed.pop("again")
    for q, (want, held) in owed.items():
        r = rest(p, q)
        ids = [b for b, _ in r]
        order = sorted(ids, key=lambda b: (-(b % 3), b) if q == "prio" else b)
        if len(ids) != len(set(ids)) or set(ids) != want:
            bad.append("%s %s: %d messages of %d, %d missing, %d not owed" % (what, q, len(ids), len(want), len(want - set(ids)), len(set(ids) - want)))
        elif [b for b in ids if b not in again[q]] != [b for b in order if b not in again[q]]:
            bad.append("%s %s: out of order: %s" % (what, q, ids[:40]))
        elif not held <= {b for b, rd in r if rd}:
            bad.append("%s %s: not marked redelivered: %s" % (what, q, sorted(held - {b for b, rd in r if rd})[:9]))
    if len(rest(p, "dead")) != 1:
        bad.append(what + ": the rejected one is not in the dead letters once")


def one(mode, p):
    d, bad = os.path.join(BASE, "unack-" + mode), []
    shutil.rmtree(d, ignore_errors=True), os.makedirs(d)
    opt = "no" if mode == "off" else "yes"
    go = lambda: subprocess.Popen([BIN, "--port", str(p), "--shards", "4" if mode == "4" else "1", "--dir", d, "--appendonly", "yes", "--amqp-port", str(p + 10),
                                   "--amqp-db", str(DB), "--amqp-durable-unacked", opt], stdout=open(d + ".log", "a"), stderr=subprocess.STDOUT)
    srv = go()
    try:
        for turn in ("killed", "killed after a rewrite"):
            ch = chan(p)
            declare(ch), fill(ch)
            ch.queue_declare("gone", arguments={"x-max-priority": 3})
            [ch.basic_publish("", "gone", b"1", pika.BasicProperties(priority=i % 3)) for i in range(9)]
            ch.basic_get("gone"), ch.queue_delete("gone")
            keep, owed = hold(p)
            ten = hold10(p, ch)
            if turn != "killed":
                resp(p, ["BGREWRITEAOF"]), time.sleep(.6)
            time.sleep(1.2)
            srv.kill(), srv.wait()
            srv = go()
            check(p, owed, bad, turn)
            chan(p).queue_declare("ten", durable=True)
            left = [b for b, _ in rest(p, "ten")]  # (5 was back before: the others go in front of it)
            if mode != "off" and left != [6, 7, 9, 5] + list(range(10, 40)):
                bad.append("%s, AMQP 1.0: %s" % (turn, left))
            if mode == "off":
                lost = [b for b in bad if "missing" in b]
                return print("ok   off (%d queues lose what was not acked, as told)" % len(lost)) or True if lost else print("FAIL off: nothing is lost, so this tells nothing")
            if "amq." in resp(p, ["SELECT", DB], ["KEYS", "*"]).replace("amq.topology", ""):
                bad.append("%s: something stays: %r" % (turn, resp(p, ["SELECT", DB], ["KEYS", "*"])[:200]))
        # no crash: what a dropped connection held goes back once, though it is kept too
        ch = chan(p)
        declare(ch), fill(ch)
        keep, owed = hold(p)
        [k.connection._impl._transport._sock.shutdown(socket.SHUT_RDWR) for k in keep]
        time.sleep(.5)
        check(p, owed, bad, "dropped")
        if "unacked" in resp(p, ["SELECT", DB], ["KEYS", "*"]):
            bad.append("dropped: something stays")
    finally:
        srv.kill(), srv.wait(), shutil.rmtree(d, ignore_errors=True)
    [print("FAIL %s: %s" % (mode, b)) for b in bad[:8]]
    return not bad and (print("ok  ", mode) or True)


def raft(mode, p):
    ports, bad, ps = [p, p + 1, p + 2], [], {}
    for i, q in enumerate(ports):
        d = os.path.join(BASE, "unack-%s-%d" % (mode, i))
        shutil.rmtree(d, ignore_errors=True), os.makedirs(d)
        ps[q] = subprocess.Popen([BIN, "--port", str(q), "--shards", mode[4:] or "1", "--dir", d, "--amqp-port", str(q + 10), "--amqp-db", str(DB), "--amqp-durable-unacked", "yes",
                                  "--raft-node-id", str(i + 1), "--raft-port", str(q + 100), "--raft-peers", ",".join("%d@127.0.0.1:%d" % (j + 1, x + 100) for j, x in enumerate(ports) if j != i)],
                                 stdout=open(d + ".log", "a"), stderr=subprocess.STDOUT)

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
    try:
        a = leader()
        ch = chan(a)
        declare(ch), fill(ch)
        keep, owed = hold(a)
        time.sleep(.3)
        ps[a].kill(), ps[a].wait()
        check(leader(), owed, bad, "leader killed")
    finally:
        [x.kill() or x.wait() for x in ps.values()]
        [shutil.rmtree(os.path.join(BASE, "unack-%s-%d" % (mode, i)), ignore_errors=True) for i in range(3)]
    [print("FAIL %s: %s" % (mode, b)) for b in bad[:8]]
    return not bad and (print("ok  ", mode) or True)


want = sys.argv[4].split(",") if len(sys.argv) > 4 else ["1", "4", "off", "raft", "raft4"]


def go(x):
    try:
        return (raft if x.startswith("raft") else one)(x, PORT + {"1": 0, "4": 20, "off": 40, "raft": 60, "raft4": 80}[x])
    except (Exception, SystemExit) as e:
        print("FAIL %s: %r" % (x, e))


with ThreadPoolExecutor() as ex:
    sys.exit(not all(list(ex.map(go, want))))
