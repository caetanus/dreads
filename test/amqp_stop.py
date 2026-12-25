#!/usr/bin/env python3
"""BIN DIR PORT (+10 AMQP; +20 apart for 1 and 4 shards). What was delivered and not acked
goes back to its queue, in order: when the consumer's connection drops, and when the server
is stopped with SIGTERM (with an auto-delete queue too), whatever the number of consumers."""
import os, shutil, signal, socket, subprocess, sys, time, logging
try:
    import pika
except ImportError as e:
    print("ok   skipped:", e)
    sys.exit(0)
logging.disable(logging.CRITICAL)
BIN, BASE, PORT = sys.argv[1], sys.argv[2], int(sys.argv[3])
N = 400


def chan(p):
    for _ in range(50):
        try:
            return pika.BlockingConnection(pika.ConnectionParameters("127.0.0.1", p + 10, socket_timeout=5)).channel()
        except Exception:
            time.sleep(.1)
    raise SystemExit("FAIL no AMQP")


def fill(p, q, **kw):
    ch = chan(p)
    ch.queue_declare(q, durable=True, **kw)
    ch.confirm_delivery()
    for i in range(N):
        ch.basic_publish("", q, b"%d" % i)
    ch.connection.close()


def hold(p, q, n):
    """take n without acking"""
    ch, got = chan(p), []
    ch.basic_qos(prefetch_count=n)
    ch.basic_consume(q, lambda c, m, h, b: got.append(int(b)))
    end = time.time() + 5
    while len(got) < n and time.time() < end:
        ch.connection.process_data_events(.05)
    return ch, got


def rest(p, q, **kw):
    ch, out = chan(p), []
    ch.queue_declare(q, durable=True, **kw)
    while True:
        m, h, b = ch.basic_get(q, auto_ack=True)
        if m is None:
            ch.connection.close()
            return out
        out.append(int(b))


def run(shards, p):
    d, bad = os.path.join(BASE, "ast-%d" % p), []
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    go = lambda: subprocess.Popen([BIN, "--port", str(p), "--shards", shards, "--dir", d, "--appendonly", "yes", "--amqp-port", str(p + 10)],
                                  stdout=open(d + "/log", "a"), stderr=subprocess.STDOUT)
    srv = go()
    try:
        fill(p, "drop")
        ch, got = hold(p, "drop", 100)
        ch.connection._impl._transport._sock.shutdown(socket.SHUT_RDWR)
        time.sleep(.5)
        r = rest(p, "drop")
        if len(got) != 100 or r != list(range(N)):
            bad.append("connection dropped: %d of %d there, in order: %s" % (len(set(r)), N, r == sorted(r)))
        qs = {"one": 1, "many": 5, "auto": 1}
        keep = []
        for q, n in qs.items():
            fill(p, q, auto_delete=q == "auto")
            keep += [hold(p, q, 60) for _ in range(n)]
        t = time.time()
        srv.send_signal(signal.SIGTERM)
        rc = srv.wait(20)
        took = time.time() - t
        if rc or took > 3:
            bad.append("the stop: code %d, %.1f s" % (rc, took))
        srv = go()
        for q, n in qs.items():
            r = rest(p, q, auto_delete=q == "auto")
            if sorted(r) != list(range(N)) or n == 1 and r != sorted(r):
                bad.append("%s after the stop: %d of %d there, in order: %s" % (q, len(set(r)), N, r == sorted(r)))
        # with nobody connected, and with someone who only looks
        c = chan(p)
        t = time.time()
        srv.send_signal(signal.SIGTERM)
        srv.wait(20)
        if time.time() - t > 2:
            bad.append("an idle stop took %.1f s" % (time.time() - t))
    finally:
        srv.kill()
        srv.wait()
        shutil.rmtree(d, ignore_errors=True)
    for b in bad:
        print("  FAIL %s shards: %s" % (shards, b))
    print("%s %s shards (stop: %.2f s)" % ("FAIL" if bad else "ok  ", shards, took), flush=True)
    return not bad


if len(sys.argv) > 4:
    sys.exit(not run(sys.argv[4], PORT))
r = [subprocess.Popen([sys.executable, __file__, BIN, BASE, str(PORT + 20 * i), n]) for i, n in enumerate("14")]
sys.exit(any([x.wait() for x in r]))
