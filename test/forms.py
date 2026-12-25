#!/usr/bin/env python3
"""A malformed command does nothing but answer an error, wherever it is run.

    python3 test/forms.py BIN DIR PORT [MODE]     (another MODE: the server already at PORT)
"""
import os, shutil, socket, subprocess, sys, time

BIN, DIR, PORT = sys.argv[1], sys.argv[2], int(sys.argv[3])
MODES = {"1": [], "4": ["--shards", "4"]}
if os.path.exists(BIN) and b"dreads threads policy:" in open(BIN, "rb").read():
    MODES["T4"] = ["--threads", "4"]
ERASERS = ["FLUSHALL x", "FLUSHDB x", "FLUSHALL ASYNC SYNC", "FLUSHDB SYNC x"]
WRONG = {  # command: the error's text
    "OBJECT foo": "unknown subcommand 'foo'. Try OBJECT HELP.", "XINFO": "wrong number of arguments for 'xinfo' command",
    "LATENCY foo": "unknown subcommand 'foo'", "SLOWLOG foo": "unknown subcommand 'foo'", "COMMAND foo": "unknown subcommand 'foo'",
    "CONFIG GET": "'config|get' command", "XGROUP CREATE s": "'xgroup|create' command", "OBJECT HELP x": "'object|help' command",
    "SCRIPT FLUSH x": "SYNC|ASYNC", "SLOWLOG GET x": "count should be", "WAIT 0 -1": "timeout is negative",
    "BGREWRITEAOF x": "'bgrewriteaof' command", "DBSIZE x": "'dbsize' command", "SAVE x": "'save' command",
    "CLUSTER INFO": "cluster support disabled", "XGROUP DESTROY none g": "requires the key to exist",
    "CONFIG SET nosuch 1": "CONFIG SET - 'nosuch'"}
LATE = ("SCRIPT FLUSH", "SLOWLOG GET", "WAIT", "CLUSTER", "XGROUP DESTROY", "CONFIG SET")
RIGHT = ["OBJECT HELP", "OBJECT ENCODING k0", "CONFIG GET maxmemory", "SLOWLOG GET", "SLOWLOG GET -1", "SLOWLOG LEN", "SLOWLOG RESET",
         "LATENCY RESET", "LATENCY LATEST", "COMMAND COUNT", "COMMAND DOCS", "SCRIPT FLUSH ASYNC", "PUBSUB NUMPAT", "PUBSUB CHANNELS",
         "CLIENT ID", "CLIENT LIST", "MEMORY USAGE k0", "XINFO HELP", "WAIT 0 0", "DBSIZE", "CONFIG RESETSTAT"]


class C:
    def __init__(s, port):
        s.s = socket.create_connection(("127.0.0.1", port), 10)
        s.f = s.s.makefile("rb")

    def read(s):
        l = s.f.readline()
        if not l:
            raise EOFError("connection closed")
        t, l = l[:1], l[1:-2]
        if t in b"*>":
            return None if l == b"-1" else [s.read() for _ in range(int(l))]
        if t == b"$":
            return None if l == b"-1" else s.f.read(int(l) + 2)[:-2]
        return t + l

    def many(s, *cmds):
        s.s.sendall(b"".join(b"*%d\r\n" % len(c) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in (str(y).encode() for y in c)) for c in cmds))
        return [s.read() for _ in cmds]

    def __call__(s, *a):
        return s.many(a)[0]


def run(mode, port):
    p, bad = None, []
    if mode in MODES:
        d = "%s/forms-%s" % (DIR, mode)
        shutil.rmtree(d, ignore_errors=True), os.makedirs(d)
        p = subprocess.Popen([BIN, "--port", str(port), "--dir", d] + MODES[mode], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(200):
        try:
            c = C(port)
            break
        except OSError:
            time.sleep(.05)
    err = lambda r: isinstance(r, bytes) and r[:1] == b"-"
    try:
        ks = ["k%d" % i for i in range(50)]
        for k in ks:
            c("SET", k, k)
        kept = lambda what: [c("GET", k) for k in ks] == [k.encode() for k in ks] or bad.append("%s: keys were lost" % what)
        for e in ERASERS:
            a = e.split()
            err(c(*a)) or bad.append("%s: accepted" % e)
            kept(e)
            r = c.many(("MULTI",), a, ("EXEC",))
            (r[1] == b"+QUEUED" and isinstance(r[2], list) and err(r[2][0])) or bad.append("%s in MULTI: %s" % (e, r))
            kept(e + " in MULTI")
            if mode != "T4":
                err(c("EVAL", "return redis.call(%s)" % ",".join("'%s'" % x for x in a), 0)) or bad.append("%s in a script: accepted" % e)
                kept(e + " in a script")
        for w, text in WRONG.items():
            r = c(*w.split())
            (err(r) and text.encode() in r) or bad.append("%s: %.120r" % (w, r))
            r = c.many(("MULTI",), w.split(), ("EXEC",))
            late = isinstance(r[2], list)  # what is wrong in the arguments is EXEC's to say
            (err(r[2][0]) if late else err(r[1])) and late == w.startswith(LATE) or bad.append("%s in MULTI: %.120r" % (w, r))
        for w in RIGHT:
            r = c(*w.split())
            err(r) and bad.append("%s: %.120r" % (w, r))
        # the error comes in its place among answers on their way from other shards
        r = c.many(*[x for k in ks for x in (("GET", k), ("OBJECT", "foo"), ("GET", k))])
        [b"-ERR" if err(x) else x for x in r[:3]] == [b"k0", b"-ERR", b"k0"] or bad.append("order: %s" % r[:3])
        all(r[3 * i] == r[3 * i + 2] == k.encode() and err(r[3 * i + 1]) for i, k in enumerate(ks)) or bad.append("order in a pipeline")
        for e in (("FLUSHDB", "async"), ("FLUSHALL",)):
            c("SET", "k", 1), c(*e)
            c("DBSIZE") == b":0" or bad.append("%s erased nothing" % (e,))
    except (EOFError, OSError) as e:
        bad.append(repr(e))
    finally:
        if p:
            p.kill(), p.wait()
    for b in bad[:12]:
        print("  FAIL %s: %s" % (mode, b))
    print("%s %s" % ("FAIL" if bad else "ok  ", mode))
    return not bad


sys.exit(not all([run(m, PORT + i) for i, m in enumerate(sys.argv[4:] or MODES)]))
