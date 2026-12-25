#!/usr/bin/env python3
"""BGREWRITEAOF goes on beside the clients.

    python3 test/aof_rewrite.py BIN DIR PORT [MODE,...]

While it runs, nobody waits (the whole copy used to be made on the server's own thread) and
what is written meanwhile is in the new file: counters, lists, two databases, transactions,
checked after a kill -9. A copy cut short (its process killed, or no file for it) leaves the
old log at work and says so; a server killed meanwhile leaves no process behind that holds
its port. Uses PORT, PORT+1...
"""
import os, shutil, signal, socket, subprocess, sys, threading, time
from concurrent.futures import ThreadPoolExecutor

BIN, DIR, PORT = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), int(sys.argv[3])
MODES = {"1": [], "4": ["--shards", "4"]}
if b"dreads threads policy:" in open(BIN, "rb").read():
    MODES["T4"] = ["--threads", "4"]
KEYS = 500000  # (small ones: a disk that is not up to it would be what is measured)


class C:
    def __init__(s, port):
        for _ in range(400):
            try:
                s.s = socket.create_connection(("127.0.0.1", port), 20)
                break
            except OSError:
                time.sleep(.05)
        s.f = s.s.makefile("rb")

    def read(s):
        l = s.f.readline()
        t, b = l[:1], l[1:-2]
        if t == b"$":
            return None if b == b"-1" else s.f.read(int(b) + 2)[:-2].decode()
        if t == b"*":
            return [s.read() for _ in range(int(b))]
        if not l:
            raise EOFError("closed")
        return int(b) if t == b":" else l[:-2].decode()

    def many(s, cmds):
        s.s.sendall(b"".join(b"*%d\r\n" % len(c) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in c) for c in ([str(a).encode() for a in c] for c in cmds)))
        return [s.read() for _ in cmds]

    def __call__(s, *c):
        return s.many([c])[0]


BEAT = []  # (when, how long) this process itself stood still: that is not the servers' wait


def beat():
    t = time.monotonic()
    while True:
        time.sleep(.004)
        t, was = time.monotonic(), t
        if t - was > .03:
            BEAT.append((was, t - was))


def children(pid):
    r = []
    for t in os.listdir("/proc/%d/task" % pid):
        r += open("/proc/%d/task/%s/children" % (pid, t)).read().split()
    return [int(x) for x in r]


def run(mode, port):
    d, bad, note = "%s/aofrw-%s" % (DIR, mode), [], ""
    shutil.rmtree(d, ignore_errors=True), os.makedirs(d)

    def boot():
        return subprocess.Popen([BIN, "--port", str(port), "--dir", d, "--appendonly", "yes"] + MODES[mode], stdout=open(d + ".log", "a"), stderr=subprocess.STDOUT)

    def info(c, field):
        return [l.split(":")[1] for l in c("INFO", "persistence").split("\r\n") if l.startswith(field + ":")][0]

    def done(c):
        end = time.monotonic() + 40
        while info(c, "aof_rewrite_in_progress") == "1":
            if time.monotonic() > end:
                raise SystemExit("the rewrite does not end")
            time.sleep(.01)
        return info(c, "aof_last_bgrewrite_status")

    p = boot()
    try:
        c = C(port)
        for k in range(0, KEYS, 10000):
            c.many([("SET", "k%d" % i, "v" * 8) for i in range(k, k + 10000)])
        size = lambda: sum(os.path.getsize(os.path.join(d, f)) for f in os.listdir(d) if f.startswith("dreads.aof"))
        stop, n, worst = [False], [0] * 4, [0.0]

        def writer(w):
            x, i = C(port), 0
            if w == 1:
                x("SELECT", 5)
            while not stop[0]:
                i += 1
                t = time.monotonic()
                if w == 3:
                    x.many([("MULTI",), ("INCR", "{w3}a"), ("RPUSH", "{w3}l", i), ("EXEC",)])
                else:
                    x.many([("INCR", "w%d" % w), ("RPUSH", "wl%d" % w, i), ("SET", "k%d" % (i * 7 % KEYS), i)] + [("SET", "big%d" % (i % 50), "y" * 2000)] * 40)
                end = time.monotonic()
                worst[0] = max(worst[0], end - t - sum(g for at, g in BEAT if at < end and at + g > t))
                n[w] = i
                time.sleep(.004)

        def guard(w):
            try:
                writer(w)
            except Exception as e:
                bad.append("writer: %r" % e)
        ts = [threading.Thread(target=guard, args=(w,)) for w in range(4)]
        [t.start() for t in ts]
        time.sleep(.7)
        usual, worst[0] = worst[0], 0.0
        took = []
        for turn in range(3):
            t = time.monotonic()
            r = c("BGREWRITEAOF")
            took.append(time.monotonic() - t)
            if not r.startswith("+"):
                bad.append("rewrite: " + r)
            if turn == 0:
                r = c("BGREWRITEAOF")
                if info(c, "aof_rewrite_in_progress") == "1" and "in progress" not in r:
                    bad.append("a second one meanwhile: " + r)
            if done(c) != "ok":
                bad.append("rewrite %d failed" % turn)
        rw = worst[0]
        note = "longest wait %.0f ms (%.0f without), reply in %.0f ms" % (rw * 1e3, usual * 1e3, max(took) * 1e3)
        if BEAT:
            note += "; the test itself stood still %d times, up to %.0f ms" % (len(BEAT), max(g for _, g in BEAT) * 1e3)
        if max(took) > .05 or rw > usual + .06:
            bad.append("clients waited: " + note)

        # its process killed: the old log goes on
        was = size()
        for _ in range(5):  # (it may be over before it is killed)
            c("BGREWRITEAOF")
            try:
                kids = children(p.pid)
                [os.kill(k, signal.SIGKILL) for k in kids]
                if kids:
                    break
            except (ProcessLookupError, FileNotFoundError):
                kids = []
            done(c)
        if not kids or done(c) != "err":
            bad.append("the copy was killed (%d processes) and the status is %s" % (len(kids), info(c, "aof_last_bgrewrite_status")))
        if any(".rewrite" in f for f in os.listdir(d)):
            bad.append("the killed copy's file stays")
        # no file for it
        names = [f for f in os.listdir(d) if f.startswith("dreads.aof") and not f.endswith(".shards")]
        [os.mkdir(os.path.join(d, f + ".rewrite")) for f in names]
        r = c("BGREWRITEAOF")
        if not r.startswith("-") or done(c) != "err":
            bad.append("no file for the copy: " + r)
        [os.rmdir(os.path.join(d, f + ".rewrite")) for f in names]
        c("BGREWRITEAOF")
        if done(c) != "ok":
            bad.append("the next one fails too")
        # the server killed meanwhile
        time.sleep(.2)
        stop[0] = True
        [t.join() for t in ts]
        want = c("DBSIZE")
        c("BGREWRITEAOF")
        kids = children(p.pid)
        p.kill(), p.wait()
        time.sleep(.1)
        if [k for k in kids if os.path.exists("/proc/%d" % k)]:
            bad.append("the copy goes on without its server")
        p = boot()
        c = C(port)
        for _ in range(200):
            if c("DBSIZE") == want:
                break
            time.sleep(.05)
        if c("DBSIZE") != want:
            bad.append("%s keys, not %s" % (c("DBSIZE"), want))
        if any(f.endswith(".rewrite") for f in os.listdir(d)):
            bad.append("a cut copy's file stays after a restart")
        for w in range(4):
            c("SELECT", 5 if w == 1 else 0)
            i, l = ("{w3}a", "{w3}l") if w == 3 else ("w%d" % w, "wl%d" % w)
            if c("GET", i) != str(n[w]) or c("LRANGE", l, 0, -1) != [str(x) for x in range(1, n[w] + 1)]:
                bad.append("writer %d: %s and %s entries, not %d" % (w, c("GET", i), c("LLEN", l), n[w]))
        # and what the compact file alone gives (no load, so nothing is behind it)
        c("SELECT", 0)
        c("BGREWRITEAOF")
        if done(c) != "ok" or c("DBSIZE") != want:
            bad.append("the last rewrite")
        p.kill(), p.wait()
        if size() > 60 * KEYS * 1.5:
            bad.append("the file did not shrink: %d MB" % (size() >> 20))
        p = boot()
        c = C(port)
        if c("DBSIZE") != want or c("GET", "w0") != str(n[0]):
            bad.append("from the compact file: %s keys, not %s" % (c("DBSIZE"), want))
    except (Exception, SystemExit) as e:
        bad.append(repr(e))
    finally:
        p.kill(), p.wait()
        shutil.rmtree(d, ignore_errors=True)
    for b in bad[:8]:
        print("  FAIL %s: %s" % (mode, b))
    print("%s %s: %s" % ("FAIL" if bad else "ok  ", mode, note))
    return not bad


want = sys.argv[4].split(",") if len(sys.argv) > 4 else list(MODES)
threading.Thread(target=beat, daemon=True).start()
with ThreadPoolExecutor() as ex:
    sys.exit(not all(list(ex.map(lambda x: run(x[1], PORT + x[0]), enumerate(want)))))
