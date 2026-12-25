#!/usr/bin/env python3
"""What a stream group has pending outlives the server: who has it, how many times, since when.

    python3 test/stream_pending.py BIN DIR PORT

With 1 and 4 shards (and 4 threads): random reads, claims, acks, deletions, trims and groups
over several streams; after a kill -9, after BGREWRITEAOF and a kill -9, and through DUMP +
RESTORE and COPY, everything XPENDING and XINFO say has to be the same. Entries deleted and
still pending are in it too. Last, claims as Valkey does them.
"""
import os, random, shutil, socket, subprocess, sys, time

BIN, DIR, PORT = sys.argv[1], sys.argv[2], int(sys.argv[3])
MODES = {"1": [], "4": ["--shards", "4"]}
if b"dreads threads policy:" in open(BIN, "rb").read():
    MODES["T4"] = ["--threads", "4"]


class C:
    def __init__(s, port):
        for _ in range(400):
            try:
                s.s = socket.create_connection(("127.0.0.1", port), 10)
                s.f = s.s.makefile("rb")
                if s("PING") == "PONG":
                    return
            except (OSError, EOFError):
                pass
            time.sleep(.05)
        raise SystemExit("no server")

    def read(s):
        l = s.f.readline()
        if not l:
            raise EOFError("closed")
        t, b = l[:1], l[1:-2]
        if t == b"$":
            return None if b == b"-1" else s.f.read(int(b) + 2)[:-2].decode("latin1")
        if t == b"*":
            return None if b == b"-1" else [s.read() for _ in range(int(b))]
        return int(b) if t == b":" else b.decode() if t == b"+" else "-" + b.decode()

    def __call__(s, *a):
        a = [str(x).encode("latin1") for x in a]
        s.s.sendall(b"*%d\r\n" % len(a) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in a))
        return s.read()


def pairs(l):
    return dict(zip(l[::2], l[1::2]))


def state(c, k):
    """Everything about it; the times apart, as moments."""
    info = pairs(c("XINFO", "STREAM", k))
    out = [c("XRANGE", k, "-", "+"), info["last-generated-id"], info["entries-added"], info["max-deleted-entry-id"]]
    times = {}
    for g in sorted(map(tuple, c("XINFO", "GROUPS", k))):
        g = pairs(g)
        pend = c("XPENDING", k, g["name"], "-", "+", 10000)
        t = time.time()
        for i, who, idle, _ in pend:
            times[g["name"], i] = t - idle / 1000
        out.append([sorted(g.items()), [(i, who, n) for i, who, _, n in pend],
                    sorted((x["name"], x["pending"]) for x in map(pairs, c("XINFO", "CONSUMERS", k, g["name"])))])
    return out, times


def play(c, k, n, rnd):
    last = 0
    for _ in range(n):
        g, who = "g%d" % rnd.randrange(3), "c%d" % rnd.randrange(4)
        some = lambda: ["%d-1" % rnd.randint(1, last + 1) for _ in range(rnd.randint(1, 5))]
        x = rnd.random()
        if x < .3 or not last:
            last += rnd.randint(1, 3)
            c("XADD", k, "%d-1" % last, "f", last, "g", "v" * rnd.randrange(40))
        elif x < .38:
            c("XGROUP", "CREATE", k, g, rnd.choice(["0", "$"]))
        elif x < .6:
            c("XREADGROUP", "GROUP", g, who, "COUNT", rnd.randint(1, 6), *(["NOACK"] if x < .4 else []), "STREAMS", k, ">" if x < .56 else "0")
        elif x < .75:
            opts = rnd.choice([[], ["JUSTID"], ["FORCE"], ["FORCE", "JUSTID"], ["RETRYCOUNT", 7], ["IDLE", 5000], ["LASTID", "%d-1" % last], ["TIME", int(time.time() * 1000) - 90000]])
            c("XCLAIM", k, g, who, rnd.choice([0, 0, 3, 60000]), *some(), *opts)
        elif x < .82:
            c("XAUTOCLAIM", k, g, who, rnd.choice([0, 3, 60000]), "0", "COUNT", rnd.randint(1, 5), *(["JUSTID"] if x < .78 else []))
        elif x < .88:
            c("XACK", k, g, *some())
        elif x < .94:
            c("XDEL", k, *some())
        elif x < .95:
            c("XTRIM", k, "MAXLEN", rnd.randrange(12))
        elif x < .97:
            c("XGROUP", rnd.choice(["CREATECONSUMER", "DELCONSUMER"]), k, g, "c%d" % rnd.randrange(6))
        elif x < .98:
            c("XGROUP", "SETID", k, g, some()[0], *(["ENTRIESREAD", 3] if x < .975 else []))
        elif x < .985:
            c("XGROUP", "DESTROY", k, g)


def run(mode, port):
    d, bad = "%s/spend-%s" % (DIR, mode), []
    shutil.rmtree(d, ignore_errors=True), os.makedirs(d)
    seed = random.randrange(10**6)
    rnd = random.Random(seed)

    def boot():
        return subprocess.Popen([BIN, "--port", str(port), "--dir", d, "--appendonly", "yes"] + MODES[mode], stdout=open(d + ".log", "a"), stderr=subprocess.STDOUT)

    def same(what, want, got, times=True):
        if want[0] != got[0]:
            bad.extend("%s: %.160r, not %.160r" % (what, b, a) for a, b in zip(want[0], got[0]) if a != b)
        elif times and any(abs(t - got[1][k]) > .3 for k, t in want[1].items()):
            bad.append("%s: the times moved" % what)
    p = boot()
    try:
        c = C(port)
        keys = ["s%d" % i for i in range(24)]
        for k in keys:
            play(c, k, rnd.randint(5, 120), rnd)
        c("XGROUP", "CREATE", "bare", "g", "0", "MKSTREAM"), c("XGROUP", "DESTROY", "bare", "g")
        c("XGROUP", "CREATE", "bare2", "g", "0", "MKSTREAM"), c("XGROUP", "CREATECONSUMER", "bare2", "g", "idle")
        c("XADD", "bare3", "9-9", "f", "v"), c("XDEL", "bare3", "9-9")
        c("XADD", "big", "1-0", "f", "v"), c("XGROUP", "CREATE", "big", "g", "0")
        c("EVAL", "for i=2,1500 do redis.call('XADD',KEYS[1],i..'-0','f',i) end", 1, "big") if mode != "T4" else [c("XADD", "big", "%d-0" % i, "f", i) for i in range(2, 1501)]
        c("XREADGROUP", "GROUP", "g", "a", "COUNT", 1000, "STREAMS", "big", ">"), c("XAUTOCLAIM", "big", "g", "b", 0, "300-0", "COUNT", 400), c("XTRIM", "big", "MAXLEN", 1200)
        keys += ["bare", "bare2", "bare3", "big"]
        before = {k: state(c, k) for k in keys}
        if not sum(len(s[1]) for s in before.values()) > 1000:
            bad.append("nothing pending: the test tests nothing")
        for k in keys:
            c("COPY", k, "{%s}-copy" % k)
            same("COPY of " + k, before[k], state(c, "{%s}-copy" % k))
            r = c("RESTORE", "{%s}-restored" % k, 0, c("DUMP", k))
            r == "OK" or bad.append("RESTORE of %s: %s" % (k, r))
            same("DUMP + RESTORE of " + k, before[k], state(c, "{%s}-restored" % k))
        keys += ["{%s}-restored" % k for k in keys]
        before.update({k: state(c, k) for k in keys})
        for what in ("kill -9", "BGREWRITEAOF"):
            if what == "BGREWRITEAOF":
                before = {k: state(c, k) for k in keys}
                c("BGREWRITEAOF")
                for _ in range(200):
                    if "aof_rewrite_in_progress:0" in c("INFO", "persistence"):
                        break
                    time.sleep(.05)
            time.sleep(1.1)  # (the log is synced once a second)
            p.kill(), p.wait()
            p = boot()
            c = C(port)
            for k in keys:
                same("%s, %s" % (what, k), before[k], state(c, k), what != "kill -9")
        # as Valkey
        def eq(what, got, want):
            got == want or bad.append("%s: %r, not %r" % (what, got, want))
        c("DEL", "x"), [c("XADD", "x", "%d-1" % i, "f", i) for i in range(1, 6)], c("XGROUP", "CREATE", "x", "g", "0")
        c("XREADGROUP", "GROUP", "g", "a", "COUNT", 3, "STREAMS", "x", ">"), c("XREADGROUP", "GROUP", "g", "a", "COUNT", 2, "STREAMS", "x", "0")
        counts = lambda: [(e[0], e[1], e[3]) for e in c("XPENDING", "x", "g", "-", "+", 9)]
        eq("history is a delivery", counts(), [("1-1", "a", 2), ("2-1", "a", 2), ("3-1", "a", 1)])
        c("XCLAIM", "x", "g", "b", 0, "4-1", "FORCE", "JUSTID"), c("XCLAIM", "x", "g", "b", 0, "5-1", "FORCE")
        eq("forced", counts()[3:], [("4-1", "b", 1), ("5-1", "b", 2)])
        eq("an id said twice", c("XCLAIM", "x", "g", "b", 0, "1-1", "1-1", "JUSTID"), ["1-1", "1-1"])
        time.sleep(.03), eq("claimed once", c("XCLAIM", "x", "g", "b", 20, "1-1", "1-1", "JUSTID"), ["1-1"])
        c("XCLAIM", "x", "g", "b", 0, "1-1", "bad", "LASTID", "5-1")
        eq("a claim refused moves nothing", pairs(c("XINFO", "GROUPS", "x")[0])["last-delivered-id"], "3-1")
        read = lambda: pairs(c("XINFO", "GROUPS", "x")[0])["entries-read"]
        c("XGROUP", "SETID", "x", "g", "2-1", "ENTRIESREAD", 2), eq("SETID", read(), 2)
        c("XGROUP", "SETID", "x", "g", "2-1"), eq("SETID without it", read(), None)
    except Exception as e:
        bad.append(repr(e))
    if p.poll() is not None:
        bad.append("the server died: %s" % p.returncode)
    p.kill(), p.wait()
    for b in bad[:6]:
        print("  FAIL %s: %s" % (mode, b))
    print("%s %s%s" % ("FAIL" if bad else "ok  ", mode, " (seed %d)" % seed if bad else ""))
    return not bad


sys.exit(not all([run(m, PORT + 200 * i) for i, m in enumerate(MODES)]))
