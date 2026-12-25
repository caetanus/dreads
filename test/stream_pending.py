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
        for x in map(pairs, c("XINFO", "CONSUMERS", k, g["name"])):
            t = time.time()
            times[g["name"], x["name"], "seen"] = t - x["idle"] / 1000
            times[g["name"], x["name"], "active"] = x["inactive"] if x["inactive"] < 0 else t - x["inactive"] / 1000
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
        elif x < .905:
            i = some()
            c(*rnd.choice([("XACKDEL", k, g), ("XDELEX", k)]), rnd.choice(["KEEPREF", "DELREF", "ACKED"]), "IDS", len(i), *i)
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


class Model:
    """entries-read and lag as Valkey 9.2 gives them (this agreed with it in 6000 random runs)."""
    def __init__(s):
        s.e, s.added, s.last, s.gone, s.g = [], 0, 0, 0, {}

    def holes(s, cur):
        if not s.gone or not s.e:
            return False
        return s.gone > s.e[0] if cur == 0 else s.gone > cur or s.gone == cur >= s.e[0]

    def upto(s, i):
        if not s.added or i > s.last:
            return None
        if not s.e or i == s.last:
            return s.added
        if i < s.e[0]:
            return None if s.holes(i) else s.added - len(s.e)
        return s.added - len(s.e) + 1 if i == s.e[0] and s.gone < i else None

    def read(s, n, k):
        g = s.g[n]
        for i in [x for x in s.e if x > g[0]][:k]:
            g[1] = g[1] + 1 if g[1] is not None and not s.holes(g[0]) and g[0] >= s.e[0] else s.upto(i)
            g[0] = i

    def lag(s, n):
        cur, rd = s.g[n]
        if not s.added:
            return 0
        if not s.e:
            return 0 if rd is not None or cur <= s.last else None
        if rd is not None and cur >= s.e[0]:
            return s.added - rd if not s.holes(cur) else 0 if cur == s.last else None
        r = s.upto(cur)
        return None if r is None else s.added - r


def lags(c, r):
    m, log = Model(), ["GROUP g0 0"]
    c("DEL", "lag"), c("XGROUP", "CREATE", "lag", "g0", 0, "MKSTREAM")
    m.g["g0"] = [0, None]
    for _ in range(r.randint(3, 25)):
        o, n = r.random(), r.choice(list(m.g))
        if o < .4:
            m.last += r.randint(1, 2)
            m.added += 1
            m.e.append(m.last)
            log.append(("XADD", "lag", "%d-0" % m.last, "f", 1))
        elif o < .62:
            k = r.randint(1, 3)
            m.read(n, k)
            log.append(("XREADGROUP", "GROUP", n, "c", "COUNT", k, "STREAMS", "lag", ">"))
        elif o < .75 and m.last:
            i = r.randint(1, m.last)
            if i in m.e:
                m.e.remove(i)
                m.gone = max(m.gone, i)
            log.append(("XDEL", "lag", "%d-0" % i))
        elif o < .85:
            k = r.randint(0, 5)
            m.e = m.e[max(0, len(m.e) - k):]
            log.append(("XTRIM", "lag", "MAXLEN", k))
        elif len(m.g) < 4:
            i, n, er = r.choice([0, m.last, r.randint(0, m.last + 1)]), "g%d" % len(m.g), r.choice([None, None, r.randint(0, m.added)])
            m.g[n] = [i, er]
            log.append(("XGROUP", "CREATE", "lag", n, "%d-0" % i, *([] if er is None else ["ENTRIESREAD", er])))
        else:
            continue
        c(*log[-1])
        for g in map(pairs, c("XINFO", "GROUPS", "lag")):
            if (g["entries-read"], g["lag"]) != (m.g[g["name"]][1], m.lag(g["name"])):
                return "%s: %s and %s, not %s and %s, after %s" % (g["name"], g["entries-read"], g["lag"], m.g[g["name"]][1], m.lag(g["name"]), log)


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
        bad.extend([x for x in (lags(c, rnd) for _ in range(300)) if x][:2])
        # (6 entries: "a" has 1 to 4 pending, "b" has 1 and 2, "n" is at the end)
        for cmd, want, live, a, b_ in (
                ("XACKDEL x a IDS 3 1 1 5", [1, -1, -1], "23456", "234", "12"), ("XACKDEL x n IDS 1 1", [-1], "123456", "1234", "12"),
                ("XACKDEL x a DELREF IDS 2 2 3", [1, 1], "1456", "14", "1"), ("XACKDEL x a ACKED IDS 2 1 3", [2, 2], "123456", "24", "12"),
                ("XDELEX x IDS 3 1 5 99", [1, 1, -1], "2346", "1234", "12"), ("XDELEX x DELREF IDS 2 1 99", [1, -1], "23456", "234", "2"),
                ("XDELEX x ACKED IDS 3 1 5 99", [2, 2, -1], "123456", "1234", "12"), ("XDELEX no IDS 2 1 2", [-1, -1], "123456", "1234", "12"),
                ("XACKDEL x a FOO IDS 1 1", "-ERR syntax error", "123456", "1234", "12"), ("XDELEX x IDS 2 1", "-ERR syntax error", "123456", "1234", "12")):
            c("DEL", "x"), [c("XADD", "x", "%d-0" % i, "f", "v") for i in range(1, 7)]
            [c("XGROUP", "CREATE", "x", g, at) for g, at in (("a", 0), ("b", 0), ("n", "$"))]
            [c("XREADGROUP", "GROUP", g, "c", "COUNT", n, "STREAMS", "x", ">") for g, n in (("a", 4), ("b", 2))]
            r = c(*cmd.split())
            now = ["".join(e[0][0] for e in c("XRANGE", "x", "-", "+"))] + ["".join(e[0][0] for e in c("XPENDING", "x", g, "-", "+", 99)) for g in "ab"]
            if [r] + now != [want, live, a, b_]:
                bad.append("%s: %r, then %s" % (cmd, r, now))
        # a reader that finds nothing and waits: its consumer is made, told to who watches, and kept
        c("XGROUP", "CREATE", "w", "g", "$", "MKSTREAM"), c("WATCH", "w")
        b = C(port)
        b.s.sendall(b"XREADGROUP GROUP g waits BLOCK 0 STREAMS w >\r\n")
        time.sleep(.2)
        info = c("INFO", "clients")
        for f in ("blocked_clients:1", "total_blocking_keys:1", "total_blocking_keys_on_nokey:1"):
            if mode != "T4" and f not in info.split("\r\n"):
                bad.append("INFO has no " + f)
        c("MULTI"), c("PING")
        if c("EXEC") is not None:
            bad.append("a consumer made by a blocked reader does not abort WATCH")
        time.sleep(1.1)
        p.kill(), p.wait()
        p = boot()
        c = C(port)
        if [x[1] for x in c("XINFO", "CONSUMERS", "w", "g")] != ["waits"]:
            bad.append("the blocked reader's consumer is lost")
        b = C(port)
        b.s.sendall(b"XREADGROUP GROUP g waits BLOCK 0 STREAMS w >\r\n")
        time.sleep(.1), c("XGROUP", "DESTROY", "w", "g")
        if b.read() != "-NOGROUP No such key 'w' or consumer group 'g' in XREADGROUP with GROUP option":
            bad.append("the group is gone and who waited is not told so")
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
