#!/usr/bin/env python3
"""Users under concurrent change, whatever shard each client is on.

    python3 test/acl_shards.py BIN SCRATCH [PORT] [MODE,...]

MODE: 1, 4 (shards), t4 (threads), raft, raft4 (one voter, 1 or 4 shards). Uses PORT..PORT+9.
A change must be in force on every shard once it is answered, two changes to one
user must both count, and what is in force must be what a restart brings back.
"""
import os, sys, threading
sys.argv[3:3] = [] if len(sys.argv) > 3 else ["18770"]
exec(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "watch.py")).read().split("def order(")[0])


def users(c):
    return sorted(c("ACL", "LIST"))


def try_auth(port, u):
    c = C(port)
    return c("AUTH", u, "x"), c


def run_acl(mode, port):
    d = os.path.join(BASE, "acls-%d" % port)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    p, bad = start(mode, port, d), []

    def check(name, got, want):
        if got != want:
            bad.append("%s: %r, not %r" % (name, got, want))

    try:
        cs = [C(port) for _ in range(16)]
        # answered = in force everywhere
        for i in range(24):
            w = cs[i % 16]
            check("setuser", w("ACL", "SETUSER", "u", "reset", "on", "nopass", "+@all", "~k%d" % i), b"+OK")
            got = [x("ACL", "GETUSER", "u") for x in cs]
            check("same everywhere", [g == got[0] and b"~k%d" % i in g for g in got], [True] * 16)
        # a connection keeps to its user's rules as they change
        lim = [try_auth(port, "u")[1] for _ in range(8)]
        cs[3]("ACL", "SETUSER", "u", "-get")
        check("rules change under way", [x("GET", "k23")[:7] for x in lim], [b"-NOPERM"] * 8)
        cs[4]("ACL", "SETUSER", "u", "+get")
        check("and back", [x("GET", "k23") for x in lim], [None] * 8)
        if mode != "t4":  # no scripts there
            ask = "return {redis.acl_check_cmd('GET',KEYS[1]) and 1 or 0, redis.acl_check_cmd('GET','other') and 1 or 0, redis.acl_check_cmd('DEL','other') and 1 or 0}"
            check("asked from a script", [x("EVAL", ask, 1, "k23") for x in lim], [[b":1", b":0", b":0"]] * 8)
            check("a script obeys", [x("EVAL", "return redis.call('GET','other')", 0)[:7] for x in lim], [b"-NOPERM"] * 8)
            check("no ACL in a script", cs[0]("EVAL", "return redis.call('ACL','SETUSER','s','on')", 0)[:1], b"-")
        # refused commands, whoever refused them, are in the one log
        # as soon as they are answered: a RESET leaves none of them, a LOG misses none
        late = 0
        for n in range(150):
            for i, x in enumerate(lim):
                x("GET", "early%d" % i)
            cs[n % 16]("ACL", "LOG", "RESET")
            late += len(cs[(n + 1) % 16]("ACL", "LOG", 50))
        check("log after a reset", late, 0)
        for n in range(150):
            cs[n % 16]("ACL", "LOG", "RESET")
            [x.s.sendall(b"*2\r\n$3\r\nGET\r\n$4\r\nlog%d\r\n" % i) for i, x in enumerate(lim)]
            [x.read() for x in lim]
            log = cs[(n + 1) % 16]("ACL", "LOG", 50)
            got = (len(log), len({e[e.index(b"entry-id") + 1] for e in log}))
            if got != (8, 8):
                check("log", got, (8, 8))
                break
        # a bad rule changes nothing
        was = users(cs[0])
        check("bad rule", cs[1]("ACL", "SETUSER", "u", "off", "nonsense")[:4], b"-ERR")
        check("bad rule, new user", cs[1]("ACL", "SETUSER", "nobody", "nonsense")[:4], b"-ERR")
        check("after a bad rule", [users(x) == was for x in cs], [True] * 16)
        # deleted: its connections close, on every shard; who deletes itself gets the reply
        check("deluser", cs[5]("ACL", "DELUSER", "u", "u", "nobody"), b":1")
        shut = 0
        for x in lim:
            try:
                x("PING")
            except (OSError, EOFError):
                shut += 1
        check("closed", shut, 8)
        check("gone", [try_auth(port, "u")[0][:10] for _ in range(8)], [b"-WRONGPASS"] * 8)
        cs[0]("ACL", "SETUSER", "me", "on", "nopass", "+@all")
        for _ in range(6):
            cs[0]("ACL", "SETUSER", "me", "on", "nopass", "+@all")
            check("deletes itself", try_auth(port, "me")[1]("ACL", "DELUSER", "me"), b":1")
        # a definition bigger than a message slot
        pats = ["~%s%d*" % ("p" * 200, i) for i in range(400)]
        check("big", cs[2]("ACL", "SETUSER", "big", "on", *pats), b"+OK")
        check("big, everywhere", len({repr(x("ACL", "GETUSER", "big")) for x in cs}), 1)
        # at once: each client adds its own rules to shared users, while others come and go
        errs, end = [], time.time() + 4

        def add(i):
            try:
                c = C(port)
                for n in range(20):
                    r = c("ACL", "SETUSER", "s%d" % (n % 3), "on", "nopass", "+@all", "~c%d:%d" % (i, n))
                    if r != b"+OK":
                        errs.append(r)
                n = 0
                while time.time() < end:
                    n += 1
                    c("ACL", "SETUSER", "t%d" % (n % 5), "reset", "on", "nopass", "+@all", *["~k%d:%d*" % (i, j) for j in range(n % 9)])
                    if n % 5 == 4:
                        c("ACL", "DELUSER", "t%d" % (n % 4))
                    c("ACL", "LIST"), c("AUTH", "s0", "x"), c("GET", "c%d:0" % i), c("GET", "no%d" % n)
            except Exception as e:
                errs.append(repr(e))

        t = [threading.Thread(target=add, args=(i,)) for i in range(12)]
        [x.start() for x in t], [x.join() for x in t]
        check("at once", errs[:2], [])
        for s in range(3):
            g = cs[s]("ACL", "GETUSER", "s%d" % s)
            keys = set(g[g.index(b"keys") + 1].split())
            check("no rule lost, s%d" % s, sum(b"~c%d:%d" % (i, n) not in keys for i in range(12) for n in range(s, 20, 3)), 0)
        was = users(cs[0])
        check("same on every shard in the end", [users(x) == was for x in cs], [True] * 16)
        p.kill(), p.wait()
        time.sleep(.3)
        p = start(mode, port, d)
        check("after kill -9", [users(C(port)) == was for _ in range(8)], [True] * 8)
    except Exception as e:
        bad.append("%r, server %s" % (e, "alive" if p.poll() is None else "DEAD %s" % p.returncode))
    p.kill(), p.wait()
    for b in bad[:20]:
        print("  FAIL %s: %s" % (mode, b[:300]))
    print("%s %s" % ("FAIL" if bad else "ok  ", mode), flush=True)
    return not bad


if __name__ == "__main__":
    modes = sys.argv[4].split(",") if len(sys.argv) > 4 else ["1", "4", "raft", "raft4", "t4"]
    if len(modes) == 1:
        sys.exit(not run_acl(modes[0], PORT))
    ps = [subprocess.Popen([sys.executable, __file__, BIN, BASE, str(PORT + i), m]) for i, m in enumerate(modes)]
    sys.exit(any([p.wait() for p in ps]))
