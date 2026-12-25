#!/usr/bin/env python3
"""BIN DIR PORT. What was deleted while a follower was cut off, and is no longer in the
log, must be gone there too once it has the leader's snapshot: users, functions, keys.
Then scripts that write while others upload scripts and functions: nobody waits long."""
import sys, os, time, signal, threading
exec(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "raft_common.py")).read().split("def state(")[0])
LIB = "#!lua name=%s\nredis.register_function('%s', function() return %d end)"


def cluster(shards, base):
    ports, ps, bad = [base, base + 1, base + 2], {}, []
    dirs = {p: os.path.join(BASE, "rdel-%d" % p) for p in ports}
    try:
        for i, p in enumerate(ports):
            shutil.rmtree(dirs[p], ignore_errors=True)
            os.makedirs(dirs[p])
            peers = ",".join("%d@127.0.0.1:%d" % (j + 1, q + 100) for j, q in enumerate(ports) if j != i)
            open(dirs[p] + "/conf", "w").write("port %d\nshards %s\ndir %s\nraft-node-id %d\nraft-port %d\nraft-peers %s\n"
                % (p, shards, dirs[p], i + 1, p + 100, peers))
            ps[p] = subprocess.Popen([BIN, dirs[p] + "/conf"], stdout=open(dirs[p] + "/log", "w"), stderr=subprocess.STDOUT)
        lead = leader(ports)
        c = C(lead)
        slow = [p for p in ports if p != lead][0]

        def ck(what, got, want):
            if got != want:
                bad.append("%s: %r, not %r" % (what, got, want))

        for u in "gone", "back", "stays":
            ck("setuser", c("ACL", "SETUSER", u, "on", "nopass", "~*", "+@all"), b"+OK")
        for n, l in enumerate(("lgone", "lnew", "lstays")):
            ck("load", c("FUNCTION", "LOAD", LIB % (l, "f" + l, n)), l.encode())
        sha = c("SCRIPT", "LOAD", "return 'old'").decode()
        c("SET", "gone", 1), c("SET", "stays", 1)
        time.sleep(1)
        s = C(slow)
        ck("before", sorted(s("ACL", "USERS")), [b"back", b"default", b"gone", b"stays"])
        ck("before, functions", len(s("FUNCTION", "LIST")), 3)
        inside = C(slow)
        ck("login", inside("AUTH", "gone", "x"), b"+OK")
        ps[slow].send_signal(signal.SIGSTOP)
        for i in range(40):  # more than what goes out unanswered to a node
            c.many(*[("SET", "k%d" % j, i) for j in range(1000)])
        ck("deluser", c("ACL", "DELUSER", "gone", "back"), b":2")
        c("ACL", "SETUSER", "back", "on", "nopass", "~a", "+get")
        c("FUNCTION", "DELETE", "lgone"), c("FUNCTION", "LOAD", "REPLACE", LIB % ("lnew", "flnew", 7))
        c("DEL", "gone")
        c("SET", "k999", 59)
        ck("compact", c("RAFT", "COMPACT"), b"+OK")
        time.sleep(1)
        ps[slow].send_signal(signal.SIGCONT)
        end = time.time() + 10
        while C(slow)("GET", "k999") != b"59" and time.time() < end:
            time.sleep(.1)
        time.sleep(.5)
        try:
            r = inside("SET", "x", 1)
        except (OSError, EOFError) as e:
            r = b"closed"
        ck("who was logged in as the deleted user", r, b"closed")

        def look(when):
            for p in ports:
                s = C(p)
                w = "%s, %s" % (when, "cut-off node" if p == slow else "other node")
                ck(w + ", users", sorted(s("ACL", "USERS")), [b"back", b"default", b"stays"])
                ck(w + ", libraries", sorted(x[1] for x in s("FUNCTION", "LIST")), [b"lnew", b"lstays"])
                ck(w + ", script", s("SCRIPT", "EXISTS", sha), [b":1"])
                ck(w + ", keys", s("GET", "gone"), None)

        look("after the snapshot")
        for p in ports:
            ps[p].kill(), ps[p].wait()
            ps[p] = subprocess.Popen([BIN, dirs[p] + "/conf"], stdout=open(dirs[p] + "/log", "a"), stderr=subprocess.STDOUT)
        c = C(leader(ports))
        time.sleep(1)
        look("after a restart")
        ck("the new function", c("FCALL", "flnew", 0), b":7")
        ck("a second load", c("FUNCTION", "LOAD", LIB % ("lnew", "x", 1))[:12], b"-ERR Library")
        ck("a load at a follower", C(slow if slow != leader(ports) else ports[0] if ports[0] != leader(ports) else ports[1])(
            "FUNCTION", "LOAD", LIB % ("other", "x", 1))[:9], b"-READONLY")
        end, n, worst, errs, lead = time.time() + 4, [0, 0, 0], [0, 0, 0], [], leader(ports)

        def work(kind, k):
            c, i = C(lead), 0
            while time.time() < end:
                i, t = i + 1, time.time()
                r = c("EVAL", "redis.call('INCR',KEYS[1]) return redis.call('INCR',KEYS[2])", 2, "a%d" % k, "b%d" % k) if kind == 0 else \
                    c("SCRIPT", "LOAD", "return %d" % (i % 50 + 1000 * k)) if kind == 1 else \
                    c("FUNCTION", "LOAD", "REPLACE", LIB % ("w%d" % k, "w%d" % k, i))
                n[kind] += 1
                worst[kind] = max(worst[kind], time.time() - t)
                if r[:1] == b"-":
                    errs.append(r[:60])
            last[kind, k] = i

        last = {}
        ts = [threading.Thread(target=work, args=a) for a in [(0, k) for k in range(4)] + [(1, 0), (1, 1), (2, 0), (2, 1)]]
        [t.start() for t in ts], [t.join() for t in ts]
        ck("errors amid uploads", errs[:3], [])
        ck("nobody waits long", [w < 2 for w in worst] + [x > 50 for x in n], [True] * 6)
        time.sleep(1)
        for p in ports:
            ck("functions of node %d" % p, [C(p)("FCALL", "w%d" % k, 0) for k in (0, 1)], [b":%d" % last[2, k] for k in (0, 1)])
        print("     %s shards: %d scripts, %d and %d uploads; longest %.2f s" % (shards, *n, max(worst)))
    finally:
        [p.kill() for p in ps.values()]
        [p.wait() for p in ps.values()]
        [shutil.rmtree(d, ignore_errors=True) for d in dirs.values()]
    for b in bad:
        print("  FAIL %s shards: %s" % (shards, b[:250]))
    print("%s %s shards" % ("FAIL" if bad else "ok  ", shards), flush=True)
    return not bad


if __name__ == "__main__":
    if len(sys.argv) > 4:
        sys.exit(not cluster(sys.argv[4], PORT))
    r = [subprocess.Popen([sys.executable, __file__, BIN, BASE, str(PORT + 10 * i), n]) for i, n in enumerate("14")]
    sys.exit(any([p.wait() for p in r]))
