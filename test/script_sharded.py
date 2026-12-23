#!/usr/bin/env python3
# Regression: under --shards a script must work on the SAME data as its clients.
#
# Scripts run on one Lua thread; each redis.call used to be executed by the main
# thread on gDbs, which a sharded server never serves: EVAL "SET a" answered OK
# and GET a came back empty. Now each call runs on the shard owning its key.
# --shards 1 runs the same checks: both modes must agree.
#
#   test/script_sharded.py <dreads-binary> <scratch-dir> [port]
#
# Boots the binary itself; no dependencies. Exit 0 = pass.
import os, shutil, signal, socket, subprocess, sys, threading, time

BIN, BASE = sys.argv[1], sys.argv[2]
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 7411
fails = 0


class Err(str):
    pass


class C:
    def __init__(self, port=PORT, timeout=8):
        self.s = socket.create_connection(("127.0.0.1", port))
        self.s.settimeout(timeout)
        self.f = self.s.makefile("rb")

    def send(self, *cmds):
        o = []
        for a in cmds:
            o.append(b"*%d\r\n" % len(a))
            for x in a:
                x = str(x).encode()
                o.append(b"$%d\r\n%s\r\n" % (len(x), x))
        self.s.sendall(b"".join(o))

    def read(self):
        l = self.f.readline()
        if not l:
            raise EOFError
        t, v = l[:1], l[1:-2].decode()
        if t == b"$":
            n = int(v)
            return None if n < 0 else self.f.read(n + 2)[:-2].decode()
        if t in b"*>~":
            return [self.read() for _ in range(int(v))]
        return Err(v) if t == b"-" else int(v) if t == b":" else v

    def __call__(self, *a):
        self.send(a)
        return self.read()

    def close(self):
        self.f.close()
        self.s.close()


def check(name, got, want):
    global fails
    ok = want(got) if callable(want) else got == want
    if not ok:
        fails += 1
        print("  FAIL %s: got %r" % (name, got))


def boot(shards, d, *args, port=PORT):
    p = subprocess.Popen([BIN, "--port", str(port), "--shards", str(shards), "--dir", d, *args],
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(80):
        try:
            c = C(port)
            if c("PING") == "PONG":
                c.close()
                return p
        except OSError:
            time.sleep(0.1)
    p.kill()
    raise RuntimeError("dreads did not start")


KEYS = ["k%d" % i for i in range(40)]  # spread over every shard
SET = "return redis.call('SET',KEYS[1],ARGV[1])"
GET = "return redis.call('GET',KEYS[1])"
LIB = """#!lua name=l
redis.register_function('fset', function(k,a) return redis.call('SET',k[1],a[1]) end)
redis.register_function('fsize', function(k,a) return redis.call('DBSIZE') end)"""


def battery(shards):
    d = os.path.join(BASE, "s%d" % shards)
    os.makedirs(d, exist_ok=True)
    p = boot(shards, d, "--appendonly", "yes")
    try:
        c, c2 = C(), C()
        ev = lambda s, keys=(), *argv: c("EVAL", s, len(keys), *keys, *argv)
        # the same data both ways
        for k in KEYS:
            check("eval set", ev(SET, [k], "v" + k), "OK")
        check("get after eval", [c2("GET", k) for k in KEYS], ["v" + k for k in KEYS])
        for k in KEYS:
            c2("SET", k, "w" + k)
        check("eval get after set", [ev(GET, [k]) for k in KEYS], ["w" + k for k in KEYS])
        # pipelined with commands on the same keys: order kept
        for k in KEYS:
            c.send(("SET", k, "p"), ("EVAL", GET, 1, k), ("EVAL", SET, 1, k, "q"), ("GET", k))
        check("pipeline", [[c.read() for _ in range(4)] for _ in KEYS], [["OK", "p", "OK", "q"]] * 40)
        # functions, cached scripts
        check("function load", c("FUNCTION", "LOAD", LIB), "l")
        for k in KEYS:
            check("fcall", c("FCALL", "fset", 1, k, "f" + k), "OK")
        check("get after fcall", [c2("GET", k) for k in KEYS], ["f" + k for k in KEYS])
        sha = c("SCRIPT", "LOAD", GET)
        check("evalsha", [c2("EVALSHA", sha, 1, k) for k in KEYS], ["f" + k for k in KEYS])
        # one script, keys of several shards
        check("many keys", ev("local n=0 for i=0,39 do if redis.call('GET','k'..i)=='fk'..i then n=n+1 end end return n"), 40)
        r = ev("return redis.pcall('MSET','k1','a','k2','b')")
        check("crossslot", r, (lambda r: isinstance(r, Err) and "CROSSSLOT" in r) if shards > 1 else "OK")
        # commands about the whole keyspace
        check("dbsize", ev("return redis.call('DBSIZE')"), 40)
        check("dbsize in a function", c("FCALL", "fsize", 0), 40)
        check("keys", ev("return #redis.call('KEYS','*')"), 40)
        check("scan", ev("local cur,n='0',0 repeat local r=redis.call('SCAN',cur) cur=r[1] n=n+#r[2] until cur=='0' return n"), 40)
        check("randomkey", ev("return redis.call('RANDOMKEY')"), lambda r: r in KEYS)
        # another database
        ev("redis.call('SELECT',3) return redis.call('SET',KEYS[1],'db3')", ["dbk"])
        check("select leaks", c("GET", "dbk"), None)
        c2("SELECT", 3)
        check("select", c2("GET", "dbk"), "db3")
        c2("SELECT", 0)
        # resp3 inside the script
        c("HSET", "h", "f", "1")
        check("setresp 3", ev("redis.setresp(3) return redis.call('HGETALL',KEYS[1])['map']['f']", ["h"]), "1")
        # an error after a write keeps the write
        r = ev("redis.call('SET',KEYS[1],'kept') error('boom')", ["ek"])
        check("script error", r, lambda r: isinstance(r, Err) and "boom" in r)
        check("write before the error", c("GET", "ek"), "kept")
        check("read-only", c("EVAL_RO", SET, 1, "ek", "x"), lambda r: isinstance(r, Err))
        # wake blocked clients, wherever the key lives
        for i in range(8):
            b = C()
            b.send(("BLPOP", "bl%d" % i, 5))
            time.sleep(0.05)
            ev("return redis.call('RPUSH',KEYS[1],'x')", ["bl%d" % i])
            t = time.time()
            check("blpop wake", (b.read(), time.time() - t < 1), (["bl%d" % i, "x"], True))
            b.send(("XREAD", "BLOCK", 5000, "STREAMS", "xs%d" % i, "$"))
            time.sleep(0.05)
            ev("return redis.call('XADD',KEYS[1],'*','a','1')", ["xs%d" % i])
            t = time.time()
            check("xread wake", (b.read()[0][0], time.time() - t < 1), ("xs%d" % i, True))
            b.close()
        # publish and keyspace events
        subs = [C() for _ in range(6)]
        for s in subs:
            s("SUBSCRIBE", "ch")
        check("publish count", ev("return redis.call('PUBLISH','ch','hey')"), 6)
        check("publish", [s.read() for s in subs], [["message", "ch", "hey"]] * 6)
        c("CONFIG", "SET", "notify-keyspace-events", "KEA")
        n = C()
        n("PSUBSCRIBE", "__keyevent@0__:set")
        for k in KEYS[:8]:
            ev(SET, [k], "n")
        check("keyspace events", sorted(n.read()[3] for _ in range(8)), sorted(KEYS[:8]))
        c("CONFIG", "SET", "notify-keyspace-events", "")
        # inside a transaction
        c("MULTI"), c("EVAL", SET, 1, "tx", "1"), c("GET", "tx")
        check("multi", c("EXEC"), ["OK", "1"])
        # the caller's ACL holds for every call
        c("ACL", "SETUSER", "bob", "on", ">pw", "~ok*", "+@all", "-del")
        bob = C()
        bob("AUTH", "bob", "pw")
        check("acl allowed", [bob("EVAL", "return redis.call('SET','ok%d','1')" % i, 0) for i in range(8)], ["OK"] * 8)
        denied = lambda r: all(isinstance(x, Err) and "NOPERM" in x for x in r)
        check("acl key", [bob("EVAL", "return redis.call('SET','no%d','1')" % i, 0) for i in range(8)], denied)
        check("acl command", [bob("EVAL", "return redis.call('DEL','ok%d')" % i, 0) for i in range(8)], denied)
        # many connections at once: nothing lost, nothing stuck
        errs = []

        def worker(w):
            try:
                x = C(timeout=20)
                for _ in range(10):
                    x.send(*[("EVAL", "return redis.call('INCR',KEYS[1])", 1, "ctr%d" % (i % 10)) for i in range(50)])
                    for _ in range(50):
                        r = x.read()
                        if not isinstance(r, int):
                            errs.append(r)
            except Exception as e:
                errs.append(repr(e))

        ts = [threading.Thread(target=worker, args=(w,)) for w in range(8)]
        [t.start() for t in ts]
        [t.join() for t in ts]
        check("concurrent errors", errs, [])
        check("concurrent total", sum(int(c("GET", "ctr%d" % i)) for i in range(10)), 4000)
        # global commands racing with keyed scripts and FCALLs (deadlock check)
        def mixed(w):
            try:
                x = C(timeout=20)
                for i in range(100):
                    x("FCALL", "fsize", 0)
                    x("FCALL", "fset", 1, KEYS[(i + w) % 40], "m")
                    x("DBSIZE")
            except Exception as e:
                errs.append(repr(e))

        ts = [threading.Thread(target=mixed, args=(w,)) for w in range(6)]
        [t.start() for t in ts]
        [t.join() for t in ts]
        check("mixed", errs, [])
        # durable when the reply arrives: the process dies right after it
        for k in KEYS:
            ev(SET, [k], "aof" + k)
        p.send_signal(signal.SIGKILL)
        p.wait()
        p = boot(shards, d, "--appendonly", "yes")
        c = C()
        check("aof", [c("GET", k) for k in KEYS], ["aof" + k for k in KEYS])
        check("aof db 3", (c("SELECT", 3), c("GET", "dbk")), ("OK", "db3"))
        c("SELECT", 0)
        check("flushall", c("EVAL", "return redis.call('FLUSHALL')", 0), "OK")
        check("flushed", (c("DBSIZE"), c("GET", "k1")), (0, None))
        p.send_signal(signal.SIGTERM)
        check("exit code", p.wait(20), 0)
    except Exception as e:
        check("battery stopped: %r" % e, False, True)
    finally:
        if p.poll() is None:
            p.kill()
            p.wait()


def raft(shards):
    ports = {1: PORT + 1, 2: PORT + 2, 3: PORT + 3}
    rp = {i: ports[i] + 10 for i in ports}
    ps = []
    try:
        for i in ports:
            d = os.path.join(BASE, "r%d-%d" % (shards, i))
            os.makedirs(d)
            ps.append(boot(shards, d, "--raft-node-id", str(i), "--raft-port", str(rp[i]), "--raft-peers",
                           ",".join("%d@127.0.0.1:%d" % (j, rp[j]) for j in ports if j != i), port=ports[i]))
        cs = {i: C(ports[i]) for i in ports}
        lead = None
        for _ in range(100):
            lead = next((i for i in cs if cs[i]("SET", "lead", "1") == "OK"), None)
            if lead:
                break
            time.sleep(0.1)
        check("raft leader", lead, lambda x: x is not None)
        for k in KEYS:
            check("raft eval", cs[lead]("EVAL", SET, 1, k, "r" + k), "OK")
        check("raft eval get", [cs[lead]("EVAL", GET, 1, k) for k in KEYS], ["r" + k for k in KEYS])
        want = ["r" + k for k in KEYS]
        for i in cs:
            for _ in range(50):
                got = [cs[i]("GET", k) for k in KEYS]
                if got == want:
                    break
                time.sleep(0.1)
            check("raft node %d%s" % (i, " (leader)" if i == lead else ""), got, want)
        f = next(i for i in cs if i != lead)
        check("raft follower refuses", cs[f]("EVAL", SET, 1, "k1", "x"), lambda r: isinstance(r, Err) and "READONLY" in r)
        check("raft flushall", cs[lead]("EVAL", "return redis.call('FLUSHALL')", 0), "OK")
        time.sleep(0.5)
        check("raft flushed", [cs[i]("DBSIZE") for i in cs], [0, 0, 0])
    except Exception as e:
        check("raft stopped: %r" % e, False, True)
    finally:
        for p in ps:
            p.kill()
            p.wait()


shutil.rmtree(BASE, ignore_errors=True)
os.makedirs(BASE)
for n in (1, 3, 4):
    before = fails
    battery(n)
    print("--shards %d: %s" % (n, "ok" if fails == before else "FAILED"))
for n in (1, 4):
    before = fails
    raft(n)
    print("raft --shards %d: %s" % (n, "ok" if fails == before else "FAILED"))
sys.exit(1 if fails else 0)
