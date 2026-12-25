#!/usr/bin/env python3
# Regression: a script is ATOMIC. From its first redis.call on a shard until it
# ends, no other client's command runs there.
#
# Scripts run on their own thread and every redis.call visits the shard's thread:
# other clients used to be served between two calls, so a compare-and-delete
# script could delete a lock it no longer owned.
#
#   test/script_atomic.py <dreads-binary> <scratch-dir> [port]
#
# Boots the binary itself (ports port..port+29 and +10000 for raft); no
# dependencies. The six set-ups run side by side. Exit 0 = pass.
import os, shutil, socket, subprocess, sys, threading, time

BIN, BASE = sys.argv[1], sys.argv[2]
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 7431
fails = 0


class Err(str):
    def __radd__(self, other):  # summing replies: say which error came instead
        raise RuntimeError("the server said: " + str(self))


class C:
    def __init__(self, port=PORT, timeout=20):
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
            return None if int(v) < 0 else [self.read() for _ in range(int(v))]
        return Err(v) if t == b"-" else int(v) if t == b":" else v

    def __call__(self, *a):
        self.send(a)
        return self.read()


def check(name, got, want):
    global fails
    if not (want(got) if callable(want) else got == want):
        fails += 1
        print("  FAIL %s: got %r" % (name, got))


def start(shards, d, port, *args):
    os.makedirs(d, exist_ok=True)
    return subprocess.Popen([BIN, "--port", str(port), "--shards", str(shards), "--dir", d, *args],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def up(port):
    for _ in range(100):
        try:
            if C(port)("PING") == "PONG":
                return
        except (OSError, EOFError):
            pass
        time.sleep(0.1)
    raise RuntimeError("dreads did not start")


class Writers:
    """Connections (hence shards) that keep writing `cmds`, pipelined."""

    def __init__(self, port, cmds, n=6, depth=8):
        self.stop, self.errs = False, []
        self.ts = [threading.Thread(target=self.run, args=(port, cmds, depth)) for _ in range(n)]
        [t.start() for t in self.ts]

    def run(self, port, cmds, depth):
        try:
            c = C(port)
            while not self.stop:
                c.send(*(cmds * depth))
                for _ in range(len(cmds) * depth):
                    r = c.read()
                    if isinstance(r, Err):
                        self.errs.append(r)
        except Exception as e:
            self.errs.append(repr(e))

    def end(self, name):
        self.stop = True
        [t.join() for t in self.ts]
        check(name + ": writers", self.errs[:3], [])


# reads every key before and after `calls` more calls; 1 = something changed
SAME = """local a={} for i,k in ipairs(KEYS) do a[i]=redis.call('GET',k) end
for i=1,ARGV[1] do redis.call('GET',KEYS[1+i%#KEYS]) end
for i,k in ipairs(KEYS) do if redis.call('GET',k)~=a[i] then return 1 end end return 0"""
# the same, with writes: every INCR must see exactly the script's previous one
COUNT = """local v=redis.call('INCR',KEYS[1])
for i=1,ARGV[1] do if redis.call('INCR',KEYS[1])~=v+i then return 1 end end return 0"""
# keeps the script alive ~ARGV[1] calls past the point where the loop runs again
SPIN = "for i=1,ARGV[1] do redis.call('GET',KEYS[1]) end "


def isolation(port, reps):
    c = C(port)
    for k in ("a", "b", "c", "d"):
        c("SET", k, 0)
    w = Writers(port, [("INCR", k) for k in "abcd"])
    n = lambda s, keys, *argv: sum(c("EVAL", s, len(keys), *keys, *argv) for _ in range(reps))
    check("one key", n(SAME, ["a"], 50), 0)
    check("one key, long", sum(c("EVAL", SAME, 1, "a", 20000) for _ in range(3)), 0)
    check("four keys", n(SAME, ["a", "b", "c", "d"], 50), 0)
    check("own writes", n(COUNT, ["a"], 20), 0)
    w.end("isolation")


def lock(port):
    """The classic: release a lock only if it is still mine."""
    c, o = C(port), C(port)
    c("DEL", "lk")
    lost, stop = [], []

    def other():
        while not stop:
            o("SET", "lk", "me", "PX", 1)  # expires at once...
            o("SET", "lk", "you")  # ...and somebody else takes it
            if o("GET", "lk") != "you":
                lost.append(1)
            o("DEL", "lk")

    t = threading.Thread(target=other)
    t.start()
    for _ in range(3000):
        c("EVAL", "if redis.call('GET',KEYS[1])==ARGV[1] then return redis.call('DEL',KEYS[1]) end return 0", 1, "lk", "me")
    stop.append(1)
    t.join()
    check("lock deleted by a script that did not own it", len(lost), 0)


def order(port):
    """Commands put aside during a script keep their order within a connection."""
    stop = []

    def scripts():
        c = C(port)
        while not stop:
            c("EVAL", SPIN + "return 1", 1, "o1", 3000)

    ts = [threading.Thread(target=scripts) for _ in range(2)]
    [t.start() for t in ts]
    bad = []

    def client(w):
        c = C(port)
        ks = ["o1"] + ["o%d:%d" % (w, i) for i in range(7)]
        end = time.time() + 2
        n = 0
        while time.time() < end:
            n += 1
            c.send(*[x for k in ks[1:] for x in (("SET", k, n), ("GET", k), ("INCR", k), ("GET", k))])
            got = [c.read() for _ in range(28)]
            if got != ["OK", str(n), n + 1, str(n + 1)] * 7:
                bad.append(got)

    cs = [threading.Thread(target=client, args=(w,)) for w in range(6)]
    [t.start() for t in cs]
    [t.join() for t in cs]
    stop.append(1)
    [t.join() for t in ts]
    check("pipeline order", bad[:1], [])


def disk(out, stop):
    """The longest a small synced append takes meanwhile, with no server involved."""
    f = os.open(os.path.join(BASE, "probe"), os.O_CREAT | os.O_WRONLY | os.O_APPEND)
    while not stop:
        t = time.time()
        os.write(f, b"x" * 200)
        os.fdatasync(f)
        out.append(time.time() - t)
        time.sleep(0.002)
    os.close(f)


def fairness(port):
    """An endless queue of scripts on a key still lets its other clients through."""
    S = "for i=1,20 do redis.call('GET',KEYS[1]) end return 1"
    for _ in range(8):  # a turn in which the disk itself made everybody wait tells nothing
        w = Writers(port, [("EVAL", S, 1, "fair")], n=8, depth=16)
        waits, stop = [], []
        d = threading.Thread(target=disk, args=(waits, stop))
        d.start()
        time.sleep(0.2)
        cs, worst = [C(port) for _ in range(4)], 0
        for i in range(60):
            t = time.time()
            check("fair set", cs[i % 4]("SET", "fair", i), "OK")
            worst = max(worst, time.time() - t)
        stop.append(1)
        d.join()
        w.end("fairness")
        if worst < 0.25 or max(waits) < 0.1:
            break
        time.sleep(1)
    check("longest wait behind a queue of scripts (s), disk %.2f" % max(waits), round(worst, 2), lambda d: d < 0.25)


def standalone(shards):
    p = start(shards, os.path.join(BASE, "a%d" % shards), PORT, "--appendonly", "yes")
    try:
        up(PORT)
        c, k = C(), C()
        isolation(PORT, 300)
        lock(PORT)
        order(PORT)
        fairness(PORT)
        # a long script: the server answers PING, holds the key's clients, obeys KILL
        for i in range(shards * 2):
            key = "kill%d" % i
            c.send(("EVAL", "redis.call('SET',KEYS[1],'half') while true do redis.call('GET',KEYS[1]) end", 1, key))
            time.sleep(0.05)
            t = time.time()
            check("ping during a script", k("PING"), "PONG")
            check("ping is quick", time.time() - t, lambda d: d < 0.1)
            g = C()
            g.send(("GET", key))
            g.s.settimeout(0.2)
            try:
                check("a held client got an answer", g.read(), "nothing")
            except TimeoutError:
                pass
            check("kill", k("SCRIPT", "KILL"), "OK")
            check("killed", c.read(), lambda r: isinstance(r, Err) and "killed" in r)
            g = C()
            check("get after kill", g("GET", key), "half")
        check("nothing to kill", k("SCRIPT", "KILL"), lambda r: isinstance(r, Err))
        # a pure computation touches no shard and holds nobody
        c.send(("EVAL", "while true do end", 1, "x"))
        time.sleep(0.1)
        t = time.time()
        check("commands beside a computing script", [k("SET", "y%d" % i, 1) for i in range(20)], ["OK"] * 20)
        check("...quickly", time.time() - t, lambda d: d < 0.5)
        k("SCRIPT", "KILL"), c.read()
        # a blocked client never sees what a script pushed and took back
        for i in range(4):
            key = "q%d" % i
            b = C()
            b.send(("BLPOP", key, 0.4))
            time.sleep(0.05)
            c("EVAL", "redis.call('RPUSH',KEYS[1],'x') for i=1,20000 do redis.call('LLEN',KEYS[1]) end return redis.call('LPOP',KEYS[1])", 1, key)
            check("blpop", b.read(), None)
        # whole-keyspace commands inside a script, clients hopping meanwhile
        w = Writers(PORT, [("SET", "w%d" % i, 1) for i in range(16)])
        n = c("DBSIZE")
        for _ in range(100):
            r = c("EVAL", "redis.call('GET',KEYS[1]) local n=redis.call('DBSIZE') redis.call('GET',KEYS[2]) return n", 2, "w1", "w2")
            check("dbsize", r, lambda r: isinstance(r, int) and r >= n)
        w.end("dbsize")
        # MULTI/EXEC around a script: one unit
        if shards == 1:
            w = Writers(PORT, [("INCR", "m"), ("EVAL", "return redis.call('INCR',KEYS[1])", 1, "m")])
            for _ in range(200):
                c.send(("MULTI",), ("GET", "m"), ("EVAL", SPIN + "return redis.call('GET',KEYS[1])", 1, "m", 10), ("GET", "m"), ("EXEC",))
                r = [c.read() for _ in range(5)][-1]
                check("multi", len(set(r)), 1)
            w.end("multi")
        # databases above 15 belong to the other protocols
        check("select 17", c("EVAL", "redis.pcall('SELECT',17) redis.call('SET',KEYS[1],'here') return 1", 1, "sel"), 1)
        check("select 17 stayed", c("GET", "sel"), "here")
        # CLIENT PAUSE and the hold share the gate
        c("CLIENT", "PAUSE", 200, "WRITE")
        k.send(("SET", "pz", 1))
        check("script during a pause", C()("EVAL", "return redis.call('GET',KEYS[1])", 1, "none"), None)
        check("paused write", k.read(), "OK")
        check("alive", c("PING"), "PONG")
    finally:
        p.terminate()
        try:
            check("exit", p.wait(15), 0)
        except subprocess.TimeoutExpired:
            p.kill()
            check("exit", "hung", 0)


def onecpu(shards):
    """Server and Lua thread on one CPU: requests queue instead of being served inline."""
    os.sched_setaffinity(0, {min(os.sched_getaffinity(0))})
    standalone(shards)


def raft(shards):
    ports = [PORT, PORT + 1, PORT + 2]
    ps = []
    for i, port in enumerate(ports):
        peers = ",".join("%d@127.0.0.1:%d" % (j + 1, q + 10000) for j, q in enumerate(ports) if j != i)
        ps.append(start(shards, os.path.join(BASE, "r%d-%d" % (shards, i)), port,
                        "--raft-node-id", str(i + 1), "--raft-port", str(port + 10000), "--raft-peers", peers))
    try:
        [up(q) for q in ports]
        lead = None
        for _ in range(100):
            for q in ports:
                if C(q)("SET", "probe", 1) == "OK":
                    lead = q
            if lead:
                break
            time.sleep(0.1)
        check("leader", lead is not None, True)
        time.sleep(0.5)
        isolation(lead, 40)
        order(lead)
        fairness(lead)
        # a follower's script reads one state while the log keeps coming
        f = C([q for q in ports if q != lead][0])
        w = Writers(lead, [("INCR", k) for k in "abcd"])
        check("follower one key", sum(f("EVAL", SAME, 1, "a", 200) for _ in range(100)), 0)
        check("follower long", f("EVAL", SAME, 1, "a", 20000), 0)
        w.end("follower")
        c = C(lead)
        want = [c("GET", k) for k in "abcd"]
        for _ in range(50):
            got = [f("GET", k) for k in "abcd"]
            if got == want:
                break
            time.sleep(0.1)
        check("follower caught up", got, want)
    finally:
        [p.terminate() for p in ps]
        for p in ps:
            try:
                p.wait(15)
            except subprocess.TimeoutExpired:
                p.kill()
                check("raft exit", "hung", 0)


ALL = ["standalone1", "standalone3", "standalone4", "onecpu1", "raft1", "raft4"]
if len(sys.argv) < 5:  # one process per set-up
    ps = [subprocess.Popen([sys.executable, __file__, BIN, os.path.join(BASE, n), str(PORT + 5 * i), n]) for i, n in enumerate(ALL)]
    sys.exit(any([p.wait() for p in ps]))
for name, fn, args in [("standalone", standalone, 1), ("standalone", standalone, 3), ("standalone", standalone, 4), ("onecpu", onecpu, 1),
                       ("raft", raft, 1), ("raft", raft, 4)]:
    for x in os.listdir(BASE) if os.path.isdir(BASE) else []:
        if x in ("a1", "a3", "a4") or x.startswith(("r1-", "r4-")):
            shutil.rmtree(os.path.join(BASE, x))
    if name + str(args) != sys.argv[4]:
        continue
    before, t = fails, time.time()
    try:
        fn(args)
    except Exception as e:
        fails += 1
        print("  FAIL %s: %r" % (name, e))
    print("%s, %d shard(s): %s (%.0fs)" % (name, args, "ok" if fails == before else "FAILED", time.time() - t), flush=True)
sys.exit(fails != 0)
