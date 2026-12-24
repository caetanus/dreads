#!/usr/bin/env python3
"""What other clients send while a script holds a shard: all of it is answered, and the
server lives on. And a follower's snapshot made then has the writes put aside meanwhile.

INFO used to stop a server for good; ACL SETUSER (several shards) and RAFT COMPACT were
never answered; the snapshot lacked a shard's last writes, seen after a restart.

while_script.py BIN DIR [PORT]     Uses PORT..PORT+39 and +100. Each case has a server of
its own; they run at the same time.
"""
import os, shutil, socket, subprocess, sys, threading, time

BIN, BASE = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 20700
KEYS = ["k%d" % i for i in range(64)]
# holds the shards of its keys for about half a second, calling now and then (its clock
# stands still, so it counts)
SCRIPT = "local n=0 repeat n=n+1 for i=1,50000 do end redis.call(ARGV[1],KEYS[n%#KEYS+1]) until n==600 return n"
fails = []


class C:
    def __init__(self, port, timeout=8):
        self.s = socket.create_connection(("127.0.0.1", port), timeout)
        self.f = self.s.makefile("rb")

    def read(self):
        l = self.f.readline()
        if not l:
            raise EOFError
        if l[:1] == b"$":
            return None if l[1:2] == b"-" else self.f.read(int(l[1:]) + 2)[:-2]
        if l[:1] == b"*":
            return [self.read() for _ in range(int(l[1:]))]
        return l[:-2]

    def many(self, *cmds):
        self.s.sendall(b"".join(b"*%d\r\n" % len(a) + b"".join(b"$%d\r\n%s\r\n" % (len(str(x)), str(x).encode()) for x in a) for a in cmds))
        return [self.read() for _ in cmds]

    def __call__(self, *a):
        return self.many(a)[0]


def spawn(port, *args, wipe=True):
    d = os.path.join(BASE, "wscript-%d" % port)
    if wipe:
        shutil.rmtree(d, ignore_errors=True)
        os.makedirs(d)
    p = subprocess.Popen([BIN, "--port", str(port), "--dir", d, *args], stdout=open(d + "/log", "a"), stderr=subprocess.STDOUT)
    for _ in range(200):
        try:
            C(port)("PING")
            return p
        except OSError:
            time.sleep(.05)
    raise RuntimeError("no answer on port %d" % port)


def script(port, keys, bad, call="INCR"):
    """Starts one; join() waits for its end."""
    def run():
        try:
            r = C(port, 15)("EVAL", SCRIPT, len(keys), *keys, call)
            if r[:1] != b":":
                bad.append("script: %r" % r)
        except Exception as e:
            bad.append("script: %r" % e)

    t = threading.Thread(target=run)
    t.start()
    time.sleep(.1)
    return t


def answered(port, shards, cmd):
    name, bad, p = "%s shard(s), %s" % (shards, " ".join(cmd)), [], spawn(port, "--shards", shards, "--appendonly", "yes")
    try:
        c = C(port)
        sha = c("SCRIPT", "LOAD", "return 1").decode()
        cmd = [sha if a == "SHA" else a for a in cmd]

        def ask():
            try:
                C(port)(*cmd)
            except Exception as e:
                bad.append(repr(e))

        for _ in range(3):
            t = script(port, KEYS[:8], bad)
            asks = [threading.Thread(target=ask) for _ in range(6)]
            [a.start() for a in asks], [a.join() for a in asks], t.join()
            if bad:
                break
        C(port, 3).many(("PING",), *[("GET", k) for k in KEYS[:8]])
    except Exception as e:
        bad.append("afterwards: %r" % e)
    finally:
        p.kill()
    report(name, bad)


def snapshot(port):
    ports, ps, bad = [port, port + 1, port + 2], {}, []

    def start(p, wipe=True):
        i = ports.index(p)
        peers = ",".join("%d@127.0.0.1:%d" % (j + 1, q + 100) for j, q in enumerate(ports) if j != i)
        ps[p] = spawn(p, "--shards", "4", "--raft-node-id", str(i + 1), "--raft-port", str(p + 100), "--raft-peers", peers, wipe=wipe)

    def stale(p, v):
        for _ in range(60):
            got = C(p).many(*[("GET", k) for k in KEYS])
            if all(g == b"%d" % v for g in got):
                return None
            time.sleep(.05)
        return "%d of %d keys old or missing" % (sum(g != b"%d" % v for g in got), len(KEYS))

    try:
        for p in ports:
            start(p)
        lead = 0
        for _ in range(200):
            l = C(ports[0])("RAFT", "LEADER")
            lead = int(l[1:])
            if lead:
                break
            time.sleep(.1)
        lead = ports[lead - 1]
        c, f = C(lead), [p for p in ports if p != lead][0]
        c.many(*[("SET", k, 0) for k in KEYS], *[("SET", k + "n", 0) for k in KEYS])
        for r in range(1, 5):
            t = script(f, KEYS[r:r + 1], bad, "GET")
            c.many(*[("SET", k, r) for k in KEYS])
            if C(f)("RAFT", "COMPACT") != b"+OK":
                bad.append("RAFT COMPACT refused")
            t.join()
            time.sleep(.2)
            ps[f].kill(), ps[f].wait()
            start(f, wipe=False)
            old = stale(f, r)
            if old:
                bad.append("round %d, after a restart: %s" % (r, old))
                break
        # and while writes keep coming: each runs once, whatever the snapshot was made of
        end = time.time() + 3
        n = [0]

        def add():
            x = C(lead)
            while time.time() < end:
                x.many(*[("INCR", k + "n") for k in KEYS])
                n[0] += 1

        t = threading.Thread(target=add)
        t.start()
        while time.time() < end:
            C(f)("RAFT", "COMPACT")
        t.join()
        time.sleep(.3)
        ps[f].kill(), ps[f].wait()
        start(f, wipe=False)
        want = b"%d" % n[0]
        for _ in range(100):
            got = C(f).many(*[("GET", k + "n") for k in KEYS])
            if got == [want] * len(KEYS):
                break
            time.sleep(.05)
        else:
            bad.append("INCR under RAFT COMPACT: want %r, %d keys differ, e.g. %r" % (want, sum(g != want for g in got), [g for g in got if g != want][:3]))
    except Exception as e:
        bad.append(repr(e))
    finally:
        [p.kill() for p in ps.values()]
    report("raft, snapshot of a follower", bad)


def report(name, bad):
    print("FAIL" if bad else "ok  ", name, "; ".join(bad[:3]), flush=True)
    fails.extend(bad)


CMDS = [("INFO",), ("ACL", "SETUSER", "u", "on"), ("BGREWRITEAOF",), ("EVALSHA", "SHA", "0"), ("SCRIPT", "EXISTS", "SHA"),
        ("CONFIG", "SET", "maxmemory", "0"), ("FLUSHALL",), ("PUBLISH", "a", "b")]
if __name__ == "__main__":
    ts = [threading.Thread(target=snapshot, args=(PORT + 30,))]
    ts += [threading.Thread(target=answered, args=(PORT + 10 * i + j, s, c)) for i, s in enumerate(("1", "4")) for j, c in enumerate(CMDS)]
    [t.start() for t in ts], [t.join() for t in ts]
    sys.exit(bool(fails))
