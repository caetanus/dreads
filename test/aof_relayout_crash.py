#!/usr/bin/env python3
"""kill -9 at any point of a shard-count change must not lose or repeat data.

    python3 test/aof_relayout_crash.py BIN SCRATCH [PORT] [PAIRS, e.g. s1-s4,s4-t3]

strace kills the converting server at its 1st, 2nd, 3rd... rename / unlink /
fsync, each time from the same starting files, until a conversion gets through.
After each kill the server is started with the new count, and (from the same
wreck) with the old one: both must hold exactly the original data. RPUSH makes a
record replayed twice show. Needs strace.
"""
import os, shutil, socket, subprocess, sys, threading, time

BIN, BASE = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 17830
PAIRS = [tuple(p.split("-")) for p in (sys.argv[4] if len(sys.argv) > 4 else "s1-s4,s4-s1,s4-s2,s2-s4").split(",")]


class Client:
    def __init__(self, port):
        self.s = socket.create_connection(("127.0.0.1", port))
        self.s.settimeout(20)
        self.f = self.s.makefile("rb")

    def __call__(self, *args):
        args = [str(a).encode() for a in args]
        self.s.sendall(b"*%d\r\n" % len(args) + b"".join(b"$%d\r\n%s\r\n" % (len(a), a) for a in args))
        return self.read()

    def read(self):
        line = self.f.readline()
        if not line:
            raise EOFError
        t, v = line[:1], line[1:-2].decode()
        if t == b":":
            return int(v)
        if t in b"+-":
            return v
        if t == b"$":
            return None if v == "-1" else self.f.read(int(v) + 2)[:-2].decode()
        return None if v == "-1" else [self.read() for _ in range(int(v))]


CALLS = ("fsync", "rename", "unlink")


def boot(mode, port, d, call="", kill_at=0):
    """(process, client); the client is None when the server died on the way."""
    flag = {"s": "--shards", "t": "--threads"}[mode[0]]
    cmd = [BIN, "--port", str(port), flag, mode[1:], "--appendonly", "yes", "--dir", d]
    if kill_at:
        cmd = ["strace", "-f", "-qq", "-o", "/dev/null", "-e", "trace=" + call,
               "-e", "inject=%s:signal=KILL:when=%d" % (call, kill_at)] + cmd
    p = subprocess.Popen(cmd, stdout=open(d + "/log", "a"), stderr=subprocess.STDOUT, cwd=d)
    for _ in range(1000):
        if p.poll() is not None:
            return p, None
        try:
            c = Client(port)
            c("PING")
            return p, c
        except (OSError, EOFError):
            time.sleep(0.01)
    raise RuntimeError("no server: " + open(d + "/log").read()[-300:])


def stop(p, port):
    subprocess.run(["fuser", "-k", "-KILL", "%d/tcp" % port], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    p.wait()


def dump(c):
    out = {}
    for db in (0, 5):
        c("SELECT", db)
        for k in c("KEYS", "*"):
            out[db, k] = c("LRANGE", k, 0, -1) if k[0] == "l" else c("GET", k)
        out["n", db] = c("DBSIZE")
    c("SELECT", 0)
    out["acl"] = "ana" in " ".join(c("ACL", "LIST"))
    return out


bad = []


def pair(i, a, b):
    name, port = "%s -> %s" % (a, b), PORT + i
    top = os.path.join(BASE, "relayout-crash-%d" % port)
    shutil.rmtree(top, ignore_errors=True)
    os.makedirs(top + "/orig")
    p, c = boot(a, port, top + "/orig")
    for n in range(40):
        c("SET", "k%d" % n, "v%d" % n)
        c("RPUSH", "l%d" % n, 1, 2)
    c("SELECT", 5)
    for n in range(10):
        c("RPUSH", "l%d" % n, 5)
    c("ACL", "SETUSER", "ana", "on", ">pw", "~*", "+get")
    want = dump(c)
    stop(p, port)
    fails, k, points, calls = [], 0, 0, list(CALLS)
    while calls:
        k += 1
        wreck, d = top + "/wreck", top + "/try"
        shutil.rmtree(wreck, ignore_errors=True)
        shutil.copytree(top + "/orig", wreck)
        p, c = boot(b, port, wreck, calls[0], k)
        done = c is not None  # one more than this conversion makes
        points += not done
        stop(p, port)
        for then in (b, a):
            shutil.rmtree(d, ignore_errors=True)
            shutil.copytree(wreck, d)
            p, c = boot(then, port, d)
            got = dump(c) if c else {}
            stop(p, port)
            if got != want:
                diff = [x for x in set(want) | set(got) if want.get(x) != got.get(x)]
                fails.append((calls[0], k, then, len(diff), [(x, want.get(x), got.get(x)) for x in diff[:1]]))
        if done or k > 200:
            calls.pop(0)
            k = 0
    if fails or points < 3:
        bad.append(name)
        print("FAIL %s: %d bad starts after %d kill points, e.g. %r" % (name, len(fails), points, fails[:2]), flush=True)
    else:
        print("ok   %s: %d kill points" % (name, points), flush=True)


def guarded(i, a, b):
    try:
        pair(i, a, b)
    except Exception as e:
        bad.append(a + b)
        print("FAIL %s -> %s: %r" % (a, b, e), flush=True)


ts = [threading.Thread(target=guarded, args=(i, a, b)) for i, (a, b) in enumerate(PAIRS)]
[t.start() for t in ts]
[t.join() for t in ts]
sys.exit(1 if bad else 0)
