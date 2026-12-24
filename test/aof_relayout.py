#!/usr/bin/env python3
"""A change of the shard count must not lose or invent data.

    python3 test/aof_relayout.py BIN SCRATCH [PORT]

Writes a history full of commands whose keys end up on different shards after
the change (MSET, SINTERSTORE, RENAME, SWAPDB, DEL k1 k2..., FLUSHALL, other dbs, TTLs,
a user, a Search index), restarts with another shard count and compares the whole keyspace; then
restarts once more with the same count. The pairs run in parallel.
"""
import os, shutil, socket, subprocess, sys, threading, time

BIN, BASE = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 17780
PAIRS = [("s1", "s4"), ("s4", "s1"), ("s4", "s8"), ("s8", "s3"), ("s1", "s1")]
if len(sys.argv) > 4:
    PAIRS = [tuple(p.split("-")) for p in sys.argv[4].split(",")]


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


def boot(mode, port, d):
    flag = {"s": "--shards", "t": "--threads"}[mode[0]]
    p = subprocess.Popen([BIN, "--port", str(port), flag, mode[1:], "--appendonly", "yes", "--dir", d],
                         stdout=open(d + "/log", "a"), stderr=subprocess.STDOUT, cwd=d)
    for _ in range(200):
        try:
            return p, Client(port)
        except OSError:
            if p.poll() is not None:
                break
            time.sleep(0.05)
    raise RuntimeError("no server (%s): %s" % (mode, open(d + "/log").read()[-300:]))


def history(c, single, search):
    c("SET", "ghost", "1")
    c("FLUSHALL")
    if search:
        c("FT.CREATE", "ix", "PREFIX", 1, "doc:", "SCHEMA", "t", "TAG")
    keys = ["k%d" % i for i in range(60)]
    if single:  # any keys go together on one instance (and MSET/DEL under threads)
        c("MSET", *sum([[k, "v" + k] for k in keys], []))
        c("DEL", *keys[:20])
    else:
        for k in keys[20:]:
            c("SET", k, "v" + k)
    for i in range(30):
        c("SADD", "s%d" % i, "a", "b", i)
        c("RPUSH", "l%d" % i, 1, 2, 3)
        c("LPOP", "l%d" % i)
        c("INCR", "n%d" % (i % 7))
    if single == "s1":
        for i in range(0, 20, 2):
            c("SINTERSTORE", "i%d" % i, "s%d" % i, "s%d" % (i + 1))
            c("RENAME", "k%d" % (20 + i), "moved%d" % i)
        c("SELECT", 7)
        c("MSET", "sw1", 1, "sw2", 2)
        c("SWAPDB", 7, 5)
    for i in range(20):
        c("HSET", "doc:%d" % i, "t", "ab"[i % 2])
    c("SELECT", 5)
    c("HSET", "h", "f", 1, "g", 2)
    c("SELECT", 0)
    c("SET", "ttl", "x", "EX", 1000)
    c("ACL", "SETUSER", "ana", "on", ">pw", "~*", "+get")


def dump(c, search):
    out = {}
    if search:
        out["ft"] = c("FT.SEARCH", "ix", "@t:{a}", "LIMIT", 0, 0)
    for db in (0, 5):
        c("SELECT", db)
        for k in c("KEYS", "*"):
            t = c("TYPE", k)
            out[db, k] = {"string": lambda: c("GET", k), "set": lambda: sorted(c("SMEMBERS", k)),
                          "list": lambda: c("LRANGE", k, 0, -1), "hash": lambda: sorted(c("HGETALL", k))}[t]()
        # what KEYS lists must also be reachable by its key
        out["n", db] = c("DBSIZE")
    c("SELECT", 0)
    out["ttl"] = c("TTL", "ttl") > 900
    out["acl"] = "ana" in " ".join(c("ACL", "LIST"))
    return out


bad = []


def pair(i, a, b):
    name = "%s -> %s" % (a, b)
    d = os.path.join(BASE, "relayout-%d" % i)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    p = None
    search = a[0] + b[0] == "ss"  # no Search under the threads policy
    try:
        p, c = boot(a, PORT + i, d)
        history(c, "s1" if a == "s1" else a[0] == "t", search)
        want = dump(c, search)
        time.sleep(0.05)
        p.kill()  # everything answered is with the kernel already
        p.wait()
        for step in ("first", "second"):
            p, c = boot(b, PORT + i, d)
            got = dump(c, search)
            if got != want:
                diff = [k for k in set(want) | set(got) if want.get(k) != got.get(k)]
                bad.append(name)
                print("FAIL %s, %s restart: %d differences, e.g. %r" % (name, step, len(diff), diff[:4]), flush=True)
                break
            c("INCR", "n0")
            want = dump(c, search)
            p.kill()
            p.wait()
        else:
            print("ok   %s (%d keys)" % (name, want["n", 0] + want["n", 5]), flush=True)
    except Exception as e:
        bad.append(name)
        print("FAIL %s: %r" % (name, e), flush=True)
    finally:
        if p is not None and p.poll() is None:
            p.kill()
            p.wait()


ts = [threading.Thread(target=pair, args=(i, a, b)) for i, (a, b) in enumerate(PAIRS)]
[t.start() for t in ts]
[t.join() for t in ts]
sys.exit(1 if bad else 0)
