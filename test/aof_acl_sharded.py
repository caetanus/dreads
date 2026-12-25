#!/usr/bin/env python3
"""Users, whatever shard the client was on, come back from the log as they were.

    python3 test/aof_acl_sharded.py BIN SCRATCH [PORT] [FROM-TO,...]

Each change to a user goes through a new connection, which the kernel hands to
any shard: created, changed, deleted, recreated. A deleted user must not return.
"""
import os, shutil, socket, subprocess, sys, threading, time

BIN, BASE = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 17860
PAIRS = [tuple(p.split("-")) for p in (sys.argv[4] if len(sys.argv) > 4 else "4-4,4-2,2-4,4-1,1-4").split(",")]
bad = []


def cmd(port, *args):
    with socket.create_connection(("127.0.0.1", port)) as s:
        s.settimeout(10)
        s.sendall(b"*%d\r\n" % len(args) + b"".join(b"$%d\r\n%s\r\n" % (len(a), a.encode()) for a in args))
        out = b""
        while not out.endswith(b"\r\n") or (out[:1] == b"*" and out.count(b"\r\n") < 1 + 2 * int(out[1:out.index(b"\r")])):
            out += s.recv(65536)
        return out.decode()


def boot(n, port, d, rewrite=False):
    p = subprocess.Popen([BIN, "--port", str(port), "--shards", n, "--appendonly", "yes", "--dir", d],
                         stdout=open(d + "/log", "a"), stderr=subprocess.STDOUT, cwd=d)
    for _ in range(1500):  # (a change of layout waits for the disk)
        try:
            cmd(port, "PING")
            return p
        except OSError:
            time.sleep(0.02)
    p.kill(), p.wait()
    raise RuntimeError("no server")


def users(port):
    return sorted(x for x in cmd(port, "ACL", "LIST").split("\r\n") if x.startswith("user "))


def pair(i, a, b):
    port, d = PORT + i, os.path.join(BASE, "acl-%d" % (PORT + i))
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    p = boot(a, port, d)
    for n in range(24):
        u = "u%d" % n
        cmd(port, "ACL", "SETUSER", u, "on", ">p", "~a*", "+get")
        if n % 4 > 0:
            cmd(port, "ACL", "SETUSER", u, "~b%d*" % n, "-get", "+set")
        if n % 4 > 1:
            cmd(port, "ACL", "DELUSER", u)
        if n % 4 > 2:
            cmd(port, "ACL", "SETUSER", u, "off", "~c*", "+del")
        if n == 12:
            cmd(port, "BGREWRITEAOF")
            time.sleep(.5)  # (it ends beside us)
    want = users(port)
    for step in (1, 2):
        p.kill()
        p.wait()
        p = boot(b, port, d)
        got = users(port)
        if got != want:
            bad.append((a, b))
            print("FAIL %s -> %s, restart %d: back from the dead or changed %d, missing %d, e.g. %r"
                  % (a, b, step, len(set(got) - set(want)), len(set(want) - set(got)), (sorted(set(got) ^ set(want)))[:2]), flush=True)
            break
    else:
        print("ok   %s -> %s (%d users)" % (a, b, len(want)), flush=True)
    p.kill()
    p.wait()


done = []  # a thread that dies on an exception is a failure too
ts = [threading.Thread(target=lambda *a: (pair(*a), done.append(a)), args=(i, a, b)) for i, (a, b) in enumerate(PAIRS)]
[t.start() for t in ts]
[t.join() for t in ts]
sys.exit(1 if bad or len(done) != len(PAIRS) else 0)
