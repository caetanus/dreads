#!/usr/bin/env python3
"""Cluster mode, two nodes: every command goes to the node of its keys, wherever they
are among the arguments, and to no other; and COMMAND says where they are.

    python3 test/cluster.py BIN DIR PORT      (uses PORT .. PORT+7)
"""
import os, shutil, socket, subprocess, sys, time

BIN, DIR, PORT = sys.argv[1], sys.argv[2], int(sys.argv[3])
MOVED, CROSS, HERE = "moved", "cross", "here"


class C:
    def __init__(s, port):
        s.s = socket.create_connection(("127.0.0.1", port), 10)
        s.f = s.s.makefile("rb")

    def read(s):
        l = s.f.readline()
        if not l:
            raise EOFError("connection closed")
        t, l = l[:1], l[1:-2]
        if t in b"*>~":
            return None if l == b"-1" else [s.read() for _ in range(int(l))]
        if t == b"$":
            return None if l == b"-1" else s.f.read(int(l) + 2)[:-2]
        return t + l

    def many(s, *cmds):
        s.s.sendall(b"".join(b"*%d\r\n" % len(c) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in (str(y).encode() for y in c)) for c in cmds))
        return [s.read() for _ in cmds]

    def __call__(s, *a):
        return s.many(a)[0]


# K a key, L another of its slot, X one of the other node
CMDS = ["SET K 1", "GET K", "MGET K L", "MSET K 1 L 2", "DEL K L", "EVAL return(1) 1 K", "EVAL return(1) 2 K L", "EVAL_RO return(1) 1 K",
        "EVALSHA abc 1 K", "FCALL f 1 K", "LMPOP 2 K L LEFT", "ZUNION 2 K L", "ZUNIONSTORE K 1 L", "BITOP AND K L", "XREAD COUNT 1 STREAMS K 0",
        "XREADGROUP GROUP g c STREAMS K >", "XINFO STREAM K", "XGROUP CREATE K g 0", "OBJECT ENCODING K", "MEMORY USAGE K",
        "SORT K", "SORT K STORE L", "WATCH K", "SPUBLISH K m", "SMOVE K L m", "RENAME K L", "BLPOP K L 0.01"]
CROSSED = ["MGET K X", "MSET K 1 X 1", "EVAL return(1) 2 K X", "LMPOP 2 K X LEFT", "ZUNIONSTORE K 1 X", "SORT K STORE X", "RENAME K X", "WATCH K X"]
ANYWHERE = ["PING", "EVAL return(1) 0", "DBSIZE", "KEYS *", "SCAN 0", "OBJECT HELP", "MEMORY DOCTOR", "XINFO HELP", "COMMAND COUNT", "SCRIPT LOAD return(1)", "CLUSTER INFO"]
KEYS = {"get": [1, 1, 1], "mset": [1, -1, 2], "blpop": [1, -2, 1], "rename": [1, 2, 1], "bitop": [2, -1, 1], "xread": [0, 0, 0], "spublish": [1, 1, 1], "ping": [0, 0, 0]}


def run(name, extra, base):
    nodes, ps, bad = "0-8191@127.0.0.1:%d,8192-16383@127.0.0.1:%d" % (base, base + 1), [], []
    for p in (base, base + 1):
        d = "%s/cluster-%d" % (DIR, p)
        shutil.rmtree(d, ignore_errors=True), os.makedirs(d)
        ps.append(subprocess.Popen([BIN, "--port", str(p), "--dir", d, "--cluster-enabled", "yes", "--cluster-nodes", nodes] + extra,
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
    try:
        cs = []
        for p in (base, base + 1):
            for _ in range(200):
                try:
                    cs.append(C(p))
                    break
                except OSError:
                    time.sleep(.05)
        slot = lambda k: int(cs[0]("CLUSTER", "KEYSLOT", k)[1:])
        of = {0: [], 1: []}
        for i in range(40):
            of[slot("{t%d}" % i) > 8191].append("{t%d}" % i)

        def what(r):
            return MOVED if isinstance(r, bytes) and r.startswith(b"-MOVED") else CROSS if isinstance(r, bytes) and r.startswith(b"-CROSSSLOT") else HERE

        for side in (0, 1):
            for tag, other in list(zip(of[side], of[1 - side]))[:6]:
                fill = lambda cmd: [{"K": tag + "a", "L": tag + "b", "X": other + "x"}.get(w, w) for w in cmd.split()]
                for cmds, home, away in ((CMDS, HERE, MOVED), (CROSSED, CROSS, CROSS), (ANYWHERE, HERE, HERE)):
                    for cmd in cmds:
                        for c, want in ((cs[side], home), (cs[1 - side], away)):
                            r = c(*fill(cmd))
                            if what(r) != want:
                                bad.append("%s on the %s node: %s, not %s (%.80r)" % (cmd, "other" if c is cs[1 - side] else "right", what(r), want, r))
                            elif want == MOVED and r != b"-MOVED %d 127.0.0.1:%d" % (slot(tag), base + side):
                                bad.append("%s: %r" % (cmd, r))
                            c("UNWATCH")
                # a transaction with another node's key: nothing of it runs
                r = cs[side].many(("MULTI",), ("SET", tag + "tx", 1), ("SET", other + "tx", 1), ("EXEC",), ("EXISTS", tag + "tx"))
                if what(r[2]) != MOVED or not r[3].startswith(b"-EXECABORT") or r[4] != b":0":
                    bad.append("transaction: %s" % r)
        a = cs[0]
        r = a.many(("PING",), ("CLUSTER", "INFO"), ("PING",))
        if r[0] != b"+PONG" or b"cluster_state:ok" not in r[1] or r[2] != b"+PONG":
            bad.append("CLUSTER INFO in a pipeline: %.80r" % r)
        ids = [c("CLUSTER", "MYID") for c in cs]
        shards = a("CLUSTER", "SHARDS")
        if [s[1] for s in shards] != [[b":0", b":8191"], [b":8192", b":16383"]] or [s[3][0][1] for s in shards] != ids:
            bad.append("CLUSTER SHARDS: %.200r" % shards)
        if [s[2][2] for s in a("CLUSTER", "SLOTS")] != ids or [l.split()[0] for l in a("CLUSTER", "NODES").splitlines()] != ids:
            bad.append("ids differ between MYID, SLOTS and NODES")
        every = {e[0].decode(): e for e in a("COMMAND")}
        for k, v in KEYS.items():
            if [int(x[1:]) for x in every[k][3:6]] != v:
                bad.append("COMMAND, %s: %s" % (k, every[k][3:6]))
        if b":%d" % len(every) != a("COMMAND", "COUNT") or len(a("COMMAND", "LIST")) != len(every):
            bad.append("COMMAND, COUNT and LIST do not agree")
        i = a("COMMAND", "INFO", "GET", "nosuch", "object|encoding")
        if i[0] != every["get"] or i[1] is not None or i[2][3:6] != [b":2", b":2", b":1"]:
            bad.append("COMMAND INFO: %.200r" % i)
        for cmd, want in (("MSET a 1 b 2", [b"a", b"b"]), ("EVAL x 2 a b c", [b"a", b"b"]), ("XREAD COUNT 1 STREAMS a b 0 0", [b"a", b"b"]), ("LMPOP 1 a LEFT", [b"a"])):
            if a("COMMAND", "GETKEYS", *cmd.split()) != want:
                bad.append("GETKEYS %s: %s" % (cmd, a("COMMAND", "GETKEYS", *cmd.split())))
    except (EOFError, OSError) as e:
        bad.append(repr(e))
    finally:
        for p in ps:
            p.kill(), p.wait()
    for b in bad[:10]:
        print("  FAIL %s: %s" % (name, b))
    print("%s %s" % ("FAIL (%d)" % len(bad) if bad else "ok  ", name))
    return not bad


sys.exit(not all([run("1", [], PORT), run("4", ["--shards", "4"], PORT + 4)]))
