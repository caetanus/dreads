#!/usr/bin/env python3
"""BIN DIR PORT [MODE]. What a write command did, no more and no less: one that changed
nothing aborts no WATCH, tells no client that caches the key and is not logged; what one
did change is all there after kill -9. PORT..PORT+9, +100 (raft)."""
import os, shutil, socket, subprocess, sys, time
BIN, BASE, PORT = sys.argv[1], sys.argv[2], int(sys.argv[3])
raft = lambda p: ["--raft-node-id", "1", "--raft-peers", "1=127.0.0.1:%d" % (p + 100), "--raft-port", str(p + 100)]
MODES = {"1": lambda p: [], "4": lambda p: ["--shards", "4"], "raft": raft, "raft4": lambda p: ["--shards", "4"] + raft(p),
         "4to3": lambda p: ["--shards", "4"]}
if os.path.exists(BIN) and b"dreads threads policy:" in open(BIN, "rb").read():
    MODES["T4"] = lambda p: ["--threads", "4"]
AFTER = {"4to3": ["--shards", "3"]}  # it comes back with these

# setup; the command; does it change key k? (as Redis and Valkey have it). '' is an empty argument
CASES = [l.split(" ; ") for l in """
SET k abc ; SETNX k q ; 0
- ; SETNX k q ; 1
SET k abc ; SET k q NX ; 0
SET k abc ; SET k q NX GET ; 0
- ; SET k q NX GET ; 1
- ; SET k q XX ; 0
SET k abc ; SET k q XX PX 90000 ; 1
SET k abc ; SET k abc ; 1
SET k abc ; MSETNX k 1 k:o 2 ; 0
SET k abc ; SETRANGE k 0 '' ; 0
- ; SETRANGE k 3 x ; 1
SET k abc ; PERSIST k ; 0
SET k abc PX 90000 ; PERSIST k ; 1
- ; DEL k ; 0
SET k abc ; DEL k:n k ; 1
- ; UNLINK k ; 0
- ; EXPIRE k 90 ; 0
SET k abc ; EXPIRE k 90 XX ; 0
SET k abc PX 90000 ; EXPIRE k 80 GT ; 0
SET k abc ; EXPIRE k 90 ; 1
SET k abc ; GETEX k ; 0
SET k abc ; GETEX k PERSIST ; 0
SET k abc PX 90000 ; GETEX k PERSIST ; 1
SET k abc ; GETEX k EX 90 ; 1
SET k abc ; GETEX k PXAT 4000000000000 ; 1
- ; GETDEL k ; 0
SET k abc ; GETDEL k ; 1
SET k abc ; COPY k:n k ; 0
SET k abc ; COPY k k:c ; 0
MSET k abc k:a 1 ; RENAMENX k:a k ; 0
MSET k abc k:a 1 ; COPY k:a k ; 0
MSET k abc k:a 1 ; COPY k:a k REPLACE ; 1
MSET k abc k:a 1 ; RENAME k:a k ; 1
SET k 5 ; INCR k ; 1
SET k 1.5 ; INCRBYFLOAT k 1.1 ; 1
SET k abc ; SETBIT k 0 0 ; 0
SET k abc ; SETBIT k 1 0 ; 1
SET k abc ; BITFIELD k GET u8 0 ; 0
SET k abc ; BITFIELD k SET u8 0 9 ; 1
- ; BITOP AND k k:1 k:2 ; 0
SET k abc ; BITOP AND k k:1 k:2 ; 1
HSET k f v ; HSETNX k f w ; 0
HSET k f v ; HDEL k n ; 0
HSET k f v g w ; HDEL k g ; 1
HSET k f v ; HSET k f v ; 1
HSET k f v ; HINCRBYFLOAT k n 1.5 ; 1
HSET k f v ; HPERSIST k FIELDS 1 f ; 0
HSET k f v ; HEXPIRE k 90 XX FIELDS 1 f ; 0
HSET k f v ; HEXPIRE k 90 FIELDS 1 n ; 0
HSET k f v g w ; HEXPIRE k 90 FIELDS 2 f g ; 1
HSET k f v g w ; HGETEX k EX 90 FIELDS 1 f ; 1
HSET k f v g w ; HGETEX k PXAT 4000000000000 FIELDS 2 f g ; 1
HSET k f v ; HGETEX k FIELDS 1 f ; 0
- ; LPUSHX k a ; 0
- ; LPOP k ; 0
- ; RPOP k ; 0
RPUSH k a b ; LPOP k 0 ; 0
RPUSH k a b ; LPOP k 5 ; 1
RPUSH k a b ; LREM k 0 z ; 0
RPUSH k a b a ; LREM k 1 a ; 1
RPUSH k a b ; LTRIM k 0 -1 ; 0
RPUSH k a b c ; LTRIM k 1 1 ; 1
RPUSH k a b ; LINSERT k BEFORE z q ; 0
RPUSH k a b ; LINSERT k BEFORE b q ; 1
RPUSH k a b ; LSET k 0 a ; 1
- ; LMOVE k k:2 LEFT RIGHT ; 0
RPUSH k a b c ; LMOVE k k LEFT RIGHT ; 1
- ; LMPOP 1 k LEFT ; 0
RPUSH k a b ; LMPOP 2 k:n k LEFT ; 1
RPUSH k a b ; BLPOP k 1 ; 1
RPUSH k a b ; BLMOVE k k:2 LEFT RIGHT 1 ; 1
RPUSH k b a ; SORT k ALPHA ; 0
RPUSH k b a ; SORT k ALPHA STORE k ; 1
SADD k a b ; SADD k a ; 0
SADD k a b ; SADD k a c ; 1
SADD k a b ; SREM k z ; 0
SADD k a ; SREM k a ; 1
- ; SPOP k ; 0
SADD k a b c d ; SPOP k 2 ; 1
SADD k a b ; SMOVE k k:2 z ; 0
SADD k a b ; SMOVE k k a ; 0
SADD k a b ; SMOVE k k:2 a ; 1
- ; SINTERSTORE k k:1 k:2 ; 0
SADD k a ; SINTERSTORE k k:1 k:2 ; 1
ZADD k 1 a 2 b ; ZADD k 1 a ; 0
ZADD k 1 a 2 b ; ZADD k NX 9 a ; 0
ZADD k 1 a 2 b ; ZADD k XX 9 q ; 0
ZADD k 1 a 2 b ; ZADD k GT 0 a ; 0
ZADD k 1 a 2 b ; ZADD k 7 a ; 1
ZADD k 1 a 2 b ; ZREM k z ; 0
ZADD k 1 a 2 b ; ZINCRBY k 0 a ; 0
ZADD k 1 a 2 b ; ZINCRBY k 0 z ; 1
- ; ZPOPMIN k ; 0
ZADD k 1 a 2 b ; ZPOPMIN k ; 1
ZADD k 1 a 2 b ; ZREMRANGEBYSCORE k 50 60 ; 0
ZADD k 1 a 2 b ; ZREMRANGEBYRANK k 0 0 ; 1
- ; ZRANGESTORE k k:n 0 -1 ; 0
- ; ZMPOP 1 k MIN ; 0
- ; ZUNIONSTORE k 1 k:n ; 0
ZADD k 1 a ; ZUNIONSTORE k 1 k:n ; 1
GEOADD k 1 1 a ; GEOADD k 1 1 a ; 0
GEOADD k 1 1 a ; GEORADIUS k 1 1 10 km ; 0
XADD k 1-1 f v ; XDEL k 5-5 ; 0
XADD k 1-1 f v ; XTRIM k MAXLEN 10 ; 0
XADD k 1-1 f v ; XTRIM k MAXLEN 0 ; 1
- ; XADD k NOMKSTREAM * f v ; 0
XADD k 1-1 f v ; XADD k * f w ; 1
XADD k 1-1 f v ; XACK k g 9-9 ; 0
XADD k 1-1 f v ; XACKDEL k g IDS 1 1-1 ; 0
XADD k 1-1 f v ; XDELEX k IDS 1 9-9 ; 0
XADD k 1-1 f v ; XDELEX k DELREF IDS 2 1-1 9-9 ; 1
- ; XDELEX k IDS 1 1-1 ; 0
XADD k 1-1 f v ; XGROUP DESTROY k g ; 0
XADD k 1-1 f v ; XGROUP CREATE k g 0 ; 1
PFADD k a ; PFADD k a ; 0
PFADD k a ; PFADD k b ; 1
""".strip().split("\n")]


class C:
    def __init__(self, port):
        self.s = socket.create_connection(("127.0.0.1", port), 10)
        self.f, self.push = self.s.makefile("rb"), []

    def one(self):
        l = self.f.readline()
        if not l:
            raise EOFError
        t, v = l[:1], l[1:-2]
        if t == b"$":
            return None if v == b"-1" else self.f.read(int(v) + 2)[:-2]
        if t in b"*~>%":
            r = None if v == b"-1" else [self.one() for _ in range(int(v) * (2 if t == b"%" else 1))]
            return (">", r) if t == b">" else r
        return None if t == b"_" else v if t != b"-" else l[:-2]

    def read(self):
        while True:
            r = self.one()
            if not isinstance(r, tuple):
                return r
            self.push.append(r[1])

    def many(self, cmds):
        out = b""
        for a in cmds:
            a = [str(x).encode() for x in a]
            out += b"*%d\r\n" % len(a) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in a)
        self.s.sendall(out)
        return [self.read() for _ in cmds]

    def __call__(self, *a):
        return self.many([a])[0]


def words(text, key):
    """the command, with k, k:1... being keys of the slot of `key`"""
    return ["" if w == "''" else "{%s}%s" % (key, w[1:]) if w == "k" or w.startswith("k:") else w for w in text.split()]


def state(c):
    """every key: its type, value and deadline"""
    r, how = {}, {b"string": ("GET",), b"hash": ("HGETALL",), b"list": ("LRANGE", 0, -1), b"set": ("SMEMBERS",),
                  b"zset": ("ZRANGE", 0, -1, "WITHSCORES"), b"stream": ("XRANGE", "-", "+")}
    for k in c("KEYS", "*"):
        k = k.decode()
        t = c("TYPE", k)
        v = c(how[t][0], k, *how[t][1:])
        if t == b"set":
            v = sorted(v)
        if t == b"hash":
            v = sorted((f, v[2 * i + 1], c("HPEXPIRETIME", k, "FIELDS", 1, f.decode())[0]) for i, f in enumerate(v[::2]))
        if t == b"stream":
            v = [v, c("XINFO", "GROUPS", k)]
        r[k] = [t, v, c("PEXPIRETIME", k)]
    return r


def run(mode, port, external=False):
    bad, d = [], os.path.join(BASE, "eff-%d" % port)
    if not external:
        shutil.rmtree(d, ignore_errors=True)
        os.makedirs(d)

    def start(how):
        p = None if external else subprocess.Popen(
            [BIN, "--port", str(port), "--dir", d, "--appendonly", "no" if "raft" in mode else "yes"] + how,
            stdout=open(d + "/out", "a"), stderr=subprocess.STDOUT)
        for _ in range(300):
            try:
                if C(port)("SET", "up", 1) == b"OK":
                    return p
            except (OSError, EOFError):
                pass
            time.sleep(.03)
        raise Exception("does not start")
    logs = lambda: sum(os.path.getsize(os.path.join(d, f)) for f in os.listdir(d) if ".aof" in f)
    p = start(external or MODES[mode](port))
    try:
        o, w, t = C(port), C(port), C(port)
        t.many([("HELLO", 3), ("CLIENT", "TRACKING", "ON")])
        for i, (pre, cmd, changes) in enumerate(CASES):
            key, changes = "a%d" % i, changes == "1"
            if pre != "-":
                o(*words(pre, key))
            w("WATCH", "{%s}" % key), t("EXISTS", "{%s}" % key)
            size = 0 if external or "raft" in mode else logs()
            out = o(*words(cmd, key))
            if isinstance(out, bytes) and out[:2] in (b"-E", b"-W", b"-N"):
                bad.append("%s: %s" % (cmd, out.decode()))
            w("MULTI"), w("PING")
            if (w("EXEC") is None) != changes and not (mode == "T4" and " k k:" in cmd):  # (it watches the partition)
                bad.append("%s | %s: WATCH %s" % (pre, cmd, "did not notice" if changes else "aborted by nothing"))
            for _ in range(100 if changes else 1):  # (another shard tells it: a moment later)
                t("PING")
                if t.push:
                    break
                time.sleep(.003)
            if bool(t.push) != changes:
                bad.append("%s | %s: a client that caches it was %s" % (pre, cmd, "not told" if changes else "told"))
            t.push = []
            if size and (logs() > size) != changes and not cmd.startswith("COPY k k:c"):
                bad.append("%s | %s: %s the log" % (pre, cmd, "not in" if changes else "in"))
        # again from connections on whatever shard, in transactions and in scripts
        for i, (pre, cmd, _) in enumerate(CASES):
            for how in ("plain", "multi", "script")[:2 if mode.startswith("T") or cmd.startswith("B") and "k 1" in cmd else 3]:
                key = "%s%d" % (how, i)
                c = [words(cmd, key)]
                if how == "multi":
                    c = [("MULTI",)] + c + [("EXEC",)]
                if how == "script":
                    c = [["EVAL", "return redis.call(unpack(ARGV))", 1, "{%s}" % key] + c[0]]
                x = C(port)
                x.many(([words(pre, key)] if pre != "-" else []) + c)
                x.s.close()
        # who may not touch a key may not do it through a container command either
        o("ACL", "SETUSER", "u", "on", "nopass", "~mine:*", "+@all"), o("XADD", "his:s", "1-1", "f", "v")
        o("XADD", "mine:s", "1-1", "f", "v")
        x = C(port)
        x("AUTH", "u", "x")
        for cmd in ("XGROUP CREATE %s g 0", "XINFO STREAM %s", "XINFO GROUPS %s", "OBJECT ENCODING %s", "MEMORY USAGE %s", "XGROUP DESTROY %s g"):
            for whose in ("his:s", "mine:s"):
                r = x(*(cmd % whose).split())
                if (isinstance(r, bytes) and r.startswith(b"-NOPERM")) != (whose == "his:s"):
                    bad.append("ACL, %s: %s" % (cmd % whose, r))
        # a lock refused must not be granted by a restart
        o("SET", "lock", "A", "NX", "PX", 400), o("SET", "lock", "B", "NX", "PX", 90000)
        if not external:
            before = state(o)
            before.pop("lock", None)
            p.kill(), p.wait()
            time.sleep(.5)
            p = start(AFTER.get(mode) or MODES[mode](port))
            after = state(C(port))
            if after.pop("lock", None):
                bad.append("the lock that was refused is granted after a restart")
            for k in sorted(set(before) | set(after)):
                if before.get(k) != after.get(k):
                    n = int("".join(x for x in k.split("}")[0] if x.isdigit()) or 0)
                    bad.append("after kill -9, %s (%s): %s, was %s" % (k, CASES[n][1], after.get(k), before.get(k)))
    except Exception as e:
        bad.append(repr(e))
    if p:
        p.kill(), p.wait()
        shutil.rmtree(d, ignore_errors=True)
    for b in bad[:40]:
        print("  FAIL %s: %s" % (mode, b[:230]))
    print("%s %s (%d commands)" % ("FAIL" if bad else "ok  ", mode, len(CASES)), flush=True)
    return not bad


if __name__ == "__main__":
    if len(sys.argv) > 4:
        sys.exit(not run(sys.argv[4], PORT, sys.argv[4] not in MODES))
    ps = [subprocess.Popen([sys.executable, __file__, BIN, BASE, str(PORT + i), m]) for i, m in enumerate(MODES)]
    sys.exit(any([p.wait() for p in ps]))
