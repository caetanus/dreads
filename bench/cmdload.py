#!/usr/bin/env python3
# cmdload — RESP workloads respload does not generate: the breadth of the data
# types, Lua, JSON, full text, vectors. Raw sockets, no client library. The
# commands are prebuilt, so the server is what the clock sees.
#
#   cmdload.py PORT WORKLOAD setup|run [--ops N] [--procs N] [--seed N]
#
# Each batch of commands ends in an ECHO of a marker, which is how the reply
# stream is delimited. Any error reply aborts the run: a workload that errors
# measures the error path.
import argparse, multiprocessing as mp, random, re, socket, struct, sys, time

mp.set_start_method("fork")
ap = argparse.ArgumentParser()
ap.add_argument("port", type=int)
ap.add_argument("workload")
ap.add_argument("phase", choices=["setup", "run"])
ap.add_argument("--ops", type=int, default=100000)
ap.add_argument("--procs", type=int, default=3)
ap.add_argument("--seed", type=int, default=1)
A = ap.parse_args()

MARK = b"@@end-of-batch@@"
ERR = re.compile(rb"(?:^|\r\n)(-[A-Z]+ [^\r]*)")
DIM = 128


def enc(*a):
    o = [b"*%d\r\n" % len(a)]
    for x in a:
        if not isinstance(x, bytes):
            x = str(x).encode()
        o.append(b"$%d\r\n%s\r\n" % (len(x), x))
    return b"".join(o)


def vec(r, centers):
    c = centers[r.randrange(len(centers))]
    return struct.pack("<%df" % DIM, *[x + r.gauss(0, 0.25) for x in c])


def centers():
    r = random.Random(99)
    return [[r.gauss(0, 1) for _ in range(DIM)] for _ in range(40)]


VOCAB = ["w%04d" % i for i in range(8000)]
WCUM = []
_a = 0.0
for _i in range(len(VOCAB)):
    _a += 1.0 / (_i + 1) ** 1.05
    WCUM.append(_a)


def words(r, n):
    return r.choices(VOCAB, cum_weights=WCUM, k=n)


# ---- workloads: setup(r) yields commands once, run(r, i) returns one command
def types_setup(r):
    for i in range(500):
        yield enc("RPUSH", "l:%d" % i, *range(60))
        yield enc("SADD", "s:%d" % i, *["m%d" % r.randrange(400) for _ in range(60)])
        yield enc("SADD", "is:%d" % i, *range(i, i + 60))
        yield enc("HSET", "h:%d" % i, *[x for f in range(30) for x in ("f%d" % f, "v%d" % f)])
        yield enc("ZADD", "z:%d" % i, *[x for m in range(200) for x in (r.randrange(9999), "m%d" % m)])
        yield enc("XGROUP", "CREATE", "x:%d" % i, "g", "0", "MKSTREAM")


def types_run(r, i):
    k = r.randrange(500)
    f = "f%d" % r.randrange(30)
    m = "m%d" % r.randrange(400)
    s = r.randrange(9999)
    c = [
        lambda: ("MSET", "{a%d}1" % k, m, "{a%d}2" % k, f), lambda: ("MGET", "{a%d}1" % k, "{a%d}2" % k),
        lambda: ("SETEX", "e:%d" % k, 100, m), lambda: ("EXPIRE", "e:%d" % k, 50), lambda: ("TTL", "e:%d" % k),
        lambda: ("INCRBY", "n:%d" % k, 7), lambda: ("DEL", "e:%d" % k), lambda: ("EXISTS", "n:%d" % k),
        lambda: ("LPUSH", "l:%d" % k, m), lambda: ("RPOP", "l:%d" % k), lambda: ("LRANGE", "l:%d" % k, 0, 20),
        lambda: ("RPUSH", "l:%d" % k, m), lambda: ("LPOP", "l:%d" % k), lambda: ("LLEN", "l:%d" % k),
        lambda: ("SADD", "s:%d" % k, m), lambda: ("SREM", "s:%d" % k, m), lambda: ("SISMEMBER", "s:%d" % k, m),
        lambda: ("SMEMBERS", "s:%d" % k), lambda: ("SISMEMBER", "is:%d" % k, k),
        lambda: ("HSET", "h:%d" % k, f, m), lambda: ("HGET", "h:%d" % k, f), lambda: ("HGETALL", "h:%d" % k),
        lambda: ("HINCRBY", "hc:%d" % k, f, 1), lambda: ("HMGET", "h:%d" % k, f, "f1"),
        lambda: ("ZADD", "z:%d" % k, s, m), lambda: ("ZINCRBY", "z:%d" % k, 3, m), lambda: ("ZSCORE", "z:%d" % k, m),
        lambda: ("ZRANK", "z:%d" % k, m), lambda: ("ZRANGE", "z:%d" % k, 0, 10, "WITHSCORES"),
        lambda: ("ZRANGEBYSCORE", "z:%d" % k, s, s + 500), lambda: ("ZREM", "z:%d" % k, m),
        lambda: ("XADD", "x:%d" % k, "MAXLEN", "~", 200, "*", f, m), lambda: ("XRANGE", "x:%d" % k, "-", "+", "COUNT", 5),
        lambda: ("XREADGROUP", "GROUP", "g", "c", "COUNT", 5, "STREAMS", "x:%d" % k, ">"),
    ]
    return enc(*c[r.randrange(len(c))]())


# Never trained: what a command outside the profile costs in a PGO build.
def holdout_setup(r):
    for i in range(500):
        yield enc("SET", "b:%d" % i, "x" * 200)
        yield enc("SET", "o:%d" % i, "abcdefgh")
        yield enc("GEOADD", "g:%d" % i, *[x for m in range(40) for x in (r.uniform(-50, 50), r.uniform(-50, 50), "p%d" % m)])


def holdout_run(r, i):
    k = r.randrange(500)
    c = [
        lambda: ("BITCOUNT", "b:%d" % k), lambda: ("SETBIT", "b:%d" % k, r.randrange(1600), 1),
        lambda: ("GETRANGE", "b:%d" % k, 10, 60), lambda: ("SETRANGE", "b:%d" % k, 20, "zz"),
        lambda: ("PFADD", "pf:%d" % k, r.random()), lambda: ("PFCOUNT", "pf:%d" % k),
        lambda: ("GEODIST", "g:%d" % k, "p1", "p2"), lambda: ("OBJECT", "ENCODING", "o:%d" % k),
        lambda: ("GEOSEARCH", "g:%d" % k, "FROMLONLAT", 0, 0, "BYRADIUS", 2000, "km", "ASC"),
        lambda: ("INCRBYFLOAT", "fl:%d" % k, "0.5"), lambda: ("STRLEN", "b:%d" % k),
    ]
    return enc(*c[r.randrange(len(c))]())


LUA = "local v=redis.call('GET',KEYS[1]) or 0; local t={} for i=1,20 do t[i]=i*tonumber(ARGV[1]) end redis.call('SET',KEYS[1],v+t[3]); return t[20]"


def lua_run(r, i):
    return enc("EVAL", LUA, 1, "lua:%d" % r.randrange(1000), r.randrange(50))


def jdoc(r, i):
    return '{"id":%d,"name":"%s","price":%.2f,"tags":["a","b%d"],"dim":{"w":%d,"h":3},"ok":true}' % (
        i, " ".join(words(r, 4)), r.uniform(1, 900), i % 9, i % 50)


def json_setup(r):
    for i in range(2000):
        yield enc("JSON.SET", "j:%d" % i, "$", jdoc(r, i))


def json_run(r, i):
    k = "j:%d" % r.randrange(2000)
    c = [("JSON.GET", k), ("JSON.GET", k, "$.dim.w"), ("JSON.SET", k, "$.price", r.randrange(900)),
         ("JSON.NUMINCRBY", k, "$.dim.h", 1), ("JSON.SET", k, "$", jdoc(r, i))]
    return enc(*c[r.randrange(len(c))])


def ft_setup(r):
    yield enc("FT.CREATE", "ft", "ON", "HASH", "PREFIX", 1, "d:", "SCHEMA", "body", "TEXT", "cat", "TAG", "n", "NUMERIC")
    for i in range(20000):
        yield enc("HSET", "d:%d" % i, "body", " ".join(words(r, 30)), "cat", "c%d" % (i % 20), "n", r.randrange(10000))


def ft_run(r, i):
    a, b = words(r, 2)
    lo = r.randrange(9000)
    n = r.randrange(20)
    if n == 0:
        return enc("FT.AGGREGATE", "ft", "@n:[%d %d]" % (lo, lo + 300), "GROUPBY", 1, "@cat", "REDUCE", "COUNT", 0, "AS", "c")
    if n < 5:  # indexing keeps going while queries run
        return enc("HSET", "d:%d" % r.randrange(20000), "body", " ".join(words(r, 30)), "n", lo)
    q = [a, "%s %s" % (a, b), "%s|%s" % (a, b), '"%s %s"' % (a, b), "w0%d*" % r.randrange(10, 80),
         "@cat:{c%d} %s" % (r.randrange(20), a), "@n:[%d %d] %s" % (lo, lo + 900, a)][n % 7]
    return enc("FT.SEARCH", "ft", q, "LIMIT", 0, 10)


def ftvec_setup(r):
    C = centers()
    yield enc("FT.CREATE", "fv", "ON", "HASH", "PREFIX", 1, "v:", "SCHEMA", "e", "VECTOR", "HNSW", 6,
              "TYPE", "FLOAT32", "DIM", DIM, "DISTANCE_METRIC", "COSINE", "cat", "TAG")
    for i in range(10000):
        yield enc("HSET", "v:%d" % i, "e", vec(r, C), "cat", "c%d" % (i % 10))


def ftvec_run(r, i, C=centers()):
    f = "*" if r.random() < 0.7 else "@cat:{c%d}" % r.randrange(10)
    return enc("FT.SEARCH", "fv", "(%s)=>[KNN 10 @e $q]" % f, "PARAMS", 2, "q", vec(r, C), "NOCONTENT", "DIALECT", 2)


def vset_setup(r):
    C = centers()
    for i in range(10000):
        yield enc("VADD", "vs", "FP32", vec(r, C), "e%d" % i)


def vset_run(r, i, C=centers()):
    if r.random() < 0.1:
        return enc("VADD", "vs", "FP32", vec(r, C), "n%d" % r.randrange(1 << 30))
    return enc("VSIM", "vs", "FP32", vec(r, C), "COUNT", 10)


def none(r):
    return iter(())


W = {"types": (types_setup, types_run, 32), "holdout": (holdout_setup, holdout_run, 32), "lua": (none, lua_run, 32),
     "json": (json_setup, json_run, 32), "ft": (ft_setup, ft_run, 8), "ftvec": (ftvec_setup, ftvec_run, 8),
     "vset": (vset_setup, vset_run, 8)}


def drive(batches):
    s = socket.create_connection(("127.0.0.1", A.port))
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    tail = MARK + b"\r\n"
    for b in batches:
        s.sendall(b)
        got = bytearray()
        while not got.endswith(tail):
            d = s.recv(1 << 20)
            if not d:
                sys.exit("cmdload: server closed the connection")
            got += d
        e = ERR.search(got)
        if e:
            sys.exit("cmdload %s: %s" % (A.workload, e.group(1).decode()))


def pack(cmds, P):
    cmds = list(cmds)
    end = enc("ECHO", MARK)
    return [b"".join(cmds[i:i + P]) + end for i in range(0, len(cmds), P)]


def child(p, ready, go):
    setup, run, P = W[A.workload]
    r = random.Random(A.seed * 1000 + p)
    b = pack((run(r, i) for i in range(A.ops // A.procs)), P)
    ready.release()
    go.wait()
    drive(b)


setup, run, P = W[A.workload]
if A.phase == "setup":
    drive(pack(setup(random.Random(A.seed)), 64))
else:
    # Build everything first; print READY and wait for a line on stdin when it
    # is not a terminal, so a harness can start its counters in between.
    ready, go = mp.Semaphore(0), mp.Event()
    ps = [mp.Process(target=child, args=(p, ready, go)) for p in range(A.procs)]
    for p in ps:
        p.start()
    for p in ps:
        ready.acquire()
    print("READY", flush=True)
    if not sys.stdin.isatty():
        sys.stdin.readline()
    t = time.time()
    go.set()
    for p in ps:
        p.join()
    dt = time.time() - t
    if any(p.exitcode for p in ps):
        sys.exit(1)
    n = A.ops // A.procs * A.procs
    print("%s: %d ops in %.2f s = %d op/s" % (A.workload, n, dt, n / dt))
