#!/usr/bin/env python3
# Search VECTOR index persistence (F1): AOF restart + BGREWRITEAOF at --shards 1/4,
# and raft 3 nodes (replicas agree, a follower installs a snapshot, the whole
# cluster restarts). KNN answers (exhaustive EF) must be identical throughout.
#   ft_vec_persist.py <dreads-binary> <scratch-dir>   (ports 17671, 7631-3, 26631-3)
import os, shutil, subprocess, sys, time, struct, random
import redis
BIN, SP = sys.argv[1], sys.argv[2]
rnd = random.Random(1)
def vec(): return struct.pack("<8f", *[rnd.uniform(-1, 1) for _ in range(8)])
Q = [vec() for _ in range(5)]
def knn(r, ix="vi"):
    out = []
    for q in Q:
        out.append(r.execute_command("FT.SEARCH", ix, "*=>[KNN 5 @v $q EF_RUNTIME 1000 AS d]", "PARAMS", 2, "q", q,
                                     "SORTBY", "d", "RETURN", 1, "d", "DIALECT", 2))
        out.append(r.execute_command("FT.SEARCH", ix, "@t:{a}=>[KNN 3 @v $q EF_RUNTIME 1000 AS d]", "PARAMS", 2, "q", q,
                                     "SORTBY", "d", "RETURN", 1, "d", "DIALECT", 2))
    return out
def shut(r, p):
    try:
        r.execute_command("SHUTDOWN")
    except redis.exceptions.ConnectionError:
        pass  # the server closed the connection: that is the shutdown
    p.wait()
def wait(port):
    for _ in range(100):
        try:
            redis.Redis(port=port).ping(); return
        except Exception: time.sleep(0.1)
    raise SystemExit("no start %d" % port)
CREATE = ["FT.CREATE", "vi", "PREFIX", 1, "p:", "SCHEMA", "t", "TAG", "v", "VECTOR", "HNSW", 6,
          "TYPE", "FLOAT32", "DIM", 8, "DISTANCE_METRIC", "COSINE"]
ok = True
for sh in (1, 4):
    d = os.path.join(SP, "vpaof"); shutil.rmtree(d, ignore_errors=True); os.makedirs(d)
    port = 17671
    def start():
        p = subprocess.Popen(["taskset", "-c", "12-15", BIN, "--port=%d" % port, "--shards=%d" % sh,
                              "--dir=" + d, "--appendonly=yes"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        wait(port); return p
    p = start(); r = redis.Redis(port=port)
    r.execute_command(*CREATE)
    for i in range(400):
        r.hset("p:%d" % i, mapping={"t": "ab"[i % 2], "v": vec()})
    for i in range(0, 400, 7): r.delete("p:%d" % i)
    for i in range(1, 400, 11): r.hset("p:%d" % i, "v", vec())
    a = knn(r)
    shut(r, p)
    p = start(); r = redis.Redis(port=port); b = knn(r)
    r.execute_command("BGREWRITEAOF"); time.sleep(1.5)
    r.hset("p:1000", mapping={"t": "a", "v": Q[0]})
    a2 = knn(r)
    shut(r, p)
    p = start(); r = redis.Redis(port=port); b2 = knn(r)
    shut(r, p)
    res = a == b and a2 == b2 and "p:1000" in str(b2[0])
    ok &= res
    print("aof shards=%d restart %s rewrite %s" % (sh, a == b, a2 == b2 and "p:1000" in str(b2[0])))
    if a2 != b2:
        for x, y in zip(a2, b2):
            if x != y: print("   before:", x, "\n   after :", y); break
PORTS = {1: 7631, 2: 7632, 3: 7633}; RPORTS = {1: 26631, 2: 26632, 3: 26633}
for sh in (1, 4):
    root = os.path.join(SP, "vpraft"); shutil.rmtree(root, ignore_errors=True)
    procs = {}
    def launch(n):
        conf = os.path.join(root, "n%d.conf" % n)
        procs[n] = subprocess.Popen(["taskset", "-c", "8-15", BIN, conf], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for n in (1, 2, 3):
        os.makedirs(os.path.join(root, "n%d" % n))
        peers = ",".join("%d@127.0.0.1:%d" % (q, RPORTS[q]) for q in (1, 2, 3) if q != n)
        open(os.path.join(root, "n%d.conf" % n), "w").write(
            "port %d\ndir %s\nraft-node-id %d\nraft-peers %s\nraft-port %d\nshards %d\n"
            % (PORTS[n], os.path.join(root, "n%d" % n), n, peers, RPORTS[n], sh))
        launch(n)
    def leader():
        for _ in range(80):
            for n in (1, 2, 3):
                try:
                    st = redis.Redis(port=PORTS[n]).execute_command("RAFT", "STATUS")
                    if b"leader" in st[st.index(b"role") + 1]: return n
                except Exception: pass
            time.sleep(0.3)
    L = leader(); R = redis.Redis(port=PORTS[L])
    R.execute_command(*CREATE)
    for i in range(300): R.hset("p:%d" % i, mapping={"t": "ab"[i % 2], "v": vec()})
    time.sleep(1.5)
    base = knn(R)
    same = all(knn(redis.Redis(port=PORTS[n])) == base for n in (1, 2, 3) if n != L)
    F = 3 if L != 3 else 2
    procs[F].kill(); procs[F].wait()
    for i in range(300, 360): R.hset("p:%d" % i, mapping={"t": "a", "v": vec()})
    R.execute_command("RAFT", "COMPACT")
    for i in range(360, 370): R.hset("p:%d" % i, mapping={"t": "b", "v": vec()})
    launch(F); time.sleep(4)
    base2 = knn(R)
    snap = knn(redis.Redis(port=PORTS[F])) == base2
    for p in procs.values(): p.kill()
    for p in procs.values(): p.wait()
    time.sleep(0.5)
    for n in (1, 2, 3): launch(n)
    time.sleep(5); L = leader()
    rest = all(knn(redis.Redis(port=PORTS[n])) == base2 for n in (1, 2, 3))
    for p in procs.values(): p.kill()
    for p in procs.values(): p.wait()
    time.sleep(0.5)
    ok &= same and snap and rest
    print("raft shards=%d replicas %s snapshot %s restart %s" % (sh, same, snap, rest))
print("ALL OK" if ok else "FAIL")
