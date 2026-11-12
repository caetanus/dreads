#!/usr/bin/env python3
# Query Engine vector bench: FT.CREATE ... VECTOR + FT.SEARCH KNN, the SAME
# dataset into redis:8 and dreads, exact ground truth from numpy, then
# recall@k / QPS / latency / build time / memory, unfiltered and hybrid
# (a TAG pre-filter of 10% and 1% selectivity). One client, sequential queries.
#
# Dataset: vecbench.py's (clustered gaussians, unit-normalized), COSINE.
#
#   ftbench.py --redis 16380 --dreads 7300 --n 100000 --dim 384
#   ftbench.py ... --algo FLAT            # the exact-scan index
#   ftbench.py ... --ef 10,100            # EF_RUNTIME values to run
import argparse
import json
import time

import numpy as np

ap = argparse.ArgumentParser()
ap.add_argument("--n", type=int, default=100000)
ap.add_argument("--dim", type=int, default=384)
ap.add_argument("--queries", type=int, default=500)
ap.add_argument("--k", type=int, default=10)
ap.add_argument("--clusters", type=int, default=200)
ap.add_argument("--algo", default="HNSW")
ap.add_argument("--ef", default="10,100", help="EF_RUNTIME values (HNSW)")
ap.add_argument("--policy", help="HYBRID_POLICY for the filtered queries (ADHOC_BF|BATCHES)")
ap.add_argument("--loaders", type=int, default=1, help="parallel loading clients")
ap.add_argument("--redis", type=int)
ap.add_argument("--dreads", type=int)
ap.add_argument("--json", help="write results here")
args = ap.parse_args()
N, D, Q, K = args.n, args.dim, args.queries, args.k


def dataset():
    rng = np.random.default_rng(1234)
    centers = rng.standard_normal((args.clusters, D)).astype(np.float32)
    lab = rng.integers(0, args.clusters, N)
    X = centers[lab] + 0.35 * rng.standard_normal((N, D)).astype(np.float32)
    X /= np.linalg.norm(X, axis=1, keepdims=True)
    ql = rng.integers(0, args.clusters, Q)
    Qv = centers[ql] + 0.35 * rng.standard_normal((Q, D)).astype(np.float32)
    Qv /= np.linalg.norm(Qv, axis=1, keepdims=True)
    cat = rng.integers(0, 100, N)
    return X.astype(np.float32), Qv.astype(np.float32), cat


X, QV, CAT = dataset()
# hybrid filters: tag "t10" on cat < 10 (10%), tag "t1" on cat == 0 (1%)
FILTERS = {"none": None, "10%": 10, "1%": 1}


def truth(mask=None):
    sims = QV @ X.T
    if mask is not None:
        sims[:, ~mask] = -np.inf
    return np.argsort(-sims, axis=1)[:, :K]


print("dataset n=%d dim=%d queries=%d k=%d algo=%s — ground truth..." % (N, D, Q, K, args.algo))
GT = {name: truth(None if lim is None else CAT < lim) for name, lim in FILTERS.items()}
RESULTS = []


def recall(res, gt):
    return sum(len(set(r) & set(g)) for r, g in zip(res, gt)) / (len(gt) * K)


def load_slice(port, w, nw):
    import redis
    r = redis.Redis(port=port, socket_timeout=3600, protocol=2)
    p = r.pipeline(transaction=False)
    for n, i in enumerate(range(w, N, nw)):
        tags = "t10,t1" if CAT[i] == 0 else ("t10" if CAT[i] < 10 else "x")
        p.hset("b:%d" % i, mapping={"t": tags, "v": X[i].tobytes()})
        if n % 2000 == 1999:
            p.execute()
            p = r.pipeline(transaction=False)
    p.execute()


def engine(label, port):
    import redis
    r = redis.Redis(port=port, socket_timeout=3600, protocol=2)
    try:
        r.ping()
    except Exception as e:
        print("[%s] unreachable: %s" % (label, e))
        return
    print("[%s]" % label)
    try:
        r.execute_command("FT.DROPINDEX", "ftb", "DD")
    except Exception:
        pass
    mem0 = r.info("memory")["used_memory"]
    t0 = time.time()
    r.execute_command("FT.CREATE", "ftb", "PREFIX", 1, "b:", "SCHEMA", "t", "TAG", "v", "VECTOR",
                      args.algo, 6, "TYPE", "FLOAT32", "DIM", D, "DISTANCE_METRIC", "COSINE")
    import multiprocessing as mp
    procs = [mp.get_context("fork").Process(target=load_slice, args=(port, w, args.loaders)) for w in range(args.loaders)]
    for pr in procs:
        pr.start()
    for pr in procs:
        pr.join()
    while True:  # redis:8 indexes in the background
        info = r.execute_command("FT.INFO", "ftb")
        d = dict(zip(info[::2], info[1::2]))
        if int(d[b"indexing"]) == 0 and int(d[b"num_docs"]) >= N:
            break
        time.sleep(0.2)
    build = time.time() - t0
    mem = r.info("memory")["used_memory"] - mem0
    print("  build=%.1fs mem=%.0fMB" % (build, mem / 2**20))
    efs = [int(e) for e in args.ef.split(",")] if args.algo == "HNSW" else [0]
    for ef in efs:
        for flt, lim in FILTERS.items():
            pre = "*" if lim is None else "@t:{%s}" % ("t10" if lim == 10 else "t1")
            opt = " EF_RUNTIME %d" % ef if ef else ""
            if lim is not None and args.policy:
                opt += " HYBRID_POLICY %s" % args.policy
            qs = "%s=>[KNN %d @v $q%s AS d]" % (pre, K, opt)
            res, lat = [], []
            for qv in QV:
                a = time.perf_counter()
                out = r.execute_command("FT.SEARCH", "ftb", qs, "PARAMS", 2, "q", qv.tobytes(),
                                        "SORTBY", "d", "NOCONTENT", "LIMIT", 0, K, "DIALECT", 2)
                lat.append(time.perf_counter() - a)
                res.append([int(x[2:]) for x in out[1:]])
            lat.sort()
            row = dict(engine=label, algo=args.algo, ef=ef, filter=flt, build_s=build,
                       mem_mb=mem / 2**20, recall=recall(res, GT[flt]), qps=len(lat) / sum(lat),
                       p50_ms=1e3 * lat[len(lat) // 2], p99_ms=1e3 * lat[int(len(lat) * .99) - 1])
            RESULTS.append(row)
            print("  ef=%-4s filter=%-4s recall@%d=%.3f qps=%7.0f p50=%6.2fms p99=%6.2fms"
                  % (ef or "-", flt, K, row["recall"], row["qps"], row["p50_ms"], row["p99_ms"]))
    r.execute_command("FT.DROPINDEX", "ftb", "DD")


if args.redis:
    engine("redis", args.redis)
if args.dreads:
    engine("dreads", args.dreads)
if args.json:
    json.dump(RESULTS, open(args.json, "w"), indent=1)
