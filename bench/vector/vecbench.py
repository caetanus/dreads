#!/usr/bin/env python3
# Vector search quality/perf bench: the SAME dataset into several engines,
# exact ground truth from numpy, then recall@k / QPS / latency / build time /
# memory, unfiltered and filtered (attribute selectivity 10% and 1%).
#
# Engines (each skipped cleanly if unreachable):
#   redis    — Vector Sets (VADD/VSIM) on a redis:8 port      (--redis PORT)
#   dreads   — same commands against dreads                   (--dreads PORT)
#   pgvector — HNSW index, cosine                              (--pg DSN)
#   sqlitevec— vec0 virtual table (exact/brute-force KNN)      (always, in-proc)
#
# Dataset: clustered synthetic (mixture of gaussians, unit-normalized) — closer
# to real embeddings than iid gaussian, which is a pathological ANN case.
#
#   docker run -d --name vt-redis8 -p 16380:6379 redis:8
#   docker run -d --name vt-pgvector -p 15432:5432 -e POSTGRES_PASSWORD=pw \
#       -e POSTGRES_DB=vt pgvector/pgvector:pg17
#   pip install numpy redis "psycopg[binary]" sqlite-vec
#   vecbench.py --redis 16380 --dreads 7300 \
#       --pg postgresql://postgres:pw@127.0.0.1:15432/vt --n 100000 --dim 384
import argparse, json, os, statistics, sys, tempfile, time

import numpy as np

ap = argparse.ArgumentParser()
ap.add_argument("--n", type=int, default=100000)
ap.add_argument("--dim", type=int, default=384)
ap.add_argument("--queries", type=int, default=500)
ap.add_argument("--k", type=int, default=10)
ap.add_argument("--clusters", type=int, default=200)
ap.add_argument("--redis", type=int)
ap.add_argument("--dreads", type=int)
ap.add_argument("--pg")
ap.add_argument("--no-sqlite", action="store_true")
ap.add_argument("--json", help="write results here")
ap.add_argument("--variants", help="comma list of RESP variant name prefixes to run "
                "(e.g. q8,noquant,f16); default all")
args = ap.parse_args()

N, D, Q, K = args.n, args.dim, args.queries, args.k


# ------------------------------------------------------------------ dataset
def dataset():
    rng = np.random.default_rng(1234)
    centers = rng.standard_normal((args.clusters, D)).astype(np.float32)
    lab = rng.integers(0, args.clusters, N)
    X = centers[lab] + 0.35 * rng.standard_normal((N, D)).astype(np.float32)
    X /= np.linalg.norm(X, axis=1, keepdims=True)
    ql = rng.integers(0, args.clusters, Q)
    Qv = centers[ql] + 0.35 * rng.standard_normal((Q, D)).astype(np.float32)
    Qv /= np.linalg.norm(Qv, axis=1, keepdims=True)
    # attribute "cat" in [0,100): cat<10 -> 10% selectivity, cat==0 -> 1%
    cat = rng.integers(0, 100, N)
    return X.astype(np.float32), Qv.astype(np.float32), cat


X, QV, CAT = dataset()
FILTERS = {"none": None, "10%": 10, "1%": 1}  # cat < value


def truth(mask=None):
    sims = QV @ X.T
    if mask is not None:
        sims[:, ~mask] = -np.inf
    return np.argsort(-sims, axis=1)[:, :K]


print("dataset n=%d dim=%d queries=%d k=%d — computing ground truth..." % (N, D, Q, K))
GT = {name: truth(None if lim is None else CAT < lim) for name, lim in FILTERS.items()}


def recall(results, gt):
    hit = sum(len(set(r) & set(g)) for r, g in zip(results, gt))
    return hit / (len(gt) * K)


def lat_stats(lat):
    lat = sorted(lat)
    return {"qps": len(lat) / sum(lat), "p50_ms": 1e3 * lat[len(lat) // 2],
            "p99_ms": 1e3 * lat[int(len(lat) * 0.99) - 1]}


RESULTS = []


def record(engine, variant, build_s, mem_bytes, flt, rec, st, note=""):
    row = dict(engine=engine, variant=variant, filter=flt, build_s=build_s,
               mem_mb=None if mem_bytes is None else mem_bytes / 2**20,
               recall=rec, **st, note=note)
    RESULTS.append(row)
    print("  %-9s %-22s filter=%-4s recall@%d=%.3f qps=%7.0f p50=%6.2fms p99=%6.2fms"
          % (engine, variant, flt, K, rec, st["qps"], st["p50_ms"], st["p99_ms"]))


# ------------------------------------------------------------------ RESP engines
def resp_engine(label, port, variants):
    import redis
    r = redis.Redis(port=port, socket_timeout=600)
    try:
        r.ping()
    except Exception as e:
        print("[%s] unreachable on %d: %s — skipped" % (label, port, e))
        return
    for vname, add_opts, q_opts in variants:
        key = "bench:%s" % vname
        r.delete(key)
        try:
            r.execute_command("VADD", key, "FP32", X[0].tobytes(), "0", *add_opts)
        except Exception as e:
            print("[%s] %s: VADD failed: %s — variant skipped" % (label, vname, e))
            RESULTS.append(dict(engine=label, variant=vname, error=str(e)))
            continue
        mem0 = r.info("memory")["used_memory"]
        t0 = time.perf_counter()
        B = 1000
        for s in range(1, N, B):
            p = r.pipeline(transaction=False)
            for i in range(s, min(N, s + B)):
                attr = json.dumps({"cat": int(CAT[i])})
                p.execute_command("VADD", key, "FP32", X[i].tobytes(), str(i),
                                  *add_opts, "SETATTR", attr)
            p.execute()
        r.execute_command("VSETATTR", key, "0", json.dumps({"cat": int(CAT[0])}))
        build = time.perf_counter() - t0
        mem = r.info("memory")["used_memory"] - mem0
        print("  %-9s %-22s build=%.1fs mem=%.0fMB" % (label, vname, build, mem / 2**20))
        for fname, lim in FILTERS.items():
            res, lat = [], []
            try:
                for q in QV:
                    cmd = ["VSIM", key, "FP32", q.tobytes(), "COUNT", K, *q_opts]
                    if lim is not None:
                        cmd += ["FILTER", ".cat < %d" % lim]
                    t = time.perf_counter()
                    out = r.execute_command(*cmd)
                    lat.append(time.perf_counter() - t)
                    res.append([int(x) for x in out])
            except redis.exceptions.ResponseError as e:
                print("  %-9s %-22s filter=%-4s unsupported: %s" % (label, vname, fname, e))
                continue
            record(label, vname, build, mem, fname, recall(res, GT[fname]), lat_stats(lat))
        r.delete(key)


def selected():
    if not args.variants:
        return RESP_VARIANTS
    want = [w.strip().lower() for w in args.variants.split(",")]
    return [v for v in RESP_VARIANTS if any(v[0].lower().startswith(w) for w in want)]


RESP_VARIANTS = [
    ("q8 (default)", [], []),
    ("q8 EF=500", [], ["EF", 500]),
    ("noquant", ["NOQUANT"], []),
    ("bin", ["BIN"], []),
    ("f16 (dreads ext)", ["F16"], []),
]


# ------------------------------------------------------------------ pgvector
def pg_engine(dsn):
    try:
        import psycopg
        conn = psycopg.connect(dsn, autocommit=True)
    except Exception as e:
        print("[pgvector] unreachable: %s — skipped" % e)
        return
    cur = conn.cursor()
    cur.execute("CREATE EXTENSION IF NOT EXISTS vector")
    for vname, m, efc, efs, iterative in (
            ("hnsw default m16 efc64", 16, 64, 40, False),
            ("hnsw m16 efc200 ef100", 16, 200, 100, False),
            ("hnsw m16 efc200 ef100 iter", 16, 200, 100, True)):
        if vname.endswith("iter"):
            pass  # reuse index from previous variant
        else:
            cur.execute("DROP TABLE IF EXISTS items")
            cur.execute("CREATE TABLE items (id int PRIMARY KEY, cat int, emb vector(%d))" % D)
            t0 = time.perf_counter()
            with cur.copy("COPY items (id, cat, emb) FROM STDIN") as cp:
                for i in range(N):
                    cp.write_row((i, int(CAT[i]), "[" + ",".join("%.7g" % x for x in X[i]) + "]"))
            cur.execute("SET maintenance_work_mem = '2GB'")
            cur.execute("CREATE INDEX ON items USING hnsw (emb vector_cosine_ops) "
                        "WITH (m = %d, ef_construction = %d)" % (m, efc))
            build = time.perf_counter() - t0
            cur.execute("SELECT pg_total_relation_size('items')")
            mem = cur.fetchone()[0]
        cur.execute("SET hnsw.ef_search = %d" % efs)
        cur.execute("SET hnsw.iterative_scan = %s" % ("relaxed_order" if iterative else "off"))
        for fname, lim in FILTERS.items():
            res, lat = [], []
            where = "" if lim is None else "WHERE cat < %d" % lim
            sql = "SELECT id FROM items %s ORDER BY emb <=> %%s::vector LIMIT %d" % (where, K)
            for q in QV:
                qs = "[" + ",".join("%.7g" % x for x in q) + "]"
                t = time.perf_counter()
                cur.execute(sql, (qs,))
                rows = cur.fetchall()
                lat.append(time.perf_counter() - t)
                res.append([x[0] for x in rows])
            record("pgvector", vname, build, mem, fname, recall(res, GT[fname]),
                   lat_stats(lat), note="returned<k" if any(len(x) < K for x in res) else "")
    cur.execute("DROP TABLE IF EXISTS items")


# ------------------------------------------------------------------ sqlite-vec
def sqlite_engine():
    try:
        import sqlite3, sqlite_vec
    except ImportError as e:
        print("[sqlitevec] missing: %s — skipped" % e)
        return
    path = tempfile.mktemp(suffix=".db")
    db = sqlite3.connect(path)
    db.enable_load_extension(True)
    sqlite_vec.load(db)
    db.execute("CREATE VIRTUAL TABLE items USING vec0("
               "emb float[%d] distance_metric=cosine, cat integer)" % D)
    t0 = time.perf_counter()
    db.executemany("INSERT INTO items(rowid, emb, cat) VALUES (?, ?, ?)",
                   ((i, X[i].tobytes(), int(CAT[i])) for i in range(N)))
    db.commit()
    build = time.perf_counter() - t0
    mem = os.path.getsize(path)
    nq = min(Q, 100)  # brute force: keep wall time sane
    for fname, lim in FILTERS.items():
        res, lat = [], []
        where = "" if lim is None else "AND cat < %d" % lim
        sql = "SELECT rowid FROM items WHERE emb MATCH ? AND k = %d %s ORDER BY distance" % (K, where)
        for q in QV[:nq]:
            t = time.perf_counter()
            rows = db.execute(sql, (q.tobytes(),)).fetchall()
            lat.append(time.perf_counter() - t)
            res.append([x[0] for x in rows])
        record("sqlitevec", "vec0 brute-force", build, mem, fname,
               recall(res, GT[fname][:nq]), lat_stats(lat), note="first %d queries" % nq)
    db.close()
    os.unlink(path)


# ------------------------------------------------------------------ run
if args.redis:
    print("\n[redis]")
    resp_engine("redis", args.redis, selected())
if args.dreads:
    print("\n[dreads]")
    resp_engine("dreads", args.dreads, selected())
if args.pg:
    print("\n[pgvector]")
    pg_engine(args.pg)
if not args.no_sqlite:
    print("\n[sqlitevec]")
    sqlite_engine()

print("\n%-9s %-26s %-5s %7s %8s %8s %8s %9s %9s" % (
    "engine", "variant", "filt", "recall", "qps", "p50ms", "p99ms", "build_s", "mem_MB"))
for r in RESULTS:
    if "error" in r:
        print("%-9s %-26s ERROR %s" % (r["engine"], r["variant"], r["error"]))
        continue
    print("%-9s %-26s %-5s %7.3f %8.0f %8.2f %8.2f %9.1f %9s %s" % (
        r["engine"], r["variant"], r["filter"], r["recall"], r["qps"], r["p50_ms"],
        r["p99_ms"], r["build_s"], "-" if r["mem_mb"] is None else "%.0f" % r["mem_mb"],
        r["note"]))
if args.json:
    with open(args.json, "w") as f:
        json.dump(dict(n=N, dim=D, queries=Q, k=K, results=RESULTS), f, indent=1)
