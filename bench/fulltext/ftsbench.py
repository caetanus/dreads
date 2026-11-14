#!/usr/bin/env python3
# Query Engine full-text bench (F8): the SAME synthetic corpus (a Zipf
# vocabulary, so a few terms are very common and most are rare) into redis:8
# and dreads, then build time, memory and query throughput per query class:
# a common term, a rare term, an AND of two, an OR of two, a phrase, a prefix,
# a TAG filter + term, and an FT.AGGREGATE GROUPBY. Each class runs with one
# client (latency) and with --clients processes (throughput).
#
#   ftsbench.py --target redis:16380 --target dreads-s4:17754:<pid> --docs 200000
#
# Memory is the process RSS growth over the load (index + documents): redis'
# used_memory_rss, or /proc/<pid>/status when the target names its pid (dreads'
# used_memory counts only the keyspace allocator, not the search index).
import argparse
import json
import multiprocessing as mp
import random
import time

import redis

ap = argparse.ArgumentParser()
ap.add_argument("--target", action="append", required=True, help="name:port[:pid]")
ap.add_argument("--docs", type=int, default=200000)
ap.add_argument("--words", type=int, default=40, help="words per document")
ap.add_argument("--vocab", type=int, default=50000)
ap.add_argument("--queries", type=int, default=2000, help="per class, single client")
ap.add_argument("--clients", type=int, default=16)
ap.add_argument("--seconds", type=float, default=5, help="per class, parallel")
ap.add_argument("--json")
ap.add_argument("--keep", action="store_true", help="leave the index and documents loaded")
ap.add_argument("--load-only", action="store_true")
args = ap.parse_args()

rnd = random.Random(42)
VOCAB = ["w%05d" % i for i in range(args.vocab)]
# Zipf weights (s = 1.05)
WEIGHTS = [1.0 / (i + 1) ** 1.05 for i in range(args.vocab)]
CUM = []
acc = 0.0
for w in WEIGHTS:
    acc += w
    CUM.append(acc)


def zipf_word(r):
    import bisect

    return VOCAB[bisect.bisect_left(CUM, r.random() * acc)]


def doc_text(r):
    return " ".join(zipf_word(r) for _ in range(args.words))


def conn(port):
    return redis.Redis(port=port, protocol=2, socket_timeout=600)


def rss(c, pid):
    if pid:
        with open("/proc/%d/status" % pid) as f:
            return int([ln for ln in f if ln.startswith("VmRSS")][0].split()[1]) * 1024
    m = c.info("memory")
    return int(m.get("used_memory_rss", m["used_memory"]))


def load(port, pid=0):
    c = conn(port)
    try:
        c.execute_command("FT.DROPINDEX", "fts", "DD")
    except redis.ResponseError:
        pass
    before = rss(c, pid)
    c.execute_command("FT.CREATE", "fts", "PREFIX", 1, "fts:", "SCHEMA", "body", "TEXT", "tag", "TAG",
                      "n", "NUMERIC", "SORTABLE")
    r = random.Random(7)
    t0 = time.time()
    p = c.pipeline(transaction=False)
    for i in range(args.docs):
        p.hset("fts:%d" % i, mapping={"body": doc_text(r), "tag": "t%d" % (i % 50), "n": i % 1000})
        if i % 1000 == 999:
            p.execute()
    p.execute()
    # wait until the index holds every document (redis:8 indexes in the background)
    while True:
        info = c.execute_command("FT.INFO", "fts")
        kv = dict(zip(info[0::2], info[1::2]))
        nd = int(kv[b"num_docs"])
        pi = float(kv.get(b"percent_indexed", 1))
        if nd >= args.docs and pi >= 1:
            break
        time.sleep(0.05)
    build = time.time() - t0
    after = rss(c, pid)
    return build, after - before


def classes():
    r = random.Random(11)
    common = VOCAB[:20]
    mid = VOCAB[200:2000]
    rare = VOCAB[10000:args.vocab]
    return {
        "term-common": lambda: ["FT.SEARCH", "fts", r.choice(common), "NOCONTENT"],
        "term-rare": lambda: ["FT.SEARCH", "fts", r.choice(rare), "NOCONTENT"],
        "and-2": lambda: ["FT.SEARCH", "fts", "%s %s" % (r.choice(mid), r.choice(common)), "NOCONTENT"],
        "or-2": lambda: ["FT.SEARCH", "fts", "%s|%s" % (r.choice(mid), r.choice(mid)), "NOCONTENT"],
        "phrase": lambda: ["FT.SEARCH", "fts", '"%s %s"' % (r.choice(common), r.choice(common)), "NOCONTENT"],
        "prefix": lambda: ["FT.SEARCH", "fts", "w%03d*" % r.randint(10, 99), "NOCONTENT"],
        "tag+term": lambda: ["FT.SEARCH", "fts", "@tag:{t%d} %s" % (r.randint(0, 49), r.choice(mid)),
                             "NOCONTENT"],
        "aggregate": lambda: ["FT.AGGREGATE", "fts", r.choice(mid), "GROUPBY", 1, "@tag", "REDUCE", "COUNT",
                              0, "AS", "c"],
    }


def worker(port, cls, seconds, q):
    c = conn(port)
    gen = classes()[cls]
    n = 0
    t_end = time.time() + seconds
    while time.time() < t_end:
        c.execute_command(*gen())
        n += 1
    q.put(n)


def bench(port):
    c = conn(port)
    out = {}
    for cls, gen in classes().items():
        lat = []
        for _ in range(args.queries):
            a = gen()
            t = time.perf_counter()
            c.execute_command(*a)
            lat.append(time.perf_counter() - t)
        lat.sort()
        q = mp.Queue()
        ps = [mp.Process(target=worker, args=(port, cls, args.seconds, q)) for _ in range(args.clients)]
        for p in ps:
            p.start()
        tot = sum(q.get() for _ in ps)
        for p in ps:
            p.join()
        out[cls] = {"p50_us": lat[len(lat) // 2] * 1e6, "p99_us": lat[int(len(lat) * 0.99)] * 1e6,
                    "qps_1": len(lat) / sum(lat), "qps_par": tot / args.seconds}
        print("  %-12s p50 %8.0fus  p99 %8.0fus  qps(1) %8.0f  qps(%d) %9.0f" % (
            cls, out[cls]["p50_us"], out[cls]["p99_us"], out[cls]["qps_1"], args.clients, out[cls]["qps_par"]),
            flush=True)
    return out


def main():
    res = {}
    for t in args.target:
        parts = t.split(":")
        name, port = parts[0], int(parts[1])
        pid = int(parts[2]) if len(parts) > 2 else 0
        print("== %s (port %d): %d docs x %d words, vocab %d" % (name, port, args.docs, args.words, args.vocab),
              flush=True)
        build, mem = load(port, pid)
        print("  build %.1fs (%.0f docs/s)  rss +%.1f MB" % (build, args.docs / build, mem / 1e6), flush=True)
        res[name] = {"build_s": build, "mem_bytes": mem, "queries": {} if args.load_only else bench(port)}
        if not args.keep:
            conn(port).execute_command("FT.DROPINDEX", "fts", "DD")
    if args.json:
        with open(args.json, "w") as f:
            json.dump(res, f, indent=1)


if __name__ == "__main__":
    main()
