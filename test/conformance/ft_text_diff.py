#!/usr/bin/env python3
# Differential test of the Query Engine's TEXT fields (F2) against a stock
# redis:8 (the wire oracle, black box): the same corpus, index definitions and
# randomly generated queries go to both servers; FT.EXPLAIN must match byte for
# byte, FT.SEARCH must match in ORDER (score, then indexing order) and in the
# exact WITHSCORES text, errors must match.
#
#   ft_text_diff.py <redis_port> <dreads_port> [--seed N] [--queries N] [-v]
#
# redis:8 keeps deleted documents in its term statistics until its fork GC runs:
# the harness sets `search-fork-gc-run-interval 1` / `-clean-threshold 0` and
# waits after deletions, so both sides score with the live statistics.
import argparse
import random
import socket
import sys
import time

ap = argparse.ArgumentParser()
ap.add_argument("redis", type=int)
ap.add_argument("dreads", type=int)
ap.add_argument("--seed", type=int, default=1)
ap.add_argument("--queries", type=int, default=1500)
ap.add_argument("-v", action="store_true")
ap.add_argument("--load-only", action="store_true", help="load the corpus and stop")
ap.add_argument("--sharded", action="store_true",
                help="dreads runs shards: FT.INFO num_terms is a per-shard sum (documented)")
args = ap.parse_args()
rnd = random.Random(args.seed)


class Raw:
    def __init__(self, port, proto=2):
        self.s = socket.create_connection(("127.0.0.1", port))
        self.buf = b""
        if proto == 3:
            self.cmd("HELLO", "3")

    def send(self, *a):
        out = [b"*%d\r\n" % len(a)]
        for x in a:
            x = x if isinstance(x, bytes) else str(x).encode()
            out.append(b"$%d\r\n%s\r\n" % (len(x), x))
        self.s.sendall(b"".join(out))

    def _line(self):
        while b"\r\n" not in self.buf:
            d = self.s.recv(1 << 16)
            if not d:
                raise EOFError
            self.buf += d
        i = self.buf.index(b"\r\n")
        l, self.buf = self.buf[:i], self.buf[i + 2:]
        return l

    def _take(self, n):
        while len(self.buf) < n + 2:
            d = self.s.recv(1 << 16)
            if not d:
                raise EOFError
            self.buf += d
        b, self.buf = self.buf[:n], self.buf[n + 2:]
        return b

    def read(self):
        l = self._line()
        t, rest = l[:1].decode(), l[1:]
        if t in "+-,(#":
            return (t, rest.decode(errors="replace"))
        if t == ":":
            return (t, int(rest))
        if t in "$=!":
            n = int(rest)
            return (t, None) if n < 0 else (t, self._take(n))
        if t == "_":
            return (t, None)
        if t in "*~>":
            n = int(rest)
            return (t, None) if n < 0 else (t, [self.read() for _ in range(n)])
        if t == "%":
            n = int(rest)
            return (t, [(self.read(), self.read()) for _ in range(n)])
        raise ValueError(l)

    def cmd(self, *a):
        self.send(*a)
        return self.read()


R = Raw(args.redis)
D = Raw(args.dreads)
R3 = Raw(args.redis, 3)
D3 = Raw(args.dreads, 3)


def both(*a):
    return R.cmd(*a), D.cmd(*a)


R.cmd("CONFIG", "SET", "search-fork-gc-run-interval", "1")
R.cmd("CONFIG", "SET", "search-fork-gc-clean-threshold", "0")

# ------------------------------------------------------------------ corpus

WORDS = ("hello world running runs run runner dogs dog cat cats the a of and is "
         "quick quickly brown fox jumps jumped over lazy generously generous "
         "communication café École straße 3.14 -3 42 x2y foo bar baz "
         "apple apples applied applying nation national nationality").split()
STOP = {"the", "a", "of", "and", "is"}


def sentence(n):
    out = []
    for _ in range(n):
        w = rnd.choice(WORDS)
        if rnd.random() < 0.08:
            w = w.upper()
        out.append(w)
    seps = [" ", " ", " ", ", ", ". ", "-", " "]
    s = out[0]
    for w in out[1:]:
        s += rnd.choice(seps) + w
    return s


def make_doc(i):
    d = {}
    if rnd.random() < 0.9:
        d["t"] = sentence(rnd.randint(1, 9))
    if rnd.random() < 0.6:
        d["u"] = sentence(rnd.randint(1, 5))
    if rnd.random() < 0.5:
        d["g"] = rnd.choice(["red", "blue", "green", "red,blue"])
    if rnd.random() < 0.6:
        d["n"] = str(rnd.randint(0, 20))
    if rnd.random() < 0.3:
        d["x"] = "extra"
    if not d:
        d["n"] = "1"
    # random field order (redis keeps the hash's insertion order)
    items = list(d.items())
    rnd.shuffle(items)
    return dict(items)


INDEXES = {
    "tx": ["PREFIX", 1, "tx:", "SCHEMA", "t", "TEXT", "u", "TEXT", "WEIGHT", 2, "g", "TAG",
           "n", "NUMERIC", "SORTABLE"],
    "ty": ["PREFIX", 1, "tx:", "SCHEMA", "u", "TEXT", "NOSTEM", "t", "TEXT", "WEIGHT", 0.5,
           "n", "NUMERIC"],
    "tz": ["PREFIX", 1, "tx:", "STOPWORDS", 2, "foo", "bar", "SCHEMA", "t", "TEXT", "SORTABLE",
           "u", "TEXT"],
}

fails = 0
checks = 0


def show(kind, a, r, d):
    global fails
    fails += 1
    if fails <= 40 or args.v:
        print("DIFF %s %s\n  redis : %s\n  dreads: %s" % (kind, a, str(r)[:900], str(d)[:900]))


def plain(v):
    t, x = v
    return x.decode() if isinstance(x, bytes) else x


def canon_doc(item):
    """A document's fields: redis:8 orders them by a lookup shared by the
    whole reply; compare the set (the order has its own check)."""
    t, x = item
    if t == "*" and x and len(x) % 2 == 0 and all(e[0] == "$" for e in x):
        pairs = sorted((x[i], x[i + 1]) for i in range(0, len(x), 2))
        return ("*", pairs)
    return item


def canon_search(v, nocontent):
    t, x = v
    if t != "*" or nocontent:
        return v
    return (t, [canon_doc(e) for e in x])


def search(a, nocontent=True, order_check=False):
    global checks
    checks += 1
    r, d = both("FT.SEARCH", *a)
    if order_check:
        if r != d:
            show("SEARCH", a, r, d)
        return r
    if canon_search(r, nocontent) != canon_search(d, nocontent):
        show("SEARCH", a, r, d)
    return r


def explain(idx, qs, extra=()):
    global checks
    checks += 1
    r, d = both("FT.EXPLAIN", idx, qs, *extra)
    if r != d:
        show("EXPLAIN", (idx, qs) + tuple(extra), r, d)


# ------------------------------------------------------------------ queries


def term():
    w = rnd.choice(WORDS + ["xyzzy", "hel", "run"])
    if rnd.random() < 0.1:
        w = w.upper()
    r = rnd.random()
    if r < 0.08 and len(w) >= 2:
        return w[:rnd.randint(2, len(w))] + "*"
    if r < 0.12:
        return "%" + w + "%"
    if r < 0.14:
        return "%%" + w + "%%"
    if r < 0.17 and len(w) > 3:
        return "*" + w[1:]
    return w


def atom(depth, dialect):
    r = rnd.random()
    if r < 0.45 or depth > 2:
        return term()
    if r < 0.55:
        return '"%s"' % " ".join(rnd.choice([w for w in WORDS if w.lower() not in STOP and not w[0] in "-3"])
                                 for _ in range(rnd.randint(1, 3)))
    if r < 0.65:
        f = rnd.choice(["t", "u", "t|u"])
        return "@%s:%s" % (f, atom(depth + 1, dialect))
    if r < 0.72:
        return "@g:{%s}" % rnd.choice(["red", "blue", "red|green", "bl*"])
    if r < 0.78:
        a, b = sorted((rnd.randint(0, 20), rnd.randint(0, 20)))
        return "@n:[%d %d]" % (a, b)
    if r < 0.86:
        return "(%s)" % expr(depth + 1, dialect)
    if r < 0.91:
        return "-" + atom(depth + 1, dialect)
    if r < 0.95:
        return "~" + atom(depth + 1, dialect)
    return term() + "=>{$weight:%s}" % rnd.choice(["2", "0.5", "3"])


def expr(depth, dialect):
    parts = [atom(depth, dialect) for _ in range(rnd.randint(1, 3))]
    s = parts[0]
    for p in parts[1:]:
        s += rnd.choice([" ", " ", " | ", "|"]) + p
    return s


def query_opts(dialect):
    o = ["DIALECT", dialect]
    if rnd.random() < 0.15:
        o.append("VERBATIM")
    if rnd.random() < 0.1:
        o += ["SLOP", rnd.choice([0, 1, 2])]
    if rnd.random() < 0.1:
        o.append("INORDER")
    if rnd.random() < 0.08:
        o += ["INFIELDS", 1, rnd.choice(["t", "u"])]
    if rnd.random() < 0.25:
        o += ["SCORER", rnd.choice(["TFIDF", "TFIDF.DOCNORM", "BM25", "BM25STD.NORM",
                                     "BM25STD.TANH", "DISMAX", "DOCSCORE", "BM25STD"])]
    return o


def run_queries(idx, n):
    for _ in range(n):
        dialect = rnd.choice([1, 2, 2])
        qs = expr(0, dialect)
        o = query_opts(dialect)
        explain(idx, qs, o)
        search([idx, qs, "NOCONTENT", "WITHSCORES", "LIMIT", 0, 1000] + o, order_check=True)


def fixed():
    for idx in INDEXES:
        for d in (1, 2):
            for qs in ["*", "hello", "hello world", "running", "@t:hello", "@u:dogs",
                       "hello|world", "-hello", "~hello", "\"quick brown\"", "run*",
                       "%helo%", "*ing", "@g:{red}", "@n:[1 5]", "hello @n:[1 10]",
                       "café", "ÉCOLE", "3.14", "-3", "the", "foo bar",
                       "hello=>{$weight:2}", "(hello world)=>{$weight:3}"]:
                explain(idx, qs, ("DIALECT", d))
                search([idx, qs, "NOCONTENT", "WITHSCORES", "DIALECT", d, "LIMIT", 0, 1000],
                       order_check=True)
                search([idx, qs, "DIALECT", d, "LIMIT", 0, 1000], nocontent=False)
                search([idx, qs, "DIALECT", d, "LIMIT", 0, 1000], order_check=True,
                       nocontent=False)
        r, d = R3.cmd("FT.SEARCH", idx, "hello", "WITHSCORES"), D3.cmd("FT.SEARCH", idx, "hello", "WITHSCORES")
        global checks
        checks += 1
        if r != d:
            show("SEARCH3", (idx, "hello"), r, d)


def info_check():
    global checks
    for idx in INDEXES:
        checks += 1
        r, d = both("FT.INFO", idx)
        keep = ("attributes", "num_docs", "num_records", "index_definition",
                "index_options") + (() if args.sharded else ("num_terms",))

        def pick(v):
            x = v[1]
            return [(plain(x[i]), x[i + 1]) for i in range(0, len(x), 2) if plain(x[i]) in keep]

        if pick(r) != pick(d):
            show("INFO", idx, pick(r), pick(d))


# ------------------------------------------------------------------ run

both("FLUSHALL")
for name, spec in INDEXES.items():
    rr, dd = both("FT.CREATE", name, *spec)
    if rr != dd:
        show("CREATE", name, rr, dd)
NDOCS = 80
for i in range(NDOCS):
    doc = make_doc(i)
    flat = [x for kv in doc.items() for x in kv]
    both("HSET", "tx:%d" % i, *flat)
time.sleep(1.0)
if args.load_only:
    sys.exit(0)
fixed()
info_check()
run_queries("tx", args.queries // 2)
run_queries("ty", args.queries // 4)
run_queries("tz", args.queries // 4)
# updates and deletions, then the GC has to catch up before scores agree
for i in rnd.sample(range(NDOCS), 15):
    both("DEL", "tx:%d" % i)
for i in rnd.sample(range(NDOCS), 15):
    doc = make_doc(i)
    flat = [x for kv in doc.items() for x in kv]
    both("HSET", "tx:%d" % i, *flat)
time.sleep(6)
print("-- phase 2 (after updates and deletions)")
fixed()
info_check()
run_queries("tx", args.queries // 4)
print("ft_text_diff: %d checks, %d differ" % (checks, fails))
sys.exit(1 if fails else 0)
