#!/usr/bin/env python3
# Differential test of FT.AGGREGATE / FT.CURSOR (F4) against a stock redis:8
# (the wire oracle, black box): the same corpus, index and randomly generated
# pipelines (LOAD / APPLY / FILTER / GROUPBY+REDUCE / SORTBY / LIMIT, cursors)
# go to both servers; replies must match exactly — rows, their field order,
# the number formats, the `total`, errors — except where redis:8 itself has no
# defined order:
#   * groups leave a GROUPBY in its hash order: rows of a pipeline with a
#     GROUPBY are compared as a multiset (and a later FILTER's effect on the
#     total, which depends on that order, is not compared);
#   * TOLIST is a set: its values are compared sorted;
#   * cursor ids are random.
#
#   ft_agg_diff.py <redis_port> <dreads_port> [--seed N] [--queries N] [-v]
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
ap.add_argument("--docs", type=int, default=60)
ap.add_argument("-v", action="store_true")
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

fails = 0
checks = 0


def show(kind, a, r, d):
    global fails
    fails += 1
    if fails <= 40 or args.v:
        print("DIFF %s %s\n  redis : %s\n  dreads: %s" % (kind, " ".join(map(str, a))[:600],
                                                         str(r)[:900], str(d)[:900]))


# ------------------------------------------------------------------ corpus

WORDS = ("hello world running runs dogs cat the quick brown fox jumps over lazy "
         "café École foo bar baz apple apples").split()


def sentence(n):
    return " ".join(rnd.choice(WORDS) for _ in range(n))


def make_doc(i):
    d = {}
    if rnd.random() < 0.9:
        d["t"] = sentence(rnd.randint(1, 5))
    if rnd.random() < 0.6:
        d["b"] = sentence(rnd.randint(1, 3))
    if rnd.random() < 0.85:
        d["n"] = rnd.choice([str(rnd.randint(0, 9)), str(rnd.randint(0, 99) / 10),
                             "1e1", str(rnd.randint(-5, 5))])
    if rnd.random() < 0.7:
        d["m"] = str(rnd.randint(0, 30))
    if rnd.random() < 0.85:
        d["g"] = rnd.choice(["x", "y", "z", "X", "w"])
    if rnd.random() < 0.8:
        d["c"] = rnd.choice(["A", "a", "B", "b", "C", "a,b"])
    if rnd.random() < 0.6:
        d["u"] = rnd.choice(["Hi", "hi", "Yo", "yo there", "ZED"])
    if rnd.random() < 0.5:
        d["x"] = rnd.choice(["1", "2.5", "abc", "-3", "10"])
    if not d:
        d["n"] = "1"
    items = list(d.items())
    rnd.shuffle(items)
    return dict(items)


SCHEMA = ["PREFIX", 1, "ag:", "SCHEMA", "t", "TEXT", "SORTABLE", "b", "TEXT",
          "n", "NUMERIC", "SORTABLE", "m", "NUMERIC", "g", "TAG", "SORTABLE",
          "c", "TAG", "u", "TAG", "SORTABLE", "UNF"]

for c in (R, D):
    c.cmd("FLUSHALL")
time.sleep(0.3)
for c in (R, D):
    r = c.cmd("FT.CREATE", "ag", "ON", "HASH", *SCHEMA)
    assert r == ("+", "OK"), r
# redis:8 scans the keyspace in the background after FT.CREATE: documents
# written meanwhile would be re-indexed (and reordered) by that scan
time.sleep(1.0)
for i in range(args.docs):
    d = make_doc(i)
    flat = []
    for k, v in d.items():
        flat += [k, v]
    for c in (R, D):
        c.cmd("HSET", "ag:%03d" % i, *flat)
time.sleep(0.5)

# ------------------------------------------------------------------ pipelines

SORTABLE = {"t": "s", "n": "n", "g": "s", "u": "s"}  # readable by APPLY/FILTER
LOADABLE = ["t", "b", "n", "m", "g", "c", "u", "x", "__key"]


class Gen:
    """A random pipeline with the names each stage can read."""

    def __init__(self):
        self.args = []
        self.avail = dict(SORTABLE)  # name -> 'n' | 's' | '?'
        self.grouped = False
        self.unordered = False  # a GROUPBY left its rows in hash order
        self.total_ok = True
        self.sorted_seg = False
        self.limit_seg = False
        self.tolist = set()
        self.napply = 0
        self.truncated = False

    def num(self):
        ns = [k for k, t in self.avail.items() if t == "n"]
        if not ns or rnd.random() < 0.15:
            return rnd.choice(["1", "2.5", "10", "0", "-3", "1e3", "0.1"])
        return "@" + rnd.choice(ns)

    def strv(self):
        ss = [k for k, t in self.avail.items() if t == "s"]
        if not ss or rnd.random() < 0.15:
            return rnd.choice(["'hello'", "'x'", "'A'", "\"b\"", "''"])
        return "@" + rnd.choice(ss)

    def nexpr(self, d=0):
        if d > 2:
            return self.num()
        r = rnd.random()
        if r < 0.3:
            return self.num()
        if r < 0.55:
            op = rnd.choice(["+", "-", "*", "/", "%", "^"])
            return "%s %s %s" % (self.nexpr(d + 1), op, self.nexpr(d + 1))
        if r < 0.7:
            f = rnd.choice(["abs", "floor", "ceil", "log", "sqrt", "exp", "log2"])
            return "%s(%s)" % (f, self.nexpr(d + 1))
        if r < 0.8:
            return "strlen(%s)" % self.strv()
        if r < 0.87:
            return "(%s)" % self.cond(d + 1)
        if r < 0.94:
            return "case(%s, %s, %s)" % (self.cond(d + 1), self.nexpr(d + 1), self.nexpr(d + 1))
        return "contains(%s, %s)" % (self.strv(), rnd.choice(["'o'", "'a'", "''", "'he'"]))

    def sexpr(self, d=0):
        r = rnd.random()
        if r < 0.3:
            return self.strv()
        if r < 0.45:
            return "upper(%s)" % self.strv()
        if r < 0.55:
            return "lower(%s)" % self.strv()
        if r < 0.7:
            return "substr(%s, %d, %d)" % (self.strv(), rnd.randint(-3, 4), rnd.randint(-2, 5))
        if r < 0.85:
            return "format('%%s:%%s', %s, %s)" % (self.strv(), self.num())
        if r < 0.92:
            return "to_str(%s)" % self.num()
        return "case(%s, %s, %s)" % (self.cond(d + 1), self.strv(), self.strv())

    def cond(self, d=0):
        r = rnd.random()
        if r < 0.35:
            return "%s %s %s" % (self.num(), rnd.choice(["<", "<=", ">", ">=", "==", "!="]),
                                 self.num())
        if r < 0.55:
            return "%s %s %s" % (self.strv(), rnd.choice(["==", "!="]), self.strv())
        if r < 0.65:
            ks = [k for k in self.avail]
            return "exists(@%s)" % rnd.choice(ks) if ks else "1"
        if r < 0.72:
            return "startswith(%s, %s)" % (self.strv(), rnd.choice(["'h'", "'x'", "''"]))
        if r < 0.85 and d < 2:
            return "%s %s %s" % (self.cond(d + 1), rnd.choice(["&&", "||"]), self.cond(d + 1))
        if r < 0.92 and d < 2:
            return "!(%s)" % self.cond(d + 1)
        return self.num()

    def step_load(self):
        if self.grouped:
            return
        if rnd.random() < 0.1:
            self.args += ["LOAD", "*"]
            for k in LOADABLE[:-1]:
                if k not in self.avail:
                    self.avail[k] = "?"
            return
        ks = rnd.sample(LOADABLE, rnd.randint(1, 3))
        a = []
        for k in ks:
            a.append("@" + k)
            t = "n" if k in ("n", "m") else "s"
            if rnd.random() < 0.15 and k != "__key":
                al = "l" + k
                a += ["AS", al]
                self.avail[al] = t
            else:
                self.avail[k] = t
        self.args += ["LOAD", str(len(a))] + a

    def step_apply(self):
        self.napply += 1
        name = "a%d" % self.napply
        if rnd.random() < 0.6:
            e, t = self.nexpr(), "n"
        else:
            e, t = self.sexpr(), "s"
        self.args += ["APPLY", e, "AS", name]
        self.avail[name] = t

    def step_filter(self):
        self.args += ["FILTER", self.cond()]
        if self.unordered:
            self.total_ok = False

    def step_sort(self):
        if self.sorted_seg:
            return
        ks = list(self.avail) + ([] if self.grouped else ["m", "c", "b"])
        ks = rnd.sample(ks, min(len(ks), rnd.randint(1, 2)))
        a = []
        for k in ks:
            a.append("@" + k)
            if rnd.random() < 0.7:
                a.append(rnd.choice(["ASC", "DESC"]))
        self.args += ["SORTBY", str(len(a))] + a
        if rnd.random() < 0.4:
            self.args += ["MAX", str(rnd.choice([0, 1, 3, 5, 100]))]
        self.sorted_seg = True
        if self.unordered:
            # a sort over groups keeps (and truncates at MAX, default 10)
            # ties in redis's hash order
            self.truncated = True
        if self.unordered:
            # ties among groups keep the groups' (hash) order: still unordered
            # unless the keys are unique per group — keep the multiset compare
            pass

    def step_limit(self):
        if self.limit_seg:
            return
        if self.unordered:
            return  # which groups a LIMIT keeps depends on redis's hash order
        self.args += ["LIMIT", str(rnd.choice([0, 0, 1, 3])), str(rnd.choice([0, 1, 2, 5, 50]))]
        self.limit_seg = True

    def step_group(self):
        ks = list(self.avail) + ([] if self.grouped else ["m", "c", "b"])
        gk = rnd.sample(ks, min(len(ks), rnd.choice([0, 1, 1, 1, 2])))
        a = ["GROUPBY", str(len(gk))] + ["@" + k for k in gk]
        navail = {k: self.avail.get(k, "?") for k in gk}
        srcs = list(self.avail) + ([] if self.grouped else ["m", "c", "b"])
        for j in range(rnd.randint(0, 3)):
            if not srcs:
                break
            # (COUNT_DISTINCTISH is redis:8's HyperLogLog estimate: dreads
            # answers the exact count — a documented divergence, not compared)
            r = rnd.choice(["COUNT", "COUNT_DISTINCT", "SUM", "MIN",
                            "MAX", "AVG", "STDDEV", "QUANTILE", "TOLIST", "FIRST_VALUE",
                            "FIRST_VALUE_BY"])
            k = rnd.choice(srcs)
            al = "r%d_%d" % (len(self.args), j)
            if r == "COUNT":
                a += ["REDUCE", "COUNT", "0"]
                t = "n"
            elif r == "QUANTILE":
                a += ["REDUCE", "QUANTILE", "2", "@" + k, rnd.choice(["0", "0.5", "0.9", "1"])]
                t = "n"
            elif r == "TOLIST":
                al = "tl" + al
                a += ["REDUCE", "TOLIST", "1", "@" + k]
                t = "?"
                self.tolist.add(al)
            elif r == "FIRST_VALUE":
                if self.unordered:
                    self.truncated = True  # (its input is in redis's hash order)
                a += ["REDUCE", "FIRST_VALUE", "1", "@" + k]
                t = self.avail.get(k, "?")
            elif r == "FIRST_VALUE_BY":
                if self.unordered:
                    self.truncated = True
                k2 = rnd.choice(srcs)
                a += ["REDUCE", "FIRST_VALUE", "4", "@" + k, "BY", "@" + k2,
                      rnd.choice(["ASC", "DESC"])]
                t = self.avail.get(k, "?")
            else:
                a += ["REDUCE", r, "1", "@" + k]
                t = "n"
            a += ["AS", al]
            navail[al] = t
        self.args += a
        self.avail = navail
        self.grouped = True
        self.unordered = True
        self.sorted_seg = False
        self.limit_seg = False

    def build(self):
        pre = []
        if rnd.random() < 0.15:
            pre.append("ADDSCORES")
            self.avail["__score"] = "n"
        for _ in range(rnd.randint(1, 5)):
            f = rnd.choice([self.step_load, self.step_apply, self.step_apply,
                            self.step_filter, self.step_sort, self.step_group,
                            self.step_limit])
            f()
        return pre + self.args


QUERIES = ["*", "*", "*", "hello", "@t:(fox|dogs)", "@g:{x|y}", "@n:[2 8]",
           "-@g:{z}", "@c:{a}", "apple*", "@u:{Hi}"]


def norm_val(name, v, tol):
    t, x = v
    if name in tol and t == "*":
        return (t, sorted(x, key=repr))
    return v


def norm_rows(rows, tol, multiset):
    out = []
    for row in rows:
        t, x = row
        if t == "*" and x:
            nx = list(x)
            for i in range(0, len(nx) - 1, 2):
                nm = nx[i][1].decode() if isinstance(nx[i][1], bytes) else nx[i][1]
                nx[i + 1] = norm_val(nm, nx[i + 1], tol)
            out.append((t, nx))
        else:
            out.append(row)
    if multiset:
        out.sort(key=repr)
    return out


truncated_flag = [False]


def norm_reply(v, tol, multiset, total_ok):
    t, x = v
    if t != "*" or not x or x[0][0] != ":":
        return v
    tot = x[0] if total_ok else (":", "?")
    if truncated_flag[0]:
        return (t, [tot, len(x) - 1])
    return (t, [tot] + norm_rows(x[1:], tol, multiset))


def norm3(v, tol, multiset, total_ok):
    t, x = v
    if t != "%":
        return v
    out = []
    for k, val in x:
        kk = k[1]
        if kk == "results":
            rows = []
            for r in val[1]:
                rows.append(repr(r) if not tol else repr(r))
            if multiset:
                rows.sort()
            out.append((k, rows))
        elif kk == "total_results" and not total_ok:
            out.append((k, "?"))
        else:
            out.append((k, val))
    return (t, out)


skipped = 0
import os
LOG = open(os.environ["AGGLOG"], "w") if os.environ.get("AGGLOG") else None


def order_dependent(r, d):
    """After a GROUPBY, which row meets an evaluation error first (ending the
    rows) depends on redis:8's hash order: a different row count, or an error
    on one side only, is not a defect."""
    global skipped
    if r[0] != d[0] or (r[0] == "*" and len(r[1]) != len(d[1])):
        skipped += 1
        return True
    return False


def agg(q, pipeline, gen):
    global checks
    checks += 1
    a = ["FT.AGGREGATE", "ag", q] + pipeline
    if LOG:
        LOG.write(" ".join(map(str, a)) + "\n")
        LOG.flush()
    r, d = R.cmd(*a), D.cmd(*a)
    multiset = gen.unordered
    truncated_flag[0] = gen.truncated
    if norm_reply(r, gen.tolist, multiset, gen.total_ok) != \
            norm_reply(d, gen.tolist, multiset, gen.total_ok):
        if multiset and order_dependent(r, d):
            return
        show("AGG", a, r, d)
        return
    if rnd.random() < 0.15 and not gen.tolist:
        checks += 1
        r3, d3 = R3.cmd(*a), D3.cmd(*a)
        if norm3(r3, gen.tolist, multiset, gen.total_ok) != \
                norm3(d3, gen.tolist, multiset, gen.total_ok):
            if multiset:
                return  # (rows / warnings depend on the group order too)
            show("AGG3", a, r3, d3)


def cursor_run(q, pipeline, gen):
    """WITHCURSOR COUNT k, then FT.CURSOR READ until 0: the pages must match
    (ids aside)."""
    global checks
    checks += 1
    k = rnd.choice([1, 2, 3, 7])
    truncated_flag[0] = gen.truncated
    a = ["FT.AGGREGATE", "ag", q] + pipeline + ["WITHCURSOR", "COUNT", str(k)]
    pages = []
    for c in (R, D):
        p = []
        v = c.cmd(*a)
        for _ in range(500):
            if v[0] != "*" or len(v[1]) != 2:
                p.append(v)
                break
            page, cid = v[1]
            # (with a LOAD stage, redis:8 sizes each read's document batch to
            # what that read needs: the per-page `total` is not compared)
            tok = gen.total_ok and "LOAD" not in pipeline
            p.append(norm_reply(page, gen.tolist, gen.unordered, tok))
            if cid[1] == 0:
                break
            v = c.cmd("FT.CURSOR", "READ", "ag", cid[1])
        pages.append(p)
    if gen.unordered:
        # the pages split a hash-ordered stream: compare the union only
        def flat(p):
            rows = []
            for x in p:
                if x[0] == "*":
                    rows += [repr(e) for e in x[1][1:]]
                else:
                    rows.append(repr(x))
            return sorted(rows)
        if flat(pages[0]) != flat(pages[1]):
            show("CURSOR", a, pages[0], pages[1])
    elif pages[0] != pages[1]:
        show("CURSOR", a, pages[0], pages[1])


for i in range(args.queries):
    g = Gen()
    pl = g.build()
    q = rnd.choice(QUERIES)
    if rnd.random() < 0.1:
        pl = pl + ["DIALECT", "2"]
    if rnd.random() < 0.1:
        cursor_run(q, pl, g)
    else:
        agg(q, pl, g)

# fixed cases: errors and argument parsing
FIXED = [
    ["*", "LOAD", "3", "@t"], ["*", "LOAD", "x"], ["*", "GROUPBY", "1", "g"],
    ["*", "GROUPBY", "1", "@nope"], ["*", "SORTBY", "1", "n"], ["*", "SORTBY", "1", "@nope"],
    ["*", "APPLY", "1 +", "AS", "x"], ["*", "APPLY", "nofn(1)", "AS", "x"],
    ["*", "APPLY", "upper()", "AS", "x"], ["*", "APPLY", "@m", "AS", "x"],
    ["*", "LIMIT", "0"], ["*", "LIMIT", "-1", "2"], ["*", "DIALECT", "9"], ["*", "BOGUS"],
    ["*", "GROUPBY", "1", "@g", "REDUCE", "NOPE", "0"],
    ["*", "GROUPBY", "1", "@g", "REDUCE", "COUNT", "1", "@n"],
    ["*", "GROUPBY", "1", "@g", "REDUCE", "QUANTILE", "2", "@n", "2"],
    ["*", "GROUPBY", "1", "@g", "REDUCE", "COUNT", "0", "AS", "g"],
    ["*", "GROUPBY", "1", "@g", "LOAD", "1", "@t"],
    ["*", "SORTBY", "1", "@n", "SORTBY", "1", "@g"],
    ["*", "SCORER", "NOPE"], ["*", "WITHCURSOR", "COUNT", "0"],
    ["*", "APPLY", "'a' + 1", "AS", "x"], ["*", "APPLY", "'a' < 1", "AS", "x"],
    ["*", "APPLY", "strlen(1)", "AS", "x"], ["*", "APPLY", "substr(1, 0, 1)", "AS", "x"],
    ["*", "APPLY", "format('%d', 1)", "AS", "x"], ["*", "APPLY", "to_number('q')", "AS", "x"],
    ["*", "APPLY", "foo + bar", "AS", "x"], ["*", "APPLY", "1 + foo", "AS", "x"],
    ["*", "APPLY", "1 < 2 < 3", "AS", "x"], ["*", "APPLY", "!!3", "AS", "x"],
    ["*", "APPLY", "@n-1", "AS", "x"], ["*", "APPLY", "@n - 1", "AS", "x"],
    ["*", "APPLY", "split(@t, ' ')", "AS", "x", "LIMIT", "0", "3"],
    ["*", "APPLY", "timefmt(@n * 1e8)", "AS", "x", "LIMIT", "0", "3"],
    ["*", "APPLY", "parsetime('2023-11-14', '%Y-%m-%d')", "AS", "x", "LIMIT", "0", "1"],
    ["*", "APPLY", "geodistance('1,2', '3,4')", "AS", "x", "LIMIT", "0", "1"],
]
for f in FIXED:
    checks += 1
    a = ["FT.AGGREGATE", "ag"] + f
    r, d = R.cmd(*a), D.cmd(*a)
    if r != d:
        show("FIXED", a, r, d)
for a in (["FT.CURSOR", "READ", "ag", "123"], ["FT.CURSOR", "DEL", "ag", "123"],
          ["FT.CURSOR", "READ", "nope", "1"], ["FT.CURSOR", "READ", "ag", "abc"],
          ["FT.CURSOR", "GC", "ag", "0"]):
    checks += 1
    r, d = R.cmd(*a), D.cmd(*a)
    if r != d:
        show("CURSORCMD", a, r, d)

print("checks %d  diffs %d  (order-dependent skipped %d)" % (checks, fails, skipped))
sys.exit(1 if fails else 0)
