#!/usr/bin/env python3
# Differential test of the Query Engine (FT.*) against a stock redis:8 (the wire
# oracle, black box): the same documents, index definitions and queries go to
# both servers and the replies must match — byte for byte in the RESP types,
# modulo the ORDER of results the docs leave unspecified (no SORTBY: results are
# compared as a set; with a LIMIT that cuts the set, only the total and the page
# size are compared, since any page of the set is a valid answer).
#
#   ft_diff.py <redis_port> <dreads_port> [-v]
#
# Known, documented divergences are listed in KNOWN (they print, never fail).
import socket, sys

VERBOSE = "-v" in sys.argv


class Raw:
    """Tiny RESP client returning TYPED trees: (type, value)."""

    def __init__(self, port, proto=2):
        self.s = socket.create_connection(("127.0.0.1", port))
        self.buf = b""
        if proto == 3:
            self.cmd("HELLO", "3")

    def send(self, *args):
        out = [b"*%d\r\n" % len(args)]
        for a in args:
            a = a if isinstance(a, bytes) else str(a).encode()
            out.append(b"$%d\r\n%s\r\n" % (len(a), a))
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
            return ("_", None)
        if t in "*~>":
            n = int(rest)
            return (t, None) if n < 0 else (t, [self.read() for _ in range(n)])
        if t == "%" or t == "|":
            n = int(rest)
            return (t, [(self.read(), self.read()) for _ in range(n)])
        raise ValueError("bad RESP %r" % l)

    def cmd(self, *args):
        self.send(*args)
        return self.read()


def plain(v):
    """typed tree -> python (for messages)."""
    t, x = v
    if t in "*~>":
        return None if x is None else [plain(e) for e in x]
    if t == "%":
        return {repr(plain(a)): plain(b) for a, b in x}
    if isinstance(x, bytes):
        return x.decode(errors="replace")
    return x if t != "-" else "ERR:" + x


def opts_of(args):
    up = [str(a).upper() for a in args]
    lim = (0, 10)
    if "LIMIT" in up:
        try:
            i = up.index("LIMIT")
            lim = (int(args[i + 1]), int(args[i + 2]))
        except (IndexError, ValueError):
            pass
    return {
        "sorted": "SORTBY" in up,
        "per": 1 + ("WITHSCORES" in up) + ("WITHPAYLOADS" in up) + ("WITHSORTKEYS" in up)
        + ("NOCONTENT" not in up and not ("RETURN" in up and str(args[up.index("RETURN") + 1]) == "0")),
        "limit": lim,
    }


def canon_fields(item):
    """Field order inside a document under SORTBY: redis:8 itself is not stable
    there (the same document comes back with its non-sort fields in different
    orders for ASC and DESC), so keep the first (sort) field and sort the rest."""
    t, x = item
    if t == "*" and x and len(x) % 2 == 0:
        pairs = [(x[i], x[i + 1]) for i in range(0, len(x), 2)]
        pairs = pairs[:1] + sorted(pairs[1:], key=repr)
        return ("*", [e for pr in pairs for e in pr])
    if t == "%" and x:
        return ("%", x[:1] + sorted(x[1:], key=repr))
    return item


def canon_doc3(m):
    t, x = m
    if t != "%":
        return m
    return ("%", [(a, canon_fields(b)) if plain(a) == "extra_attributes" else (a, b)
                  for a, b in x])


def norm_search(v, args):
    """Canonical form of an FT.SEARCH reply (order-insensitive without SORTBY)."""
    o = opts_of(args)
    t, x = v
    if t == "-":
        return v
    if t == "*":  # RESP2: total, then `per` items per doc
        total = x[0]
        docs = [tuple(repr(canon_fields(e)) if o["sorted"] else repr(e)
                      for e in x[i:i + o["per"]]) for i in range(1, len(x), o["per"])]
    elif t == "%":
        d = {plain(a): b for a, b in x}
        total = d.get("total_results")
        docs = [repr(canon_doc3(r) if o["sorted"] else r) for r in d["results"][1]]
        meta = [(repr(a), repr(b)) for a, b in x if plain(a) != "results"]
        total = (total, tuple(meta))
    else:
        return v
    if not o["sorted"]:
        tot = total[1] if isinstance(total, tuple) else total
        n = tot if isinstance(tot, int) else tot
        cut = isinstance(n, int) and n > len(docs) + o["limit"][0]
        if cut or o["limit"][0] > 0:
            return ("search-page", repr(total), len(docs))
        docs = sorted(docs)
    return ("search", repr(total), docs)


def norm_set(v):
    t, x = v
    if t in "*~" and x is not None:
        return (t, sorted(repr(e) for e in x))
    return v


INFO_KEYS = ["index_name", "index_options", "index_definition", "attributes", "num_docs",
             "hash_indexing_failures", "num_terms", "indexing", "percent_indexed",
             "Index Errors"]


def norm_info(v):
    t, x = v
    if t == "-":
        return v
    if t == "*":
        pairs = [(plain(x[i]), x[i + 1]) for i in range(0, len(x), 2)]
    else:
        pairs = [(plain(a), b) for a, b in x]
    return [(k, repr(b)) for k, b in pairs if k in INFO_KEYS]


# ------------------------------------------------------------------ dataset

DOCS = {
    "ftd:1": {"color": "Red", "price": "10", "name": "Ab", "cats": "a;b", "qty": "3"},
    "ftd:2": {"color": "blue", "price": "20.5", "name": "ab", "cats": "b", "qty": "-1"},
    "ftd:3": {"color": "red, green", "price": "7", "name": "x y", "cats": "c;d ;e e"},
    "ftd:4": {"other": "1"},
    "ftd:5": {"color": "GREEN", "price": "-3", "name": "Zed", "qty": "100"},
    "ftd:6": {"color": "yellow,blue", "price": "1e3", "name": "ab"},
    "ftd:7": {"color": "", "price": "0", "name": ""},
    "ftd:8": {"color": "Red", "price": "inf"},
    "ftd:9": {"color": "teal", "price": "oops"},  # invalid numeric: not indexed
    "ftd:10": {"color": "red", "price": "15", "name": "AB", "cats": "a"},
    "ftd:11": {"color": "purple", "price": "15", "qty": "15"},
    "ftd:12": {"price": "-0.5", "cats": "z"},
    "fte:1": {"color": "red", "price": "1"},  # other prefix
}

INDEXES = [
    ["ftdi", "ON", "HASH", "PREFIX", 1, "ftd:", "SCHEMA",
     "color", "TAG", "SORTABLE", "price", "NUMERIC", "SORTABLE",
     "name", "TAG", "CASESENSITIVE", "cats", "TAG", "SEPARATOR", ";", "qty", "NUMERIC"],
    ["ftdj", "PREFIX", 2, "ftd:1", "fte:", "SCHEMA", "color", "AS", "c", "TAG",
     "price", "AS", "p", "NUMERIC"],
]

Q = []  # (args...) for FT.SEARCH


def q(*a):
    Q.append(list(a))


for d in (1, 2, 3):
    D = ["DIALECT", d]
    q("ftdi", "*", *D)
    q("ftdi", "@color:{red}", *D)
    q("ftdi", "@color:{RED}", *D)
    q("ftdi", "@color:{red|blue}", *D)
    q("ftdi", "@color:{ red }", *D)
    q("ftdi", "@color:{gr*}", *D)
    q("ftdi", "@color:{g*}", *D)
    q("ftdi", "@color:{*een}", *D)
    q("ftdi", "@color:{*ee*}", *D)
    q("ftdi", "@name:{ab}", *D)
    q("ftdi", "@name:{Ab}", *D)
    q("ftdi", "@name:{x y}", *D)
    q("ftdi", r"@name:{x\ y}", *D)
    q("ftdi", "@cats:{e e}", *D)
    q("ftdi", "@cats:{d}", *D)
    q("ftdi", "@price:[10 20]", *D)
    q("ftdi", "@price:[(10 20]", *D)
    q("ftdi", "@price:[10 (20.5]", *D)
    q("ftdi", "@price:[-inf 0]", *D)
    q("ftdi", "@price:[1000 +inf]", *D)
    q("ftdi", "@price:[inf inf]", *D)
    q("ftdi", "@price:[0 0]", *D)
    q("ftdi", "-@color:{red}", *D)
    q("ftdi", "@color:{red} @price:[0 12]", *D)
    q("ftdi", "@color:{red} -@price:[0 12]", *D)
    q("ftdi", "(@color:{red} | @color:{blue}) @price:[0 100]", *D)
    q("ftdi", "@price:[0 100] (@color:{red} | @color:{blue})", *D)
    q("ftdi", "@qty:[0 50] @price:[0 50]", *D)
    q("ftdi", "@price:{red}", *D)
    q("ftdi", "@color:[1 2]", *D)
    q("ftdi", "hello", *D)
    q("ftdi", "@nope:{x}", *D)
    q("ftdi", "", *D)
    q("ftdi", "-*", *D)
    q("ftdi", "@price:[a b]", *D)
    q("ftdi", "@color:{red} @price:[2 2] | @color:{blue}", *D)
    q("ftdj", "@c:{red}", *D)
    q("ftdj", "@p:[0 100]", *D)
    q("ftdj", "@color:{red}", *D)
for d in (2, 3):
    D = ["DIALECT", d]
    q("ftdi", "@price>10", *D)
    q("ftdi", "@price >= 10", *D)
    q("ftdi", "@price<10", *D)
    q("ftdi", "@price <= 10", *D)
    q("ftdi", "@price == 15", *D)
    q("ftdi", "@price != 15", *D)
    q("ftdi", "@price:[15]", *D)
    q("ftdi", '@color:{"red"}', *D)
    q("ftdi", "@color:{$c}", "PARAMS", 2, "c", "blue", *D)
    q("ftdi", "@price:[$lo $hi]", "PARAMS", 4, "lo", 5, "hi", 15, *D)
    q("ftdi", "@price:[$lo $hi]", "PARAMS", 2, "lo", 5, *D)
    q("ftdi", "@color:{red} | @color:{blue}", *D)
# options
q("ftdi", "*", "NOCONTENT")
q("ftdi", "*", "SORTBY", "price")
q("ftdi", "*", "SORTBY", "price", "DESC")
q("ftdi", "*", "SORTBY", "price", "ASC", "LIMIT", 2, 3)
q("ftdi", "*", "SORTBY", "color", "NOCONTENT", "WITHSORTKEYS")
q("ftdi", "*", "SORTBY", "name", "NOCONTENT", "WITHSORTKEYS")
q("ftdi", "*", "SORTBY", "qty", "DESC", "WITHSORTKEYS")
q("ftdi", "*", "SORTBY", "price", "WITHSCORES", "NOCONTENT")
q("ftdi", "*", "WITHSCORES", "NOCONTENT")
q("ftdi", "*", "SORTBY", "nope")
q("ftdi", "*", "SORTBY", "other")
q("ftdi", "*", "SORTBY", "price", "SORTBY", "qty")
q("ftdi", "*", "RETURN", 2, "price", "nope")
q("ftdi", "*", "RETURN", 3, "price", "AS", "pp")
q("ftdi", "*", "RETURN", 1, "@price")
q("ftdi", "*", "RETURN", 0)
q("ftdi", "*", "LIMIT", 0, 0)
q("ftdi", "*", "LIMIT", 0)
q("ftdi", "*", "LIMIT", -1, 2)
q("ftdi", "*", "LIMIT", 100, 10)
q("ftdi", "*", "DIALECT", 5)
q("ftdi", "*", "DIALECT", 0)
q("ftdi", "*", "FOO")
q("ftdi", "*", "NOCONTENT", "BAR", "1")
q("ftdi", "*", "FILTER", "price", 0, "(15", "NOCONTENT")
q("ftdi", "*", "FILTER", "qty", "-inf", "+inf", "NOCONTENT")
q("ftdi", "*", "FILTER", "color", 0, 1)
q("ftdi", "*", "INKEYS", 3, "ftd:1", "ftd:99", "ftd:5", "NOCONTENT")
q("ftdi", "@color:{red}", "INKEYS", 2, "ftd:1", "ftd:2", "NOCONTENT")
q("ftdi", "*", "TIMEOUT", 100, "VERBATIM", "NOSTOPWORDS", "NOCONTENT")
q("ftdi", "*", "SORTBY", "price", "WITHCOUNT", "LIMIT", 0, 2, "NOCONTENT")
q("nope", "*")
q("ftdi")

CREATE_ERRS = [
    ["ftdi", "SCHEMA", "x", "TAG"],
    ["ftdk", "ON", "FOO", "SCHEMA", "t", "TAG"],
    ["ftdk", "SCHEMA", "t", "TAG", "SEPARATOR", ";;"],
    ["ftdk", "PREFIX", 3, "a", "SCHEMA", "t", "TAG"],
    ["ftdk", "BOGUS", "SCHEMA", "t", "TAG"],
    ["ftdk", "SCHEMA", "t", "TAG", "BOGUS"],
    ["ftdk", "SCHEMA", "t", "FOO"],
    ["ftdk", "SCHEMA", "a", "TAG", "a", "NUMERIC"],
    ["ftdk", "t", "TAG"],
    ["ftdk", "SCHEMA"],
    ["ftdk", "NOFIELDS", "MAXTEXTFIELDS", "SCHEMA", "t", "TAG"],
    ["ftdk", "SCHEMA", "t", "TAG", "SCHEMA", "u", "TAG"],
]


# ------------------------------------------------------------------ run

def main():
    rp, dp = int(sys.argv[1]), int(sys.argv[2])
    fails = 0
    total = 0
    for proto in (2, 3):
        R, Dd = Raw(rp, proto), Raw(dp, proto)

        def both(*a):
            return R.cmd(*a), Dd.cmd(*a)

        if proto == 2:
            for c in (R, Dd):
                for ix in ("ftdi", "ftdj", "ftdk"):
                    c.cmd("FT.DROPINDEX", ix)
                for k in DOCS:
                    c.cmd("DEL", k)
                for ix in INDEXES:
                    r = c.cmd("FT.CREATE", *ix)
                    assert r == ("+", "OK"), (c, r)
                for k, h in DOCS.items():
                    c.cmd("HSET", k, *[x for kv in h.items() for x in kv])

        def check(kind, args, a, b):
            nonlocal fails, total
            total += 1
            if a == b:
                if VERBOSE:
                    print("ok  ", kind, args)
                return
            fails += 1
            print("DIFF RESP%d %s %s" % (proto, kind, " ".join(map(str, args))))
            if (isinstance(a, tuple) and isinstance(b, tuple) and a[:1] == b[:1] == ("search",)
                    and a[1] == b[1] and len(a[2]) == len(b[2])):
                for i, (x, y) in enumerate(zip(a[2], b[2])):
                    if x != y:
                        print("   doc #%d\n   redis : %s\n   dreads: %s" % (i, x, y))
                        break
                return
            print("   redis :", a)
            print("   dreads:", b)

        for a in Q:
            r, d = both("FT.SEARCH", *a)
            check("SEARCH", a, norm_search(r, a), norm_search(d, a))
        for a in CREATE_ERRS:
            r, d = both("FT.CREATE", *a)
            check("CREATE", a, r, d)
            if r == ("+", "OK"):
                both("FT.DROPINDEX", a[0])
        r, d = both("FT._LIST")
        check("_LIST", [], norm_set(r), norm_set(d))
        for ix in ("ftdi", "ftdj", "nope"):
            r, d = both("FT.INFO", ix)
            check("INFO", [ix], norm_info(r), norm_info(d))
        r, d = both("FT.INFO")
        check("INFO", ["<no args>"], r, d)
        r, d = both("FT.DROPINDEX", "nope")
        check("DROPINDEX", ["nope"], r, d)
        r, d = both("FT.DROPINDEX", "ftdi", "XX")
        check("DROPINDEX", ["ftdi", "XX"], r, d)

    # maintenance: writes after the index exists
    R, Dd = Raw(rp), Raw(dp)

    def both(*a):
        return R.cmd(*a), Dd.cmd(*a)

    steps = [
        ("HSET", "ftd:20", "color", "red", "price", "5"),
        ("HSET", "ftd:1", "color", "blue"),
        ("HDEL", "ftd:2", "color"),
        ("DEL", "ftd:3"),
        ("HSET", "ftd:{r}5", "color", "red", "price", "4"),
        ("HSET", "ftd:{r}6", "color", "blue", "price", "6"),
        ("RENAME", "ftd:{r}5", "ftx:{r}5"),  # same slot (sharded dreads: no CROSSSLOT)
        ("RENAME", "ftd:{r}6", "ftd:{r}66"),
        ("SET", "ftd:7", "str"),
        ("HSET", "ftd:9", "price", "9"),
        ("HSET", "ftd:10", "price", "bad"),
        ("HINCRBY", "ftd:11", "qty", "5"),
        ("MULTI",), ("HSET", "ftd:21", "color", "red"), ("DEL", "ftd:20"), ("EXEC",),
    ]
    for st in steps:
        both(*st)
        for a in (["ftdi", "@color:{red|blue}", "NOCONTENT"], ["ftdi", "*", "SORTBY", "price",
                                                            "NOCONTENT", "LIMIT", 0, 100],
                  ["ftdi", "@qty:[10 30]", "NOCONTENT"], ["ftdj", "*", "NOCONTENT"]):
            r, d = both("FT.SEARCH", *a)
            total += 1
            if norm_search(r, a) != norm_search(d, a):
                fails += 1
                print("DIFF after", st, "FT.SEARCH", a)
                print("   redis :", plain(r))
                print("   dreads:", plain(d))
    r, d = both("FT.INFO", "ftdi")
    total += 1
    if norm_info(r) != norm_info(d):
        fails += 1
        print("DIFF INFO after writes\n   redis :", norm_info(r), "\n   dreads:", norm_info(d))
    # DROPINDEX DD deletes the documents
    both("FT.DROPINDEX", "ftdj", "DD")
    for k in ("ftd:1", "fte:1", "ftd:2"):
        r, d = both("EXISTS", k)
        total += 1
        if r != d:
            fails += 1
            print("DIFF DD EXISTS", k, r, d)
    for c in (R, Dd):
        c.cmd("FT.DROPINDEX", "ftdi")
        for k in list(DOCS) + ["ftd:20", "ftd:21", "ftx:{r}5", "ftd:{r}66"]:
            c.cmd("DEL", k)
    print("ft_diff: %d checks, %d diffs" % (total, fails))
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
