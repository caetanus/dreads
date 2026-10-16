#!/usr/bin/env python3
# Vector Sets (VADD/VSIM/...) conformance suite — black-box, over raw RESP.
#
# CLEAN-ROOM: every expectation here comes from the PUBLIC redis.io command docs
# (commands/vadd, vsim, vemb, vinfo, vrandmember, vrange, vlinks, vsetattr, vrem,
# data-types/vector-sets, .../filtered-search) or from observing a stock
# redis:8 server as a black box. No Redis source (implementation or tests) was
# read to write this file. Tag per test:
#   DOC  — the behaviour is stated (or shown as example output) in the docs
#   OBS  — not stated in the docs; pinned to what redis:8 answers on the wire
#
#   vector_conformance.py <port> [--only substr] [-v]
#   e.g.  vector_conformance.py 16380   (redis:8 — validates the suite itself)
#         vector_conformance.py 7300    (dreads)
#
# No dependencies (numpy optional: enables the recall test).
import math, random, socket, struct, sys

PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 6379
ONLY = sys.argv[sys.argv.index("--only") + 1] if "--only" in sys.argv else None
VERBOSE = "-v" in sys.argv


# ---------------------------------------------------------------- RESP client
class RespError(Exception):
    pass


class Null:
    def __repr__(self):
        return "Null"

    def __eq__(self, o):
        return isinstance(o, Null) or o is None


NULL = Null()


class Conn:
    def __init__(self, port, resp3=False):
        self.s = socket.create_connection(("127.0.0.1", port))
        self.s.settimeout(30)
        self.buf = b""
        if resp3:
            self.cmd("HELLO", 3)

    def close(self):
        self.s.close()

    def send(self, *args):
        out = [b"*%d\r\n" % len(args)]
        for a in args:
            if not isinstance(a, bytes):
                a = str(a).encode()
            out.append(b"$%d\r\n%s\r\n" % (len(a), a))
        self.s.sendall(b"".join(out))

    def _line(self):
        while b"\r\n" not in self.buf:
            d = self.s.recv(1 << 16)
            if not d:
                raise ConnectionError("server closed connection")
            self.buf += d
        i = self.buf.index(b"\r\n")
        line, self.buf = self.buf[:i], self.buf[i + 2:]
        return line

    def _take(self, n):
        while len(self.buf) < n + 2:
            d = self.s.recv(1 << 16)
            if not d:
                raise ConnectionError("server closed connection")
            self.buf += d
        d, self.buf = self.buf[:n], self.buf[n + 2:]
        return d

    def read(self):
        """Returns python values. Errors are returned as RespError instances
        (not raised) so tests can assert on them. Wrapped types keep RESP3
        identity: Map -> ('map', [(k,v)...]), Double -> float, Bool -> bool."""
        t = self._line()
        k, rest = t[:1], t[1:]
        if k == b"+":
            return rest.decode()
        if k == b"-":
            return RespError(rest.decode())
        if k == b":":
            return int(rest)
        if k == b"$":
            n = int(rest)
            return NULL if n < 0 else self._take(n)
        if k in (b"*", b"~", b">"):
            n = int(rest)
            return NULL if n < 0 else [self.read() for _ in range(n)]
        if k == b"%":
            n = int(rest)
            return ("map", [(self.read(), self.read()) for _ in range(n)])
        if k == b"_":
            return NULL
        if k == b"#":
            return rest == b"t"
        if k == b",":
            r = rest.decode().lower()
            return float("inf") if r == "inf" else float("-inf") if r == "-inf" else float(r)
        if k == b"(":
            return int(rest)
        if k == b"=":
            return self._take(int(rest))[4:]
        if k == b"!":
            return RespError(self._take(int(rest)).decode())
        if k == b"|":  # attribute: skip and read real reply
            n = int(rest)
            for _ in range(2 * n):
                self.read()
            return self.read()
        raise ValueError("bad RESP type %r" % t)

    def cmd(self, *args):
        self.send(*args)
        return self.read()


def s(v):
    """bytes -> str recursively, for comparisons."""
    if isinstance(v, bytes):
        return v.decode(errors="replace")
    if isinstance(v, list):
        return [s(x) for x in v]
    if isinstance(v, tuple) and len(v) == 2 and v[0] == "map":
        return ("map", [(s(a), s(b)) for a, b in v[1]])
    return v


def fp32(vec):
    return struct.pack("<%df" % len(vec), *vec)


def vals(vec):
    return ["VALUES", len(vec)] + [repr(float(x)) for x in vec]


# ---------------------------------------------------------------- harness
TESTS = []


def test(tag):
    def deco(fn):
        TESTS.append((tag, fn.__name__, fn))
        return fn
    return deco


class Fail(Exception):
    pass


def eq(got, want, what=""):
    if s(got) != want:
        raise Fail("%s: want %r, got %r" % (what, want, s(got)))


def is_err(got, what="", contains=None):
    if not isinstance(got, RespError):
        raise Fail("%s: want error, got %r" % (what, s(got)))
    if contains and contains.lower() not in str(got).lower():
        raise Fail("%s: error %r lacks %r" % (what, str(got), contains))


def close(a, b, tol, what=""):
    if abs(float(a) - float(b)) > tol:
        raise Fail("%s: want ~%r (±%g), got %r" % (what, b, tol, a))


def ok(cond, what):
    if not cond:
        raise Fail(what)


def pairs(flat):
    return [(flat[i], flat[i + 1]) for i in range(0, len(flat), 2)]


def fresh(c):
    c.cmd("FLUSHALL")


def points(c, key="points"):
    """The docs' tutorial set (data-types/vector-sets)."""
    for name, v in (("pt:A", (1.0, 1.0)), ("pt:B", (-1.0, -1.0)),
                    ("pt:C", (-1.0, 1.0)), ("pt:D", (1.0, -1.0)),
                    ("pt:E", (1.0, 0.0))):
        eq(c.cmd("VADD", key, *vals(v), name), 1, "VADD " + name)


# =============================================================== DOC: tutorial
@test("DOC")
def tutorial_type_card_dim(c):
    fresh(c)
    points(c)
    eq(c.cmd("TYPE", "points"), "vectorset", "TYPE")
    eq(c.cmd("VCARD", "points"), 5, "VCARD")
    eq(c.cmd("VDIM", "points"), 2, "VDIM")


@test("DOC")
def tutorial_vemb_roundtrip(c):
    fresh(c)
    points(c)
    want = {"pt:A": (1, 1), "pt:B": (-1, -1), "pt:C": (-1, 1),
            "pt:D": (1, -1), "pt:E": (1, 0)}
    for name, v in want.items():
        got = s(c.cmd("VEMB", "points", name))
        ok(isinstance(got, list) and len(got) == 2, "VEMB %s shape %r" % (name, got))
        for g, w in zip(got, v):
            close(g, w, 0.02, "VEMB %s" % name)  # q8 approximation


@test("DOC")
def tutorial_vrem(c):
    fresh(c)
    points(c)
    eq(c.cmd("VADD", "points", *vals((0, 0)), "pt:F"), 1, "VADD zero vec")
    eq(c.cmd("VCARD", "points"), 6, "VCARD")
    eq(c.cmd("VREM", "points", "pt:F"), 1, "VREM")
    eq(c.cmd("VCARD", "points"), 5, "VCARD after")
    eq(c.cmd("VREM", "points", "pt:F"), 0, "VREM again")


@test("DOC")
def tutorial_attrs(c):
    fresh(c)
    points(c)
    j = '{"name": "Point A", "description": "First point added"}'
    eq(c.cmd("VSETATTR", "points", "pt:A", j), 1, "VSETATTR")
    eq(c.cmd("VGETATTR", "points", "pt:A"), j, "VGETATTR")
    eq(c.cmd("VSETATTR", "points", "pt:A", ""), 1, "VSETATTR delete")
    eq(c.cmd("VGETATTR", "points", "pt:A"), NULL, "VGETATTR after delete")


@test("DOC")
def tutorial_vsim_order(c):
    fresh(c)
    points(c)
    eq(c.cmd("VSIM", "points", "values", 2, "0.9", "0.1"),
       ["pt:E", "pt:A", "pt:D", "pt:C", "pt:B"], "VSIM order")


@test("DOC")
def tutorial_vsim_scores(c):
    fresh(c)
    points(c)
    r = s(c.cmd("VSIM", "points", "ELE", "pt:A", "WITHSCORES", "COUNT", 4))
    ok(isinstance(r, list) and len(r) == 8, "shape %r" % (r,))
    p = pairs(r)
    eq([p[0][0], p[1][0]], ["pt:A", "pt:E"], "top-2 order")
    eq(sorted([p[2][0], p[3][0]]), ["pt:C", "pt:D"], "tied 3rd/4th")
    close(p[0][1], 1.0, 1e-3, "self score")
    close(p[1][1], 0.8535534143447876, 2e-3, "A~E score")
    close(p[2][1], 0.5, 2e-3, "A~C score")
    close(p[3][1], 0.5, 2e-3, "A~D score")


@test("DOC")
def tutorial_filter(c):
    fresh(c)
    points(c)
    for n, j in (("pt:A", '{"size":"large","price": 18.99}'),
                 ("pt:B", '{"size":"large","price": 35.99}'),
                 ("pt:C", '{"size":"large","price": 25.99}'),
                 ("pt:D", '{"size":"small","price": 21.00}'),
                 ("pt:E", '{"size":"small","price": 17.75}')):
        eq(c.cmd("VSETATTR", "points", n, j), 1, "VSETATTR " + n)
    eq(c.cmd("VSIM", "points", "ELE", "pt:A", "FILTER", '.size == "large"'),
       ["pt:A", "pt:C", "pt:B"], "FILTER ==")
    eq(c.cmd("VSIM", "points", "ELE", "pt:A", "FILTER",
             '.size == "large" && .price > 20.00'), ["pt:C", "pt:B"], "FILTER &&")


# =============================================================== DOC: VADD
@test("DOC")
def vadd_update_returns_0(c):
    fresh(c)
    eq(c.cmd("VADD", "k", *vals((1, 0, 0)), "e"), 1, "add")
    eq(c.cmd("VADD", "k", *vals((0, 1, 0)), "e"), 0, "update")
    eq(c.cmd("VCARD", "k"), 1, "card")
    v = s(c.cmd("VEMB", "k", "e"))
    close(v[1], 1, 0.02, "updated vector y")
    close(v[0], 0, 0.02, "updated vector x")


@test("DOC")
def vadd_fp32_equals_values(c):
    fresh(c)
    v = (0.25, -0.5, 0.75, 1.0)
    eq(c.cmd("VADD", "k", "FP32", fp32(v), "a", "NOQUANT"), 1, "fp32")
    eq(c.cmd("VADD", "k", *vals(v), "b", "NOQUANT"), 1, "values")
    a, b = s(c.cmd("VEMB", "k", "a")), s(c.cmd("VEMB", "k", "b"))
    for x, y in zip(a, b):
        close(x, y, 1e-6, "fp32 vs values")
    for x, y in zip(a, v):
        close(x, y, 1e-5, "NOQUANT exact")


@test("DOC")
def vadd_quant_types_vinfo(c):
    fresh(c)
    for key, opt, want in (("q", None, "int8"), ("q8", "Q8", "int8"),
                           ("nq", "NOQUANT", "f32"), ("b", "BIN", "bin")):
        args = ["VADD", key] + vals((1, 2, 3, 4)) + ["e"] + ([opt] if opt else [])
        eq(c.cmd(*args), 1, "VADD " + key)
        info = s(c.cmd("VINFO", key))
        d = dict(pairs(info))
        eq(d.get("quant-type"), want, "VINFO quant-type for %s" % (opt or "default"))


@test("OBS")
def vadd_quant_last_wins(c):
    # DOC/WIRE DIVERGENCE: docs say NOQUANT/Q8/BIN are "mutually exclusive", but
    # redis:8 accepts several and the LAST one wins. Pinned to the wire.
    fresh(c)
    eq(c.cmd("VADD", "k1", *vals((1, 2)), "e", "NOQUANT", "BIN"), 1, "NOQUANT BIN")
    eq(dict(pairs(s(c.cmd("VINFO", "k1")))).get("quant-type"), "bin", "last wins (bin)")
    eq(c.cmd("VADD", "k2", *vals((1, 2)), "e", "BIN", "NOQUANT"), 1, "BIN NOQUANT")
    eq(dict(pairs(s(c.cmd("VINFO", "k2")))).get("quant-type"), "f32", "last wins (f32)")


@test("DOC")
def vadd_quant_mismatch_existing(c):
    # docs (Q8): "the option only exists to make sure to check at insertion time
    # that the vector set is of the same format"
    fresh(c)
    eq(c.cmd("VADD", "k", *vals((1, 2)), "a", "NOQUANT"), 1, "create f32")
    is_err(c.cmd("VADD", "k", *vals((1, 2)), "b", "Q8"), "Q8 on f32 set")
    is_err(c.cmd("VADD", "k", *vals((1, 2)), "b", "BIN"), "BIN on f32 set")


@test("DOC")
def vadd_reduce(c):
    fresh(c)
    rnd = random.Random(1)
    X = [[rnd.gauss(0, 1) for _ in range(64)] for _ in range(30)]
    eq(c.cmd("VADD", "k", "REDUCE", 8, *vals(X[0]), "e0"), 1, "REDUCE add")
    eq(c.cmd("VDIM", "k"), 8, "VDIM after REDUCE")
    # later inserts in the original dim reuse the persisted projection
    for i in range(1, 30):
        eq(c.cmd("VADD", "k", "REDUCE", 8, *vals(X[i]), "e%d" % i), 1, "REDUCE add %d" % i)
    eq(c.cmd("VCARD", "k"), 30, "card")
    eq(len(c.cmd("VEMB", "k", "e0")), 8, "VEMB returns reduced dim")
    # queries are given in the ORIGINAL space and projected
    top1 = sum(s(c.cmd("VSIM", "k", *vals(x), "COUNT", 1)) == ["e%d" % i]
               for i, x in enumerate(X))
    ok(top1 >= 28, "self top-1 in original space: %d/30" % top1)
    # OBS: inserting WITHOUT REDUCE into a reduced set is a dim-mismatch error
    is_err(c.cmd("VADD", "k", *vals(X[0]), "z"), "no REDUCE on reduced set")


@test("DOC")
def vadd_setattr_ef_m(c):
    fresh(c)
    eq(c.cmd("VADD", "k", *vals((1, 2)), "a", "EF", 50, "M", 8,
             "SETATTR", '{"x": 1}'), 1, "VADD EF M SETATTR")
    eq(c.cmd("VGETATTR", "k", "a"), '{"x": 1}', "attr")


@test("DOC")
def vadd_cas_accepted(c):
    fresh(c)
    for i in range(50):
        eq(c.cmd("VADD", "k", *vals((i, 1)), "e%d" % i, "CAS"), 1, "CAS %d" % i)
    eq(c.cmd("VCARD", "k"), 50, "card")


@test("OBS")
def vadd_dim_mismatch(c):
    fresh(c)
    eq(c.cmd("VADD", "k", *vals((1, 2, 3)), "a"), 1, "add")
    is_err(c.cmd("VADD", "k", *vals((1, 2)), "b"), "dim mismatch")
    eq(c.cmd("VCARD", "k"), 1, "card unchanged")


@test("OBS")
def vadd_malformed(c):
    fresh(c)
    is_err(c.cmd("VADD", "k", "VALUES", 3, "1", "2", "e"), "too few values")
    is_err(c.cmd("VADD", "k", "VALUES", 2, "1", "abc", "e"), "non-numeric")
    is_err(c.cmd("VADD", "k", "FP32", b"\x00\x00\x80", "e"), "fp32 len %4")
    is_err(c.cmd("VADD", "k", "VALUES", 0, "e"), "zero dim")
    is_err(c.cmd("VADD", "k", *vals((1, 2)), "e", "BOGUS"), "unknown option")
    is_err(c.cmd("VADD", "k"), "arity")
    eq(c.cmd("EXISTS", "k"), 0, "no key created")


@test("OBS")
def vadd_wrongtype(c):
    fresh(c)
    c.cmd("SET", "str", "x")
    is_err(c.cmd("VADD", "str", *vals((1, 2)), "e"), "VADD on string", "WRONGTYPE")
    is_err(c.cmd("VCARD", "str"), "VCARD on string", "WRONGTYPE")
    is_err(c.cmd("VSIM", "str", *vals((1, 2))), "VSIM on string", "WRONGTYPE")
    c.cmd("VADD", "vs", *vals((1, 2)), "e")
    is_err(c.cmd("GET", "vs"), "GET on vectorset", "WRONGTYPE")


# =============================================================== DOC: VSIM
@test("DOC")
def vsim_missing_key_empty(c):
    fresh(c)
    eq(c.cmd("VSIM", "nokey", *vals((1, 2))), [], "missing key")


@test("DOC")
def vsim_unknown_ele_error(c):
    fresh(c)
    points(c)
    is_err(c.cmd("VSIM", "points", "ELE", "nope"), "unknown ELE")


@test("OBS")
def vsim_default_count_10(c):
    fresh(c)
    for i in range(30):
        c.cmd("VADD", "k", *vals((math.cos(i), math.sin(i))), "e%d" % i)
    eq(len(c.cmd("VSIM", "k", *vals((1, 0)))), 10, "default COUNT")
    eq(len(c.cmd("VSIM", "k", *vals((1, 0)), "COUNT", 3)), 3, "COUNT 3")
    eq(len(c.cmd("VSIM", "k", *vals((1, 0)), "COUNT", 100)), 30, "COUNT > card")


@test("DOC")
def vsim_scores_sorted_in_range(c):
    fresh(c)
    rnd = random.Random(7)
    for i in range(200):
        c.cmd("VADD", "k", *vals([rnd.gauss(0, 1) for _ in range(16)]), "e%d" % i)
    r = s(c.cmd("VSIM", "k", *vals([rnd.gauss(0, 1) for _ in range(16)]),
                "WITHSCORES", "COUNT", 50))
    sc = [float(x) for _, x in pairs(r)]
    ok(all(0.0 <= x <= 1.0 for x in sc), "scores in [0,1]: %r" % sc[:5])
    ok(sc == sorted(sc, reverse=True), "scores descending")


@test("DOC")
def vsim_opposite_is_zero(c):
    fresh(c)
    c.cmd("VADD", "k", *vals((1, 0)), "a", "NOQUANT")
    c.cmd("VADD", "k", *vals((-1, 0)), "b", "NOQUANT")
    p = dict(pairs(s(c.cmd("VSIM", "k", *vals((1, 0)), "WITHSCORES"))))
    close(p["a"], 1.0, 1e-6, "identical = 1")
    close(p["b"], 0.0, 1e-6, "opposite = 0")


@test("DOC")
def vsim_withattribs(c):
    fresh(c)
    c.cmd("VADD", "k", *vals((1, 0)), "a", "SETATTR", '{"n":1}')
    c.cmd("VADD", "k", *vals((0, 1)), "b")
    r = s(c.cmd("VSIM", "k", *vals((1, 0)), "WITHSCORES", "WITHATTRIBS"))
    ok(isinstance(r, list) and len(r) == 6, "triplets: %r" % (r,))
    eq(r[0], "a", "first")
    eq(r[2], '{"n":1}', "attr a")
    eq(r[3], "b", "second")
    eq(r[5], NULL, "no attr -> nil")


@test("DOC")
def vsim_epsilon(c):
    fresh(c)
    for i, ang in enumerate((0, 20, 60, 120, 180)):
        a = math.radians(ang)
        c.cmd("VADD", "k", *vals((math.cos(a), math.sin(a))), "e%d" % ang, "NOQUANT")
    # similarity = (1+cos)/2 : 0deg 1.0, 20deg .985, 60deg .75, 120deg .25, 180deg 0
    r = s(c.cmd("VSIM", "k", *vals((1, 0)), "COUNT", 10, "EPSILON", "0.2"))
    eq(sorted(r), ["e0", "e20"], "EPSILON 0.2 => sim >= 0.8")


@test("DOC")
def vsim_truth_matches_bruteforce(c):
    fresh(c)
    rnd = random.Random(3)
    data = {"e%d" % i: [rnd.gauss(0, 1) for _ in range(8)] for i in range(300)}
    for k, v in data.items():
        c.cmd("VADD", "k", *vals(v), k, "NOQUANT")
    q = [rnd.gauss(0, 1) for _ in range(8)]

    def cos(a, b):
        return sum(x * y for x, y in zip(a, b)) / math.sqrt(
            sum(x * x for x in a) * sum(y * y for y in b))
    want = sorted(data, key=lambda k: -cos(data[k], q))[:10]
    eq(c.cmd("VSIM", "k", *vals(q), "COUNT", 10, "TRUTH"), want, "TRUTH = exact")
    eq(c.cmd("VSIM", "k", *vals(q), "COUNT", 10, "TRUTH", "NOTHREAD"), want,
       "TRUTH NOTHREAD")


@test("DOC")
def vsim_ef_accepted(c):
    fresh(c)
    points(c)
    eq(len(c.cmd("VSIM", "points", "ELE", "pt:A", "EF", 500)), 5, "EF 500")


# =============================================================== DOC: FILTER
def movies(c):
    data = [
        ("m1", (1, 0, 0), '{"year": 1975, "rating": 8.5, "genre": "action", "director": "Spielberg"}'),
        ("m2", (0.9, 0.1, 0), '{"year": 1985, "rating": 7.5, "genre": "action", "director": "Nolan"}'),
        ("m3", (0.8, 0.2, 0), '{"year": 1995, "rating": 6.0, "genre": "drama", "director": "Lynch"}'),
        ("m4", (0.7, 0.3, 0), '{"year": 2005, "rating": 9.1, "genre": "action", "director": "Nolan", "classic": true}'),
        ("m5", (0.6, 0.4, 0), '{"year": 2015, "rating": 8.2, "genre": "drama", "classic": false}'),
        ("m6", (0.5, 0.5, 0), None),
        ("m7", (0.4, 0.6, 0), 'not json at all'),
    ]
    for n, v, j in data:
        args = ["VADD", "mv"] + vals(v) + [n] + (["SETATTR", j] if j else [])
        eq(c.cmd(*args), 1, "VADD " + n)


def fset(c, expr, **kw):
    args = ["VSIM", "mv"] + vals((1, 0, 0)) + ["COUNT", 100, "FILTER", expr]
    for k, v in kw.items():
        args += [k.replace("_", "-"), v]
    r = c.cmd(*args)
    return r if isinstance(r, RespError) else sorted(s(r))


@test("DOC")
def filter_comparisons(c):
    fresh(c)
    movies(c)
    eq(fset(c, ".year >= 1980 and .year < 1990"), ["m2"], "range and")
    eq(fset(c, ".year != 1975"), ["m2", "m3", "m4", "m5"], "!=")
    eq(fset(c, ".rating <= 7.5"), ["m2", "m3"], "<=")
    eq(fset(c, '.genre == "action" and .rating > 8.0'), ["m1", "m4"], "string ==")


@test("DOC")
def filter_logic_ops(c):
    fresh(c)
    movies(c)
    eq(fset(c, ".year < 1980 or .year > 2010"), ["m1", "m5"], "or")
    eq(fset(c, ".year < 1980 || .year > 2010"), ["m1", "m5"], "||")
    eq(fset(c, "not (.year > 1980)"), ["m1"], "not")
    eq(fset(c, "!(.year > 1980)"), ["m1"], "!")
    eq(fset(c, ".year > 1980 && .rating > 8"), ["m4", "m5"], "&&")


@test("DOC")
def filter_arithmetic(c):
    fresh(c)
    movies(c)
    eq(fset(c, "(.year - 2000) ** 2 < 100 and .rating / 2 > 4"), ["m4"], "docs example")
    eq(fset(c, ".year % 10 == 5"), ["m1", "m2", "m3", "m4", "m5"], "%")
    eq(fset(c, ".rating * 2 + 1 > 18"), ["m4"], "* +")


@test("DOC")
def filter_in(c):
    fresh(c)
    movies(c)
    eq(fset(c, '.director in ["Spielberg", "Nolan"]'), ["m1", "m2", "m4"], "in")


@test("DOC")
def filter_booleans_are_1_0(c):
    fresh(c)
    movies(c)
    eq(fset(c, ".classic == 1"), ["m4"], "true == 1")
    eq(fset(c, ".classic == 0"), ["m5"], "false == 0")


@test("DOC")
def filter_missing_and_invalid_skipped(c):
    # "If a field is missing or invalid, the element is skipped without error."
    # "Elements whose attributes are not valid JSON are treated as not matching"
    fresh(c)
    movies(c)
    r = fset(c, ".year > 0")
    ok("m6" not in r and "m7" not in r, "no-attr / bad-json skipped: %r" % r)
    eq(fset(c, ".nosuchfield > 0"), [], "missing field")


@test("DOC")
def filter_ef(c):
    fresh(c)
    rnd = random.Random(11)
    for i in range(500):
        attr = '{"rare": 1}' if i % 100 == 0 else '{"rare": 0}'
        c.cmd("VADD", "k", *vals([rnd.gauss(0, 1) for _ in range(8)]), "e%d" % i,
              "SETATTR", attr)
    q = vals([rnd.gauss(0, 1) for _ in range(8)])
    r = s(c.cmd("VSIM", "k", *q, "COUNT", 10, "FILTER", ".rare == 1", "FILTER-EF", 100000))
    eq(sorted(r), sorted("e%d" % i for i in range(0, 500, 100)), "big FILTER-EF finds all rare")


@test("OBS")
def filter_ef_zero_is_error(c):
    # DOC/WIRE DIVERGENCE: filtered-search docs say "Use FILTER-EF 0 to scan as
    # many as needed", but redis:8 answers "ERR invalid FILTER-EF". Pinned to wire.
    fresh(c)
    points(c)
    is_err(c.cmd("VSIM", "points", "ELE", "pt:A", "FILTER", ".x == 1", "FILTER-EF", 0),
           "FILTER-EF 0")


@test("OBS")
def filter_syntax_error(c):
    fresh(c)
    points(c)
    is_err(c.cmd("VSIM", "points", "ELE", "pt:A", "FILTER", ".year >>> 3"), "bad expr")
    is_err(c.cmd("VSIM", "points", "ELE", "pt:A", "FILTER", "(.year > 1"), "unbalanced")


@test("DOC")
def filter_toplevel_only(c):
    fresh(c)
    c.cmd("VADD", "k", *vals((1, 0)), "a", "SETATTR", '{"movie": {"genre": "x"}}')
    r = c.cmd("VSIM", "k", *vals((1, 0)), "FILTER", '.movie.genre == "x"')
    ok(isinstance(r, RespError) or s(r) == [], "nested access not supported: %r" % (s(r),))


# =============================================================== DOC: misc cmds
@test("DOC")
def vemb_missing(c):
    fresh(c)
    points(c)
    r = c.cmd("VEMB", "points", "nope")
    ok(r == NULL or r == [] or isinstance(r, RespError), "unknown element: %r" % (s(r),))
    r = c.cmd("VEMB", "nokey", "x")
    ok(r == NULL or r == [] or isinstance(r, RespError), "unknown key: %r" % (s(r),))


@test("DOC")
def vemb_raw(c):
    fresh(c)
    v = [0.1 * i - 0.5 for i in range(16)]
    c.cmd("VADD", "q", *vals(v), "e")
    c.cmd("VADD", "f", *vals(v), "e", "NOQUANT")
    c.cmd("VADD", "b", *vals(v), "e", "BIN")
    norm = math.sqrt(sum(x * x for x in v))
    rq = c.cmd("VEMB", "q", "e", "RAW")
    eq(rq[0], "int8", "q8 type")
    eq(len(rq[1]), 16, "q8 blob = dim bytes")
    close(float(s(rq[2])), norm, 1e-3, "q8 L2 norm")
    ok(len(rq) == 4, "q8 has range: %r" % (s(rq),))
    rf = c.cmd("VEMB", "f", "e", "RAW")
    eq(rf[0], "f32", "fp32 type")
    eq(len(rf[1]), 64, "f32 blob = 4*dim")
    unit = struct.unpack("<16f", rf[1])
    for a, b in zip(unit, v):
        close(a, b / norm, 1e-5, "f32 blob is normalized vector")
    rb = c.cmd("VEMB", "b", "e", "RAW")
    eq(rb[0], "bin", "bin type")
    # OBS: the docs only say "a bitmap"; redis:8 packs it in 64-bit words
    eq(len(rb[1]), 8, "bin blob = ceil(dim/64)*8")


@test("DOC")
def vinfo_fields(c):
    fresh(c)
    points(c)
    d = dict(pairs(s(c.cmd("VINFO", "points"))))
    for f in ("quant-type", "vector-dim", "size", "max-level", "vset-uid",
              "hnsw-max-node-uid"):
        ok(f in d, "VINFO missing %s: %r" % (f, list(d)))
    eq(d.get("vector-dim"), 2, "vector-dim")
    eq(d.get("size"), 5, "size")
    eq(c.cmd("VINFO", "nokey"), NULL, "VINFO missing key")


@test("DOC")
def vrandmember(c):
    fresh(c)
    for i in (1, 2, 3):
        c.cmd("VADD", "vset", *vals([1 if j == i - 1 else 0 for j in range(3)]), "elem%d" % i)
    allm = {"elem1", "elem2", "elem3"}
    ok(s(c.cmd("VRANDMEMBER", "vset")) in allm, "single")
    r = s(c.cmd("VRANDMEMBER", "vset", 2))
    ok(len(r) == 2 and len(set(r)) == 2 and set(r) <= allm, "2 distinct: %r" % r)
    r = s(c.cmd("VRANDMEMBER", "vset", -5))
    ok(len(r) == 5 and set(r) <= allm, "-5 with dups: %r" % r)
    eq(sorted(s(c.cmd("VRANDMEMBER", "vset", 10))), sorted(allm), "count > card")
    eq(c.cmd("VRANDMEMBER", "nonexistent"), NULL, "missing no count")
    eq(c.cmd("VRANDMEMBER", "nonexistent", 3), [], "missing with count")


@test("DOC")
def vrange(c):
    fresh(c)
    names = ["a1", "a7", "b2", "Redis", "c3", "a10"]
    for i, n in enumerate(names):
        c.cmd("VADD", "k", *vals((i + 1, 1)), n)
    lex = sorted(n.encode() for n in names)
    lex = [x.decode() for x in lex]
    eq(c.cmd("VRANGE", "k", "-", "+", -1), lex, "all, memcmp order")
    eq(c.cmd("VRANGE", "k", "-", "+", 2), lex[:2], "first page")
    eq(c.cmd("VRANGE", "k", "(" + lex[1], "+", 2), lex[2:4], "exclusive continue")
    eq(c.cmd("VRANGE", "k", "[a7", "+", 1), ["a7"], "inclusive start")
    eq(c.cmd("VRANGE", "k", "[a1", "(b2"), [x for x in lex if "a1" <= x < "b2"],
       "bounded no count")
    eq(c.cmd("VRANGE", "nokey", "-", "+", 10), [], "missing key")


@test("DOC")
def vismember(c):
    fresh(c)
    points(c)
    eq(c.cmd("VISMEMBER", "points", "pt:A"), 1, "member")
    eq(c.cmd("VISMEMBER", "points", "nope"), 0, "non member")
    eq(c.cmd("VISMEMBER", "nokey", "x"), 0, "missing key")


@test("DOC")
def vlinks_shape(c):
    fresh(c)
    for i in range(40):
        c.cmd("VADD", "k", *vals((math.cos(i), math.sin(i), i % 3)), "e%d" % i)
    r = s(c.cmd("VLINKS", "k", "e0"))
    ok(isinstance(r, list) and len(r) >= 1, "layers: %r" % (r,))
    ok(all(isinstance(l, list) for l in r), "each layer is array")
    every = {"e%d" % i for i in range(40)}
    ok(all(set(l) <= every - {"e0"} for l in r), "neighbors are other members")
    ok(0 < len(r[0]) <= 32, "layer0 <= 2*M (M=16): %d" % len(r[0]))
    rw = s(c.cmd("VLINKS", "k", "e0", "WITHSCORES"))
    ok(len(rw[0]) == 2 * len(r[0]), "WITHSCORES interleaves")
    eq(c.cmd("VLINKS", "k", "nope"), NULL, "unknown element")
    eq(c.cmd("VLINKS", "nokey", "e0"), NULL, "unknown key")


@test("DOC")
def vsetattr_missing(c):
    fresh(c)
    points(c)
    eq(c.cmd("VSETATTR", "points", "nope", '{"a":1}'), 0, "missing element")
    eq(c.cmd("VSETATTR", "nokey", "x", '{"a":1}'), 0, "missing key")
    # docs: "The string is stored as given, without validation."
    eq(c.cmd("VSETATTR", "points", "pt:A", "not json"), 1, "no validation")
    eq(c.cmd("VGETATTR", "points", "pt:A"), "not json", "stored verbatim")


@test("DOC")
def vrem_missing(c):
    fresh(c)
    eq(c.cmd("VREM", "nokey", "x"), 0, "missing key")


# =============================================================== OBS: keyspace
@test("OBS")
def last_vrem_deletes_key(c):
    fresh(c)
    c.cmd("VADD", "k", *vals((1, 2)), "only")
    eq(c.cmd("VREM", "k", "only"), 1, "vrem")
    eq(c.cmd("EXISTS", "k"), 0, "empty set deleted")


@test("OBS")
def generic_key_commands(c):
    # one hashtag so the multi-key commands stay in one slot (sharded/cluster)
    fresh(c)
    points(c, "{p}points")
    eq(c.cmd("RENAME", "{p}points", "{p}p2"), "OK", "RENAME")
    eq(c.cmd("VCARD", "{p}p2"), 5, "card after rename")
    # OBS: redis:8 answers "ERR not supported for this module key" to COPY.
    # Accept that OR a working, independent copy (an extension is fine).
    r = c.cmd("COPY", "{p}p2", "{p}p3")
    if not isinstance(r, RespError):
        eq(r, 1, "COPY")
        eq(c.cmd("VREM", "{p}p3", "pt:A"), 1, "copy is independent")
        eq(c.cmd("VCARD", "{p}p2"), 5, "original untouched by copy")
    eq(c.cmd("EXPIRE", "{p}p2", 100), 1, "EXPIRE")
    ok(0 < c.cmd("TTL", "{p}p2") <= 100, "TTL")
    eq(c.cmd("DEL", "{p}p2"), 1, "DEL")
    eq(c.cmd("VCARD", "{p}p2"), 0, "VCARD missing key = 0")


@test("OBS")
def dump_restore(c):
    fresh(c)
    points(c)
    c.cmd("VSETATTR", "points", "pt:A", '{"x":1}')
    blob = c.cmd("DUMP", "points")
    ok(isinstance(blob, bytes), "DUMP blob: %r" % (s(blob),))
    eq(c.cmd("RESTORE", "p2", 0, blob), "OK", "RESTORE")
    eq(c.cmd("VCARD", "p2"), 5, "restored card")
    eq(c.cmd("VGETATTR", "p2", "pt:A"), '{"x":1}', "restored attr")
    eq(c.cmd("VSIM", "p2", "values", 2, "0.9", "0.1"),
       ["pt:E", "pt:A", "pt:D", "pt:C", "pt:B"], "restored graph answers")


@test("OBS")
def multi_exec(c):
    fresh(c)
    c.cmd("MULTI")
    eq(c.cmd("VADD", "k", *vals((1, 0)), "a"), "QUEUED", "queued")
    eq(c.cmd("VADD", "k", *vals((0, 1)), "b"), "QUEUED", "queued")
    eq(c.cmd("VCARD", "k"), "QUEUED", "queued")
    eq(c.cmd("EXEC"), [1, 1, 2], "EXEC")


@test("OBS")
def many_keys_across_slots(c):
    # exercises sharding: 64 vector sets spread over hash slots
    fresh(c)
    for i in range(64):
        c.cmd("VADD", "vs:%d" % i, *vals((i, 1, 2)), "e")
    for i in range(64):
        eq(c.cmd("VCARD", "vs:%d" % i), 1, "vs:%d" % i)


# =============================================================== RESP3
@test("DOC")
def resp3_types(c):
    fresh(c)
    c3 = Conn(PORT, resp3=True)
    try:
        eq(c3.cmd("VADD", "k", *vals((1, 0)), "a", "SETATTR", '{"n":1}'), True, "VADD -> true")
        eq(c3.cmd("VADD", "k", *vals((0, 1)), "a"), False, "VADD update -> false")
        c3.cmd("VADD", "k", *vals((0, 1)), "b")
        r = c3.cmd("VSIM", "k", *vals((0, 1)), "WITHSCORES")
        ok(isinstance(r, tuple) and r[0] == "map", "WITHSCORES -> map: %r" % (s(r),))
        ok(all(isinstance(v, float) for _, v in r[1]), "scores are doubles")
        r = c3.cmd("VSIM", "k", *vals((0, 1)), "WITHSCORES", "WITHATTRIBS")
        ok(isinstance(r, tuple) and r[0] == "map", "WITHSCORES WITHATTRIBS -> map")
        m = dict((s(k), v) for k, v in r[1])
        ok(isinstance(m["a"], list) and isinstance(m["a"][0], float), "value = [double, attr]")
        eq(s(m["a"][1]), '{"n":1}', "attr")
        eq(m["b"][1], NULL, "no attr -> null")
        eq(c3.cmd("VINFO", "nokey"), NULL, "VINFO missing -> null")
        eq(c3.cmd("VREM", "k", "zz"), False, "VREM -> false")
        eq(c3.cmd("VSETATTR", "k", "a", ""), True, "VSETATTR -> true")
        v = c3.cmd("VEMB", "k", "a")
        ok(all(isinstance(x, float) for x in v), "VEMB doubles")
        eq(c3.cmd("VLINKS", "nokey", "a"), NULL, "VLINKS missing -> null")
    finally:
        c3.close()


# =============================================================== quality
@test("OBS")
def recall_default_q8(c):
    try:
        import numpy as np
    except ImportError:
        print("    (numpy missing — skipped)")
        return
    fresh(c)
    rng = np.random.default_rng(42)
    n, d = 3000, 64
    X = rng.standard_normal((n, d)).astype(np.float32)
    for i in range(n):
        c.send("VADD", "r", "FP32", X[i].tobytes(), "e%d" % i)
    for i in range(n):
        r = c.read()
        if r != 1:
            raise Fail("VADD %d -> %r" % (i, s(r)))
    Xn = X / np.linalg.norm(X, axis=1, keepdims=True)
    Q = rng.standard_normal((100, d)).astype(np.float32)
    hits = 0
    for q in Q:
        truth = set(np.argsort(-(Xn @ (q / np.linalg.norm(q))))[:10])
        got = {int(x[1:]) for x in s(c.cmd("VSIM", "r", "FP32", q.tobytes(), "COUNT", 10))}
        hits += len(truth & got)
    recall = hits / (100 * 10)
    print("    recall@10 (n=%d d=%d q8 default EF) = %.3f" % (n, d, recall))
    ok(recall >= 0.90, "recall@10 %.3f < 0.90" % recall)


# =============================================================== main
def main():
    c = Conn(PORT)
    passed, failed, fails = 0, 0, []
    for tag, name, fn in TESTS:
        if ONLY and ONLY not in name:
            continue
        try:
            fn(c)
            passed += 1
            if VERBOSE:
                print("  PASS [%s] %s" % (tag, name))
        except Fail as e:
            failed += 1
            fails.append((tag, name, str(e)))
            print("  FAIL [%s] %s — %s" % (tag, name, e))
        except (ConnectionError, OSError) as e:
            failed += 1
            fails.append((tag, name, "connection: %s" % e))
            print("  FAIL [%s] %s — connection: %s" % (tag, name, e))
            c = Conn(PORT)
        except Exception as e:  # shape surprises (e.g. error where list expected)
            failed += 1
            fails.append((tag, name, "%s: %s" % (type(e).__name__, e)))
            print("  FAIL [%s] %s — %s: %s" % (tag, name, type(e).__name__, e))
    print("\nvector conformance: %d passed, %d failed" % (passed, failed))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
