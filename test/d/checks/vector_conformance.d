/// Vector sets (VADD, VSIM and the rest) do what the public documentation says. [SHARDS,... [SEED]]
///
/// Our own expectations, from the redis.io pages of the commands; what these leave open is marked "seen:" and
/// is what the reference Redis 8 answers. The same tests run on the reference first: that is what keeps them true.
module checks.vector_conformance;

import refdiff;
import std.algorithm.sorting : isSorted;
import std.exception : enforce;
import std.math : abs, cos, PI, sin, sqrt;

private Wire c;
private ushort port;
private Random rnd;

private void ok(bool so, lazy string what) { enforce(so, what); }
private void eq(R got, string want, string what) { ok(got == want, format("%s: got %s, want %s", what, cut(got.toString), cut(want))); }
private void close(double a, double b, double by, string what) { ok(abs(a - b) <= by, format("%s: got %s, want %s", what, a, b)); }
private void refused(R got, string what, string with_ = "")
{
    ok(got.err && got.s.canFind(with_), format("%s: want an error, got %s", what, cut(got.toString)));
}

private string[] vadd(A...)(string key, const double[] v, string name, A options) { return q("VADD", key, values(v), name, options); }
private double num(R r) { return r.s.to!double; }
private string[] names(R r) { return r.a.map!(x => x.s).array; }
private string sorted(R r) { return r.err ? r.toString : names(r).sort.join(" "); }

/// The tutorial's five points.
private void points(string key = "points")
{
    foreach (r; c.many(vadd(key, [1, 1], "pt:A"), vadd(key, [-1, -1], "pt:B"), vadd(key, [-1, 1], "pt:C"), vadd(key, [1, -1], "pt:D"),
            vadd(key, [1, 0], "pt:E")))
        eq(r, ":1", "VADD");
}

private void movies()
{
    foreach (r; c.many(
            vadd("mv", [1, 0, 0], "m1", "SETATTR", `{"year": 1975, "rating": 8.5, "genre": "action", "director": "Spielberg"}`),
            vadd("mv", [0.9, 0.1, 0], "m2", "SETATTR", `{"year": 1985, "rating": 7.5, "genre": "action", "director": "Nolan"}`),
            vadd("mv", [0.8, 0.2, 0], "m3", "SETATTR", `{"year": 1995, "rating": 6.0, "genre": "drama", "director": "Lynch"}`),
            vadd("mv", [0.7, 0.3, 0], "m4", "SETATTR", `{"year": 2005, "rating": 9.1, "genre": "action", "director": "Nolan", "classic": true}`),
            vadd("mv", [0.6, 0.4, 0], "m5", "SETATTR", `{"year": 2015, "rating": 8.2, "genre": "drama", "classic": false}`),
            vadd("mv", [0.5, 0.5, 0], "m6"), vadd("mv", [0.4, 0.6, 0], "m7", "SETATTR", "not json at all")))
        eq(r, ":1", "VADD");
}

/// The movies that a filter lets through.
private void filter(string expression, string want)
{
    immutable got = sorted(c("VSIM", "mv", values(1, 0, 0), "COUNT", 100, "FILTER", expression));
    ok(got == want, format("%s: got %s, want %s", expression, got, want));
}

private struct Test
{
    string name;
    void function() run;
}

private immutable Test[] tests = [
    Test("the tutorial's set", {
        points();
        eq(c("TYPE", "points"), "vectorset", "TYPE");
        eq(c("VCARD", "points"), ":5", "VCARD");
        eq(c("VDIM", "points"), ":2", "VDIM");
        foreach (n, v; ["pt:A": [1, 1], "pt:B": [-1, -1], "pt:C": [-1, 1], "pt:D": [1, -1], "pt:E": [1, 0]])
        {
            auto r = c("VEMB", "points", n);
            ok(r.a.length == 2, "VEMB: " ~ r.toString);
            foreach (i, x; r.a)
                close(num(x), v[i], 0.02, "VEMB " ~ n); // (8 bits)
        }
    }),
    Test("VREM", {
        points();
        eq(c.many(vadd("points", [0, 0], "pt:F"))[0], ":1", "VADD of zeros");
        eq(c("VCARD", "points"), ":6", "VCARD");
        eq(c("VREM", "points", "pt:F"), ":1", "VREM");
        eq(c("VCARD", "points"), ":5", "VCARD after VREM");
        eq(c("VREM", "points", "pt:F"), ":0", "VREM again");
        eq(c("VREM", "nokey", "x"), ":0", "VREM without a key");
    }),
    Test("attributes", {
        points();
        enum J = `{"name": "Point A", "description": "First point added"}`;
        eq(c("VSETATTR", "points", "pt:A", J), ":1", "VSETATTR");
        eq(c("VGETATTR", "points", "pt:A"), J, "VGETATTR");
        eq(c("VSETATTR", "points", "pt:A", ""), ":1", "VSETATTR of nothing");
        eq(c("VGETATTR", "points", "pt:A"), "nil", "VGETATTR after that");
        eq(c("VSETATTR", "points", "nope", `{"a":1}`), ":0", "VSETATTR, no element");
        eq(c("VSETATTR", "nokey", "x", `{"a":1}`), ":0", "VSETATTR, no key");
        eq(c("VSETATTR", "points", "pt:A", "not json"), ":1", "VSETATTR does not look at it");
        eq(c("VGETATTR", "points", "pt:A"), "not json", "stored as given");
    }),
    Test("VSIM: order and scores", {
        points();
        eq(c("VSIM", "points", "values", 2, "0.9", "0.1"), "[pt:E, pt:A, pt:D, pt:C, pt:B]", "order");
        auto r = c("VSIM", "points", "ELE", "pt:A", "WITHSCORES", "COUNT", 4);
        ok(r.a.length == 8, "WITHSCORES: " ~ r.toString);
        eq(r.a[0], "pt:A", "the first");
        eq(r.a[2], "pt:E", "the second");
        ok([r.a[4].s, r.a[6].s].sort.equal(["pt:C", "pt:D"]), "third and fourth: " ~ r.toString);
        close(num(r.a[1]), 1, 1e-3, "itself");
        close(num(r.a[3]), 0.8535534143447876, 2e-3, "A and E");
        close(num(r.a[5]), 0.5, 2e-3, "A and C");
        close(num(r.a[7]), 0.5, 2e-3, "A and D");
    }),
    Test("the tutorial's filters", {
        points();
        foreach (n, j; ["A": `"large","price": 18.99`, "B": `"large","price": 35.99`, "C": `"large","price": 25.99`,
            "D": `"small","price": 21.00`, "E": `"small","price": 17.75`])
            eq(c("VSETATTR", "points", "pt:" ~ n, `{"size":` ~ j ~ "}"), ":1", "VSETATTR");
        eq(c("VSIM", "points", "ELE", "pt:A", "FILTER", `.size == "large"`), "[pt:A, pt:C, pt:B]", "==");
        eq(c("VSIM", "points", "ELE", "pt:A", "FILTER", `.size == "large" && .price > 20.00`), "[pt:C, pt:B]", "&&");
    }),
    Test("VADD of an element that is there", {
        eq(c.many(vadd("k", [1, 0, 0], "e"))[0], ":1", "new");
        eq(c.many(vadd("k", [0, 1, 0], "e"))[0], ":0", "again");
        eq(c("VCARD", "k"), ":1", "VCARD");
        auto r = c("VEMB", "k", "e");
        close(num(r.a[1]), 1, 0.02, "the new y");
        close(num(r.a[0]), 0, 0.02, "the new x");
    }),
    Test("FP32 is VALUES", {
        static immutable double[] v = [0.25, -0.5, 0.75, 1];
        eq(c("VADD", "k", "FP32", blob!float(v), "a", "NOQUANT"), ":1", "FP32");
        eq(c.many(vadd("k", v, "b", "NOQUANT"))[0], ":1", "VALUES");
        auto a = c("VEMB", "k", "a"), b = c("VEMB", "k", "b");
        ok(a.a.length == 4 && b.a.length == 4, "VEMB: " ~ a.toString ~ b.toString);
        foreach (i, x; v)
        {
            close(num(a.a[i]), num(b.a[i]), 1e-6, "the same");
            close(num(a.a[i]), x, 1e-5, "NOQUANT is exact");
        }
    }),
    Test("quantization", {
        string of(string key, string[] options...)
        {
            eq(c.many(vadd(key, [1, 2, 3, 4], "e", options))[0], ":1", "VADD " ~ options.join(" "));
            return c("VINFO", key).field("quant-type").s;
        }

        ok(of("q") == "int8", "8 bits if nothing is said");
        ok(of("q8", "Q8") == "int8", "Q8");
        ok(of("nq", "NOQUANT") == "f32", "NOQUANT");
        ok(of("b", "BIN") == "bin", "BIN");
        // seen: the documentation excludes two of them, the reference takes the last
        ok(of("k1", "NOQUANT", "BIN") == "bin", "NOQUANT BIN");
        ok(of("k2", "BIN", "NOQUANT") == "f32", "BIN NOQUANT");
        // the option of a later VADD checks that the set is of that kind
        refused(c.many(vadd("nq", [1, 2, 3, 4], "x", "Q8"))[0], "Q8 on f32");
        refused(c.many(vadd("nq", [1, 2, 3, 4], "x", "BIN"))[0], "BIN on f32");
    }),
    Test("REDUCE", {
        double[][] v;
        foreach (i; 0 .. 30)
        {
            v ~= rnd.gauss(64);
            // (later ones, in the first dimension, go through the same projection)
            eq(c("VADD", "k", "REDUCE", 8, values(v[i]), format("e%d", i)), ":1", "VADD REDUCE");
            if (i == 0)
                eq(c("VDIM", "k"), ":8", "VDIM");
        }
        eq(c("VCARD", "k"), ":30", "VCARD");
        ok(c("VEMB", "k", "e0").a.length == 8, "VEMB is of the reduced dimension");
        immutable self = v.enumerate.count!(x => c("VSIM", "k", values(x.value), "COUNT", 1) == format("[e%d]", x.index));
        ok(self >= 28, format("only %d of 30 find themselves", self));
        // seen
        refused(c.many(vadd("k", v[0], "z"))[0], "without REDUCE on a reduced set");
    }),
    Test("VADD EF, M, SETATTR, CAS", {
        eq(c.many(vadd("k", [1, 2], "a", "EF", 50, "M", 8, "SETATTR", `{"x": 1}`))[0], ":1", "VADD");
        eq(c("VGETATTR", "k", "a"), `{"x": 1}`, "VGETATTR");
        foreach (i, r; c.many(iota(50).map!(i => vadd("cas", [i, 1], format("e%d", i), "CAS")).array))
            eq(r, ":1", "CAS");
        eq(c("VCARD", "cas"), ":50", "VCARD");
    }),
    Test("VADD refused (seen)", {
        eq(c.many(vadd("k", [1, 2, 3], "a"))[0], ":1", "VADD");
        refused(c.many(vadd("k", [1, 2], "b"))[0], "another dimension");
        eq(c("VCARD", "k"), ":1", "VCARD");
        refused(c("VADD", "n", "VALUES", 3, 1, 2, "e"), "too few values");
        refused(c("VADD", "n", "VALUES", 2, 1, "abc", "e"), "not a number");
        refused(c("VADD", "n", "FP32", "\0\0\x80", "e"), "FP32 of three bytes");
        refused(c("VADD", "n", "VALUES", 0, "e"), "no dimension");
        refused(c.many(vadd("n", [1, 2], "e", "BOGUS"))[0], "no such option");
        refused(c("VADD", "n"), "arity");
        eq(c("EXISTS", "n"), ":0", "no key comes of it");
    }),
    Test("wrong types (seen)", {
        c("SET", "str", "x");
        refused(c.many(vadd("str", [1, 2], "e"))[0], "VADD on a string", "WRONGTYPE");
        refused(c("VCARD", "str"), "VCARD on a string", "WRONGTYPE");
        refused(c("VSIM", "str", values(1, 2)), "VSIM on a string", "WRONGTYPE");
        c.many(vadd("vs", [1, 2], "e"));
        refused(c("GET", "vs"), "GET on a vector set", "WRONGTYPE");
    }),
    Test("VSIM of nothing", {
        eq(c("VSIM", "nokey", values(1, 2)), "[]", "no key");
        points();
        refused(c("VSIM", "points", "ELE", "nope"), "no such element");
    }),
    Test("VSIM COUNT, EF", {
        c.many(iota(30).map!(i => vadd("k", [cos(double(i)), sin(double(i))], format("e%d", i))).array);
        ok(c("VSIM", "k", values(1, 0)).a.length == 10, "10 if nothing is said"); // seen
        ok(c("VSIM", "k", values(1, 0), "COUNT", 3).a.length == 3, "COUNT 3");
        ok(c("VSIM", "k", values(1, 0), "COUNT", 100).a.length == 30, "COUNT 100 of 30");
        points();
        ok(c("VSIM", "points", "ELE", "pt:A", "EF", 500).a.length == 5, "EF 500");
    }),
    Test("scores go down from 1 to 0", {
        c.many(iota(200).map!(i => vadd("k", rnd.gauss(16), format("e%d", i))).array);
        auto s = c("VSIM", "k", values(rnd.gauss(16)), "WITHSCORES", "COUNT", 50).a.chunks(2).map!(x => num(x[1])).array;
        ok(s.length == 50 && s.all!(x => x >= 0 && x <= 1), format("scores %s", s));
        ok(s.isSorted!((a, b) => a > b), format("not in order: %s", s));
        c.many(vadd("o", [1, 0], "a", "NOQUANT"), vadd("o", [-1, 0], "b", "NOQUANT"));
        auto r = c("VSIM", "o", values(1, 0), "WITHSCORES");
        close(num(r.field("a")), 1, 1e-6, "the same");
        close(num(r.field("b")), 0, 1e-6, "the opposite");
    }),
    Test("WITHATTRIBS", {
        c.many(vadd("k", [1, 0], "a", "SETATTR", `{"n":1}`), vadd("k", [0, 1], "b"));
        auto r = c("VSIM", "k", values(1, 0), "WITHSCORES", "WITHATTRIBS");
        ok(r.a.length == 6, "threes: " ~ r.toString);
        eq(r.a[0], "a", "the first");
        eq(r.a[2], `{"n":1}`, "its attributes");
        eq(r.a[3], "b", "the second");
        eq(r.a[5], "nil", "it has none");
    }),
    Test("EPSILON", {
        // the score is (1 + cos) / 2: 1, .985, .75, .25, 0
        foreach (d; [0, 20, 60, 120, 180])
            c.many(vadd("k", [cos(d * PI / 180), sin(d * PI / 180)], format("e%d", d), "NOQUANT"));
        ok(sorted(c("VSIM", "k", values(1, 0), "COUNT", 10, "EPSILON", "0.2")) == "e0 e20", "0.2 is a score of 0.8 and up");
    }),
    Test("TRUTH is exact", {
        double[][] v = iota(300).map!(_ => rnd.gauss(8)).array;
        c.many(v.enumerate.map!(x => vadd("k", x.value, format("e%d", x.index), "NOQUANT")).array);
        auto to = rnd.gauss(8);
        immutable want = "[" ~ nearest(v, to, 10).map!(i => format("e%d", i)).join(", ") ~ "]";
        eq(c("VSIM", "k", values(to), "COUNT", 10, "TRUTH"), want, "TRUTH");
        eq(c("VSIM", "k", values(to), "COUNT", 10, "TRUTH", "NOTHREAD"), want, "TRUTH NOTHREAD");
    }),
    Test("filters", {
        movies();
        filter(".year >= 1980 and .year < 1990", "m2");
        filter(".year != 1975", "m2 m3 m4 m5");
        filter(".rating <= 7.5", "m2 m3");
        filter(`.genre == "action" and .rating > 8.0`, "m1 m4");
        filter(".year < 1980 or .year > 2010", "m1 m5");
        filter(".year < 1980 || .year > 2010", "m1 m5");
        filter("not (.year > 1980)", "m1");
        filter("!(.year > 1980)", "m1");
        filter(".year > 1980 && .rating > 8", "m4 m5");
        filter("(.year - 2000) ** 2 < 100 and .rating / 2 > 4", "m4");
        filter(".year % 10 == 5", "m1 m2 m3 m4 m5");
        filter(".rating * 2 + 1 > 18", "m4");
        filter(`.director in ["Spielberg", "Nolan"]`, "m1 m2 m4");
        filter(".classic == 1", "m4");
        filter(".classic == 0", "m5");
        // no attributes, not JSON: passed over
        filter(".year > 0", "m1 m2 m3 m4 m5");
        filter(".nosuchfield > 0", "");
        // only the first level has fields
        c.many(vadd("k", [1, 0], "a", "SETATTR", `{"movie": {"genre": "x"}}`));
        auto r = c("VSIM", "k", values(1, 0), "FILTER", `.movie.genre == "x"`);
        ok(r.err || r == "[]", "a field in a field: " ~ r.toString);
        // seen
        refused(c("VSIM", "mv", "ELE", "m1", "FILTER", ".year >>> 3"), "not an expression");
        refused(c("VSIM", "mv", "ELE", "m1", "FILTER", "(.year > 1"), "a bracket too few");
    }),
    Test("FILTER-EF", {
        c.many(iota(500).map!(i => vadd("k", rnd.gauss(8), format("e%d", i), "SETATTR", i % 100 ? `{"rare": 0}` : `{"rare": 1}`)).array);
        immutable got = sorted(c("VSIM", "k", values(rnd.gauss(8)), "COUNT", 10, "FILTER", ".rare == 1", "FILTER-EF", 100_000));
        ok(got == "e0 e100 e200 e300 e400", "a large one finds all: " ~ got);
        // seen: the documentation has 0 as "no limit"
        refused(c("VSIM", "k", "ELE", "e0", "FILTER", ".x == 1", "FILTER-EF", 0), "FILTER-EF 0");
    }),
    Test("VEMB", {
        points();
        foreach (r; [c("VEMB", "points", "nope"), c("VEMB", "nokey", "x")])
            ok(r.nil || r.err || r == "[]", "of nothing: " ~ r.toString);
        double[] v = iota(16).map!(i => 0.1 * i - 0.5).array;
        c.many(vadd("q", v, "e"), vadd("f", v, "e", "NOQUANT"), vadd("b", v, "e", "BIN"));
        immutable norm = sqrt(v.map!(x => x * x).sum);
        auto r = c("VEMB", "q", "e", "RAW");
        ok(r.a.length == 4, "RAW, 8 bits, with the range: " ~ r.toString);
        eq(r.a[0], "int8", "RAW");
        ok(r.a[1].s.length == 16, "a byte for each");
        close(num(r.a[2]), norm, 1e-3, "the norm");
        r = c("VEMB", "f", "e", "RAW");
        eq(r.a[0], "f32", "RAW NOQUANT");
        ok(r.a[1].s.length == 64, "four bytes for each");
        foreach (i, x; cast(const float[]) r.a[1].s.dup)
            close(x, v[i] / norm, 1e-5, "RAW is normalized");
        r = c("VEMB", "b", "e", "RAW");
        eq(r.a[0], "bin", "RAW BIN");
        ok(r.a[1].s.length == 8, "words of 64 bits"); // seen
    }),
    Test("VINFO", {
        points();
        auto r = c("VINFO", "points");
        foreach (f; ["quant-type", "vector-dim", "size", "max-level", "vset-uid", "hnsw-max-node-uid"])
            ok(!r.field(f).nil, "no " ~ f ~ ": " ~ r.toString);
        eq(r.field("vector-dim"), ":2", "vector-dim");
        eq(r.field("size"), ":5", "size");
        eq(c("VINFO", "nokey"), "nil", "no key");
    }),
    Test("VRANDMEMBER", {
        c.many(vadd("k", [1, 0, 0], "e1"), vadd("k", [0, 1, 0], "e2"), vadd("k", [0, 0, 1], "e3"));
        static bool ours(string[] a) { return a.all!(x => ["e1", "e2", "e3"].canFind(x)); }

        ok(ours([c("VRANDMEMBER", "k").s]), "one");
        auto r = c("VRANDMEMBER", "k", 2);
        ok(r.a.length == 2 && ours(names(r)) && r.a[0].s != r.a[1].s, "two different: " ~ r.toString);
        r = c("VRANDMEMBER", "k", -5);
        ok(r.a.length == 5 && ours(names(r)), "five, repeated: " ~ r.toString);
        ok(sorted(c("VRANDMEMBER", "k", 10)) == "e1 e2 e3", "more than there are");
        eq(c("VRANDMEMBER", "nokey"), "nil", "no key");
        eq(c("VRANDMEMBER", "nokey", 3), "[]", "no key, a count");
    }),
    Test("VRANGE", {
        foreach (i, n; ["a1", "a7", "b2", "Redis", "c3", "a10"])
            c.many(vadd("k", [i + 1, 1], n));
        eq(c("VRANGE", "k", "-", "+", -1), "[Redis, a1, a10, a7, b2, c3]", "all, in the order of the bytes");
        eq(c("VRANGE", "k", "-", "+", 2), "[Redis, a1]", "the first two");
        eq(c("VRANGE", "k", "(a1", "+", 2), "[a10, a7]", "the next two");
        eq(c("VRANGE", "k", "[a7", "+", 1), "[a7]", "from one on");
        eq(c("VRANGE", "k", "[a1", "(b2"), "[a1, a10, a7]", "between two");
        eq(c("VRANGE", "nokey", "-", "+", 10), "[]", "no key");
    }),
    Test("VISMEMBER", {
        points();
        eq(c("VISMEMBER", "points", "pt:A"), ":1", "a member");
        eq(c("VISMEMBER", "points", "nope"), ":0", "not a member");
        eq(c("VISMEMBER", "nokey", "x"), ":0", "no key");
    }),
    Test("VLINKS", {
        c.many(iota(40).map!(i => vadd("k", [cos(double(i)), sin(double(i)), i % 3], format("e%d", i))).array);
        auto r = c("VLINKS", "k", "e0"), s = c("VLINKS", "k", "e0", "WITHSCORES");
        ok(r.a.length > 0 && r.a.all!(x => x.type == '*'), "a list for each layer: " ~ r.toString);
        auto others = iota(1, 40).map!(i => format("e%d", i)).array;
        ok(r.a.all!(l => names(l).all!(x => others.canFind(x))), "the others only: " ~ r.toString);
        ok(r.a[$ - 1].a.length > 0 && r.a[$ - 1].a.length <= 32, "at most twice M on the lowest (the last): " ~ r.toString);
        ok(s.a.length == r.a.length && iota(r.a.length).all!(i => s.a[i].a.length == 2 * r.a[i].a.length), "WITHSCORES: " ~ s.toString);
        eq(c("VLINKS", "k", "nope"), "nil", "no such element");
        eq(c("VLINKS", "nokey", "e0"), "nil", "no key");
    }),
    Test("an empty set is no key (seen)", {
        c.many(vadd("k", [1, 2], "only"));
        eq(c("VREM", "k", "only"), ":1", "VREM");
        eq(c("EXISTS", "k"), ":0", "EXISTS");
    }),
    Test("RENAME, COPY, EXPIRE, DEL (seen)", {
        points("{p}1");
        eq(c("RENAME", "{p}1", "{p}2"), "OK", "RENAME");
        eq(c("VCARD", "{p}2"), ":5", "after RENAME");
        // the reference refuses COPY; a copy that is one is right too
        auto r = c("COPY", "{p}2", "{p}3");
        if (!r.err)
        {
            eq(r, ":1", "COPY");
            eq(c("VREM", "{p}3", "pt:A"), ":1", "VREM from the copy");
            eq(c("VCARD", "{p}2"), ":5", "the original after that");
        }
        eq(c("EXPIRE", "{p}2", 100), ":1", "EXPIRE");
        r = c("TTL", "{p}2");
        ok(r.type == ':' && r.num > 0 && r.num <= 100, "TTL: " ~ r.toString);
        eq(c("DEL", "{p}2"), ":1", "DEL");
        eq(c("VCARD", "{p}2"), ":0", "VCARD of no key");
    }),
    Test("DUMP, RESTORE", {
        points();
        c("VSETATTR", "points", "pt:A", `{"x":1}`);
        auto d = c("DUMP", "points");
        ok(d.type == '$', "DUMP: " ~ d.toString);
        eq(c("RESTORE", "p2", 0, d.s), "OK", "RESTORE");
        eq(c("VCARD", "p2"), ":5", "VCARD");
        eq(c("VGETATTR", "p2", "pt:A"), `{"x":1}`, "VGETATTR");
        eq(c("VSIM", "p2", "values", 2, "0.9", "0.1"), "[pt:E, pt:A, pt:D, pt:C, pt:B]", "VSIM");
    }),
    Test("MULTI", {
        c("MULTI");
        foreach (r; c.many(vadd("k", [1, 0], "a"), vadd("k", [0, 1], "b"), q("VCARD", "k")))
            eq(r, "QUEUED", "in MULTI");
        eq(c("EXEC"), "[:1, :1, :2]", "EXEC");
    }),
    Test("sets in every shard", {
        c.many(iota(64).map!(i => vadd(format("vs:%d", i), [i, 1, 2], "e")).array);
        foreach (r; c.many(iota(64).map!(i => q("VCARD", format("vs:%d", i))).array))
            eq(r, ":1", "VCARD");
    }),
    Test("the types of RESP3", {
        c.close();
        c = new Wire(port, 3);
        void is_(R r, string want, string what) { ok(typed(r) == want, format("%s: got %s, want %s", what, typed(r), want)); }

        is_(c.many(vadd("k", [1, 0], "a", "SETATTR", `{"n":1}`))[0], "#t", "VADD");
        is_(c.many(vadd("k", [0, 1], "a"))[0], "#f", "VADD again");
        c.many(vadd("k", [0, 1], "b"));
        auto r = c("VSIM", "k", values(0, 1), "WITHSCORES");
        ok(r.type == '%' && r.a.length == 4 && r.a[1].type == ',' && r.a[3].type == ',', "WITHSCORES: " ~ typed(r));
        r = c("VSIM", "k", values(0, 1), "WITHSCORES", "WITHATTRIBS");
        ok(r.type == '%', "WITHATTRIBS: " ~ typed(r));
        auto a = r.field("a"), b = r.field("b");
        ok(a.a.length == 2 && a.a[0].type == ',' && a.a[1] == `{"n":1}`, "a score and attributes: " ~ typed(r));
        ok(b.a.length == 2 && b.a[1].nil, "a score and none: " ~ typed(r));
        ok(c("VINFO", "nokey").nil, "VINFO without a key");
        is_(c("VREM", "k", "zz"), "#f", "VREM");
        is_(c("VSETATTR", "k", "a", ""), "#t", "VSETATTR");
        r = c("VEMB", "k", "a");
        ok(r.a.length == 2 && r.a.all!(x => x.type == ','), "VEMB: " ~ typed(r));
        ok(c("VLINKS", "nokey", "a").nil, "VLINKS without a key");
    }),
    Test("recall", {
        enum N = 3000, DIM = 64, ASKED = 100;
        double[][] v = iota(N).map!(_ => rnd.gauss(DIM)).array;
        foreach (some; v.enumerate.chunks(100))
            foreach (r; c.many(some.map!(x => q("VADD", "r", "FP32", blob!float(x.value), format("e%d", x.index))).array))
                eq(r, ":1", "VADD");
        size_t hits;
        foreach (_; 0 .. ASKED)
        {
            auto to = rnd.gauss(DIM);
            auto got = names(c("VSIM", "r", "FP32", blob!float(to), "COUNT", 10));
            hits += nearest(v, to, 10).count!(i => got.canFind(format("e%d", i)));
        }
        ok(hits >= ASKED * 9, format("only %.3f of the 10 nearest", hits / (ASKED * 10.0)));
    }),
];

/// Which `n` of `v` are the nearest by the angle, the nearest first.
private size_t[] nearest(double[][] v, double[] to, size_t n)
{
    auto score = v.map!(x => x.dotted(to) / sqrt(x.dotted(x))).array;
    return iota(v.length).array.sort!((a, b) => score[a] > score[b]).release[0 .. n];
}

private double dotted(const double[] a, const double[] b)
{
    double s = 0;
    foreach (i, x; a)
        s += x * b[i];
    return s;
}

private void suite(Report rep, string who, ushort at, uint seed)
{
    port = at;
    rnd = Random(seed);
    c = new Wire(port);
    foreach (t; tests)
    {
        try
        {
            eq(c("FLUSHDB"), "OK", "FLUSHDB");
            t.run();
        }
        catch (Exception x)
            rep.fail(format("%s: %s: %s", who, t.name, x.msg));
        // (a connection for each: a failed one may have left something unread)
        try
            c.close();
        catch (Exception)
        {
        }
        c = new Wire(port);
    }
}

int run(Env e)
{
    bool proven;
    return compared(e, "vector_conformance", [1, 4], (rep, redis, dreads, shards, seed) {
        if (!proven)
            suite(rep, "redis", redis.port, seed);
        proven = true;
        suite(rep, "dreads", dreads.port, seed);
        note(format("%d tests", tests.length));
    });
}
