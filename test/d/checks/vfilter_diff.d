/// VSIM ... FILTER chooses the same elements as the reference Redis 8, for attributes of every JSON type and expressions of
/// every operator, precedence, literal and escape; and refuses the same expressions. [SHARDS,...]
module checks.vfilter_diff;

import refdiff;

/// Elements and their attributes, `null` if none.
private enum string[2][] ELEMENTS = [
    ["a", `{"n": 5, "s": "abc", "f": 2.5, "b": true, "arr": [1, "x", 3], "z": 0, "neg": -3}`],
    ["b", `{"n": 10, "s": "abd", "f": -1.0, "b": false, "arr": ["y"], "z": null, "str5": "5"}`],
    ["c", `{"n": 0, "s": "", "f": 0.5, "nested": {"k": 1}, "arr": []}`],
    ["d", `{"n": 7}`],
    ["e", null],
    ["g", "not json"],
    ["h", `{"s": "ABC", "n": 2.0, "big": 1e+300, "q": "a\"b", "u": "caf\u00e9"}`],
    ["i", `{"n": 3, "arr": [[1, 2], 3], "obj": {"x": 1}, "s": "5abc"}`],
    // escapes, numbers in strings
    ["q1", `{"q":"a\"b"}`], ["q2", `{"q":"café"}`], ["q3", `{"q":"caf\u00e9"}`], ["q4", `{"q":"a\\b"}`],
    ["q6", `{"q":"x\ny"}`], ["u7", `{"q":"x\u0041y"}`], ["n1", `{"m":1e2}`], ["n2", `{"m":-0.5}`], ["n3", `{"m":"  5"}`],
    ["n4", `{"m":"5 "}`], ["n5", `{"m":"1e3"}`], ["n6", `{"m":"0x10"}`], ["n7", `{"m":"-2.5"}`], ["n8", `{"m":".5"}`],
];

int run(Env e)
{
    return compared(e, "vfilter_diff", [1, 4], (rep, redis, dreads, shards, seed) {
        auto p = new Pair(rep, redis.port, dreads.port);
        string[] near(string key, size_t i) { return q("VADD", key, values(1, i * 0.01)); }
        string[] filter(string key, string x) { return q("VSIM", key, values(1, 0), "COUNT", 100, "FILTER", x); }
        // (which text an error has may differ)
        string chosen(R r) { return r.err ? "refused" : r.a.map!(x => x.s).array.sort.join(" "); }

        p.setup(q("FLUSHDB"));
        foreach (i, x; ELEMENTS)
            p.setup(near("p", i) ~ x[0] ~ (x[1] is null ? null : ["SETATTR", x[1]]));
        auto all = EXPRESSIONS.splitter('\n').filter!(x => x.length > 0).array;
        auto r = p.many(all.map!(x => filter("p", x)).array);
        foreach (i, x; all)
            p.same(x, chosen(r[0][i]), chosen(r[1][i]));

        // each escape in an attribute, against what it may stand for
        foreach (i, c; `ntrbf/\"au0x`)
            p.setup(near("esc", i) ~ q("e" ~ i.to!string, "SETATTR", `{"q":"x\` ~ c ~ `y"}`));
        foreach (c; "\n\t\rbf\x08\x0c/\\\"au0xn")
        {
            auto a = p.many(filter("esc", ".q == 'x" ~ c ~ "y'"));
            p.same("escape " ~ visible([c]), chosen(a[0][0]), chosen(a[1][0]));
        }
        note(format("%d expressions, %d comparisons", all.length, p.total));
    });
}

private enum EXPRESSIONS = q"END
.n > 5
.n >= 5
.n == 5
.n != 5
.n == 5.0
.n + 1 == 6
.n - 10 < 0
.n * 2 == 10
.n / 2 == 2.5
.n % 3 == 2
.n ** 2 == 25
2 ** 3 ** 2 == 512
2 ** 3 ** 2 == 64
-.n == -5
- .n < 0
.n / 0 > 1
.n / 0 == 0
.n % 0 == 0
1 + 2 * 3 == 7
(1 + 2) * 3 == 9
.n > 1 and .n < 9
.n > 1 && .n < 9
.n < 1 or .n > 9
.n < 1 || .n > 9
not .n == 5
!(.n == 5)
not (.n == 5)
.s == "abc"
.s == 'abc'
.s != "abc"
.s > "abc"
.s < "abd"
.s == "ABC"
.str5 == 5
.str5 == "5"
.n == "5"
.s + "x" == "abcx"
.b
.b == true
.b == 1
.b == 0
true
1
0
.n
.z
.f > 0
.f
.s
.missing
.missing == 0
not .missing
.n in [5, 10]
.n in [5.0]
.s in ["abc", "zzz"]
"x" in .arr
1 in .arr
3 in .arr
"y" in .arr
"ab" in .s
"bc" in .s
.s in "xxabcxx"
.n in .arr
.nested == 1
.nested.k == 1
.arr == 1
.big > 1e299
.n > 1e1
.n == 0x5
.n === 5
.n >>> 3
(.n > 1
.n > 1)
.n >
""
.n > -1
.neg < -2
.n>5
.n>=5and.n<9
.N == 5
. n == 5
.n == null
.z == null
"abc" == .s
5 == .n
.n == .n
.n > .f
.s == .s
.s < 1
.s == 0
.n > 1 or .n > 100 and .n < 0
(.n > 1 or .n > 100) and .n < 0
.n in [5] and .s == "abc"
.n in [5] == 1
.n == 5 in [1]
not .n
!.n
!!.n
not not .n
.n == 5.
.n == +5
.n == 5e0
.f == 25e-1
.q == "a\"b"
.u == "café"
.z + 1 == 1
.z == 0
.arr
.nested
.n == 5 and .missing == 1
.missing == 1 or .n == 5
.n > 1 > 0
5 > 3 > 1
.n == 5 == 1
[1,2] == [1,2]
[1,2] == [2,1]
.arr in [1]
.s in .arr
"abc" in ["abc"]
.n * -1 == -5
.n - -1 == 6
10 % 3 == 1
-7 % 3 == -1
2 ** -1 == 0.5
.n and .s
.n or .missing
.missing or .n
.s == 5
.s > 4
.obj == 1
.n in [[1, 2], 3]
[1, 2] in .arr
.arr == [[1, 2], 3]
.n == 3 and .s == "5abc"
.q == 'a"b'
.q == "a\"b"
.q == "café"
.q == "a\b"
.q == "x\ny"
.q == "xny"
.q == "xu0041y"
.q == "xAy"
.m == 100
.m == -0.5
.m == 5
.m == 1000
.m == 16
.m == -2.5
.m == 0.5
.m > 0
"caf" in .q
END";
