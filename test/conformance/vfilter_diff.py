#!/usr/bin/env python3
# Differential FILTER test: the same attributes + expressions against redis:8 (the
# wire oracle, black box) and dreads; every result set must match. Syntax errors
# must be errors on both (the "near:" text may differ).
#
#   vfilter_diff.py <redis_port> <dreads_port>
import json, sys
sys.path.insert(0, __import__("os").path.dirname(__file__))
from vector_conformance import Conn, RespError, s, vals

DOCS = {
    "a": {"n": 5, "s": "abc", "f": 2.5, "b": True, "arr": [1, "x", 3], "z": 0, "neg": -3},
    "b": {"n": 10, "s": "abd", "f": -1.0, "b": False, "arr": ["y"], "z": None, "str5": "5"},
    "c": {"n": 0, "s": "", "f": 0.5, "nested": {"k": 1}, "arr": []},
    "d": {"n": 7},
    "e": None,
    "g": "not json",
    "h": {"s": "ABC", "n": 2.0, "big": 1e300, "q": "a\"b", "u": "café"},
    "i": {"n": 3, "arr": [[1, 2], 3], "obj": {"x": 1}, "s": "5abc"},
    # raw JSON texts (escapes and numeric strings exactly as written)
    "q1": r'{"q":"a\"b"}', "q2": '{"q":"café"}', "q3": r'{"q":"caf\u00e9"}',
    "q4": r'{"q":"a\\b"}', "q6": r'{"q":"x\ny"}', "u7": r'{"q":"x\u0041y"}',
    "n1": '{"m":1e2}', "n2": '{"m":-0.5}', "n3": '{"m":"  5"}', "n4": '{"m":"5 "}',
    "n5": '{"m":"1e3"}', "n6": '{"m":"0x10"}', "n7": '{"m":"-2.5"}', "n8": '{"m":".5"}',
}
EXPRS = r'''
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
'''.strip().splitlines()


def load(c):
    c.cmd("FLUSHALL")
    for i, (k, v) in enumerate(DOCS.items()):
        args = ["VADD", "p", *vals((1, i * 0.01)), k]
        if v is not None:
            args += ["SETATTR", v if isinstance(v, str) else json.dumps(v)]
        c.cmd(*args)


def run(c, e):
    r = c.cmd("VSIM", "p", *vals((1, 0)), "COUNT", 100, "FILTER", e)
    return "ERROR" if isinstance(r, RespError) else sorted(s(r))


ref, dut = Conn(int(sys.argv[1])), Conn(int(sys.argv[2]))
load(ref)
load(dut)
bad = 0
for e in EXPRS:
    a, b = run(ref, e), run(dut, e)
    if a != b:
        bad += 1
        print("DIFF %-32s redis=%s dreads=%s" % (e, a, b))
# attribute escape decoding, one char at a time (bytes literals: some decode to
# control characters that can't sit in the line-per-expression list above)
for c in (ref, dut):
    c.cmd("DEL", "esc")
    for i, ch in enumerate("ntrbf/\\\"au0x"):
        c.cmd("VADD", "esc", *vals((1, i * 0.01)), "e%d" % i, "SETATTR", '{"q":"x\\%sy"}' % ch)
probes = [b"x\ny", b"x\ty", b"x\ry", b"xby", b"xfy", b"x\x08y", b"x\x0cy", b"x/y",
          b"x\\y", b'x"y', b"xay", b"xuy", b"x0y", b"xxy", b"xny"]
for w in probes:
    e = b".q == '" + w + b"'"
    a = s(ref.cmd("VSIM", "esc", *vals((1, 0)), "COUNT", 100, "FILTER", e))
    b = s(dut.cmd("VSIM", "esc", *vals((1, 0)), "COUNT", 100, "FILTER", e))
    if sorted(a) != sorted(b):
        bad += 1
        print("DIFF escape %r redis=%s dreads=%s" % (w, a, b))
print("filter diff: %d expressions + %d escape probes, %d differ" % (len(EXPRS), len(probes), bad))
sys.exit(1 if bad else 0)
