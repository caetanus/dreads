#!/usr/bin/env python3
# Differential test of RedisJSON (F6) against a stock redis:8 (the wire oracle,
# black box): random documents and random JSON.* operations — every command,
# JSONPath (wildcards, recursion, slices, unions, filters) and legacy paths
# derived from the live document, NX/XX, FPHA, formatting options, RESP2 and
# RESP3 — run on both servers in lockstep; every reply must match. A multi-path
# JSON.GET is compared as a parsed object (redis:8 orders its keys by hash) and
# JSON.DEBUG MEMORY by type only (each engine's own layout).
#
#   json_diff.py <redis_port> <dreads_port> [--seed N] [--ops N] [-v]
import json
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ft_diff import Raw, plain  # noqa: E402

VERBOSE = "-v" in sys.argv
SEED = int(sys.argv[sys.argv.index("--seed") + 1]) if "--seed" in sys.argv else 1
NOPS = int(sys.argv[sys.argv.index("--ops") + 1]) if "--ops" in sys.argv else 3000
rnd = random.Random(SEED)

# --tag: one hash slot for every key (a sharded dreads answers multi-key
# commands across slots with CROSSSLOT, as Redis Cluster does)
KEYS = [("{j}:%d" if "--tag" in sys.argv else "j:%d") % i for i in range(6)]
NAMES = ["a", "b", "c", "x", "y", "name", "price", "tags", "n", "s", "arr", "obj", "k-1", "z9"]


def rnum():
    r = rnd.random()
    if r < 0.4:
        return rnd.randint(-5, 20)
    if r < 0.6:
        return rnd.choice([0.5, 1.5, -2.25, 3.0, 0.1, 1e-7, 2.5e20, 100000.0, 1e16])
    if r < 0.7:
        return rnd.choice([9223372036854775807, -9223372036854775808, 18446744073709551615])
    return round(rnd.uniform(-100, 100), rnd.randint(0, 4))


def rstr():
    return rnd.choice(["", "x", "abc", "Hello", "é", "a\"b", "tab\tnew\nline", "\u0001", "😀", "price",
                       "zz", "yes"])


def rval(depth=0):
    r = rnd.random()
    if depth > 3 or r < 0.45:
        return rnd.choice([rnum, rstr, lambda: rnd.choice([True, False, None])])()
    if r < 0.72:
        return [rval(depth + 1) for _ in range(rnd.randint(0, 5))]
    return {rnd.choice(NAMES): rval(depth + 1) for _ in range(rnd.randint(0, 5))}


def dumps(v):
    return json.dumps(v, ensure_ascii=False, separators=(",", ":"))


def walk(v, path, out):
    """(jsonpath, legacy, value) for every node."""
    out.append(path)
    if isinstance(v, dict):
        for k, c in v.items():
            if k.replace("-", "").isalnum() and k.isascii():
                walk(c, path + [("n", k)], out)
            else:
                walk(c, path + [("q", k)], out)
    elif isinstance(v, list):
        for i, c in enumerate(v):
            walk(c, path + [("i", i)], out)


def render(steps, legacy):
    s = "" if legacy else "$"
    for kind, x in steps:
        if kind == "n":
            s += "." + x
        elif kind == "q":
            s += '["%s"]' % x.replace('"', '\\"')
        else:
            s += "[%d]" % x
    if legacy and s == "":
        return "."
    if legacy and s.startswith(".") and rnd.random() < 0.3:
        s = s[1:] if s[1:2] not in ("", "[") else s
    return s


FILTERS = ["@.price > 5", "@.a == 1", "@.name == \"Hello\"", "@ > 3", "@.n", "!@.n", "@.s =~ \"^a\"",
           "@.x < 0 || @.y > 2", "@.tags size 2", "@.tags empty true", "@.a in [1,2,3]",
           "@.b nin [\"x\"]", "@.price >= 1.5 && @.price <= 20", "@ == \"x\"", "@.c != null",
           "@.arr anyof [1,2]", "@.price * 2 > 10", "@.a == $.a"]


def rpath(doc):
    paths = []
    walk(doc, [], paths)
    r = rnd.random()
    legacy = rnd.random() < 0.3
    if r < 0.55 or not paths:
        steps = rnd.choice(paths) if paths else []
        if rnd.random() < 0.1:
            steps = steps + [("n", rnd.choice(NAMES))]  # maybe missing
        return render(steps, legacy)
    base = render(rnd.choice(paths), False) if paths else "$"
    tail = rnd.choice(["..%s" % rnd.choice(NAMES), "..*", ".*", "[*]", "[0]", "[-1]", "[0,1]", "[1:3]",
                       "[:2]", "[-2:]", "[::2]", "[?(%s)]" % rnd.choice(FILTERS), "['a','b']",
                       ".length()", "~"])
    p = base + tail
    if legacy and tail == "~":
        legacy = False  # (a legacy "~" reads oddly in redis:8: not compared)
    if legacy and p.startswith("$"):
        p = p[1:] or "."
        if p.startswith(".") and rnd.random() < 0.3 and p[1:2] not in ("", ".", "[", "*"):
            p = p[1:]
    return p


def gen_op(docs):
    key = rnd.choice(KEYS)
    doc = docs.get(key)
    path = rpath(doc) if doc is not None else rnd.choice(["$", ".", "$.a", "a"])
    c = rnd.random()
    if c < 0.12 or doc is None:
        if rnd.random() < 0.85 or doc is None:
            args = ["JSON.SET", key, "$" if rnd.random() < 0.8 else ".", dumps(rval())]
        else:
            args = ["JSON.SET", key, path, dumps(rval(2))]
        if rnd.random() < 0.15:
            args.append(rnd.choice(["NX", "XX"]))
        if rnd.random() < 0.05:
            args += ["FPHA", rnd.choice(["FP32", "FP64", "BF16", "FP16"])]
        return args
    # (redis 8.10.2 segfaults on a legacy indexed path set to an object with a
    # null member — `JSON.SET k 's[0][0]' '{"c":null}'` — so legacy paths
    # only get scalars here)
    sv = dumps(rval(2)) if path.startswith("$") else dumps(rval(9))
    ops = [
        lambda: ["JSON.SET", key, path, sv] + ([rnd.choice(["NX", "XX"])] if rnd.random() < 0.3 else []),
        lambda: ["JSON.GET", key] + ([path] if rnd.random() < 0.9 else []),
        lambda: ["JSON.GET", key, path, rpath(doc)],
        lambda: ["JSON.GET", key, "INDENT", "\t", "NEWLINE", "\n", "SPACE", " ", path],
        lambda: ["JSON.MGET", rnd.choice(KEYS), rnd.choice(KEYS), path],
        lambda: ["JSON.TYPE", key, path],
        lambda: ["JSON.DEL", key, path],
        lambda: ["JSON.FORGET", key, path],
        lambda: ["JSON.CLEAR", key, path],
        lambda: ["JSON.TOGGLE", key, path],
        lambda: ["JSON.STRLEN", key, path],
        lambda: ["JSON.STRAPPEND", key, path, dumps(rstr())],
        lambda: ["JSON.NUMINCRBY", key, path, dumps(rnum())],
        lambda: ["JSON.NUMMULTBY", key, path, dumps(rnd.choice([2, -1, 0.5, 3, 1.5]))],
        lambda: ["JSON.NUMPOWBY", key, path, dumps(rnd.choice([2, 0.5, 3]))],
        lambda: ["JSON.OBJKEYS", key, path],
        lambda: ["JSON.OBJLEN", key, path],
        lambda: ["JSON.ARRLEN", key, path],
        lambda: ["JSON.ARRAPPEND", key, path] + [dumps(rval(3)) for _ in range(rnd.randint(1, 3))],
        lambda: ["JSON.ARRINDEX", key, path, dumps(rval(3))] + [str(rnd.randint(-3, 4)) for _ in range(rnd.randint(0, 2))],
        lambda: ["JSON.ARRINSERT", key, path, str(rnd.randint(-3, 3))] + [dumps(rval(3)) for _ in range(rnd.randint(1, 2))],
        lambda: ["JSON.ARRPOP", key, path] + ([str(rnd.randint(-3, 3))] if rnd.random() < 0.5 else []),
        lambda: ["JSON.ARRTRIM", key, path, str(rnd.randint(-3, 3)), str(rnd.randint(-3, 5))],
        lambda: ["JSON.MERGE", key, path, dumps(rval(1)) if path.startswith("$") else sv],
        lambda: ["JSON.RESP", key, path],
        lambda: ["JSON.DEBUG", "MEMORY", key, path],
        lambda: ["JSON.MSET", key, path, sv, rnd.choice(KEYS), "$", dumps(rval(1))],
    ]
    return rnd.choice(ops)()


def norm(args, v):
    t, x = v
    cmd = args[0].upper()
    if cmd == "JSON.DEBUG":
        return (t, "<mem>") if t == ":" else (t, [e[0] for e in x] if isinstance(x, list) else x)
    if cmd == "JSON.GET" and t == "$" and x is not None:
        np = len([a for a in args[2:] if not a.upper() in ("INDENT", "NEWLINE", "SPACE")])
        if np >= 2 and "INDENT" not in [a.upper() for a in args]:
            try:
                return ("$obj", json.loads(x))
            except Exception:
                return v
    return v


def main():
    rp, dp = int(sys.argv[1]), int(sys.argv[2])
    fails = 0
    total = 0
    crashes = []
    for proto in (2, 3):
        R, D = Raw(rp, proto), Raw(dp, proto)
        for c in (R, D):
            for k in KEYS:
                c.cmd("DEL", k)
        docs = {}
        for i in range(NOPS // 2):
            args = gen_op(docs)
            if "-vv" in sys.argv:
                print("op", args, plain(R.cmd("JSON.GET", args[1])) if len(args) > 1 else "", flush=True)
            if "--debug" in sys.argv and len(args) > 1:
                pre = (R.cmd("JSON.GET", args[1]), D.cmd("JSON.GET", args[1]))
            try:
                r = R.cmd(*args)
            except (EOFError, ConnectionError, OSError):
                # redis:8 itself crashed on this command (RedisJSON bugs seen
                # in 8.10.2): note it, restart the oracle, start over clean
                print("REDIS CRASH on", [a[:120] for a in args], flush=True)
                crashes.append(args)
                import subprocess
                import time as _t
                subprocess.run(["docker", "start", "vt-redis8"], capture_output=True)
                for _ in range(300):
                    try:
                        R = Raw(rp, proto)
                        if R.cmd("PING")[0] == "+" or R.cmd("PING")[1] == "PONG":
                            break
                    except (OSError, EOFError):
                        pass
                    _t.sleep(0.1)
                D.cmd(*args)
                for kk in KEYS:
                    R.cmd("DEL", kk)
                    D.cmd("DEL", kk)
                docs = {}
                continue
            d = D.cmd(*args)
            total += 1
            if norm(args, r) != norm(args, d):
                fails += 1
                shown = [a if len(a) < 200 else a[:200] + "..." for a in args]
                print("DIFF RESP%d %r" % (proto, shown))
                print("   redis :", repr(plain(r))[:600])
                print("   dreads:", repr(plain(d))[:600])
                if "--debug" in sys.argv and len(args) > 1:
                    print("   pre redis :", repr(plain(pre[0]))[:600])
                    print("   pre dreads:", repr(plain(pre[1]))[:600])
                # resync: copy redis's document
                k = args[1] if len(args) > 1 else None
                for kk in KEYS:
                    g = R.cmd("JSON.GET", kk)
                    if g[0] == "$" and g[1] is not None:
                        D.cmd("JSON.SET", kk, "$", g[1])
                    else:
                        D.cmd("DEL", kk)
            else:
                if VERBOSE:
                    print("ok", args)
                if "--debug" in sys.argv and len(args) > 1:
                    # the documents the op touched must still be equal
                    for kk in set(a for a in args if a in KEYS):
                        ra, da = R.cmd("JSON.GET", kk), D.cmd("JSON.GET", kk)
                        if ra != da:
                            fails += 1
                            print("SILENT %r" % ([a[:200] for a in args],))
                            print("   pre redis :", repr(plain(pre[0]))[:500])
                            print("   post redis:", repr(plain(ra))[:500])
                            print("   post dread:", repr(plain(da))[:500])
                            if ra[0] == "$" and ra[1] is not None:
                                D.cmd("JSON.SET", kk, "$", ra[1])
                            else:
                                D.cmd("DEL", kk)
            # track documents (from redis)
            for kk in KEYS:
                g = R.cmd("JSON.GET", kk)
                docs[kk] = json.loads(g[1]) if g[0] == "$" and g[1] is not None else None
        # final state equality
        for kk in KEYS:
            r, d = R.cmd("JSON.GET", kk), D.cmd("JSON.GET", kk)
            total += 1
            if r != d:
                fails += 1
                print("DIFF final", kk, plain(r), plain(d))
    if crashes:
        print("redis:8 crashed on %d commands (skipped)" % len(crashes))
    print("json_diff: %d checks, %d diffs" % (total, fails))
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
