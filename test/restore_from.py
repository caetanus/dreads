#!/usr/bin/env python3
"""What comes from other servers is taken: DUMP and FUNCTION DUMP of Redis 8.10 and Valkey 9.2.

    python3 test/restore_from.py BIN DIR PORT

With 1 and 4 shards (and 4 threads, without the functions): payloads made by those servers,
short, compressed, of every type; FUNCTION RESTORE with its three policies, which does all or
nothing; a library that does not load leaves the one it was to replace; damaged payloads are
refused; restored functions survive a kill -9. +@read does not allow the _RO scripts.
"""
import os, random, shutil, socket, subprocess, sys, time

BIN, DIR, PORT = sys.argv[1], sys.argv[2], int(sys.argv[3])
MODES = {"1": [], "4": ["--shards", "4"]}
if b"dreads threads policy:" in open(BIN, "rb").read():
    MODES["T4"] = ["--threads", "4"]
PAYLOADS = [
    ("redis8", "run", "00c30c412c016161e0ff00e017000161610f00509fa76efcea1aeb"),
    ("redis8", "text", "00c338421c1f74686520717569636b2062726f776e20666f78206a756d7073206f7665722074201e086c617a7920646f673b600de0ff2ce1d80d013b200f004a5b37c51a72820f"),
    ("redis8", "h", "10c3412b42e114e10200003c00866669656c6430078d76616c756520800501300e80160031e005160031a0160032e005160032a0160033e005160033a0160034e005160034a0160035e005160035a0160036e005160036a0160037e005160037a0160038e005160038a0160039e0051602390e8760e5033130088e80e080050231300fa0180031e006180031c0180032e006180032c0180033e006180033c0180034e006180034c0180035e006180035c0180036e006180036c0180037e006180037c0180038e006180038c0180039e006180039a0180032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90332390fff0f004472027f10071ea2"),
    ("redis8", "l", "120102c340ad42370b370200001e00906974656d20e00104013011e007110031e008110032e008110033e008110034e008110035e008110036e008110037e008110038e0081102391191e001ae600902313012e008120031e009120032e009120033e009120034e009120035e009120036e009120037e009120038e009120039e008120032e009bd0032e009bd0032e009bd0032e009bd0032e009bd0032e009bd0032e009bd0032e009bd0032e009bd03323912ff0f0042caf13310e90efe"),
    ("redis8", "s", "14c3407a41650d6501000014008f6d656d6265722da006013010e006100031e007100032e007100033e007100034e007100035e007100036e007100037e007100038e0071002391090a0a2a00602313011e007110031e008110032e008110033e008110034e008110035e008110036e008110037e008110038e00811023911ff0f00b79416b35d7f52bb"),
    ("redis8", "z", "11c340c24183078301000028008b6de0000006300c83302e3504e0021103310c8331e0051103320c8332e0051103330c8333e0051103340c8334e0051103350c8335e0051103360c8336e0051103370c8337e0051103380c8338e0051103390c83392011008ce000b2056d31300d843120b50005e003130031201320b7e004130032201320b9e004130033201320bbe004130034201320bde004130035201320bfe004130036201320c1e004130037201320c3e004130038201320c5e004130039201320c70105ff0f003b431c783f316b1f"),
    ("redis8", "i", "0b1404000000030000000100000002000000e09304000f006fab5644e6c097c1"),
    ("redis8", "x", "1b011000000000000000010000000000000001c340bd428c158c0200009b001e0100010101856669656c6406000102200e0800018b76616c7565206005010c0420140001e00b14402be008290003e00b290004e00b140005e00b140006e00b140007e00b140008e00b140009e00b14000ae00b14000be00b14000ce00b14000de00b14000ee00b14000fe00b140010e00b140011e00b140012e00b140013e00b140014e00b140015e00b140016e00b140017e00b140018e00b140019e00b14001ae00b14001be00b14001ce00b14001de0091400ff1e1e01010100001e010167060181ffffffffffffffff0200000000000000050000000000000001ecbf14ada20100000100000000000000060000000000000001ecbf14ada201000001010163ecbf14ada2010000ecbf14ada201000002000000000000000500000000000000010000000000000006000000000000000100406440640000000f00c4f6c20d2310be3a"),
    ("redis8", "functions", "f5404923216c7561206e616d653d6c6962620a72656469732e72656769737465725f66756e6374696f6e28276662272c2066756e6374696f6e286b2c61292072657475726e203220656e6429f5c3405c40a81f23216c7561206e616d653d6c6962610a2d2d20736f6d6520776f726473206865017265e044121d72656469732e72656769737465725f66756e6374696f6e28276661272c20e0000e116b2c61292072657475726e203120656e64290f00f03783ac38573e74"),
    ("valkey", "run", "00c30c412c016161e0ff00e017000161615100edeeb680318b696e"),
    ("valkey", "text", "00c338421c1f74686520717569636b2062726f776e20666f78206a756d7073206f7665722074201e086c617a7920646f673b600de0ff2ce1d80d013b205100f72a262bd713f18a"),
    ("valkey", "h", "10c3412b42e114e10200003c00866669656c6430078d76616c756520800501300e80160031e005160031a0160032e005160032a0160033e005160033a0160034e005160034a0160035e005160035a0160036e005160036a0160037e005160037a0160038e005160038a0160039e0051602390e8760e5033130088e80e080050231300fa0180031e006180031c0180032e006180032c0180033e006180033c0180034e006180034c0180035e006180035c0180036e006180036c0180037e006180037c0180038e006180038c0180039e006180039a0180032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90032c0f90032e006f90332390fff5100f9031391dd666d27"),
    ("valkey", "l", "120102c340ad42370b370200001e00906974656d20e00104013011e007110031e008110032e008110033e008110034e008110035e008110036e008110037e008110038e0081102391191e001ae600902313012e008120031e009120032e009120033e009120034e009120035e009120036e009120037e009120038e009120039e008120032e009bd0032e009bd0032e009bd0032e009bd0032e009bd0032e009bd0032e009bd0032e009bd0032e009bd03323912ff5100ffbbe0dddd887d7b"),
    ("valkey", "s", "14c3407a41650d6501000014008f6d656d6265722da006013010e006100031e007100032e007100033e007100034e007100035e007100036e007100037e007100038e0071002391090a0a2a00602313011e007110031e008110032e008110033e008110034e008110035e008110036e008110037e008110038e00811023911ff51000ae5075d901e213e"),
    ("valkey", "z", "11c340c24183078301000028008b6de0000006300c83302e3504e0021103310c8331e0051103320c8332e0051103330c8333e0051103340c8334e0051103350c8335e0051103360c8336e0051103370c8337e0051103380c8338e0051103390c83392011008ce000b2056d31300d843120b50005e003130031201320b7e004130032201320b9e004130033201320bbe004130034201320bde004130035201320bfe004130036201320c1e004130037201320c3e004130038201320c5e004130039201320c70105ff510086320d96f250189a"),
    ("valkey", "i", "0b1404000000030000000100000002000000e09304005100d2da47aa2ba1e444"),
    ("valkey", "x", "15011000000000000000010000000000000001c340bd428c158c0200009b001e0100010101856669656c6406000102200e0800018b76616c7565206005010c0420140001e00b14402be008290003e00b290004e00b140005e00b140006e00b140007e00b140008e00b140009e00b14000ae00b14000be00b14000ce00b14000de00b14000ee00b14000fe00b140010e00b140011e00b140012e00b140013e00b140014e00b140015e00b140016e00b140017e00b140018e00b140019e00b14001ae00b14001be00b14001ce00b14001de0091400ff1e1e01010100001e010167060181ffffffffffffffff0200000000000000050000000000000001f4bf14ada20100000100000000000000060000000000000001f4bf14ada201000001010163f4bf14ada2010000f4bf14ada20100000200000000000000050000000000000001000000000000000600000000000000015100f24b2c7a0f093159"),
    ("valkey", "functions", "f5c3405c40a81f23216c7561206e616d653d6c6962610a2d2d20736f6d6520776f726473206865017265e044121d72656469732e72656769737465725f66756e6374696f6e28276661272c20e0000e116b2c61292072657475726e203120656e6429f5404923216c7561206e616d653d6c6962620a72656469732e72656769737465725f66756e6374696f6e28276662272c2066756e6374696f6e286b2c61292072657475726e203220656e64295100ad2ccae6e245acee"),
]
WANT = {
    "run": (("GET",), "a" * 300), "text": (("GET",), "the quick brown fox jumps over the lazy dog; " * 12),
    "h": (("HGETALL",), sorted(x for i in range(30) for x in ("field%d" % i, "value value %d" % i))),
    "l": (("LRANGE", 0, -1), sorted("item item item %d" % i for i in range(30))), "s": (("SMEMBERS",), sorted("member-member-%d" % i for i in range(20))),
    "z": (("ZRANGE", 0, -1, "WITHSCORES"), sorted(x for i in range(20) for x in ("mmmmmmmmmm%d" % i, "%.1f" % (i + .5)))), "i": (("SMEMBERS",), ["1", "2", "300000"]),
    "x": (("XRANGE", "-", "+"), sorted(repr(["%d-1" % i, ["field", "value value"]]) for i in range(1, 31))),
}
LIB = "#!lua name=%s\nredis.register_function('%s', function(k,a) return %d end)"


class C:
    def __init__(s, port, user=None):
        for _ in range(200):
            try:
                s.s = socket.create_connection(("127.0.0.1", port), 10)
                break
            except OSError:
                time.sleep(.05)
        s.f = s.s.makefile("rb")

    def read(s, raw=False):
        l = s.f.readline()
        t, b = l[:1], l[1:-2]
        if t == b"$":
            if b == b"-1":
                return None
            d = s.f.read(int(b) + 2)[:-2]
            return d if raw else d.decode(errors="replace")
        if t == b"*":
            return [s.read() for _ in range(int(b))]
        if not l:
            raise EOFError("closed")
        return int(b) if t == b":" else l[:-2].decode()

    def __call__(s, *a, raw=False):
        a = [x if isinstance(x, bytes) else str(x).encode() for x in a]
        s.s.sendall(b"*%d\r\n" % len(a) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in a))
        return s.read(raw)


# streams of before Redis 7 (6 added, the 3rd deleted, groups at 0, g1 read 4, 2 left) and of 7.0
OLD = ("0f011000000000000000010000000000000000c3404a405716570000002300020104010101846461746105000103010020010381610204200a0001400a0062600a0002400a0063600a4022018164200a4039200a0065600a0005400a0066200a00ff02060002026731050004000000000000000100000000000000003ef783437a01000001000000000000000200000000000000003ef783437a01000001000000000000000400000000000000003ef783437a01000001000000000000000500000000000000003ef783437a0100000101036331313ef783437a01000004000000000000000100000000000000000000000000000002000000000000000000000000000000040000000000000000000000000000000500000000000000000267320000000009003d52ef6867521dfa",
       "130110000000000000000100000000000000011d1d0000000a0001010001010181660200010201000100018176020401ff01010101010000010101670101010100000000000000010000000000000001f55a71c784010000010105416c696365f55a71c78401000001000000000000000100000000000000010b00a7a914a527ff9b9b")


def functions(c, bad, kill):
    def eq(what, got, want):
        ok = got.startswith(want) if isinstance(want, str) and want.startswith("-") and isinstance(got, str) else got == want
        ok or bad.append("%s: %.100r, not %.100r" % (what, got, want))
    fc = lambda f: c("FCALL", f, 0)
    libs = lambda: sorted(l[1] for l in c("FUNCTION", "LIST"))
    for who, kind, hexa in PAYLOADS:
        if kind == "functions":
            eq("from " + who, c("FUNCTION", "RESTORE", bytes.fromhex(hexa), "FLUSH"), "+OK")
            eq("its functions", [libs(), fc("fa"), fc("fb")], [["liba", "libb"], 1, 2])
            eq("again", c("FUNCTION", "RESTORE", bytes.fromhex(hexa)), "-ERR Library lib")
            eq("replace", c("FUNCTION", "RESTORE", bytes.fromhex(hexa), "REPLACE"), "+OK")
    own = c("FUNCTION", "DUMP", raw=True)
    c("FUNCTION", "FLUSH"), c("FUNCTION", "LOAD", LIB % ("other", "fb", 7))
    for policy in ("APPEND", "REPLACE"):
        eq("a function of another library, " + policy, c("FUNCTION", "RESTORE", own, policy), "-ERR Function fb already exists")
        eq("all or nothing", [libs(), fc("fb"), fc("fa")], [["other"], 7, "-ERR Function not found"])
    eq("flush", [c("FUNCTION", "RESTORE", own, "FLUSH"), fc("fb"), libs()], ["+OK", 2, ["liba", "libb"]])
    # fa and fb trade libraries
    c("FUNCTION", "FLUSH"), c("FUNCTION", "LOAD", LIB % ("liba", "fb", 3)), c("FUNCTION", "LOAD", LIB % ("libb", "fa", 4))
    eq("functions that move", [c("FUNCTION", "RESTORE", own, "REPLACE"), fc("fa"), fc("fb")], ["+OK", 1, 2])
    for body in ("syntax error(", "error('boom')", "local x=1", "redis.register_function('fa2',function() return 5 end) redis.register_function('fb',function() return 6 end)"):
        eq("a bad library", c("FUNCTION", "LOAD", "REPLACE", "#!lua name=liba\n" + body), "-ERR ")
        eq("the one it was to replace, after " + body[:12], [fc("fa"), fc("fb"), fc("fa2"), libs()], [1, 2, "-ERR Function not found", ["liba", "libb"]])
    for d, e in ((b"bad", "-ERR DUMP payload"), (own[:-3], "-ERR DUMP payload"), (own[:9] + b"~" + own[10:], "-ERR DUMP payload"), (c("DUMP", "run", raw=True), "-ERR given type is not a function")):
        eq("damaged", c("FUNCTION", "RESTORE", d), e)
    eq("policy", c("FUNCTION", "RESTORE", own, "FOO"), "-ERR Wrong restore policy given")
    eq("kill", c("FUNCTION", "KILL"), "-NOTBUSY")
    eq("list", [c("FUNCTION", "LIST", "LIBRARYNAME", "*b", "WITHCODE")[0][7], c("FUNCTION", "LIST", "LIBRARYNAME"), c("FUNCTION", "LIST", "FOO")],
       [LIB % ("libb", "fb", 2), "-ERR library name argument was not given", "-ERR Unknown argument FOO"])
    c = kill()
    eq("after kill -9", [libs(), fc("fa"), fc("fb")], [["liba", "libb"], 1, 2])
    c("ACL", "SETUSER", "u", "on", ">p", "~*", "+@read", "+auth"), c("AUTH", "u", "p")
    eq("+@read", [c("EVAL_RO", "return 1", 0)[:7], c("FCALL_RO", "fa", 0)[:7], c("GET", "run")], ["-NOPERM"] * 2 + ["a" * 300])


def run(mode, port):
    d, bad = "%s/rfrom-%s" % (DIR, mode), []
    shutil.rmtree(d, ignore_errors=True), os.makedirs(d)

    def boot():
        return subprocess.Popen([BIN, "--port", str(port), "--dir", d, "--appendonly", "yes"] + MODES[mode], stdout=open(d + ".log", "a"), stderr=subprocess.STDOUT)
    p = [boot()]

    def kill():
        nonlocal c
        p[0].kill(), p[0].wait()
        p[0] = boot()
        c = C(port)
        time.sleep(.3)
        return c
    try:
        c = C(port)
        for who, k, hexa in PAYLOADS:
            if k == "functions":
                continue
            pay = bytes.fromhex(hexa)
            r, (cmd, want) = c("RESTORE", k, 0, pay, "REPLACE"), WANT[k]
            got = c(cmd[0], k, *cmd[1:])
            got = sorted(x if isinstance(x, str) else repr(x) for x in got) if isinstance(got, list) else got
            if r != "+OK" or got != want:
                bad.append("%s of %s: %s, %.90r" % (k, who, r, got))
            if k == "x" and c("XINFO", "GROUPS", "x")[0][7] != "6-1":
                bad.append("the group of x, of %s: %r" % (who, c("XINFO", "GROUPS", "x")))
            if k == "x" and [(e[0], e[1], e[3]) for e in c("XPENDING", "x", "g", "-", "+", 9)] != [("5-1", "c", 1), ("6-1", "c", 1)]:
                bad.append("pending in x, of %s: %r" % (who, c("XPENDING", "x", "g", "-", "+", 9)))
            for _ in range(60):  # no checksum (zeros: not checked), so the decoder meets the damage
                q = bytearray(pay[:-8] + bytes(8))
                for _ in range(random.randint(1, 4)):
                    q[random.randrange(1, len(q) - 10)] = random.randrange(256)
                c("RESTORE", "junk", 0, bytes(q), "REPLACE")
        groups = lambda: [(g[1], g[9], g[11]) for g in c("XINFO", "GROUPS", "old")]
        for pay, want in zip(OLD, ([("g1", 1, 1), ("g2", 0, 2)], [("g", 1, 0)])):
            r = c("RESTORE", "old", 0, bytes.fromhex(pay), "REPLACE")
            if r != "+OK" or groups() != want:
                bad.append("an old stream: %s, %r" % (r, groups()))
        if mode != "T4":
            functions(c, bad, kill)
        elif c("PING") != "+PONG":
            bad.append("gone")
    except Exception as e:
        bad.append(repr(e))
    if p[0].poll() is not None:
        bad.append("the server died: %s" % p[0].returncode)
    p[0].kill(), p[0].wait()
    for b in bad[:8]:
        print("  FAIL %s: %s" % (mode, b))
    print("%s %s" % ("FAIL" if bad else "ok  ", mode))
    return not bad


sys.exit(not all([run(m, PORT + i) for i, m in enumerate(MODES)]))
