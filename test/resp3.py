#!/usr/bin/env python3
"""The type of each reply in RESP3 and RESP2, as Redis 8 and Valkey 9 have it. (redis-py
speaks RESP3 and expects a map from XREAD.)

    python3 test/resp3.py BIN DIR PORT [MODE]     (another MODE: the server already at PORT)
"""
import os, shutil, socket, subprocess, sys, time

BIN, DIR, PORT = sys.argv[1], sys.argv[2], int(sys.argv[3])
MODES = {"1": [], "4": ["--shards", "4"]}
if os.path.exists(BIN) and b"dreads threads policy:" in open(BIN, "rb").read():
    MODES["T4"] = ["--threads", "4"]
SETUP = ["DEL l1 st h z x geo", "RPUSH l1 a", "SADD st a b c", "HSET h f 1", "ZADD z 1.5 a", "XADD x 1-1 a 1", "XADD x 2-1 a 1", "XGROUP CREATE x g 0",
         "GEOADD geo 13.361389 38.115556 P", "SET s ohmy", "SET {s}2 omy"]
# command, how the reply begins in RESP3, and in RESP2 (a tuple: Redis has more fields or digits)
CASES = [
    ("XREAD COUNT 1 STREAMS x 0", "%1|$1|x|*1|*2|$3|1-1", "*1|*2|$1|x|*1|*2|$3|1-1"),
    ("XREAD BLOCK 9 STREAMS x 0", "%1|$1|x|*2|", "*1|*2|$1|x|*2|"),
    ("XREAD STREAMS x $", "_|", "*-1|"),
    ("XREAD BLOCK 5 STREAMS x $", "_|", "*-1|"),
    ("XREADGROUP GROUP g c COUNT 1 STREAMS x >", "%1|$1|x|*1|", "*1|*2|$1|x|*1|"),
    ("XREADGROUP GROUP g c BLOCK 9 STREAMS x >", "%1|$1|x|*1|", "*1|*2|$1|x|*1|"),
    ("XREADGROUP GROUP g c STREAMS x 0", "%1|$1|x|*2|", "*1|*2|$1|x|*2|"),
    ("XINFO STREAM x", ("%10|$6|length", "%16|$6|length"), ("*20|$6|length", "*32|$6|length")), ("XINFO STREAM x FULL", ("%9|$6|length", "%15|$6|length"), ("*18|$6|length", "*30|$6|length")),
    ("XINFO GROUPS x", "*1|%6|$4|name", "*1|*12|$4|name"), ("XINFO CONSUMERS x g", "*1|%4|$4|name", "*1|*8|$4|name"),
    ("SPOP st 1", "~1|$1|", "*1|$1|"), ("SPOP none 2", "~0|", "*0|"), ("SMEMBERS st", "~2|", "*2|"),
    ("HGETALL h", "%1|$1|f|$1|1|", "*2|$1|f|$1|1|"),
    ("ZSCAN z 0", "*2|$1|0|*2|$1|a|$3|1.5|", "*2|$1|0|*2|$1|a|$3|1.5|"), ("ZSCORE z a", ",1.5|", "$3|1.5|"),
    ("LCS s {s}2 IDX", "%2|$7|matches|", "*4|$7|matches|"),
    ("GEOPOS geo P", "*1|*2|,13.36", ("*1|*2|$18|13.36", "*1|*2|$20|13.36")),
    ("GEOSEARCH geo FROMMEMBER P BYRADIUS 9 km WITHCOORD", "*1|*2|$1|P|*2|,13.36", ("*1|*2|$1|P|*2|$18|13.36", "*1|*2|$1|P|*2|$20|13.36")),
    ("BLMOVE none {none}2 LEFT LEFT 0.01", "_|", "*-1|"), ("BRPOPLPUSH none {none}2 0.01", "_|", "*-1|"), ("LMOVE none {none}2 LEFT LEFT", "_|", "$-1|"),
    ("MULTI;BLMOVE none {none}2 LEFT LEFT 1;BLPOP none 1;EXEC", "+OK|+QUEUED|+QUEUED|*2|_|_|", "+OK|+QUEUED|+QUEUED|*2|$-1|*-1|"),
    ("CLIENT GETNAME", "_|", "$-1|"), ("CLIENT LIST", "=", "$"), ("CLIENT INFO", "=", "$"), ("INFO server", "=", "$"),
    ("COMMAND INFO nosuch get", "*2|_|*10|$3|get|:2|~2|+readonly", "*2|$-1|*10|$3|get|:2|*2|+readonly"),
]
NO_SCRIPTS_IN = "T4"
SCRIPTS = [("EVAL redis.setresp(3)return(type(redis.call('XREAD','STREAMS',KEYS[1],'0').map)) 1 x", "$5|table", "$5|table"),
           ("EVAL return(redis.call('XREAD','STREAMS',KEYS[1],'0')[1][1]) 1 x", "$1|x", "$1|x")]


class C:
    def __init__(s, port):
        s.s = socket.create_connection(("127.0.0.1", port), 10)

    def __call__(s, line):  # ends with an ECHO, to know where the reply ends
        b = b"".join(b"*%d\r\n" % len(c) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x.encode()) for x in c) for c in [x.split() for x in line.split(";")] + [["ECHO", "~end~"]])
        s.s.sendall(b)
        r = b""
        while not r.endswith(b"$5\r\n~end~\r\n"):
            d = s.s.recv(65536)
            if not d:
                raise EOFError("connection closed")
            r += d
        return r[:-11].decode(errors="replace").replace("\r\n", "|")


def run(mode, port):
    p, bad = None, []
    if mode in MODES:
        d = "%s/resp3-%s" % (DIR, mode)
        shutil.rmtree(d, ignore_errors=True), os.makedirs(d)
        p = subprocess.Popen([BIN, "--port", str(port), "--dir", d] + MODES[mode], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(200):
        try:
            c = C(port)
            break
        except OSError:
            time.sleep(.05)
    try:
        for proto in (3, 2):
            c("HELLO %d" % proto)
            for x in SETUP:
                for y in ([x] if not x.startswith("DEL") else ["DEL " + k for k in x.split()[1:]]):
                    r = c(y)
                    r.startswith("-") and bad.append("%s: %s" % (y, r))
            for cmd, three, two in CASES + ([] if mode == NO_SCRIPTS_IN else SCRIPTS):
                r, want = c(cmd), three if proto == 3 else two
                r.startswith(want) or bad.append("RESP%d, %s: %.90s, not %s" % (proto, cmd, r, want))
    except (EOFError, OSError) as e:
        bad.append(repr(e))
    finally:
        if p:
            p.kill(), p.wait()
    for b in bad[:12]:
        print("  FAIL %s: %s" % (mode, b))
    print("%s %s" % ("FAIL" if bad else "ok  ", mode))
    return not bad


sys.exit(not all([run(m, PORT + i) for i, m in enumerate(sys.argv[4:] or MODES)]))
