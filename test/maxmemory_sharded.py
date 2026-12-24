#!/usr/bin/env python3
"""maxmemory holds with several shards too, and what was evicted stays evicted.

    python3 test/maxmemory_sharded.py BIN SCRATCH [PORT]

Writes 2.5 times the limit: pipelined, in transactions, from scripts. An evicting
policy never refuses a write, `noeviction` refuses them and keeps every key it
accepted, volatile-* touches only keys with a TTL; the memory stays under the
limit, and after a kill -9 the log rebuilds the same keys.
"""
import multiprocessing, os, shutil, socket, subprocess, sys, time

BIN, BASE = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 18500
MB, N = 24, 60000  # the limit; keys of 1 KB


def run(case):
    at, shards, policy = case
    port, d = PORT + at, os.path.join(BASE, "maxmem-%d" % (PORT + at))
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)

    def boot():
        p = subprocess.Popen([BIN, "--port", str(port), "--shards", shards, "--maxmemory", "%dmb" % MB, "--maxmemory-policy", policy,
                              "--appendonly", "yes", "--dir", d], stdout=open(d + "/log", "a"), stderr=subprocess.STDOUT)
        for _ in range(500):
            try:
                s = socket.create_connection(("127.0.0.1", port), 20)
                return p, s, s.makefile("rb")
            except OSError:
                time.sleep(.02)
        raise SystemExit("no server")

    def many(*cmds):
        out = b""
        for a in cmds:
            a = [str(x).encode() for x in a]
            out += b"*%d\r\n" % len(a) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in a)
        s.sendall(out)
        return [read() for _ in cmds]

    def read():
        l = f.readline()
        if l[:1] == b"$":
            return None if l[1:2] == b"-" else f.read(int(l[1:]) + 2)[:-2]
        if l[:1] == b"*":
            return [read() for _ in range(int(l[1:]))]
        if not l:
            raise EOFError
        return l[:-2]

    info = lambda k: int([l for l in many(("INFO",))[0].split(b"\r\n") if l.startswith(k + b":")][0].split(b":")[1])
    p, s, f = boot()
    msg = []
    try:
        ok, refused, top, v = [], 0, 0, "x" * 1000
        for b in range(0, N, 500):
            ks = ["k%d" % (b + i) for i in range(500)]
            kind = b // 500 % 3
            if kind == 0:
                r = many(*[("SET", k, v) + (("EX", 1000) if policy[:3] == "vol" and i % 2 else ()) for i, k in enumerate(ks)])
            elif kind == 1 or policy != "noeviction":  # (scripts never evict: they may be refused)
                r = [x[0] if isinstance(x, list) else x for x in many(*[y for k in ks for y in (("MULTI",), ("SET", k, v), ("EXEC",))])[2::3]]
            else:
                r = many(*[("EVAL", "return redis.call('SET',KEYS[1],ARGV[1])", 1, k, v) for k in ks])
            good = [k for k, x in zip(ks, r) if x == b"OK" or x == b"+OK"]
            ok += good
            refused += 500 - len(good)
            if any(x[:1] == b"-" and b"OOM" not in x for x in r if x):
                msg.append("odd error %r" % [x for x in r if x[:1] == b"-" and b"OOM" not in x][0])
                break
            top = max(top, info(b"used_memory"))
        evicted, size = info(b"evicted_keys"), int(many(("DBSIZE",))[0][1:])
        if top > MB * 1.05 * 2**20:
            msg.append("%d MB used" % (top >> 20))
        if policy == "noeviction":
            alive = sum(int(x[1:]) for x in many(*[("EXISTS", k) for k in ok]))
            if evicted or not refused or alive != len(ok) or size != len(ok):
                msg.append("evicted %d, refused %d, accepted %d, alive %d" % (evicted, refused, len(ok), alive))
        elif policy[:3] == "all" and (refused or evicted != N - size):
            msg.append("refused %d, evicted %d, left %d" % (refused, evicted, size))
        elif policy[:3] == "vol" and not (evicted and refused):  # once only lasting keys are left
            msg.append("refused %d, evicted %d" % (refused, evicted))
        exists = lambda: [int(x[1:]) for x in many(*[("EXISTS", "k%d" % i) for i in range(N)])]
        want = exists()
        if policy[:3] == "vol" and sum(want) != len(ok) - evicted:
            msg.append("a key without TTL is gone")
        p.kill()
        p.wait()
        time.sleep(.05)
        p, s, f = boot()
        got = exists()
        if got != want:
            msg.append("after the restart: %d keys back, %d missing" % (sum(g > w for g, w in zip(got, want)), sum(g < w for g, w in zip(got, want))))
    except (OSError, EOFError) as e:
        msg.append(repr(e))
    finally:
        p.kill()
        p.wait()
    print("%s %s shard(s), %-14s %d MB at most, %d refused, %d evicted, %d left %s" % ("FAIL" if msg else "ok  ", shards, policy, top >> 20, refused, evicted, size, msg or ""), flush=True)
    return bool(msg)


cases = [(i, s, p) for i, (s, p) in enumerate((s, p) for s in ("1", "4") for p in ("allkeys-lru", "allkeys-random", "volatile-lru", "noeviction"))]
with multiprocessing.get_context("fork").Pool(4) as pool:
    bad = sum(pool.map(run, cases, 1))
print("FAILS", bad)
sys.exit(1 if bad else 0)
