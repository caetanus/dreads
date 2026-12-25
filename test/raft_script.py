#!/usr/bin/env python3
"""A script on a raft leader is one entry of the log: whole or not at all, everywhere.

    python3 test/raft_script.py BIN SCRATCH [PORT] [SHARDS,...]

3 nodes. (1) Scripts with random and time-dependent commands, several databases and
shards, errors half way, amid plain writes, transactions, blocked clients, keys that
expire and compactions of the log: all nodes end up with the same keys and expiry times.
(2) A script whose entry is lost (its leader is cut off, another takes over): the client
gets an error and the old leader undoes what it had written, with and without a snapshot.
(3) The leader is killed amid scripts: none is half there.
Uses PORT..PORT+2 and +100 for each shard count, 10 ports apart.
"""
import hashlib, os, signal, sys, threading
exec(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "raft_common.py")).read().split("def state(")[0])
PORT = int(sys.argv[3]) if len(sys.argv) > 3 else 20950

MIX = """
local i, n = ARGV[1], tonumber(ARGV[2])
redis.call('SADD', KEYS[1], i, i..'a', i..'b', i..'c')
local s = redis.call('SPOP', KEYS[1])
redis.call('SET', KEYS[2], s, 'PX', 100000 + n)
redis.call('XADD', KEYS[3], 'MAXLEN', '50', '*', 'f', s)
if redis.call('GET', KEYS[2]) ~= s then return redis.error_reply('DIRTY') end
redis.call('SET', KEYS[4], i, 'PX', 5)
redis.call('APPEND', KEYS[5], s)
redis.call('SELECT', n % 3)
redis.call('INCRBYFLOAT', 'fl'..(n % 7), '0.1')
redis.call('RPUSH', 'li'..(n % 7), s)
redis.call('SELECT', 0)
redis.call('ZADD', KEYS[6], n % 100, s)
redis.call('ZREMRANGEBYRANK', KEYS[6], 0, -20)
if n % 5 == 0 then redis.call('LPUSH', KEYS[2], 'x') end
return redis.call('INCR', KEYS[7])
"""
MIX_SHA = hashlib.sha1(MIX.encode()).hexdigest()
ADD = "for i = 1, #KEYS do redis.call('INCR', KEYS[i]) end return redis.call('GET', KEYS[1])"


def dump(port):
    """Every key of every database: type, value, expiry time."""
    c, out = C(port), {}
    now = int(time.time() * 1000)
    for db in range(3):
        c("SELECT", db)
        ks = sorted(k.decode() for k in c("KEYS", "*"))
        for k, t, e in zip(ks, c.many(*[("TYPE", k) for k in ks]) if ks else [], c.many(*[("PEXPIRETIME", k) for k in ks]) if ks else []):
            read = {b"+string": ("GET", k), b"+set": ("SMEMBERS", k), b"+zset": ("ZRANGE", k, 0, -1, "WITHSCORES"), b"+list": ("LRANGE", k, 0, -1),
                    b"+stream": ("XRANGE", k, "-", "+"), b"+hash": ("HGETALL", k)}.get(t)
            if read is None or 0 < int(e[1:]) < now + 1000:
                continue
            v = c(*read)
            out[db, k] = t, sorted(v) if t == b"+set" else v, e
    return out


def equal(ports, bad, what):
    for _ in range(80):
        got = [dump(p) for p in ports]
        if got[0] == got[1] == got[2]:
            return got[0]
        time.sleep(.1)
    for i in (1, 2):
        d = [k for k in got[0].keys() | got[i].keys() if got[0].get(k) != got[i].get(k)]
        if d:
            bad.append("%s: node %d differs in %d keys, e.g. %r: %r / %r" % (what, i, len(d), d[0], str(got[0].get(d[0]))[:90], str(got[i].get(d[0]))[:90]))
    return got[0]


def run(shards, base):
    ports, bad, errs, count = [base, base + 1, base + 2], [], [], [0] * 6

    def up(i):
        d = os.path.join(BASE, "rscr-%d" % ports[i])
        os.makedirs(d, exist_ok=True)
        peers = ",".join("%d@127.0.0.1:%d" % (j + 1, q + 100) for j, q in enumerate(ports) if j != i)
        return subprocess.Popen([BIN, "--port", str(ports[i]), "--shards", shards, "--dir", d, "--raft-node-id", str(i + 1), "--raft-port",
                                 str(ports[i] + 100), "--raft-peers", peers], stdout=open(d + "/log", "a"), stderr=subprocess.STDOUT)

    def guard(f, *a):
        try:
            f(*a)
        except Exception as e:
            errs.append("%s: %r" % (f.__name__, e))

    for p in ports:
        shutil.rmtree(os.path.join(BASE, "rscr-%d" % p), ignore_errors=True)
    ps = [up(i) for i in range(3)]
    try:
        lead = leader(ports)
        end = time.time() + 6

        def mix(n):
            c, i = C(lead), 0
            while time.time() < end:
                i += 1
                q = i % 9
                ev = ("EVAL", MIX, 7, *["m%s%d" % (x, q) for x in "abcdefg"], "%d.%d" % (n, i), i)
                r = c(*ev) if i % 4 or shards != "1" else (c.many(("MULTI",), ("INCR", "mg%d" % q), ev, ("EXEC",))[3] + [b":0"])[1]
                if r[:1] != b":" and b"WRONGTYPE" not in r:
                    raise ValueError(r)
                count[n] += 1

        def plain(n):
            c, i = C(lead), 0
            while time.time() < end:
                i += 1
                c.many(("MULTI",), ("APPEND", "me%d" % (i % 9), "T"), ("INCR", "mg%d" % (i % 9)), ("SET", "short%d" % (i % 20), i, "PX", 3), ("EXEC",),
                       ("LPUSH", "work", i), ("INCR", "mg%d" % (i % 9)), ("GET", "short%d" % ((i + 7) % 20)), ("GET", "md%d" % (i % 9)))
                count[n] += 1

        def take(n):
            c = C(lead)
            while time.time() < end:
                c("BLPOP", "work", 1)
                count[n] += 1

        def compact():
            while time.time() < end:
                for p in ports:
                    C(p)("RAFT", "COMPACT")
                time.sleep(.15)

        ts = [threading.Thread(target=guard, args=a) for a in ((mix, 0), (mix, 1), (mix, 2), (plain, 3), (plain, 4), (take, 5), (compact,))]
        [t.start() for t in ts], [t.join() for t in ts]
        if errs or min(count) < 20:
            bad.append("mixed load: %r %s" % (count, errs[:2]))
        equal(ports, bad, "mixed load")

        for turn in range(2): # the log compacted long before; then right before
            if bad:
                break
            lead = leader(ports)
            c, ks = C(lead), ["u%d" % i for i in range(8)]
            c.many(*[("SET", k, 10) for k in ks], ("SET", "gone", 1))
            time.sleep(.3)
            if turn:
                c("RAFT", "COMPACT"), c("SET", "after", turn)
            old = ps[ports.index(lead)]
            others = [p for p in ps if p is not old]
            # scripts that queue up share an entry: some of these are lost together
            pairs = [[0, b""] for _ in range(12)]

            def busy(n):
                x = C(lead)
                x.s.settimeout(60)
                while True:
                    r = x("EVAL", ADD, 2, "b%d.%d:x" % (turn, n), "b%d.%d:y" % (turn, n))
                    if not isinstance(r, bytes) or r[:1] == b"-":
                        pairs[n][1] = r
                        return
                    pairs[n][0] += 1

            bs = [threading.Thread(target=guard, args=(busy, n)) for n in range(len(pairs))]
            [t.start() for t in bs], time.sleep(.3)
            [p.send_signal(signal.SIGSTOP) for p in others]
            frozen = time.time()
            said = []

            def cut_off():
                x = C(lead)
                x.s.settimeout(60)
                said.append(x("EVAL", "redis.call('DEL', 'gone') redis.call('SET', 'only here', 1) " + ADD, 8, *ks))

            t = threading.Thread(target=guard, args=(cut_off,))
            t.start(), time.sleep(.5)
            if turn:  # nobody comes for long: the leader itself gives up, and serves reads
                if not t.join(12) and not str(said).startswith("[b'-NOREPLICAS"):
                    bad.append("alone: %r" % said)
                [b.join(max(0, frozen + 9 - time.time())) for b in bs]
                late = sum(b.is_alive() for b in bs)
                if late:  # each in its turn, but not each for as long as the first
                    bad.append("alone: %d scripts not answered after 9 s" % late)
                got = [C(lead)("GET", k) for k in ks + ["gone", "only here"]]
                if got != [b"10"] * 8 + [b"1", None]:
                    bad.append("alone: a script's writes seen: %r" % got)
            old.send_signal(signal.SIGSTOP)
            for p in others:  # what the leader sent them meanwhile is lost
                p.kill(), p.wait()
            ps = [p if p is old else up(i) for i, p in enumerate(ps)]
            new = leader([p for p in ports if p != lead])
            C(new).many(*[("INCRBY", k, 100) for k in ks])
            old.send_signal(signal.SIGCONT)
            t.join(30)
            tables = [p for p in [lead] if not turn and C(p)("SCRIPT", "EXISTS", MIX_SHA) != [b":1"]]
            if tables:
                bad.append("cut off %d: scripts lost on %s" % (turn, tables))
            if t.is_alive() or not said or not str(said[0]).startswith(("b'-NOREPLICAS", 'b"-READONLY')):
                bad.append("cut off %d: the script was answered %r %s" % (turn, said, errs[:1]))
            got = equal(ports, bad, "cut off %d" % turn)
            [b.join(20) for b in bs]
            for n, (acks, last) in enumerate(pairs):
                x, y = [int(got.get((0, "b%d.%d:%s" % (turn, n, c)), (0, 0))[1]) for c in "xy"]
                if x != y or not acks <= x <= acks + 1 or not last:
                    bad.append("cut off %d: a script of a batch: %d answered, then %r; keys %d %d" % (turn, acks, last, x, y))
            vals = [got.get((0, k), (0, 0))[1] for k in ks]
            if vals != [b"110"] * 8 or (0, "only here") in got or (0, "gone") not in got:
                bad.append("cut off %d: not undone: %r" % (turn, vals))
            if C(lead)("SET", "z", 1)[:9] != b"-READONLY" and leader(ports) != lead:
                bad.append("cut off %d: a follower took a write" % turn)

        if not bad:
            lead = leader(ports)
            ks, stop = ["w%d" % i for i in range(10)], [False]

            def adds():
                c = C(lead)
                try:
                    while not stop[0]:
                        c("EVAL", ADD, 10, *ks)
                except (OSError, EOFError):
                    pass

            ts = [threading.Thread(target=adds) for _ in range(4)]
            [t.start() for t in ts], time.sleep(1)
            i = ports.index(lead)
            ps[i].kill(), ps[i].wait()
            stop[0] = True
            [t.join() for t in ts]
            leader([p for p in ports if p != lead])
            ps[i] = up(i)
            leader(ports), time.sleep(.5)
            got = equal(ports, bad, "killed")
            vals = {got.get((0, k), (0, 0))[1] for k in ks}
            if len(vals) != 1 or vals == {0}:
                bad.append("killed: half a script: %r" % vals)
        if [p.poll() for p in ps] != [None] * 3:
            bad.append("a node died")
    except (Exception, SystemExit) as e:
        bad.append(repr(e))
    finally:
        [p.kill() for p in ps], [p.wait() for p in ps]
    for b in bad[:6]:
        print("  FAIL %s shards: %s" % (shards, b[:420]))
    print("%s %s shard(s), %d scripts amid %d other rounds" % ("FAIL" if bad else "ok  ", shards, sum(count[:3]), sum(count[3:])), flush=True)
    return not bad


if __name__ == "__main__":
    counts = sys.argv[4].split(",") if len(sys.argv) > 4 else ["1", "4"]
    if len(counts) == 1:
        sys.exit(not run(counts[0], PORT))
    qs = [subprocess.Popen([sys.executable, __file__, BIN, BASE, str(PORT + 10 * i), s]) for i, s in enumerate(counts)]
    sys.exit(any([q.wait() for q in qs]))
