/// A deadline that is put off or taken back, and then a restart after the first one is over: what the log gives back
/// must be what was there (up to v0.13.15 the key was gone: the log was read by the clock on the wall). And the
/// other way round: what did run out, and was written again, must not come back. [MODE,...]
module checks.deadline_moved;

import lib, modes;

private immutable MOVED = `SET k v PX 300;PERSIST k|SET k v;PEXPIRE k 300;PERSIST k|SET k v PX 300;PEXPIRE k 999999|SET k v PX 300;GETEX k PERSIST
SET k v PX 300;GETEX k PX 999999|SET k v PX 300;APPEND k w;PERSIST k|INCREX k BYINT 5 PX 300;PERSIST k|SET k 7 PX 300;INCR k;PERSIST k
RPUSH k a b;PEXPIRE k 300;LPUSH k c;PERSIST k|SET k v PX 300;SET k w KEEPTTL;PERSIST k|ZADD k 1 a;PEXPIRE k 300;ZADD k 2 b;PERSIST k
JSON.SET k $ 1;PEXPIRE k 300;PERSIST k|XADD k 1-1 f v;PEXPIRE k 300;PERSIST k|SADD k a;PEXPIRE k 300;SUNIONSTORE k k
SET {k}a v PX 300;RENAME {k}a k;PERSIST k|SET {k}a v PX 300;COPY {k}a k;PERSIST k|SET k v PX 300;SET k w;EXPIRE k 900
HSET k f v;HPEXPIRE k 300 FIELDS 1 f;HPERSIST k FIELDS 1 f|HSET k f v;HPEXPIRE k 300 FIELDS 1 f;HPEXPIRE k 999999 FIELDS 1 f
HSET k f v g w;HPEXPIRE k 300 FIELDS 1 f;HGETEX k PERSIST FIELDS 1 f|HSETEX k PX 300 FIELDS 1 f v;HPERSIST k FIELDS 1 f
HSETEX k PX 300 FIELDS 1 f v;HSETEX k KEEPTTL FIELDS 1 f w;HPERSIST k FIELDS 1 f|VADD k VALUES 2 1 2 a;PEXPIRE k 300;PERSIST k`;
// what has run out (each was given 30 ms) is not there any more for what comes after
private immutable OVER = `SET k v PX 30|APPEND k w
SET k 5 PX 30|INCR k
SET k v PX 30|SET k w NX
SET k v PX 30|SET k w XX
RPUSH k a;PEXPIRE k 30|RPUSH k b
SADD k a;PEXPIRE k 30|SADD k b
ZADD k 5 a;PEXPIRE k 30|ZINCRBY k 1 a
XADD k 1-1 f v;PEXPIRE k 30|XADD k 1-1 f w
HSETEX k PX 30 FIELDS 1 f 5|HINCRBY k f 1
HSETEX k PX 30 FIELDS 2 f 5 g 6|HSETNX k f 7
HSET k f 5 g 6;HPEXPIRE k 30 FIELDS 1 f|HSETNX k f 7
HSET k f 5 g 6;HPEXPIRE k 30 FIELDS 1 f|HGET k f;HSETNX k f 7
HSET k f 5 g 6;HPEXPIRE k 30 FIELDS 2 f g|HSETNX k h 7;SCAN 0
HSET k f 5;HPEXPIRE k 30 FIELDS 1 f|RPUSH k a
SET k v PX 30|RPUSH k a
SET {k}a v PX 30;SET k w|COPY {k}a k
SET k v PX 30|BITFIELD k INCRBY u8 0 1
SET k v PX 30|MULTI;APPEND k w;INCRBY {k}n 1;EXEC`;

int run(Env e)
{
    return each(e, "deadline-moved", ALL, (r, mode, port, srv) {
        auto c = new Client(port, 10.seconds);
        string[string] what;
        size_t n;
        void all(string key, string cmds)
        {
            what[key] = what.get(key, "") ~ cmds ~ "  ";
            foreach (x; cmds.split(";"))
            {
                auto a = c(x.split(" ").map!(w => w == "k" ? key : w.replace("{k}", "{" ~ key ~ "}")).array);
                if (a.err)
                    r.fail(format("%s: %s", x, a));
            }
        }
        foreach (sweep; ["no", "yes"]) // (with `yes` the time runs out without anybody looking)
        {
            r.want("active-expire", c("CONFIG", "SET", "active-expire", sweep).toString, "OK");
            auto lines = OVER.split("\n");
            immutable from = n;
            foreach (l; lines)
                all(format("k%d", n++), l.split("|")[0]);
            sleep(sweep == "yes" ? 450.msecs : 50.msecs);
            foreach (i, l; lines)
                all(format("k%d", from + i), l.split("|")[1]);
            foreach (l; MOVED.replace("\n", "|").split("|"))
                all(format("k%d", n++), l);
        }
        string[string] state()
        {
            auto d = new Client(port, 10.seconds);
            string[string] s;
            foreach (i; 0 .. n)
            {
                auto k = format("k%d", i);
                s[k] = [d("DEBUG", "DIGEST-VALUE", k), d("PEXPIRETIME", k), d("TYPE", k)].map!(x => x.toString).join(" ");
                if (d("TYPE", k).toString == "hash")
                    s[k] ~= d("HPEXPIRETIME", k, "FIELDS", 3, "f", "g", "h").toString;
            }
            return s;
        }
        sleep(400.msecs); // now every first deadline is over
        auto had = state();
        r.want("keys there", had.byValue.count!(s => !s.canFind("none")) >= n - 2, true);
        foreach (how; ["kill -9", "a stop"])
        {
            srv.stop(how == "kill -9" ? 9 : 15);
            srv.start(false).up;
            port.writable;
            auto now = state();
            foreach (i; 0 .. n)
            {
                auto k = format("k%d", i);
                if (now[k] != had[k])
                    r.fail(format("after %s, %s: %s, not %s", how, what[k], now[k], had[k]));
            }
        }

        // thousands that run out while the server is down: gone at once, and the log goes on
        foreach (round; 0 .. 3)
        {
            auto d = new Client(port, 20.seconds);
            d("DEL", "up");
            immutable before = d("DBSIZE").num;
            d.many(iota([6000, 300, 120][round]).map!(i => q("SET", format("gone%d:%d", round, i), "v", "PX", 1500)).array);
            srv.stop(9);
            sleep(1600.msecs);
            srv.start(false).up;
            port.writable;
            auto ts = iota(6).map!((n) => guard(r, {
                auto w = new Client(port, 20.seconds);
                foreach (i; 0 .. 40)
                    w.many(iota(50).map!(k => q("SET", format("big%d:%d", n, k), replicate("x", 100 + i * 500))).array);
            })).array;
            foreach (t; ts)
                t.join;
            auto w = new Client(port, 20.seconds);
            w("DEL", "up");
            if (!mode.startsWith("raft")) // (there they go when somebody looks, or the sweep comes by)
                r.want("keys", w("DBSIZE").num, before + (round == 0 ? 300 : 0));
            r.want("none of them", w("EXISTS", format("gone%d:7", round)).num, 0);
        }
    }, "--appendonly", "yes");
}
