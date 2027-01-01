/// A hash with a field that runs out is replaced by another value before it does, with `active-expire yes`: the
/// sweep must leave the new value alone (it took it for the hash, and the server was gone). [MODE,...]
module checks.field_times_over;

import lib, modes;

private immutable OVER = `SET h v|SETEX h 9 v|PSETEX h 9999 v|SET h 7 KEEPTTL|MSET h v|MSET {h}2 1 h v|COPY {h}s h REPLACE
RENAME {h}s h|BITOP NOT h {h}s|SINTERSTORE h {h}t|SUNIONSTORE h {h}t|SDIFFSTORE h {h}t|ZUNIONSTORE h 1 {h}z
ZINTERSTORE h 1 {h}z|ZDIFFSTORE h 1 {h}z|ZRANGESTORE h {h}z 0 -1|SORT {h}l STORE h|GEOSEARCHSTORE h {h}g FROMLONLAT 1 1 BYRADIUS 100 km
GEORADIUS {h}g 1 1 100 km STORE h|DEL h;LPUSH h a|UNLINK h;LPUSH h a|HDEL h f f2;LPUSH h a|HGETDEL h FIELDS 2 f f2;XADD h 1-1 a b
EXPIRE h -1;LPUSH h a|HPEXPIRE h 0 FIELDS 2 f f2;LPUSH h a|MOVE h 3;LPUSH h a|MOVE h 3;SELECT 3;SET h v;SELECT 0
MULTI;SET h v;EXEC|MULTI;DEL h;LPUSH h a;EXEC|COPY h {h}c;SET {h}c v|RENAME h {h}c;SET {h}c v|RENAME h {h}c;SET h v
COPY h h DB 3;SELECT 3;SET h v;SELECT 0|HINCRBY h n 1;SET h v|DEL h;HSET h f v|DEL h;HSET h f v;HPEXPIRE h 900000 FIELDS 1 f
CONFIG SET active-expire no;SET h v;CONFIG SET active-expire yes|DEBUG SET-ACTIVE-EXPIRE 0;DEL h;LPUSH h a;DEBUG SET-ACTIVE-EXPIRE 1`;

int run(Env e)
{
    return each(e, "field-times-over", ALL, (r, mode, port, srv) {
        auto c = new Client(port, 10.seconds);
        r.want("on", c("CONFIG", "SET", "active-expire", "yes").toString, "OK");
        foreach (round; 0 .. 3) // (values of several lengths: what the sweep read depended on it)
        {
            string[string] left;
            auto pad = "x".replicate([1, 20, 300][round]);
            foreach (i, l; OVER.replace("\n", "|").split("|"))
            {
                auto key = format("{%d.%d}", round, i);
                auto words = (string x) => x.split(" ").map!(w => w == "h" ? key : w == "v" ? pad : w.replace("{h}", key)).array;
                foreach (x; ["SET {h}s v", "SADD {h}t a b", "ZADD {h}z 1 a", "RPUSH {h}l 1 2", "GEOADD {h}g 1 1 a",
                        "HSET h f v f2 v", i % 2 ? "HPEXPIRE h 250 FIELDS 2 f f2" : "HPEXPIRE h 250 FIELDS 1 f"])
                    c(words(x));
                foreach (x; l.split(";"))
                {
                    auto a = c(words(x));
                    if (a.err && !x.startsWith("COPY h h DB") && !x.startsWith("MOVE"))
                        r.fail(format("%s: %s", x, a));
                }
                auto t = c("TYPE", key).toString;
                if (t != "hash" && t != "none")
                    left[key] = c("DUMP", key).toString;
            }
            r.want("enough looked at", left.length > 25, true);
            sleep(600.msecs);
            r.want("the server is up", c("PING").toString, "PONG");
            foreach (key, v; left)
                if (c("DUMP", key).toString != v)
                    r.fail("another value than what replaced the hash: " ~ key);
        }
    });
}
