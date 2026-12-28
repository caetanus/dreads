/// A log that was written key after key as they are in the table is loaded as fast as one in another order: the
/// time of the start does not grow with the square of the keys. Nor does that of a set made from others.
module checks.start_order;

import lib, raw, state;
import core.time : MonoTime;
import std.path : buildPath;

private void one(Env e, string mode, ushort port, Report rep)
{
    enum N = 330_000; // more than half of 524 288: the table is that full when it is written
    auto s = new Server(e.bin, e.dir.buildPath("order-" ~ mode), port);
    s.opts = spread(mode) ~ ["--appendonly", "yes"];
    scope (exit) s.stop;
    s.start(true).up;
    auto c = new Client(port);
    foreach (part; 0 .. N / 1000)
        c.many(iota(1000).map!(i => q("SET", format("key:%d", part * 1000 + i), "v")).array
                ~ q(["SADD", "big"] ~ iota(1000).map!(i => format("m%d", part * 1000 + i)).array));

    long ms(void delegate() f)
    {
        immutable t = MonoTime.currTime;
        f();
        return (MonoTime.currTime - t).total!"msecs";
    }

    immutable stored = ms({ rep.want("SUNIONSTORE", c("SUNIONSTORE", "{big}2", "big").toString, format(":%d", N)); });
    rep.want("a set from another, in time", stored < 600, true); // (1.2 s; now below 0.1)
    c("DEL", "{big}2");
    c("BGREWRITEAOF");
    rep.want("rewritten", eventually(() => c.info("persistence", "aof_rewrite_in_progress") == "0" && c.info("persistence", "aof_last_bgrewrite_status") == "ok", 30.seconds), true);
    c("SET", "last", "1");
    s.stop;
    immutable took = ms({ s.start(false).up; });
    note(format("%s: the set in %d ms, the start in %d ms", mode, stored, took));
    rep.want("the start, in time", took < 1000, true); // (2 s; now 0.1)
    c = new Client(port);
    rep.want("all are there", c("DBSIZE").toString, format(":%d", N + 2));
    rep.want("and in the set", c("SCARD", "big").toString, format(":%d", N));
}

int run(Env e) { return eachMode(e, ["1", "4"], 1, &one); }
