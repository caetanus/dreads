/// The append only file is rewritten by itself once it has grown enough. [SHARDS,...]
///
/// The same keys written again and again do not fill the disk, everything is there after a kill -9; a log
/// that had grown before the server started is seen too; with a percentage of 0 nothing is done.
module checks.aof_auto;

import lib, raw, state;
import std.algorithm : canFind;
import std.file : dirEntries, SpanMode;
import std.path : baseName, buildPath;

private enum KEYS = 500, ROUNDS = 40; // 1 KB each: 0.5 MB of data, 20 MB of log

private double logMB(Server s)
{
    return s.dir.dirEntries(SpanMode.shallow).filter!(f => f.name.baseName.startsWith("dreads.aof")).map!(f => f.size).sum / 1e6;
}

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, e.dir.buildPath("aof-auto-" ~ mode), port);
    s.opts = spread(mode) ~ ["--appendonly", "yes", "--auto-aof-rewrite-min-size", "2mb"];
    scope (exit) s.stop;
    s.start(true).up;
    auto c = new Client(port, 20.seconds);
    int n;
    void fill()
    {
        foreach (_; 0 .. ROUNDS)
        {
            n++;
            c.many(iota(KEYS).map!(i => q("SET", format("k%d", i), format("%d %s", n, "x".replicate(1000)))).array
                ~ q("INCR", "rounds"));
        }
    }
    void allThere(string when)
    {
        rep.want(when ~ ": the counter", c("GET", "rounds").toString, n.to!string);
        auto bad = c.many(iota(KEYS).map!(i => q("GET", format("k%d", i))).array).count!(r => !r.s.startsWith(format("%d x", n)));
        rep.want(when ~ ": keys that are not right", bad, 0);
    }
    bool small() { return eventually(() => s.logMB < 6 && c.info("persistence", "aof_rewrite_in_progress") == "0", 15.seconds); }

    fill();
    rep.want("written again and again: it becomes small", small(), true);
    rep.want("aof_current_size", c.info("persistence", "aof_current_size").to!double / 1e6 < 6, true);
    rep.want("the last one was right", c.info("persistence", "aof_last_bgrewrite_status"), "ok");
    allThere("after it");

    c("CONFIG", "SET", "auto-aof-rewrite-percentage", 0);
    rep.want("CONFIG GET", c("CONFIG", "GET", "auto-aof-rewrite-*").toString,
            "[auto-aof-rewrite-percentage, 0, auto-aof-rewrite-min-size, 2097152]");
    fill();
    sleep(2500.msecs);
    rep.want("turned off: it stays big", s.logMB > 15, true);
    s.stop;
    s.start(false).up; // (with 100 again)
    c = new Client(port, 20.seconds);
    rep.want("one that was already big: it becomes small", small(), true);
    allThere("after a restart");
    c("SET", "last", 1);
    s.stop;
    s.start(false).up;
    c = new Client(port, 20.seconds);
    rep.want("what was written last", c("GET", "last").toString, "1");
    allThere("after another");
}

int run(Env e) { return eachMode(e, ["1", "4"], 1, &one); }
