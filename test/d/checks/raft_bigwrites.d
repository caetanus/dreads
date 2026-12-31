/// Raft with big writes: many at once replicate, and one that no frame can carry is refused with
/// an error; the leader stays and the next write goes on. [SHARDS,...]
module checks.raft_bigwrites;

import threads : hasThreads;
import lib;
import std.file : exists, rmdirRecurse;

private enum MB = 1 << 20;

private bool one(Env e, string sh, ushort port)
{
    auto rep = new Report;
    Raft.usual = true;
    auto r = new Raft(e, "rbig", port, sh);
    scope (exit)
    {
        r.stopAll();
        foreach (n; r.nodes) // (some GB)
            if (n.dir.exists)
                n.dir.rmdirRecurse;
    }
    try
    {
        immutable lead = r.leader;
        immutable at = r.nodes[lead].port;
        auto c = new Client(at, 20.seconds);
        void refused(string what, R a)
        {
            if (!a.err || !a.s.canFind("too large"))
                rep.fail(format("%s: %.80s", what, a.toString));
        }

        immutable x = "x".replicate(70 * MB);
        void delegate()[] jobs;
        foreach (i; 0 .. 6)
            (int i) {
                jobs ~= () => rep.want("one of 6 x 20 MB at once", (new Client(at, 20.seconds))("SET", format("m%d", i), x[0 .. 20 * MB]).toString, "OK");
            }(i);
        together(rep, jobs);
        rep.want("63 MB", c("SET", "big", x[0 .. 63 * MB]).toString, "OK");
        refused("70 MB", c("SET", "big", x));
        refused("50 MB in a script", c("EVAL", "return redis.call('SET',KEYS[1],string.rep('y',50*1024*1024))", 1, "scr"));
        refused("70 MB in a transaction", c.atomic(q("SET", "{t}0", x[0 .. 35 * MB]), q("SET", "{t}1", x[0 .. 35 * MB])));
        rep.want("the next write", c("SET", "small", 1).toString, "OK");
        rep.want("the leader", c("RAFT", "STATUS").a[1].s, "leader");
        r.level;
        auto lens = (iota(6).map!(i => format("m%d", i)).array ~ ["big", "small", "scr", "{t}0"]).map!(k => q("STRLEN", k)).array;
        foreach (i, n; r.nodes)
            rep.want(format("lengths on node %d", i), ask(n.port, lens).map!(a => a.num).array, [20L * MB].replicate(6) ~ [63L * MB, 1, 0, 0]);
    }
    catch (Exception x)
        rep.fail(x.msg);
    return rep.end(sh ~ " shard(s), big writes") == 0;
}

int run(Env e)
{
    // Some GB: in memory. A disk that has had enough stops for 20 s, which is what would be tested.
    if ("/dev/shm".exists)
        e.dir = format("/dev/shm/dreads-bigwrites-%d", e.port);
    scope (exit)
        if (e.dir.startsWith("/dev/shm/") && e.dir.exists)
            e.dir.rmdirRecurse;
    bool ok = true;
    foreach (i, s; e.args.length ? e.args[0].split(",") : ["1", "4"] ~ (e.bin.hasThreads ? ["T4"] : null))
        ok &= one(e, s, cast(ushort)(e.port + 10 * i));
    return !ok;
}
