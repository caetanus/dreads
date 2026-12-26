/// A FLUSHALL in the log takes what was there before it, and nothing else. [FROM-TO,...]
///
/// With several shards each has a log: replaying the FLUSHALL of one must not take what another
/// had already loaded, neither with as many shards as before nor with another number of them.
module checks.aof_flushall_sharded;

import lib, state;

private enum N = 40; // strings, and as many hashes, before and after

private void pair(Env e, string from, string to, Report rep)
{
    auto s = new Server(e.bin, e.dir ~ "/aofflush", e.port, "--appendonly", "yes", "--shards", from);
    scope (exit) s.stop();
    gone(e.port);
    s.start(true).up;
    // each command on a connection of its own, so from any shard
    void does(string[] cmd...)
    {
        auto r = ask(e.port, cmd)[0];
        if (r.err)
            rep.fail(format("%s: %s", cmd[0], r));
    }

    void fill(string prefix)
    {
        foreach (i; 0 .. N)
        {
            does("SET", format("%s%d", prefix, i), format("v%d", i));
            does("HSET", format("%sh%d", prefix, i), "f", "z".replicate(100));
        }
    }

    long count(string prefix)
    {
        return ask(e.port, iota(N).map!(i => [q("EXISTS", format("%s%d", prefix, i)), q("EXISTS", format("%sh%d", prefix, i))]).join).map!(r => r.num).sum;
    }

    fill("pre");
    does("FLUSHALL");
    fill("k");
    auto want = (new Client(e.port)).keyspace(0);
    s.opts[$ - 1] = to;
    s.again;
    rep.want("keys written after the FLUSHALL", count("k"), 2 * N);
    rep.want("keys written before it", count("pre"), 0);
    if (auto d = differs((new Client(e.port)).keyspace(0), want))
        rep.fail(d);
}

int run(Env e)
{
    bool ok = true;
    foreach (p; (e.args.length ? e.args[0] : "1-1,4-4,8-8,4-2,2-4,4-1,1-4,8-3,3-8").split(","))
    {
        auto rep = new Report;
        auto x = p.split("-");
        try
            pair(e, x[0], x[1], rep);
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(format("%s -> %s shards", x[0], x[1])) == 0;
    }
    return !ok;
}
