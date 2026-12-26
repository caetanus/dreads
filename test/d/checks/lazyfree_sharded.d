/// What UNLINK gives to the background is freed by the shard it belongs to, and all of it. [SHARDS]
///
/// Big lists and big vector sets on keys of every shard, unlinked by 8 clients at once: the server
/// lives on, and the memory in use returns to where it was.
module checks.lazyfree_sharded;

import lib, state;

private enum CLIENTS = 8, ROUNDS = 200, ELEMS = 1000;
/// The tables keep the capacity for the most keys there were at once, a few slots more or less from
/// one burst to the next; a teardown that is lost would be megabytes.
private enum SLACK = 65_536;

private void burst(ushort port, Report rep)
{
    auto vals = "x".replicate(40).repeat(ELEMS).array;
    void work(int t)
    {
        auto c = new Client(port, 20.seconds);
        scope (exit) c.close();
        foreach (i; 0 .. ROUNDS)
        {
            immutable k = format("lz:%d:%d", t, i % 7);
            auto r = c.many(q("RPUSH", k, vals), q("UNLINK", k));
            if (r[0].num != ELEMS || r[1].num != 1)
                throw new Exception(format("RPUSH and UNLINK: %s", r));
        }
        foreach (i; 0 .. ROUNDS / 20) // (more elements than the 512 from which on it goes to the background)
        {
            immutable k = format("lzv:%d:%d", t, i % 3);
            foreach (r; c.many(iota(600).map!(j => q("VADD", k, "VALUES", 4, j % 7 + 1, j % 5, t + 1, i + 1, format("e%d", j))).array ~ q("UNLINK", k)))
                if (r.err)
                    throw new Exception("vector sets: " ~ r.toString);
        }
    }

    void delegate()[] jobs;
    foreach (t; 0 .. CLIENTS)
        (int t) { jobs ~= () => work(t); }(t);
    together(rep, jobs);
}

int run(Env e)
{
    immutable shards = e.args.length ? e.args[0] : "4";
    auto rep = new Report;
    auto s = new Server(e.bin, e.dir ~ "/lazyfree", e.port, "--shards", shards, "--lazyfree-lazy-server-del", "yes");
    scope (exit) s.stop();
    s.start(true).up;
    // INFO tells what the shard that serves it uses: the same connections, so shards, each time
    auto cs = iota(12).map!(_ => new Client(e.port)).array;
    long[] used() { return cs.map!(c => c.info("memory", "used_memory").to!long).array; }

    long[] before, after;
    burst(e.port, rep); // (makes the tables)
    if (rep.ok)
    {
        // until nothing is freed any more: a shard looks every 200 ms
        int still;
        eventually({
            auto now = used();
            still = now == before ? still + 1 : 0;
            before = now;
            return still == 5;
        }, 10.seconds, 100.msecs);
        burst(e.port, rep);
    }
    if (rep.ok && !eventually({ after = used(); return iota(cs.length).all!(i => after[i] - before[i] <= SLACK); }, 5.seconds, 50.msecs))
        rep.fail(format("memory in use, by connection: %s, then %s", before, after));
    if (!s.running)
        rep.fail("the server died");
    return rep.end(shards ~ " shard(s)");
}
