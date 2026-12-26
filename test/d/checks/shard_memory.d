/// Big values crossing shards arrive whole and do not stay behind in memory. [SHARDS,...]
///
/// Reads and writes of 1 MB, 100 KB and 5 KB values through every shard, byte by byte; of the
/// small ones more than a ring between two shards has places. (tN = --threads N)
module checks.shard_memory;

import lib, raw;
import std.random : Random;

private enum LIMIT = 200; // MB above the start
private enum KEEP = 4; // values under way at once
private struct Load
{
    int size, laps;
}

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, format("%s/shmem-%d", e.dir, port), port, spread(mode));
    scope (exit) s.stop();
    s.start(true).up;
    auto c = new Raw(port);
    immutable start = rss(s.id);
    auto rnd = Random(1);
    foreach (l; [Load(1_000_000, 120), Load(100_000, 400), Load(5000, 1000)])
    {
        string[] vals, bulks;
        foreach (i; 0 .. KEEP)
        {
            vals ~= cast(char) i ~ noise(rnd, 1024).repeat(l.size / 1024).join;
            bulks ~= bulk(vals[i]);
        }
        int wrong;
        foreach (lap; 0 .. l.laps)
        {
            auto keys = iota(KEEP).map!(i => format("k%d", (lap + i) % 7)).array;
            foreach (i, k; keys)
                c.send(enc("SET", k, vals[i]));
            c.expect("+OK\r\n".repeat(KEEP).join);
            c.send((keys ~ keys).map!(k => enc("GET", k)).join);
            foreach (b; bulks ~ bulks)
                wrong += c.differs(b).length != 0;
        }
        auto together = iota(KEEP).map!(i => format("{%d}%d", l.size, i)).array;
        foreach (i, k; together)
            c.send(enc("SET", k, vals[i]));
        c.expect("+OK\r\n".repeat(KEEP).join);
        c.send(enc("MGET", together));
        wrong += c.differs(format("*%d\r\n", KEEP) ~ bulks.join).length != 0;
        rep.want(format("wrong values of %d bytes", l.size), wrong, 0);
        immutable up = rss(s.id) - start;
        note(format("%s, %d bytes: memory +%d MB", mode, l.size, up));
        if (up >= LIMIT)
            rep.fail(format("after values of %d bytes %d MB more are in use", l.size, up));
    }
    c.close();
    if (!s.stop(15))
        rep.fail("it does not stop");
    rep.want("exit code", s.code, 0);
}

int run(Env e) { return eachMode(e, ["3", "8"], 1, &one); }
