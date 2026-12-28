/// SIGTERM while clients keep every queue full: the server ends, soon, without growing, and what it
/// acknowledged is there when it comes back. [MODE,...]
///
/// MODE: 1, 4 (shards, with an AOF), T4 (--threads, with an AOF), raft1, raft4 (one voter). Each client sends SETs in deep
/// pipelines and counts those answered.
module checks.term_under_load;

import lib, raw;
import core.sys.posix.signal : SIGTERM;

private enum DEPTH = 200, CONNS = 150, TURNS = 6; // (it takes some turns to meet a bad moment)
private enum LOAD = 200.msecs;

/// Seconds the disk takes for a small file: other programs may keep it busy.
private double disk(string dir)
{
    import core.sys.posix.unistd : fsync;
    import std.stdio : File;

    immutable t = clock;
    auto f = File(dir ~ "/probe", "wb");
    f.rawWrite(new ubyte[4096]);
    f.flush();
    fsync(f.fileno);
    return clock - t;
}

/// Key i of client n is "n:i", written in order; `acked` = how many were answered with OK.
private void load(ushort port, int n, ref size_t acked)
{
    enum ok = "+OK\r\n";
    try
    {
        auto c = new Raw(port, 60.seconds);
        scope (exit) c.close();
        ubyte[ok.length * DEPTH] b;
        for (size_t i;; i += DEPTH)
        {
            auto o = appender!string;
            foreach (j; 0 .. DEPTH)
                o ~= enc("SET", format("%d:%d", n, i + j), "v");
            c.send(o[]);
            for (size_t have, seen; have < b.length;)
            {
                immutable k = c.some(b[have .. $]);
                if (k == 0)
                    return;
                have += k;
                for (; seen + ok.length <= have; seen += ok.length)
                {
                    if (cast(char[]) b[seen .. seen + ok.length] != ok)
                        return;
                    acked++;
                }
            }
        }
    }
    catch (Exception) // (it ends)
    {
    }
}

private void one(Env e, string mode, ushort port, Report rep)
{
    immutable raft = mode.startsWith("raft");
    auto s = new Server(e.bin, format("%s/term-%d", e.dir, port), port, [mode.startsWith("T") ? "--threads" : "--shards", mode[$ - 1 .. $]] ~ (raft
            ? ["--raft-node-id", "1", "--raft-peers", format("1@127.0.0.1:%d", port + 100), "--raft-port", (port + 100).to!string]
            : ["--appendonly", "yes"]));
    scope (exit) s.stop();
    void begin(bool wipe)
    {
        s.start(wipe).up;
        if (!eventually(() => ask(port, q("SET", "up", 1))[0] == "OK", 20.seconds))
            throw new Exception("it takes no writes");
    }

    begin(true);
    size_t total;
    double slowest = 0;
    foreach (turn; 0 .. TURNS)
    {
        if (turn)
            ask(port, q("FLUSHALL"));
        auto acked = new size_t[CONNS];
        Task[] ts;
        foreach (n; 0 .. CONNS)
            (int n) { ts ~= guard(rep, () => load(port, n, acked[n])); }(n);
        if (!eventually(() => acked[].any!(x => x > 0)))
            rep.fail("no write was answered");
        sleep(LOAD);
        immutable before = rss(s.id), t = clock;
        long peak = before;
        s.signal(SIGTERM);
        for (; s.running && clock - t < 8; sleep(10.msecs))
            peak = max(peak, rss(s.id));
        double took = clock - t;
        if (s.running && disk(s.dir) > .5) // what it waits for is the disk
        {
            note(mode ~ ": slow disk, waiting on");
            s.ends(60.seconds);
            took = s.running ? clock - t : took;
        }
        slowest = max(slowest, took);
        if (s.running)
        {
            rep.fail(format("still there %.0f s after SIGTERM, with %d MB", took, rss(s.id)));
            s.stop();
        }
        else if (s.code != 0 && s.code != -SIGTERM)
            rep.fail(format("ended with %d", s.code));
        if (peak > before + 1000) // (the key table doubling just then takes 530)
            rep.fail(format("grew from %d to %d MB while ending", before, peak));
        foreach (x; ts)
            x.join();
        total += acked.sum;
        begin(false);
        auto c = new Raw(port);
        size_t lost;
        foreach (n; 0 .. CONNS)
            for (size_t a; a < acked[n]; a += 500)
            {
                auto keys = iota(a, min(a + 500, acked[n]));
                c.send(keys.map!(i => enc("STRLEN", format("%d:%d", n, i))).join);
                lost += c.take(4 * keys.length).count!(x => x == '0'); // (each answers :0 or :1)
            }
        c.close();
        if (lost)
            rep.fail(format("%d of %d acknowledged writes lost", lost, acked.sum));
        if (!rep.ok)
            break;
    }
    note(format("%s: %d writes, ended in %.2f s at most", mode, total, slowest));
}

int run(Env e) { return eachMode(e, ["1", "4", "raft1", "raft4"], 1, &one); }
