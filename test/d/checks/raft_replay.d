/// A new leader with a long log to apply stays the leader while it applies it. [SHARDS,...]
///
/// 3 nodes and a log of 800000 writes. The leader freezes, the two others are killed and come
/// back: one is elected with the whole log to apply. It must not go silent meanwhile (the other
/// would depose it, and begin again): one leader, that answers, with all of the data.
module checks.raft_replay;

import threads : hasThreads;
import lib;
import core.sys.posix.signal : SIGSTOP;

private enum CLIENTS = 20, ROUNDS = 40, KEYS = 200;

private bool one(Env e, string sh, ushort port)
{
    auto rep = new Report;
    double first = -1;
    auto r = new Raft(e, "rrep", port, sh);
    scope (exit) r.stopAll();
    try
    {
        immutable lead = r.leader;
        void write(int n)
        {
            auto c = new Client(r.nodes[lead].port, 60.seconds);
            foreach (k; 0 .. ROUNDS)
                if (!c.many(iota(1000).map!(i => q("SET", format("k%d:%d", n, i % KEYS), k * 1000 + i)).array).all!(a => a == "OK"))
                    rep.fail("a write was refused");
        }

        void delegate()[] jobs;
        foreach (n; 0 .. CLIENTS)
            (int n) { jobs ~= () => write(n); }(n);
        together(rep, jobs);

        auto others = iota(3).filter!(i => i != lead).array;
        r.nodes[lead].signal(SIGSTOP);
        foreach (i; others)
            r.nodes[i].stop();
        immutable t0 = clock;
        foreach (i; others)
            r.nodes[i].start();
        int[] leaders;
        // each asked by itself: one that is silent must not hide the other
        void watch(int i)
        {
            eventually({
                if (first >= 0)
                    return true;
                auto c = new Client(r.nodes[i].port, 30.seconds);
                scope (exit) c.close();
                while (first < 0)
                {
                    if (c("RAFT", "STATUS").a[1] == "leader")
                    {
                        if (!leaders.canFind(i))
                            leaders ~= i;
                        if (c("SET", "after", 1) == "OK" && first < 0)
                            first = clock - t0;
                    }
                    sleep(10.msecs);
                }
                return true;
            }, 30.seconds);
        }

        together(rep, () => watch(others[0]), () => watch(others[1]));
        if (first < 0)
            rep.fail("no leader answered in 30 s");
        else
        {
            rep.want("leaders one after the other before the first answer", leaders.length, 1);
            auto c = r.client(leaders[$ - 1]);
            size_t wrong;
            foreach (n; 0 .. CLIENTS)
                foreach (i, v; c.many(iota(KEYS).map!(i => q("GET", format("k%d:%d", n, i))).array))
                    wrong += v != format("%d", (ROUNDS - 1) * 1000 + 1000 - KEYS + i);
            rep.want("keys that are not as written", wrong, 0);
        }
    }
    catch (Exception x)
        rep.fail(x.msg);
    return rep.end(format("%s shard(s), first write answered after %.1f s", sh, first)) == 0;
}

int run(Env e)
{
    bool ok = true;
    foreach (i, s; e.args.length ? e.args[0].split(",") : ["1", "4"] ~ (e.bin.hasThreads ? ["T4"] : null))
        ok &= one(e, s, cast(ushort)(e.port + 10 * i));
    return !ok;
}
