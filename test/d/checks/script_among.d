/// Scripts that write, among commands that look at the whole server: neither may keep the other waiting for good. [MODE,...]
///
/// With threads a script has the partitions of its keys, and with raft it also needs the event loop of the main
/// thread, where the log is written: a command of that thread that waited for the partitions stopped everything.
module checks.script_among;

import lib, modes, state;

int run(Env e)
{
    return each(e, "script-among", ALL, (Report rep, string mode, ushort port, Server srv) {
        immutable until = clock + 4;
        long wrote, looked;
        Task[] ts;
        foreach (k; 0 .. 6)
            (int k) {
                ts ~= guard(rep, () {
                    auto c = new Client(port, 10.seconds);
                    for (int n; clock < until; n++)
                    {
                        foreach (r; c.many(iota(8).map!(i => q("EVAL",
                                "redis.call('INCR',KEYS[1]) return redis.call('GET',KEYS[1])", 1, format("n%d", (n + i + k) % 40))).array))
                            if (r.err)
                                throw new Exception(r.toString);
                        wrote += 8;
                    }
                });
            }(k);
        foreach (k; 0 .. 12) // (the threads share them out: some are on the main one)
            (int k) {
                ts ~= guard(rep, () {
                    auto c = new Client(port, 10.seconds);
                    while (clock < until)
                    {
                        foreach (i, r; c.many([q("DBSIZE"), q("KEYS", "n*"), q("INFO", "keyspace"), q("SCAN", 0), q("RANDOMKEY"),
                                q("FUNCTION", "STATS"), q("MGET", "{n}1", "{n}2"), q("INCR", "n5")]))
                            if (r.err)
                                throw new Exception(format("%d: %s", i, r));
                        looked++;
                    }
                });
            }(k);
        foreach (t; ts)
            t.join;
        note(format("%d scripts, %d looks", wrote, looked));
        rep.want("both went on", wrote > 50 && looked > 50, true);
        long sum;
        auto c = new Client(port, 10.seconds);
        foreach (i; 0 .. 40)
        {
            auto r = c("GET", format("n%d", i)).toString;
            sum += r == "nil" ? 0 : r.to!long;
        }
        rep.want("each write once", sum, wrote + looked);
    });
}
