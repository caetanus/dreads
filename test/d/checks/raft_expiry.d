/// Keys that run out while clients write: no write lost, no client stuck. [SHARDS,...]
///
/// 3 raft nodes. Every shard proposes the removal of its own keys, at the same time as the
/// clients' writes. Afterwards the three nodes hold the same (a write to a key just as its time
/// ran out is not removed with it), who listens for expired keys has heard, and scripts
/// uploaded through any shard are on all of them.
module checks.raft_expiry;

import threads : hasThreads;
import lib, state;
import std.exception : enforce;
import std.stdio : writefln;

private enum LOAD = 3.0; // seconds
private enum WRITERS = 12;

/// Rounds of keys that soon run out, amid counters: how many were answered.
private void write(ushort port, int i, double end, ref long rounds)
{
    auto c = new Client(port);
    while (clock < end)
    {
        string[][] cmds;
        foreach (j; 0 .. 40)
            cmds ~= q("SET", format("x%d:%d:%d", i, rounds, j), 1, "PX", 1 + j);
        foreach (j; 0 .. 8)
            cmds ~= q("INCR", format("n%d:%d", i, j));
        foreach (j; 0 .. 40)
            cmds ~= q("GET", format("x%d:%d:%d", i, rounds - 1, j));
        auto a = c.many(cmds);
        rounds++;
        if (!a[0 .. 40].all!(x => x == "OK") || !a[40 .. 48].all!(x => x.type == ':' && x.num == rounds))
            throw new Exception(format("client %d, round %d: %s", i, rounds, a[38 .. 48]));
    }
}

/// Set keys again right when they run out, while another client looks at them.
private void renew(ushort port, int i, double end, ref string[] again)
{
    auto c = new Client(port), looks = new Client(port);
    for (int n; clock < end; n++)
    {
        auto ks = iota(16).map!(j => format("r%d:%d:%d", i, n, j)).array;
        c.many(ks.map!(k => q("SET", k, "old", "PX", 5)).array);
        sleep(4500.usecs); // (to be there at that very moment)
        looks.post((ks ~ ks ~ ks ~ ks).map!(k => q("GET", k)).array);
        foreach (j, a; c.many(ks.map!(k => q("SET", k, "new")).array))
            if (a == "OK")
                again ~= ks[j];
        foreach (_; 0 .. 64)
            looks.read();
    }
}

private Duration usecs(long n) { return dur!"usecs"(n); }

private bool one(Env e, string sh, ushort port)
{
    auto rep = new Report;
    long[WRITERS] rounds;
    auto r = new Raft(e, "rexp", port, sh);
    scope (exit) r.stopAll();
    try
    {
        immutable lead = r.leader;
        immutable at = r.nodes[lead].port;
        ask(at, q("CONFIG", "SET", "notify-keyspace-events", "Ex"));
        bool[string] heard;
        auto ear = new Client(at, 60.seconds);
        ear("PSUBSCRIBE", "__keyevent@0__:expired");
        guard(new Report, { // (until the connection is closed)
            for (;;)
                heard[ear.read().a[$ - 1].s] = true;
        });

        immutable end = clock + LOAD;
        string[] again;
        void delegate()[] jobs;
        foreach (i; 0 .. WRITERS)
            (int i) { jobs ~= () => write(at, i, end, rounds[i]); }(i);
        together(rep, jobs ~ [() => renew(at, 0, end, again), () => renew(at, 1, end, again)]);
        auto shas = iota(12).map!(i => ask(at, q("SCRIPT", "LOAD", format("return %d", i)))[0].s).array; // (each on some shard)

        foreach (i, n; r.nodes)
            if (!n.running)
                rep.fail(format("node %d is dead", i));
        if (!rep.ok)
            return rep.end(sh ~ " shard(s)") == 0;
        r.level;
        if (!again.length)
            rep.fail("no key was written again");
        foreach (i, n; r.nodes)
        {
            auto c = r.client(cast(int) i);
            foreach (w; 0 .. WRITERS)
                foreach (j, a; c.many(iota(8).map!(j => q("GET", format("n%d:%d", w, j))).array))
                    if (a != rounds[w].to!string)
                        rep.fail(format("node %d: counter n%d:%d is %s, acknowledged %d", i, w, j, a, rounds[w]));
            immutable lost = c.many(again.map!(k => q("GET", k)).array).count!(a => a != "new");
            if (lost)
                rep.fail(format("node %d: %d of %d keys written again are gone", i, lost, again.length));
            rep.want(format("node %d, scripts", i), c.many(q("SCRIPT", "EXISTS") ~ shas)[0].toString, "[" ~ ":1".repeat(12).join(", ") ~ "]");
        }

        ask(at, q("SET", "last", 1, "PX", 1));
        if (!eventually(() => ask(at, q("GET", "last"))[0].nil, 2.seconds)) // (nothing looks for such keys by itself unless told to)
            rep.fail("a key does not run out");
        if (!eventually(() => ("last" in heard) !is null, 5.seconds) || heard.length < 100)
            rep.fail(format("%d keys heard to run out, the last one %s", heard.length, ("last" in heard) ? "too" : "not"));
        string[] sizes;
        if (!eventually({
                sizes = r.nodes.map!(n => ask(n.port, q("DBSIZE"))[0].toString).array;
                return sizes[0] == sizes[1] && sizes[0] == sizes[2];
            }, 5.seconds, 20.msecs))
            rep.fail(format("the nodes hold %s keys", sizes));

        // a crowd, by a walk through the tables: the leader has to go on leading, and the clients to be served
        foreach (n; 0 .. 60)
            ask(at, iota(1000).map!(j => q("SET", format("crowd%d:%d", n, j), 1, "PX", 300)).array);
        sleep(400.msecs);
        ask(at, q("CONFIG", "SET", "active-expire", "sweep"));
        // (each step waits for a write to be on the disk: what that takes beside us is not the servers' time)
        auto waits = new Waits(e, true);
        scope (exit)
            waits.end();
        immutable t = clock;
        double worst = 0;
        long size()
        {
            immutable b = clock;
            enforce(ask(at, q("SET", "served", 1))[0] == "OK", "a write is refused while the crowd goes");
            immutable took = clock - b;
            if (took > worst)
                worst = max(worst, took - (took > .5 ? 3 * waits.disks(b) : 0)); // (a write, its commit, its answer)
            return ask(at, q("DBSIZE"))[0].num;
        }
        immutable few = WRITERS * 8 + again.length + 1 + 65; // (Raft.level and up: 65)
        if (!eventually(() => size <= few || clock - t - waits.stood(t) > 12, 60.seconds, 5.msecs) || size > few)
        {
            long[string] kinds; // (which are left)
            foreach (k; ask(at, q("KEYS", "*"))[0].a)
                kinds[k.s.until!(c => c >= '0' && c <= '9').to!string]++;
            rep.fail(format("%d keys are left, want at most %d: %s", size, few, kinds));
        }
        if (worst > 1)
            rep.fail(format("a write waited %.1f s", worst));
        if (!eventually(() => r.nodes.all!(n => ask(n.port, q("DBSIZE"))[0].num <= few), 5.seconds))
            rep.fail("the followers keep the crowd");
        writefln("       the crowd is gone in %.1f s, of which the disk stood still for %.1f; a write waited %.0f ms at most",
                clock - t, waits.stood(t), worst * 1000);

        // looked for by itself: also the same keys, set again as soon as they have run out
        ask(at, q("CONFIG", "SET", "active-expire", "yes"));
        immutable before = ask(at, q("DBSIZE"))[0].num;
        foreach (turn; 0 .. 4)
        {
            foreach (a; ask(at, iota(20).map!(j => q("SET", format("twice%d", j), turn, "PX", 50)).array))
                enforce(a == "OK", a.toString);
            long left;
            if (!eventually(() => (left = ask(at, q("DBSIZE"))[0].num - before) <= 0, 3.seconds))
                rep.fail(format("turn %d: %d of 20 keys are still there 3 s after they ran out", turn, left));
        }
    }
    catch (Exception x)
        rep.fail(x.msg);
    return rep.end(format("%s shard(s), %d rounds", sh, rounds[].sum)) == 0;
}

int run(Env e)
{
    bool ok = true;
    foreach (i, s; e.args.length ? e.args[0].split(",") : ["1", "4"] ~ (e.bin.hasThreads ? ["T4"] : null))
        ok &= one(e, s, cast(ushort)(e.port + 10 * i));
    return !ok;
}
