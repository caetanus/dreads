/// Raft nodes that divide the keys differently hold the same. [MODES,...]
///
/// Where one node has shards and another does not, the latter takes a DEL, an UNLINK or an MSET of keys of any slot.
/// The log has it as it came, alone or in a transaction, and every node does all of it, whoever leads.
module checks.raft_mixed;

import lib;
import threads : hasThreads;
import std.range : enumerate, take;

private void one(Env e, string modes, ushort port, Report rep)
{
    auto r = new Raft(e, "rmix" ~ modes.replace("/", "-"), port, modes);
    scope (exit) r.stopAll();
    bool[int] led;
    int skip = -1;
    foreach (round; 0 .. 6)
    {
        immutable lead = r.leader(skip);
        led[lead] = true;
        auto c = r.client(lead);
        immutable whole = c("MSET", "probe1", 1, "probe2", 2) == "OK"; // (a node with shards refuses it)
        string k(string p, int i) { return format("%s%d:%d", p, round, i); }

        c.many(iota(40).map!(i => q("SET", k("k", i), i)).array);
        if (whole)
        {
            c(q("MSET") ~ iota(40).map!(i => [k("m", i), "v" ~ i.to!string]).join);
            rep.want("DEL", c(q("DEL") ~ iota(10).map!(i => k("k", i)).array ~ k("none", 0)).num, 10);
            rep.want("UNLINK", c(q("UNLINK") ~ iota(10, 20).map!(i => k("k", i)).array).num, 10);
            rep.want("in a transaction", c.atomic(q("MSET", k("t", 1), 1, k("t", 2), 2, k("t", 3), 3), q("INCR", k("t", 1)),
                    q("DEL", k("t", 2), k("k", 20), k("k", 21)), q("SELECT", 3), q("MSET", k("u", 1), 1, k("u", 2), 2)).toString, "[OK, :2, :3, OK, OK]");
        }
        r.level;
        string[] look(ushort p)
        {
            auto n = new Client(p);
            string[] all;
            foreach (db; [0, 3])
            {
                n("SELECT", db);
                auto ks = n("KEYS", "*").a.map!(x => x.s).array.sort.array;
                all ~= ks.length ? n.many(ks.map!(x => q("GET", x)).array).enumerate.map!(x => format("%d %s=%s", db, ks[x.index], x.value)).array : null;
            }
            return all;
        }

        auto want = look(r.nodes[lead].port);
        foreach (i, n; r.nodes)
        {
            auto got = look(n.port);
            if (got != want)
                rep.fail(format("%s, round %d, led by node %d: node %d has %d keys instead of %d; only there %s, only here %s", modes, round, lead, i, got.length,
                        want.length, want.filter!(x => !got.canFind(x)).take(4), got.filter!(x => !want.canFind(x)).take(4)));
        }
        if (!rep.ok)
            return;
        // the next leads
        r.nodes[lead].stop();
        skip = r.leader(lead);
        r.nodes[lead].start().up;
        skip = -1;
    }
    note(format("%s: led by nodes %s", modes, led.keys.sort));
}

int run(Env e)
{
    bool ok = true;
    foreach (i, modes; e.args.length ? e.args[0].split(",") : ["1/4/3"] ~ (e.bin.hasThreads ? ["T4/4/T2"] : null))
    {
        auto rep = new Report;
        try
            one(e, modes, cast(ushort)(e.port + 10 * i), rep);
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(modes) == 0;
    }
    return !ok;
}
