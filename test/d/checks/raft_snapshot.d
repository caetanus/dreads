/// A raft snapshot has the whole keyspace, and gives it back. [SHARDS,...]
///
/// (1) The log is compacted, more is written, all nodes are killed and come back: everything is
/// there (a stored snapshot was never loaded; with several shards it was empty). (2) A node that
/// lost its disk is brought up by the leader's snapshot (it was put where no shard reads).
module checks.raft_snapshot;

import threads : hasThreads;
import lib;
import std.file : rmdirRecurse;
import std.range : enumerate;

private enum BEFORE = 6000, AFTER = 500;

private void put(Raft r, int from, int to)
{
    foreach (a; r.client(r.leader).many(iota(from, to).map!(i => q("SET", format("k%d", i), i)).array))
        if (a != "OK")
            throw new Exception("a write was answered " ~ a.toString);
}

private void look(Raft r, Report rep, string when, int n)
{
    r.level;
    foreach (i, node; r.nodes)
        rep.want(format("%s, node %d: keys as written", when, i),
                ask(node.port, iota(n).map!(k => q("GET", format("k%d", k))).array).enumerate.count!(v => v[1] == v[0].to!string), n);
}

private bool one(Env e, string sh, ushort port)
{
    auto rep = new Report;
    auto r = new Raft(e, "rsnap", port, sh);
    scope (exit) r.stopAll();
    try
    {
        put(r, 0, BEFORE);
        r.level;
        foreach (i; 0 .. 3)
            r.compact(i);
        put(r, BEFORE, BEFORE + AFTER);
        r.level;
        foreach (n; r.nodes)
            n.stop();
        foreach (n; r.nodes)
            n.start();
        look(r, rep, "restart after compaction", BEFORE + AFTER);

        immutable lead = r.leader, lost = (lead + 1) % 3;
        r.nodes[lost].stop();
        r.nodes[lost].dir.rmdirRecurse;
        put(r, BEFORE + AFTER, 2 * BEFORE);
        r.compact(lead);
        r.nodes[lost].start();
        look(r, rep, "node that lost its disk", 2 * BEFORE);
    }
    catch (Exception x)
        rep.fail(x.msg);
    return rep.end(sh ~ " shard(s)") == 0;
}

int run(Env e)
{
    bool ok = true;
    foreach (i, s; e.args.length ? e.args[0].split(",") : ["1", "4"] ~ (e.bin.hasThreads ? ["T4"] : null))
        ok &= one(e, s, cast(ushort)(e.port + 10 * i));
    return !ok;
}
