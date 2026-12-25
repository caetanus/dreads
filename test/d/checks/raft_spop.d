/// SPOP takes the same members on every raft node, also on one rebuilt from a snapshot, whose
/// sets hold the same members in another order. [SHARDS]
module checks.raft_spop;

import lib;

int run(Env e)
{
    immutable sh = e.args.length ? e.args[0] : "4";
    auto rep = new Report;
    auto r = new Raft(e, "spop", e.port, sh);
    scope (exit) r.stopAll();
    auto lead = r.leader;
    auto c = r.client(lead);
    foreach (k; 0 .. 20)
        c.many(q("SADD", format("s%d", k), iota(200).map!(i => format("m%d", i)).array),
                q("SADD", format("i%d", k), iota(200).map!(to!string).array),
                q("SREM", format("s%d", k), iota(0, 200, 3).map!(i => format("m%d", i)).array));
    r.level;
    immutable v = lead == 0 ? 1 : 0;
    r.compact(v);
    r.nodes[v].stop();
    r.nodes[v].start().up;
    r.level;
    c = r.client(r.leader);
    foreach (k; 0 .. 20)
        c.many(q("SPOP", format("s%d", k)), q("SPOP", format("i%d", k), 5));
    r.level;
    string[][] sets;
    foreach (i; 0 .. 3)
        sets ~= r.client(i).many(iota(40).map!(k => q("SMEMBERS", (k & 1 ? "s" : "i") ~ (k / 2).to!string)).array)
            .map!(x => x.a.map!(y => y.s).array.sort.join(",")).array;
    foreach (i; 0 .. 3)
    {
        rep.want(format("sets of node %d that differ from the rebuilt node's", i), iota(40).count!(k => sets[i][k] != sets[v][k]), 0);
        foreach (k; 0 .. 40)
            if (sets[i][k].count(',') + 1 != (k & 1 ? 132 : 195))
                rep.fail(format("node %d, set %d has %d members", i, k, sets[i][k].count(',') + 1));
    }
    return rep.end(sh ~ " shard(s)");
}
