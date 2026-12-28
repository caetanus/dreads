/// The power goes on all raft nodes at once, right after snapshots (their own, and one from the
/// leader): what clients were told is written must be there afterwards. Files come back as of
/// their last sync, with the names as of the directory's last sync ("synced"), or as of now
/// ("live": a file system may well keep a rename and lose the bytes). [SHARDS]
module checks.raft_powerloss;

import lib, power;

int run(Env e)
{
    immutable sh = e.args.length ? e.args[0] : "1";
    auto rep = new Report;
    foreach (k, how; ["live", "synced"])
        once(e, rep, how, cast(ushort)(e.port + 10 * k), sh);
    return rep.end(sh ~ " shard(s)");
}

private void once(Env e, Report rep, string how, ushort port, string sh)
{
    auto r = new Raft(e, "power-" ~ how, port, sh);
    scope (exit) r.stopAll();
    // (again, with the library)
    r.stopAll();
    r.nodes.each!onDisk;
    foreach (n; r.nodes[0 .. 2])
        n.start(true);
    string[string] told;
    void put(string name, int n)
    {
        string[][] cmds;
        foreach (i; 0 .. n)
            cmds ~= q("SET", format("%s%d", name, i), i);
        foreach (i, x; ask(r.nodes[r.leader].port, cmds))
            if (x == "OK")
                told[format("%s%d", name, i)] = i.to!string;
    }
    put("a", 500);
    r.compact(0);
    r.compact(1);
    r.nodes[2].start(true).up; // it gets the snapshot
    r.level;
    put("b", 100);
    r.level;
    foreach (i; 0 .. 3)
        r.compact(i);
    put("c", 50);
    r.stopAll(); // the power goes
    foreach (n; r.nodes)
    {
        cutPower(n, how);
        n.env = null;
        n.start();
    }
    auto keys = told.keys.sort.array;
    rep.want(how ~ ": writes told to be done", keys.length, 650);
    r.level;
    foreach (i; 0 .. 3)
    {
        auto got = r.client(i).many(keys.map!(k => q("GET", k)).array);
        rep.want(format("%s: writes lost on node %d", how, i), iota(keys.length).count!(j => got[j].toString != told[keys[j]]), 0);
    }
}
