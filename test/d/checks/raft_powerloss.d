/// The power goes on all raft nodes at once, right after snapshots (their own, and one from the
/// leader): what clients were told is written must be there afterwards. Files come back as of
/// their last sync, with the names as of the directory's last sync ("synced"), or as of now
/// ("live": a file system may well keep a rename and lose the bytes). [SHARDS]
module checks.raft_powerloss;

import lib;
import std.file;
import std.path : baseName, buildPath, dirName;
import std.process : execute;
import std.string : split, splitLines;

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
    immutable so = thisExePath.dirName.buildPath("powerloss.so");
    if (!so.exists)
        throw new Exception("no " ~ so);
    auto r = new Raft(e, "power-" ~ how, port, sh);
    scope (exit) r.stopAll();
    // (again, with the library)
    string disk(Server n) { return n.dir ~ ".disk"; }
    r.stopAll();
    foreach (n; r.nodes)
    {
        if (disk(n).exists)
            disk(n).rmdirRecurse;
        disk(n).mkdirRecurse;
        n.env = ["LD_PRELOAD": so, "POWERLOSS": disk(n)];
    }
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
        string[string] names;
        if (how == "live")
            foreach (f; dirEntries(n.dir, SpanMode.shallow).filter!(f => f.isFile))
                names[f.name.baseName] = identity(f.name);
        else if (disk(n).buildPath("names").exists)
            foreach (l; disk(n).buildPath("names").readText.splitLines)
                names[l.split(" ")[0]] = l.split(" ")[1];
        n.dir.rmdirRecurse;
        n.dir.mkdirRecurse;
        foreach (name, id; names)
            if (disk(n).buildPath(id).exists)
                copy(disk(n).buildPath(id), n.dir.buildPath(name));
            else
                write(n.dir.buildPath(name), "");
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

/// What powerloss.d calls the file.
private string identity(string f)
{
    // (birth time: GNU stat gives it as seconds with a fraction)
    auto s = execute(["stat", "-c", "%i %.9W", f], ["LC_ALL": "C"]).output.split;
    auto t = s[1].split(".");
    return format("%s.%s.%d", s[0], t[0], t[1].to!uint);
}
