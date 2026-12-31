/// The same check on one server run in each of its ways.
module modes;

import lib;
import std.path : buildPath;

/// The ways: 1 or 4 shards, the same as the only voter of a raft group, 4 threads (where the
/// server has them).
enum string[] PLAIN = ["1", "4"], ALL = PLAIN ~ ["raft", "raft4"];

private string[] options(string mode, ushort port)
{
    auto raft = ["--raft-node-id", "1", "--raft-peers", format("1@127.0.0.1:%d", port + 100), "--raft-port", (port + 100).to!string];
    switch (mode)
    {
    case "1": return [];
    case "4": return ["--shards", "4"];
    case "T4": return ["--threads", "4"];
    case "raft": return raft;
    case "raft4": return ["--shards", "4"] ~ raft;
    case "raftT4": return ["--threads", "4"] ~ raft;
    default: return null;
    }
}

/// `mode` is one of ours, not the name of a server that is already there.
bool ours(string mode) { return mode == "T4" || mode == "raftT4" || ALL.canFind(mode); }

/// The server was built with --threads.
bool threaded(string bin)
{
    import std.mmfile : MmFile;
    import std.string : representation;

    scope f = new MmFile(bin);
    return !(cast(const(ubyte)[]) f[]).find("dreads threads policy:".representation).empty;
}

/// Wait until the server takes writes.
void writable(ushort port)
{
    if (!eventually(() => ask(port, q("SET", "up", 1))[0] == "OK", 20.seconds))
        throw new Exception(format("no server that takes writes on port %d", port));
}

/// Run `job` in each of `modes` (or those in the first argument: "4,raft"), one after the other
/// on ports of their own from the check's on; the exit code. A mode we do not know is a name for
/// the server already at that port: `srv` is null then.
int each(Env e, string name, const string[] modes, void delegate(Report r, string mode, ushort port, Server srv) job, string[] opts...)
{
    bool ok = true;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : modes ~ (e.bin.threaded ? modes.canFind("raft4") ? ["T4", "raftT4"] : ["T4"] : []))
    {
        immutable port = cast(ushort)(e.port + i);
        auto r = new Report;
        auto srv = mode.ours ? new Server(e.bin, e.dir.buildPath(format("%s-%s", name, mode)), port, options(mode, port) ~ opts) : null;
        scope (exit)
            if (srv)
                srv.stop();
        try
        {
            if (srv)
                srv.start(true);
            writable(port);
            job(r, mode, port, srv);
        }
        catch (Exception x)
            r.fail(x.msg);
        // (its connections close a little before it is gone)
        if (srv && (r.ok ? !srv.running : srv.ends(300.msecs)))
            r.fail("the server died");
        ok &= r.end(mode) == 0;
        Client.closeAll();
    }
    return !ok;
}
