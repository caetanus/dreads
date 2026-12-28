/// A server whose list of nodes has a mistake does not start, and says where it is. Going on without that
/// entry it would be alone in its raft group, taking writes by itself, or take every slot of a cluster.
/// The same list for all the nodes is right: each leaves itself out.
module checks.wrong_nodes;

import lib;
import std.file : readText;
import std.path : buildPath;

int run(Env e)
{
    auto rep = new Report;
    immutable port = e.port;
    Server with_(string name, ushort at, string[] opts)
    {
        return new Server(e.bin, e.dir.buildPath("wrong-" ~ name), at, opts).start(true);
    }

    foreach (i, bad; [["--raft-node-id", "1", "--raft-peers", "2@127.0.0.1"], ["--raft-node-id", "1", "--raft-peers", "2=127.0.0.1:9"],
            ["--raft-node-id", "1", "--raft-peers", "2@127.0.0.1:9,2@127.0.0.1:8"], ["--raft-node-id", "one"], ["--port", "99999"], ["--shards", "four"], ["--raft-peer", "2@127.0.0.1:9"],
            ["--cluster-enabled", "yes", "--cluster-nodes", format("0-16383@127.0.0.1:%d,bad", port)],
            ["--cluster-enabled", "yes", "--cluster-nodes", format("0-9@127.0.0.1:%d,9-16383@127.0.0.1:9", port)],
            ["--cluster-enabled", "yes", "--cluster-nodes", "0-16383@127.0.0.1:9"],
            ["--cluster-enabled", "yes", "--cluster-nodes", format("0-9@192.0.2.1:%d,10-16383@192.0.2.2:%1$d", port)]])
    {
        auto s = with_("start", port, bad ~ (bad[0] == "--raft-node-id" ? ["--raft-port", (port + 5).to!string] : []));
        scope (exit) s.stop;
        rep.want(bad.join(" ") ~ ": it ends", s.ends(3.seconds), true);
        rep.want(bad.join(" ") ~ ": and says why", s.dir.buildPath("log").readText.canFind(bad[$ - 2][2 .. $]), true);
    }

    immutable both = format("1@127.0.0.1:%d,2@127.0.0.1:%d", port + 6, port + 7);
    string[] raft(int id) { return ["--raft-node-id", id.to!string, "--raft-peers", both, "--raft-port", (port + 5 + id).to!string]; }
    auto one = with_("one", port, raft(1)).up;
    scope (exit) one.stop;
    auto c = new Client(port, 5.seconds);
    c.post(q("SET", "k", "v"));
    rep.want("one of two nodes takes no write", eventually(() => ask(port, q("SET", "k", "v"))[0] == "OK", 3.seconds), false);
    auto two = with_("two", cast(ushort)(port + 1), raft(2));
    scope (exit) two.stop;
    rep.want("both do", eventually(() => ask(port, q("SET", "k", "v"))[0] == "OK"
            || ask(cast(ushort)(port + 1), q("SET", "k", "v"))[0] == "OK", 10.seconds), true);

    // Every machine with the same port, as is usual: the one here is the one with an address of ours.
    auto s = with_("same", cast(ushort)(port + 2), ["--cluster-enabled", "yes", "--cluster-nodes",
            format("0-5000@192.0.2.1:%d,5001-10000@127.0.0.1:%1$d,10001-16383@192.0.2.2:%1$d", port + 2)]).up;
    scope (exit) s.stop;
    rep.want("the node of slots 5001 to 10000 is the one here", ask(s.port, q("SET", "c", "v"))[0], "OK"); // slot 7365
    return rep.end("wrong lists of nodes");
}
