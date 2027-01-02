/// A second server on a port that one has does not start: it would take half of the connections, and what
/// is written there is lost. With a place for the lock's file, and without (as in our container images).
/// Nor does one start when any other port it was told to open is taken: it says which.
module checks.one_per_port;

import lib;
import std.file : readText;
import std.path : buildPath;

int run(Env e)
{
    auto rep = new Report;
    foreach (i, place; [null, "/nowhere"])
    {
        immutable port = cast(ushort)(e.port + i);
        immutable what = place is null ? "with a file" : "without a file";
        Server one(string name)
        {
            auto s = new Server(e.bin, e.dir.buildPath(format("%s-%d", name, i)), port);
            if (place !is null)
                s.env = ["XDG_RUNTIME_DIR": place];
            s.second = name == "second";
            return s.start(true);
        }

        auto first = one("first").up;
        scope (exit) first.stop;
        auto second = one("second");
        scope (exit) second.stop;
        rep.want(what ~ ": the second ends", second.ends(3.seconds), true);
        rep.want(what ~ ": and says why", second.dir.buildPath("log").readText.canFind("already held"), true);
        foreach (k; 0 .. 40)
            ask(port, q("SET", format("k%d", k), "v"));
        rep.want(what ~ ": all is with the first", ask(port, q("DBSIZE"))[0], ":40");
        first.stop;
        auto next = one("next").up; // (killed, it lets go of the port at once)
        rep.want(what ~ ": and then another can", next.running, true);
        next.stop;
    }
    taken(e, rep);
    return rep.end("one server per port");
}

private void taken(Env e, Report rep)
{
    import std.socket : InternetAddress, TcpSocket;

    immutable port = cast(ushort)(e.port + 10);
    auto other = new TcpSocket; // (who opens it alone; it is not a server of ours)
    scope (exit) other.close;
    other.bind(new InternetAddress("127.0.0.1", port));
    other.listen(1);
    immutable p = port.to!string;
    auto raft = ["--raft-node-id", "1", "--raft-peers", "1@127.0.0.1:" ~ p, "--raft-port", p];
    foreach (opts; [["--mqtt-port", p], ["--amqp-port", p], ["--kafka-port", p], ["--sqs-port", p], ["--management-port", p],
            ["--shard-port-base", p], raft])
        foreach (shards; ["1", "4"])
        {
            if (opts[0] == "--shard-port-base" && shards == "1")
                continue; // (not used)
            immutable what = format("%s taken, %s shards", opts[0], shards);
            auto s = new Server(e.bin, e.dir.buildPath("taken"), cast(ushort)(port - 1), opts ~ ["--shards", shards]).start(true);
            scope (exit) s.stop;
            rep.want(what ~ ": it ends", s.ends(3.seconds), true);
            immutable log = s.dir.buildPath("log").readText;
            if (!log.canFind("cannot listen on") || !log.canFind("port " ~ p))
                rep.fail(what ~ ": it does not say why");
        }
}
