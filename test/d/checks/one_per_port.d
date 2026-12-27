/// A second server on a port that one has does not start: it would take half of the connections, and what
/// is written there is lost. With a place for the lock's file, and without (as in our container images).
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
    return rep.end("one server per port");
}
