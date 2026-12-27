/// A server for the tests of a program: no TCP port (--port 0), nobody else reaches it, and it ends with
/// the process it is for, however that one ended (--exit-with-stdin yes). [MODE,...]
module checks.ephemeral;

import lib, raw;
import std.exception : enforce;
import std.file : exists, mkdirRecurse, readLink, readText, dirEntries, SpanMode, rmdirRecurse;
import std.path : buildPath;
import std.process : kill, pipe, spawnProcess, tryWait;
import std.range : drop;
import std.stdio : File;

/// The TCP ports on which process `id` listens.
private int listening(int id)
{
    string[] own;
    foreach (f; dirEntries(format("/proc/%d/fd", id), SpanMode.shallow))
        try
            own ~= f.name.readLink;
        catch (Exception) // (closed meanwhile)
        {
        }
    int n;
    foreach (t; ["tcp", "tcp6"])
        foreach (l; format("/proc/%d/net/%s", id, t).readText.splitter("\n").drop(1))
        {
            auto w = l.split;
            n += w.length > 9 && w[3] == "0A" && own.canFind(format("socket:[%s]", w[9]));
        }
    return n;
}

int run(Env e)
{
    int bad;
    foreach (kind; e.args.length ? e.args[0].split(",") : ["1", "4"])
    {
        auto rep = new Report;
        immutable dir = e.dir.buildPath("ephemeral-" ~ kind), at = dir.buildPath("s");
        if (dir.exists)
            dir.rmdirRecurse;
        dir.mkdirRecurse;
        auto life = pipe();
        auto log = File(dir.buildPath("log"), "a");
        auto p = spawnProcess([e.bin, "--port", "0", "--dir", dir, "--unixsocket", at,
                "--exit-with-stdin", "yes"] ~ spread(kind), life.readEnd, log, log);
        bool over() { return p.tryWait.terminated; }
        scope (exit)
            if (!over)
                p.kill(9);
        R[] tell(string[][] c...)
        {
            auto k = new Client(at, 5.seconds);
            scope (exit) k.close;
            return k.many(c);
        }

        enforce(eventually(() => tell(q("PING"))[0] == "PONG"), "it does not answer, see " ~ dir ~ "/log");
        foreach (i; 0 .. 40)
            rep.want(kind ~ ": SET", tell(q("SET", format("k%d", i), "v"))[0], "OK");
        rep.want(kind ~ ": DBSIZE", tell(q("DBSIZE"))[0], ":40");
        rep.want(kind ~ ": TCP ports", listening(p.processID), 0);
        rep.want(kind ~ ": it stays", over, false);
        {
            // (that it has no port is nothing that another cannot have too)
            immutable to = dir.buildPath("other");
            to.mkdirRecurse;
            auto log2 = File(to.buildPath("log"), "a");
            auto other = spawnProcess([e.bin, "--port", "0", "--dir", to, "--unixsocket", to.buildPath("s")],
                    File("/dev/null"), log2, log2);
            scope (exit)
                other.kill(9);
            rep.want(kind ~ ": and another at the same time", eventually(() {
                        auto k = new Client(to.buildPath("s"), 5.seconds);
                        scope (exit) k.close;
                        return k("DBSIZE") == ":0";
                    }, 3.seconds), true);
        }
        life.writeEnd.close;
        rep.want(kind ~ ": it ends with its owner", eventually(() => over, 5.seconds), true);
        bad |= rep.end(kind);
    }
    return bad;
}
