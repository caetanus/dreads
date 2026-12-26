/// kill -9 at any point of a change of the shard count neither loses nor repeats data. [FROM-TO,...]
///
/// strace kills the converting server at its 1st, 2nd, 3rd... fsync, rename and unlink, each time
/// from the same files, until a conversion gets through. After each kill the server is started with
/// the new count, and (from the same wreck) with the old one: both must hold exactly the original
/// data. RPUSH makes a record that is replayed twice show. (sN shards, tN threads)
module checks.aof_relayout_crash;

import lib, state;
import std.file : copy, dirEntries, exists, mkdirRecurse, rmdirRecurse, SpanMode;
import std.path : baseName, buildPath;

private void copyDir(string from, string to)
{
    if (to.exists)
        to.rmdirRecurse;
    to.mkdirRecurse;
    foreach (f; dirEntries(from, SpanMode.shallow))
        copy(f.name, to.buildPath(f.name.baseName));
}

private Server server(Env e, string dir, string mode)
{
    gone(e.port);
    return new Server(e.bin, dir, e.port, "--appendonly", "yes", mode[0] == 't' ? "--threads" : "--shards", mode[1 .. $]);
}

private string[string] state_(ushort port)
{
    auto c = new Client(port);
    scope (exit) c.close();
    auto all = c.keyspace(0, 5);
    foreach (db; [0, 5])
    {
        c("SELECT", db);
        all[format("size of %d", db)] = c("DBSIZE").toString;
    }
    all["ana"] = c("ACL", "LIST").toString.canFind("user ana ").to!string;
    return all;
}

private bool answers(ushort port)
{
    try
        return ask(port, q("PING"))[0] == "PONG";
    catch (Exception)
        return false;
}

/// Start it to be killed at its nth `call`. True if it got through, and answers.
private bool converts(Server s, string call, int nth)
{
    import core.sys.posix.signal : kill, SIGKILL;

    s.under = ["strace", "-f", "-qq", "-o", "/dev/null", "-e", "trace=" ~ call, "-e", format("inject=%s:signal=KILL:when=%d", call, nth)];
    s.start();
    if (!eventually(() => !s.running || answers(s.port), 20.seconds))
        throw new Exception("it neither starts nor dies");
    immutable through = s.running && answers(s.port);
    if (s.running)
        foreach (k; children(s.id)) // (strace ends with it; without strace it would go on)
            kill(k, SIGKILL);
    if (!s.ends(10.seconds))
        throw new Exception("strace does not end");
    return through;
}

private string pair(Env e, string from, string to, Report rep)
{
    immutable top = e.dir.buildPath("relayout-crash"), orig = top.buildPath("orig"), wreck = top.buildPath("wreck"), again = top.buildPath("try");
    auto s = server(e, orig, from);
    scope (exit) s.stop();
    s.start(true).up;
    ask(e.port, iota(40).map!(n => [q("SET", format("k%d", n), format("v%d", n)), q("RPUSH", format("l%d", n), 1, 2)]).join
            ~ q("SELECT", 5) ~ iota(10).map!(n => q("RPUSH", format("l%d", n), 5)).array ~ q("ACL", "SETUSER", "ana", "on", ">pw", "~*", "+get"));
    auto want = state_(e.port);
    rep.want("before: keys, user", [want["size of 0"], want["size of 5"], want["ana"]], [":80", ":10", "true"]);
    s.stop();
    int points, bad;
    foreach (call; ["fsync", "rename", "unlink"])
        for (int nth = 1;; nth++)
        {
            copyDir(orig, wreck);
            immutable through = converts(server(e, wreck, to), call, nth);
            points += !through;
            foreach (mode; [to, from])
            {
                copyDir(wreck, again);
                auto t = server(e, again, mode);
                scope (exit) t.stop();
                string d;
                try
                    d = differs(state_(t.start().up.port), want);
                catch (Exception x)
                    d = x.msg;
                if (d.length && ++bad <= 3)
                    rep.fail(format("killed at %s %d, then started as %s: %s", call, nth, mode, d));
            }
            if (through) // (one more than this conversion makes)
                break;
            if (nth == 200)
                throw new Exception("no end of " ~ call);
        }
    if (bad)
        rep.fail(format("%d bad starts in all", bad));
    if (points < 3)
        rep.fail(format("killed at %d points only", points));
    return format("%d kill points", points);
}

int run(Env e)
{
    bool ok = true;
    foreach (p; (e.args.length ? e.args[0] : "s1-s4,s4-s1,s4-s2,s2-s4").split(","))
    {
        auto rep = new Report;
        auto x = p.split("-");
        string note;
        try
            note = pair(e, x[0], x[1], rep);
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(format("%s -> %s, %s", x[0], x[1], note)) == 0;
    }
    return !ok;
}
