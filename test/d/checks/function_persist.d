/// FUNCTION LOAD, DELETE and FLUSH survive a kill with AOF, before and after a rewrite, whichever
/// connection they came through. [SHARDS,...]
module checks.function_persist;

import lib, threads;
import std.file : dirEntries, exists, read, rmdirRecurse, SpanMode;

private string code(string name, int n)
{
    return format("#!lua name=%s\nredis.register_function('f%s', function() return %d end)", name, name, n);
}

/// The functions that answer with a number, and the libraries.
private string state(ushort port)
{
    string r;
    foreach (k; ["a", "b", "c", "w"])
    {
        auto a = ask(port, q("FCALL", "f" ~ k, 0))[0];
        if (a.type == ':')
            r ~= format("f%s=%s ", k, a.s);
    }
    return r ~ format("libraries %s", ask(port, q("FUNCTION", "LIST"))[0].a.map!(l => l.a[1].s).array.sort);
}

/// Wait until all that was answered so far is in the log's files: a mark in each of 64 slot groups
/// goes behind it, so in every shard's own file too (functions are in the first's).
private void logged(Server s)
{
    static int serial;
    auto marks = iota(64).map!(i => format("mark%d.%d.", serial, i)).array;
    serial++;
    ask(s.port, marks.map!(m => q("SET", m, 1)).array);
    if (!eventually({
            const(char)[] all;
            foreach (f; s.dir.dirEntries(SpanMode.depth))
                if (f.isFile && f.name.canFind("aof"))
                    all ~= cast(const(char)[]) f.name.read;
            return marks.all!(m => all.canFind(m));
        }, 10.seconds, 20.msecs))
        throw new Exception("the log is not written");
}

private bool one(Env e, string sh, ushort port)
{
    auto rep = new Report;
    auto s = new Server(e.bin, format("%s/fnaof-%s", e.dir, sh), port, sh.options ~ ["--appendonly", "yes"]);
    scope (exit)
    {
        s.stop();
        if (s.dir.exists)
            s.dir.rmdirRecurse;
    }
    try
    {
        s.start(true).up;
        void again(string when, string want)
        {
            logged(s);
            s.stop();
            s.start().up;
            rep.want(when, state(port), want);
        }

        void put(string[] cmd) // (on a connection of its own: any shard)
        {
            auto a = ask(port, cmd)[0];
            if (a.err)
                rep.fail(format("%s %s: %s", cmd[0], cmd[1], a));
        }

        foreach (i, k; ["a", "b", "c"])
            put(q("FUNCTION", "LOAD", code(k, cast(int) i)));
        put(q("FUNCTION", "LOAD", "REPLACE", code("b", 9)));
        put(q("FUNCTION", "DELETE", "c"));
        void delegate()[] jobs;
        foreach (t; 1 .. 7)
            (int t) {
                jobs ~= {
                    foreach (i; 0 .. 30)
                        put(q("FUNCTION", "LOAD", "REPLACE", code("w", t * 100 + i)));
                };
            }(t);
        together(rep, jobs);
        immutable w = ask(port, q("FCALL", "fw", 0))[0].s;
        immutable want = format(`fa=0 fb=9 fw=%s libraries ["a", "b", "w"]`, w);
        rep.want("before", state(port), want);
        again("killed", want);
        put(q("BGREWRITEAOF"));
        if (!eventually(() => ask(port, q("INFO", "persistence"))[0].s.canFind("aof_rewrite_in_progress:0")))
            rep.fail("the rewrite does not end");
        again("killed after a rewrite", want);
        put(q("FUNCTION", "DELETE", "a"));
        again("deleted after it", format(`fb=9 fw=%s libraries ["b", "w"]`, w));
        put(q("FUNCTION", "FLUSH"));
        again("flushed", `libraries []`);
    }
    catch (Exception x)
        rep.fail(x.msg);
    return rep.end(sh ~ " shard(s), functions in the AOF") == 0;
}

int run(Env e)
{
    bool ok = true;
    foreach (i, s; e.args.length ? e.args[0].split(",") : e.withThreads("1", "4"))
        ok &= one(e, s, cast(ushort)(e.port + i));
    return !ok;
}
