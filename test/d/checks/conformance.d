/// The checks of what our protocols promise, side by side on the same two servers (1 and 4 shards, the
/// second with every protocol), each in a database of its own. ARGS: "redis" for those that compare us
/// with a Redis 8 as well (docker image redis:8), "threads" for one with 4 threads instead of the 4 shards
/// (not the search then), or the names of some.
module checks.conformance;

import lib, refdiff;
import std.file : exists, mkdirRecurse, readText, thisExePath;
import std.process : spawnProcess;
import std.stdio : File, write, writeln;
import vibe.core.core : runTask;
import vibe.core.process : adoptProcessID;

private enum SKINS = ["sqs_conformance", "amqp_conformance", "amqp_ext_probe", "mqtt_conformance", "kafka_golib_conformance",
        "kafka_diff", "kafka_fuzz", "kafka_v2_fuzz", "kafka_flex_fuzz"];
/// They need indexes, which Redis has in database 0 alone, and FLUSHDB in any database drops them all: one
/// after another, and none of the others meanwhile.
private enum SEARCH = ["ft_diff", "ft_agg_diff", "ft_text_diff", "ft_geo_diff", "ft_shape_diff", "ft_hybrid_diff", "ft_hybcur_diff",
        "ft_hl_diff", "ft_phon_diff", "ft_lang_diff", "ft_stem_diff", "ft_explain_diff", "ft_json_diff", "ft_vec_diff"];
private enum OTHERS = ["resp_diff", "glob_diff", "vfilter_diff", "vector_conformance", "json_diff"];

int run(Env e)
{
    immutable redis = e.args.canFind("redis"), threads = e.args.canFind("threads");
    auto named = e.args.filter!(a => a != "redis" && a != "threads").array;
    bool wanted(string n) { return named.length ? named.canFind(n) : redis && !(threads && SEARCH.canFind(n)) || SKINS.canFind(n); }

    Shared.four = e.port;
    Shared.one = cast(ushort)(e.port + 1);
    Shared.skins = cast(ushort)(e.port + 10);
    string[] opts = [threads ? "--threads" : "--shards", "4", "--appendonly", "yes"];
    foreach (p; Shared.PROTOCOLS)
        opts ~= ["--" ~ p ~ "-port", Shared.skin(p).to!string];
    auto servers = [new Server(e.bin, e.dir ~ "/conf-4", Shared.four, opts), new Server(e.bin, e.dir ~ "/conf-1", Shared.one, "--shards", "1")];
    Reference reference;
    if ((SEARCH ~ OTHERS).any!wanted)
        reference = new Reference(cast(ushort)(e.port + 2));
    scope (exit)
    {
        foreach (s; servers)
            s.stop();
        if (reference)
            reference.stop();
    }
    foreach (s; servers)
        s.start(true);
    if (reference)
    {
        reference.start();
        Shared.reference = reference.port;
    }
    foreach (s; servers)
        s.up;

    auto rep = new Report;
    void one(string name, int db)
    {
        immutable dir = e.dir ~ "/conf-" ~ name;
        dir.mkdirRecurse;
        immutable outf = dir ~ "/out";
        // (its own ports, for one that needs a server of its own)
        auto p = adoptProcessID(spawnProcess([thisExePath, name, e.bin, dir, (e.port + 30 + 4 * db).to!string], File("/dev/null"),
                File(outf, "w"), File(outf, "a"), ["DTEST_SHARED": Shared.text(db)]));
        immutable rc = p.wait(100.seconds);
        if (rc.isNull)
            p.forceKill;
        write(readText(outf));
        if (rc.isNull || rc.get != 0)
            rep.fail(name ~ (rc.isNull ? ": not over in time" : ""));
        else if (!readText(outf).canFind("ok   " ~ name))
            rep.fail(name ~ ": it does not say that all is well");
    }

    Task[] tasks;
    void later(void delegate() job)
    {
        tasks ~= runTask(() nothrow {
            try
                job();
            catch (Exception x)
                rep.fail(x.msg);
        });
    }

    void each(string n, int db) { later(() => one(n, db)); }
    foreach (n; SKINS.filter!wanted)
        each(n, 0); // (each protocol has a database of its own by itself)
    later({
        foreach (n; SEARCH.filter!wanted)
            one(n, 0);
    });
    foreach (t; tasks)
        t.join();
    foreach (i, n; OTHERS)
        if (wanted(n))
            each(n, cast(int) i + 1);
    foreach (t; tasks)
        t.join();

    foreach (s; servers)
    {
        if (!s.running)
            rep.fail("a server is dead, see " ~ s.dir ~ "/log");
        foreach (l; readText(s.dir ~ "/log").splitter('\n').filter!(l => l.canFind("FATAL")))
            rep.fail("in its log: " ~ l);
    }
    return rep.end("conformance");
}
