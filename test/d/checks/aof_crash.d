/// What was answered survives kill -9, and a replay rebuilds the same keyspace. [MODE [ROUNDS [PART]]]
///
/// MODE: s1 (a single shard; more refuse the MSETs across shards), or tN for --threads N.
/// torn: the log ends in half a record, or in garbage; what is written after that is kept too.
/// crash: writers, readers and rewrites run flat out and the server is killed. Every acknowledged
/// write is there, no counter is behind a value somebody read, an MSET is there whole or not at all.
/// replay: writers race FLUSHALL, FLUSHDB, expiry, transactions, blocking pops and BGREWRITEAOF;
/// the restart rebuilds exactly the keyspace that was there.
module checks.aof_crash;

import lib, state;
import std.file : append, dirEntries, getSize, read, SpanMode, write;
import std.path : baseName, buildPath;
import std.random : choice, Random, uniform;

private enum WRITERS = 6, SETTERS = 3, WIDE = 10; // an MSET has WIDE keys

private void torn(Server s, Report rep)
{
    foreach (how; ["cut", "garbage"])
    {
        s.stop();
        gone(s.port);
        s.start(true).up;
        ask(s.port, iota(100).map!(i => q("SET", format("a%d", i), i)).array);
        foreach (step; 0 .. 3)
        {
            s.stop();
            auto log = dirEntries(s.dir, SpanMode.shallow).map!(f => f.name)
                .filter!(f => f.baseName.canFind(".aof") && "f123456789".canFind(f[$ - 1])).maxElement!getSize;
            if (how == "cut")
                write(log, read(log)[0 .. $ - 5]);
            else
                append(log, "\0\0\0\1zzzzzzzzzz");
            s.again;
            immutable n = ask(s.port, q("DBSIZE"))[0].num;
            ask(s.port, iota(50).map!(i => q("SET", format("b%d:%d", step, i), i)).array);
            s.again;
            immutable got = ask(s.port, q("DBSIZE"))[0].num;
            if (got != n + 50 || n < 99 + 49 * step)
                rep.fail(format("torn (%s) %d: %d keys after the first restart, 50 more written, %d after the second", how, step, n, got));
        }
    }
}

private long number(R r) { return r.nil ? 0 : r.num; }

private string crash(Server s, int round, Report rep)
{
    long[WRITERS] base, acked, sent, lbase, lacked, lsent;
    long[SETTERS] set;
    long seen;
    {
        auto c = new Client(s.port);
        foreach (i; 0 .. WRITERS)
        {
            base[i] = number(c("GET", format("c%d", i)));
            lbase[i] = c("LLEN", format("l%d", i)).num;
        }
    }
    acked = sent = base;
    lacked = lsent = lbase;

    void writer(int i)
    {
        enum n = 16;
        auto c = new Client(s.port);
        auto cmds = [q("INCR", format("c%d", i)), q("RPUSH", format("l%d", i), "v"), q("INCR", "shared")].repeat(n).join;
        for (;;)
        {
            sent[i] += n;
            lsent[i] += n;
            c.post(cmds);
            foreach (_; 0 .. n)
            {
                acked[i] = c.read.num;
                lacked[i] = c.read.num;
                seen = max(seen, c.read.num);
            }
        }
    }

    void reader()
    {
        for (auto c = new Client(s.port);;)
            seen = max(seen, number(c("GET", "shared")));
    }

    void setter(int i)
    {
        auto c = new Client(s.port);
        for (long n = number(c("GET", format("m%d:0", i))) + 1;; n++)
            if (c.many(q("MSET") ~ iota(WIDE).map!(k => [format("m%d:%d", i, k), n.to!string]).join)[0] == "OK")
                set[i] = n;
    }

    void rewriter()
    {
        for (auto c = new Client(s.port);;)
        {
            c("BGREWRITEAOF");
            sleep(100.msecs);
        }
    }

    // each goes on until the server is gone
    void delegate()[] jobs = [&reader, &reader];
    foreach (i; 0 .. WRITERS)
        (int i) { jobs ~= () => writer(i); }(i);
    foreach (i; 0 .. SETTERS)
        (int i) { jobs ~= () => setter(i); }(i);
    if (round % 2)
        jobs ~= &rewriter;
    auto ends = new Report; // (what they say then does not count)
    auto ts = jobs.map!(j => guard(ends, j)).array;
    sleep(dur!"msecs"(uniform(900, 1200)));
    if (ts.any!(t => !t.running))
        rep.fail(format("crash %d: a client was cut off before the kill", round));
    s.stop();
    foreach (t; ts)
        t.join();
    s.again;

    auto c = new Client(s.port);
    foreach (i; 0 .. WRITERS)
    {
        immutable got = number(c("GET", format("c%d", i))), lgot = c("LLEN", format("l%d", i)).num;
        if (got < acked[i] || got > sent[i] || acked[i] == base[i])
            rep.fail(format("crash %d: counter %d was answered %d (%d sent, %d at first) and is %d", round, i, acked[i], sent[i], base[i], got));
        if (lgot < lacked[i] || lgot > lsent[i])
            rep.fail(format("crash %d: list %d was answered %d entries (%d sent) and has %d", round, i, lacked[i], lsent[i], lgot));
    }
    immutable shared_ = number(c("GET", "shared"));
    if (shared_ < seen)
        rep.fail(format("crash %d: somebody saw a counter at %d and it is %d", round, seen, shared_));
    foreach (i; 0 .. SETTERS)
    {
        auto m = c.many(q("MGET") ~ iota(WIDE).map!(k => format("m%d:%d", i, k)).array)[0].a;
        if (m.any!(x => x != m[0]) || number(m[0]) < set[i])
            rep.fail(format("crash %d: MSET %d was answered, and there is %s", round, set[i], m));
    }
    return format("%d writes", acked[].sum - base[].sum);
}

private string replay(Server s, int round, Report rep)
{
    immutable end = clock + 2;
    void mixed(int seed)
    {
        auto r = Random(100 * round + seed);
        auto c = new Client(s.port, 20.seconds);
        c("SELECT", seed % 3 == 0 ? 3 : 0);
        string k(string p) { return format("%s%d", p, uniform(0, 300, r)); }
        string v() { return uniform(0, 1_000_000_000, r).to!string; }
        while (clock < end)
        {
            string[][] cmds;
            foreach (_; 0 .. 24)
                switch (uniform(0, 13, r))
                {
                case 0: cmds ~= q("SET", k("s"), v); break;
                case 1: cmds ~= q("INCR", k("n")); break;
                case 2: cmds ~= q("APPEND", k("a"), "x"); break;
                case 3: cmds ~= q("RPUSH", k("q"), v); break;
                case 4: cmds ~= q("LPOP", k("q")); break;
                case 5: cmds ~= q("HSET", k("h"), uniform(0, 9, r), v); break;
                case 6: cmds ~= q("ZINCRBY", k("z"), 1.5, uniform(0, 9, r)); break;
                case 7: cmds ~= q("DEL", k("s"), k("n"), k("a")); break;
                case 8: cmds ~= q("MSET", k("s"), 1, k("s"), 2, k("n"), 3); break;
                case 9: cmds ~= q("SET", k("e"), 1, "PX", uniform(1, 40, r)); break;
                case 10: cmds ~= q("GET", k("e")); break;
                case 11: // (a big one in ten: all of them are gigabytes a second, and it is the disk that is tested)
                    cmds ~= q("SET", format("big%d", uniform(0, 3, r)), "B".replicate(uniform(0, uniform(0, 10, r) ? 200 : 200_000, r)));
                    break;
                default: cmds ~= q("UNLINK", k("q"), k("h")); break;
                }
            cmds ~= [q("MULTI"), q("INCR", "t{x}"), q("RPUSH", "u{x}", 1), q("EXEC")];
            cmds ~= [q("MULTI"), q("INCR", k("n")), q("APPEND", k("a"), "y"), q("EXEC")];
            foreach (i, a; c.many(cmds))
                if (a.err)
                    throw new Exception(format("replay %d: %s was answered %s", round, cmds[i][0 .. min($, 2)], a));
        }
    }

    void flusher()
    {
        auto c = new Client(s.port, 20.seconds);
        c("SELECT", 3);
        for (int i = 1; clock < end - 0.4; i++) // (what comes after leaves something to compare)
        {
            sleep(50.msecs);
            c(i % 4 == 0 ? "FLUSHALL" : i % 4 == 2 ? "FLUSHDB" : i % 8 == 1 ? "BGREWRITEAOF" : "DBSIZE");
        }
    }

    void popper(int db)
    {
        auto c = new Client(s.port, 20.seconds);
        c("SELECT", db);
        while (clock < end)
        {
            immutable n = uniform(0, 300), l = format("q%d", n);
            auto a = c.many([q("BLPOP", l, "0.02"), q("BZPOPMIN", format("z%d", n), "0.02"), q("BLMOVE", l, l, "LEFT", "RIGHT", "0.02"),
                    q("BLMPOP", "0.02", 1, l, "LEFT", "COUNT", 2)].choice)[0];
            if (a.err)
                throw new Exception(format("replay %d: a blocking pop was answered %s", round, a));
        }
    }

    void delegate()[] jobs = [&flusher, () => popper(0), () => popper(3), () => popper(0), () => popper(3)];
    foreach (i; 0 .. 8)
        (int i) { jobs ~= () => mixed(i); }(i);
    together(rep, jobs);
    if (!s.running)
        throw new Exception(format("replay %d: the server died", round));
    auto c = new Client(s.port);
    string[string] want;
    if (!eventually({ // (until the keys with a time to live are gone)
            want = c.keyspace(0, 3);
            return !want.byKey.any!(k => k[2] == 'e');
        }, 5.seconds, 20.msecs))
        rep.fail(format("replay %d: keys do not expire", round));
    s.again;
    auto got = (new Client(s.port)).keyspace(0, 3);
    if (want.length <= 50)
        rep.fail(format("replay %d: only %d keys to compare", round, want.length));
    if (auto d = differs(got, want))
        rep.fail(format("replay %d: %s", round, d));
    return format("%d keys", want.length);
}

int run(Env e)
{
    import std.process : environment;

    immutable mode = e.args.length ? e.args[0] : "s1", rounds = e.args.length > 1 ? e.args[1].to!int : 2;
    bool ok = true;
    foreach (part; e.args.length > 2 ? [e.args[2]] : ["torn", "crash", "replay"])
    {
        auto rep = new Report;
        string[] done;
        // (AOF=no in the environment: to see it fail)
        auto s = new Server(e.bin, e.dir.buildPath(format("aofcrash-%s", part)), e.port, mode[0].among('t', 'T') ? "--threads" : "--shards", mode[1 .. $],
                "--appendonly", environment.get("AOF", "yes"));
        scope (exit) s.stop();
        try
        {
            gone(e.port);
            s.start(true).up;
            if (part == "torn")
                torn(s, rep);
            else
                foreach (i; 0 .. rounds)
                    done ~= part == "crash" ? crash(s, i, rep) : replay(s, i, rep);
        }
        catch (Exception x)
            rep.fail(x.msg);
        ok &= rep.end(format("%s, %s%-(%s%)", mode, part, done.map!(d => ", " ~ d))) == 0;
    }
    return !ok;
}
