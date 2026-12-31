/// --threads N: commands work across the threads as on a single one. [THREADS,...]
///
/// Keys of several partitions in one command, blocked clients (woken, in the order they came, timed
/// out, unblocked, dead), producers and consumers, pub/sub and keyspace events, WATCH, no torn
/// MGET, INFO and SCAN over all; what is not supported says so.
module checks.threads_policy;

import lib, raw : eachMode;
import std.path : buildPath;

private final class Policy
{
    ushort port;
    Report rep;
    Client a;

    this(ushort port, Report rep)
    {
        this.port = port;
        this.rep = rep;
        a = new Client(port);
    }

    Client client() { return new Client(port, 8.seconds); }

    /// The first difference ends a part: what comes after it would only wait in vain.
    void ck(string what, R got, string want)
    {
        if (got != want)
            throw new Exception(format("%s: got %s, want %s", what, cut(got.toString), want));
    }

    int blocked() { return a("INFO", "clients").s.findSplitAfter("blocked_clients:")[1].until('\r').to!string.to!int; }

    /// Wait until so many clients are blocked.
    void inLine(int n, string what)
    {
        if (!eventually(() => blocked == n, 3.seconds, 1.msecs))
            throw new Exception(format("%s: %d clients blocked, want %d", what, blocked, n));
    }

    void severalKeys()
    {
        auto ks = iota(40).map!(i => format("k%d", i)).array;
        ck("MSET", a("MSET", ks.map!(k => [k, "v" ~ k]).join), "OK");
        ck("MGET", a("MGET", ks, "nope"), format("[%-(%s, %), nil]", ks.map!(k => "v" ~ k)));
        ck("EXISTS", a("EXISTS", ks, "nope", "k1"), ":41");
        ck("TOUCH", a("TOUCH", ks), ":40");
        ck("DBSIZE", a("DBSIZE"), ":40");
        ck("DEL", a("DEL", ks[0 .. 20], "nope"), ":20");
        ck("UNLINK", a("UNLINK", ks), ":20");
        ck("DBSIZE, empty", a("DBSIZE"), ":0");
        a("LPUSH", "wt", "x");
        ck("MGET of a list", a("MGET", "wt", "a", "b"), "[nil, nil, nil]");
        rep.want("MSET with an odd count is an error", a("MSET", "a", "1", "b").err, true);
        rep.want("SINTER over partitions", a("SINTER", "a", "b", "c").s.canFind("CROSSSLOT"), true);
    }

    void blocking()
    {
        immutable none = blocked;
        foreach (i; 0 .. 60)
        {
            auto b = client, p = client;
            immutable k = format("q%d", i), v = format("m%d", i);
            b.post(q("BLPOP", k, 5));
            if (i % 2) // (otherwise the push races it)
                inLine(none + 1, "BLPOP");
            p("RPUSH", k, v);
            immutable t = clock;
            ck("BLPOP woken", b.read, format("[%s, %s]", k, v));
            if (clock - t > .5)
                rep.fail(format("BLPOP woken after %.2f s", clock - t));
            b.close();
            p.close();
        }
        inLine(none, "after the BLPOPs");

        Client[] w;
        foreach (i; 0 .. 8) // each in line before the next one comes
        {
            w ~= client;
            w[i].post(q("BLPOP", "fifo", 5));
            inLine(none + i + 1, "BLPOP in line");
        }
        auto p = client;
        foreach (i; 0 .. 8)
            p("RPUSH", "fifo", i);
        foreach (i, x; w)
            ck("BLPOP, first come first served", x.read, format("[fifo, %d]", i));

        auto b = client;
        b.post(q("BZPOPMIN", "z", 5));
        inLine(none + 1, "BZPOPMIN");
        a("ZADD", "z", 1, "m");
        ck("BZPOPMIN", b.read, "[z, m, 1]");
        b.post(q("BLMOVE", "{t}s", "{t}d", "LEFT", "RIGHT", 5));
        inLine(none + 1, "BLMOVE");
        a("RPUSH", "{t}s", "mv");
        ck("BLMOVE", b.read, "mv");
        ck("where BLMOVE put it", a("LRANGE", "{t}d", 0, -1), "[mv]");
        auto rs = iota(6).map!(_ => client).array;
        foreach (x; rs)
            x.post(q("XREAD", "BLOCK", 5000, "STREAMS", "st", "$"));
        inLine(none + 6, "XREAD");
        a("XADD", "st", "1-1", "f", "v");
        foreach (x; rs)
            ck("XREAD, every reader", x.read, "[[st, [[1-1, [f, v]]]]]");
        immutable t = clock;
        ck("BLPOP that times out", b("BLPOP", "none", "0.3"), "nil");
        if (clock - t <= .25 || clock - t >= .7)
            rep.fail(format("a timeout of 0.3 s took %.2f", clock - t));

        b.post(q("BLPOP", "none", 0));
        auto d = client;
        immutable id = d("CLIENT", "ID").s;
        d.post(q("BLPOP", "unb", 0));
        inLine(none + 2, "BLPOP without end");
        ck("CLIENT UNBLOCK", a("CLIENT", "UNBLOCK", id), ":1");
        ck("who was unblocked", d.read, "nil");
        b.close();
        inLine(none, "one that left");
        a("RPUSH", "none", "kept");
        ck("a client that left takes nothing", a("LLEN", "none"), ":1");
    }

    void workers()
    {
        enum EACH = 1500;
        bool[string] got;
        int count;
        void delegate()[] jobs;
        foreach (i; 0 .. 4)
            (int i) {
                jobs ~= {
                    auto c = client;
                    foreach (j; 0 .. EACH)
                        c("RPUSH", "work", format("%d-%d", i, j));
                };
            }(i);
        foreach (_; 0 .. 6)
            jobs ~= {
                auto c = client;
                for (;;)
                {
                    auto r = c("BLPOP", "work", 1);
                    if (r.nil)
                        return;
                    if (r.a.length != 2)
                        throw new Exception("BLPOP: " ~ r.toString);
                    got[r.a[1].s] = true;
                    count++;
                }
            };
        together(rep, jobs);
        rep.want("taken", count, 4 * EACH);
        rep.want("taken, different ones", got.length, 4 * EACH);
    }

    void pubsub()
    {
        auto subs = iota(10).map!(_ => client).array;
        auto p = client;
        foreach (x; subs)
            x("SUBSCRIBE", "ch");
        p("PSUBSCRIBE", "c*");
        ck("PUBLISH", a("PUBLISH", "ch", "m1"), ":11");
        foreach (x; subs)
            ck("message", x.read, "[message, ch, m1]");
        ck("pmessage", p.read, "[pmessage, c*, ch, m1]");
        ck("PUBSUB NUMSUB", a("PUBSUB", "NUMSUB", "ch"), "[ch, :10]");
        ck("PUBSUB NUMPAT", a("PUBSUB", "NUMPAT"), ":1");
        ck("PUBSUB CHANNELS", a("PUBSUB", "CHANNELS"), "[ch]");
        foreach (r; a.many(iota(300).map!(j => q("PUBLISH", "ch", j)).array))
            ck("PUBLISH, many", r, ":11");
        foreach (x; subs)
            foreach (j; 0 .. 300)
                ck("messages in order", x.read, format("[message, ch, %d]", j));
        a("CONFIG", "SET", "notify-keyspace-events", "KEA");
        auto ev = iota(5).map!(_ => client).array;
        foreach (x; ev)
            x("SUBSCRIBE", "__keyevent@0__:set");
        auto ks = iota(20).map!(i => format("nk%02d", i)).array;
        foreach (k; ks)
            a("SET", k, 1);
        foreach (x; ev)
            rep.want("keyspace events", iota(20).map!(_ => x.read.a[2].s).array.sort.array, ks);
        a("CONFIG", "SET", "notify-keyspace-events", "");
    }

    void watch()
    {
        foreach (i; 0 .. 40)
        {
            auto w = client, o = client;
            immutable k = format("wk%d", i);
            w("WATCH", k);
            o("SET", k, "x");
            ck("EXEC after another's write", w.atomic(q("SET", k, "mine")), "nil");
            w.close();
            o.close();
        }
        auto w = client;
        w("WATCH", "free");
        ck("EXEC with nothing changed", w.atomic(q("SET", "free", 1)), "[OK]");
        a("SET", "cas", 0);
        void delegate()[] jobs;
        foreach (_; 0 .. 6)
            jobs ~= {
                auto c = client;
                for (int wins; wins < 150;)
                {
                    c("WATCH", "cas");
                    immutable v = c("GET", "cas").num;
                    c("MULTI");
                    c("SET", "cas", v + 1);
                    wins += !c("EXEC").nil;
                }
            };
        together(rep, jobs);
        ck("increments under WATCH", a("GET", "cas"), "900");
    }

    /// MSET and MGET over several partitions are one step.
    void whole()
    {
        auto ks = iota(12).map!(i => format("at%d", i)).array;
        a("MSET", ks.map!(k => [k, "0"]).join);
        int torn;
        void delegate()[] jobs;
        foreach (i; 0 .. 4)
            (int i) {
                jobs ~= {
                    auto c = client;
                    foreach (j; 0 .. 1200)
                        ck("MSET", c("MSET", (i % 2 ? ks : ks.dup.reverse).map!(k => [k, format("%d-%d", i, j)]).join), "OK");
                };
            }(i);
        foreach (_; 0 .. 3)
            jobs ~= {
                auto c = client;
                foreach (__; 0 .. 1500)
                {
                    auto r = c("MGET", ks);
                    torn += r.a.length != ks.length || r.a.any!(x => x.s != r.a[0].s);
                }
            };
        together(rep, jobs);
        rep.want("torn MGETs", torn, 0);
    }

    void everything()
    {
        a("FLUSHALL");
        foreach (i; 0 .. 100)
            a("SET", format("i%d", i), i);
        auto info = a("INFO", "all").s.splitter("\r\n").array;
        auto db = info.filter!(l => l.startsWith("db0")).array;
        if (db.length != 1 || !db[0].canFind("keys=100,"))
            rep.fail(format("INFO, the keys: %s", db));
        rep.want("INFO, lines for SET", info.count!(l => l.startsWith("cmdstat_set:")), 1);
        bool[string] seen;
        string cur = "0";
        do
        {
            auto r = a("SCAN", cur, "COUNT", 50);
            cur = r.a[0].s;
            foreach (k; r.a[1].a)
                seen[k.s] = true;
        }
        while (cur != "0");
        rep.want("SCAN", seen.length, 100);
        rep.want("KEYS", a("KEYS", "*").a.length, 100);
        rep.want("EVAL is refused", a("EVAL", "return 1", 0).s.canFind("not supported"), true);
        rep.want("maxmemory is refused", a("CONFIG", "SET", "maxmemory", "1mb").s.canFind("not supported"), true);
        rep.want("appendonly is refused", a("CONFIG", "SET", "appendonly", "yes").s.canFind("only at the start"), true);
        rep.want("appendonly", a("CONFIG", "GET", "appendonly").a[1].s, "no");
        rep.want("maxmemory", a("CONFIG", "GET", "maxmemory").a[1].s, "0");
        rep.want("FT is refused", a("FT.SEARCH", "i", "x").s.canFind("not supported"), true);
        ck("a mixed transaction", a.atomic(q("SET", "x1", 1), q("MGET", "x1", "i5"), q("BLPOP", "nil", 0)), "[OK, [1, 5], nil]");
        a("SET", "e", 1, "PX", 60);
        if (!eventually(() => a("GET", "e").nil, 1.seconds))
            rep.fail("a key does not expire");
        ck("PING", a("PING"), "PONG");
    }
}

private void one(Env e, string threads, ushort port, Report rep)
{
    auto s = new Server(e.bin, format("%s/policy-%d", e.dir, port), port, "--threads", threads);
    scope (exit) s.stop();
    s.start(true).up;
    auto p = new Policy(port, rep);
    rep.want("the option", p.a("CONFIG", "GET", "threads").toString, format("[threads, %s]", threads));
    static foreach (part; ["severalKeys", "blocking", "workers", "pubsub", "watch", "whole", "everything"])
        try
            mixin("p." ~ part ~ ";");
        catch (Exception x)
            rep.fail(part ~ ": " ~ x.msg);
}

/// With what it cannot do it does not start, and says what that is.
private bool noStart(Env e)
{
    import std.file : readText;

    auto rep = new Report;
    immutable port = cast(ushort)(e.port + 9), p = (port + 1).to!string;
    foreach (opts; [["--shards", "2"], ["--maxmemory", "100mb"], ["--mqtt-port", p], ["--mqtt-ws-port", p], ["--kafka-port", p], ["--sqs-port", p],
            ["--raft-node-id", "1", "--raft-peers", "1@127.0.0.1:" ~ p, "--raft-port", p]])
    {
        auto s = new Server(e.bin, e.dir.buildPath("no-start"), port, ["--threads", "4"] ~ opts).start(true);
        scope (exit) s.stop;
        rep.want(opts[0] ~ ": it ends", s.ends(3.seconds), true);
        rep.want(opts[0] ~ ": and says why", s.dir.buildPath("log").readText.canFind("threads > 1 does not work with"), true);
    }
    return rep.end("what cannot be with threads") != 0;
}

int run(Env e) { return eachMode(e, ["4"], 1, &one) | noStart(e); }
