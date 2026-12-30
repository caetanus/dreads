/// One who waits leaves the others alone: the command after it is logged as it is, whatever is waited for, and
/// who arrives while the others are being told goes behind them. [MODE,...]
module checks.beside_waiter;

import lib, raw, state;
import std.path : buildPath;
import vibe.core.core : runTask;

private immutable WAITS = ["BLPOP K 0", "BRPOP K 0", "BLMOVE K K:d LEFT LEFT 0", "BLMOVEM K K:d LEFT LEFT 0 COUNT 2 OBO", "BRPOPLPUSH K K:d 0", "BLMPOP 0 1 K LEFT",
    "BZPOPMIN K 0", "BZPOPMAX K 0", "BZMPOP 0 1 K MIN", "XREAD BLOCK 0 STREAMS K $", "XREADGROUP GROUP g new BLOCK 0 STREAMS K >",
    "XREADGROUP GROUP g new NOACK BLOCK 0 STREAMS K >"];
private immutable WRITES = ["SET W 1", "INCR W", "RPUSH W a b", "HSET W f v", "XADD W 1-1 f v", "ZADD W 1 a", "SADD W a",
    "SETEX W 1000 v", "MSET W 1", "PFADD W a", "DEL OLD", "GETDEL OLD", "EVAL redis.call('SET',KEYS[1],1) 1 W"];

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, e.dir.buildPath("beside-" ~ mode), port);
    s.opts = ["--appendonly", "yes", "--appendfsync", "always"] ~ spread(mode);
    scope (exit) s.stop;
    s.start(true).up;
    auto a = new Client(port, 20.seconds);
    long waiting() { return a.info("clients", "blocked_clients").to!long; }
    Client[] parked;
    int n;
    foreach (w; WAITS)
        foreach (x; WRITES)
        {
            if (x.startsWith("EVAL") && mode[0] == 't')
                continue; // (no scripts there)
            immutable tag = format("{%d}", ++n); // all on one shard
            string[] words(string c) { return c.split(" ").map!(p => p == "K" ? "k" ~ tag : p == "K:d" ? "d" ~ tag : p == "W" ? "w" ~ tag : p == "OLD" ? "o" ~ tag : p).array; }
            a("SET", "o" ~ tag, "old");
            if (w.startsWith("XREADGROUP"))
                a("XGROUP", "CREATE", "k" ~ tag, "g", "$", "MKSTREAM");
            auto c = new Client(port, 20.seconds);
            immutable was = waiting;
            c.post(words(w));
            // (the very next command has to be the write: to ask whether it waits would be one between)
            sleep(8.msecs);
            auto got = a(words(x));
            if (!eventually(() => waiting == was + 1))
                rep.fail(w ~ " does not wait");
            rep.want(x ~ ": an answer", got.type != '-', true);
            parked ~= c;
        }
    auto want = keyspace(a, 0);
    s.stop(9);
    foreach (c; parked)
        c.close;
    s.start.up;
    a = new Client(port, 20.seconds);
    if (auto d = differs(keyspace(a, 0), want))
        rep.fail("after a restart: " ~ d);

    // the line, while every write tells those who wait to look
    a("XGROUP", "CREATE", "line", "g", "$", "MKSTREAM");
    enum MANY = 60;
    bool stop;
    auto busy = runTask(() nothrow {
        try
        {
            auto b = new Client(port, 20.seconds);
            for (int i; !stop; i++)
                b.many(100.iota.map!(k => q("SET", format("x%d", k), i)).array);
            b.close;
        }
        catch (Exception x)
            rep.fail("writer: " ~ x.msg);
    });
    Client[] line;
    foreach (i; 0 .. MANY)
    {
        auto c = new Client(port, 20.seconds);
        immutable was = waiting;
        c.post(q("XREADGROUP", "GROUP", "g", format("c%02d", i), "COUNT", 1, "BLOCK", 0, "STREAMS", "line", ">"));
        if (!eventually(() => a("CLIENT", "LIST").s.splitter('\n').count!(l => l.canFind(" cmd=xreadgroup ") && l.canFind(" flags=b ")) == i + 1))
            rep.fail(format("%d do not wait", i + 1));
        line ~= c;
    }
    stop = true;
    busy.join;
    foreach (i; 0 .. MANY)
        a("XADD", "line", format("1-%d", i + 1), "f", "v");
    // each has one, in turn (with threads each looks when its thread is told: one each, in any order)
    string[] order, had;
    foreach (i, c; line)
    {
        auto r = c.read;
        had ~= r.toString;
        if (mode[0] != 't' && !r.toString.canFind(format("1-%d,", i + 1)))
            order ~= format("place %d has %s", i, r);
    }
    rep.want("given once each", had.sort.uniq.count, MANY);
    if (order.length)
        rep.fail(format("%d of %d not in their turn: %-(%s; %)", order.length, MANY, order[0 .. min($, 4)]));
}

int run(Env e) { return eachMode(e, ["1", "4"], 20, &one); }
