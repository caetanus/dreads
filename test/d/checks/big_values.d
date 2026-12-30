/// Commands on big values: what they say is right, and no time is lost on what need not be looked at.
module checks.big_values;

import lib, raw, state;
import core.time : MonoTime;
import std.path : buildPath;
import std.random : Random, uniform;

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, e.dir.buildPath("bigval-" ~ mode), port);
    s.opts = spread(mode);
    scope (exit) s.stop;
    s.start(true).up;
    auto c = new Client(port);

    string took(long most, string[] args...)
    {
        auto a = args.dup;
        immutable t = MonoTime.currTime;
        auto r = c(a).toString;
        immutable ms = (MonoTime.currTime - t).total!"msecs";
        if (ms > most)
            rep.fail(format("%-(%s %) took %d ms", a, ms));
        return r;
    }

    // BITCOUNT and BITPOS, bit by bit
    auto rnd = Random(11);
    foreach (size; [1, 7, 8, 9, 31, 200])
        foreach (kind; 0 .. 4) // mixed, nearly all 0, nearly all 1, all the same
        {
            auto v = new ubyte[size];
            foreach (ref b; v)
                b = kind == 0 ? uniform!ubyte(rnd) : kind == 1 ? 0 : 0xff;
            if (kind == 1 || kind == 2)
                v[uniform(0, $, rnd)] ^= 1 << uniform(0, 8, rnd);
            c("SET", "b", cast(string) v.idup);
            bool bit(long i) { return (v[i / 8] >> (7 - i % 8) & 1) != 0; }
            foreach (_; 0 .. 25)
            {
                immutable a = uniform(0, size * 8, rnd), z = uniform(a, size * 8, rnd);
                rep.want("BITCOUNT", c("BITCOUNT", "b", a, z, "BIT").toString, format(":%d", iota(a, z + 1).count!bit));
                foreach (w; 0 .. 2)
                {
                    auto at = iota(a, z + 1).find!(i => bit(i) == (w == 1));
                    rep.want(format("BITPOS %d of %d bytes, %d to %d", w, size, a, z),
                            c("BITPOS", "b", w, a, z, "BIT").toString, format(":%d", at.empty ? -1 : at.front));
                }
            }
        }

    // Pending entries of a group
    enum N = 60_000;
    foreach (part; 0 .. N / 1000)
        c.many(iota(1000).map!(i => q("XADD", "x", format("%d-1", part * 1000 + i + 1), "f", "v")).array);
    c("XGROUP", "CREATE", "x", "g", "0");
    foreach (i; 0 .. N / 1000)
        c("XREADGROUP", "GROUP", "g", ["me", "you", "he"][i % 3], "COUNT", 1000, "STREAMS", "x", ">");
    immutable t = MonoTime.currTime;
    foreach (part; 0 .. 20) // the oldest first
        c.many(iota(1000).map!(i => q("XACK", "x", "g", format("%d-1", part * 1000 + i + 1))).array);
    rep.want("20 000 XACK of the oldest, in time", (MonoTime.currTime - t).total!"msecs" < 1500, true);
    rep.want("what is left", c("XPENDING", "x", "g").a[0].toString, format(":%d", N - 20_000));
    rep.want("the first", c("XPENDING", "x", "g").a[1].s, "20001-1");
    rep.want("DELCONSUMER", took(200, "XGROUP", "DELCONSUMER", "x", "g", "me"), ":13000");
    rep.want("the others", c("XPENDING", "x", "g").a[3].toString, "[[he, 14000], [you, 13000]]");
    auto full = c("XINFO", "STREAM", "x", "FULL", "COUNT", 3).a[$ - 1].a[0].a;
    R field(R[] of, string name) { return of[of.countUntil!(x => x.s == name) + 1]; }
    rep.want("FULL: all of them", field(full, "pel-count").toString, ":27000");
    rep.want("FULL: no more than asked", field(full, "pending").a.length, 3);
    rep.want("nor of a consumer", field(full, "consumers").a.map!(x => field(x.a, "pending").a.length).array, [3UL, 3]);

    // A stream with a most: each new one takes the place of the oldest
    foreach (part; 0 .. N / 1000)
        c.many(iota(1000).map!(i => q("XADD", "cap", format("%d-1", part * 1000 + i + 1), "f", "v")).array);
    immutable t2 = MonoTime.currTime;
    foreach (part; 0 .. 20)
        c.many(iota(1000).map!(i => q("XADD", "cap", "MAXLEN", N, format("%d-1", N + part * 1000 + i + 1), "f", "v")).array);
    immutable ms = (MonoTime.currTime - t2).total!"msecs";
    if (ms >= 800)
        rep.fail(format("20 000 XADD ... MAXLEN %d took %d ms", N, ms));
    rep.want("the oldest", c("XRANGE", "cap", "-", "+", "COUNT", 1).a[0].a[0].s, "20001-1");
    rep.want("as many as the most", c("XLEN", "cap").toString, format(":%d", N));

    // DUMP: of a hash whose fields have a time to live, of a long list, of many consumers
    enum M = 30_000;
    foreach (part; 0 .. M / 1000)
    {
        auto fields = iota(part * 1000, (part + 1) * 1000).map!(i => format("f%d", i)).array;
        c(q("HSET", "h") ~ fields.map!(f => [f, "v" ~ f]).join);
        c(q("HPEXPIREAT", "h", 9_000_000_000_000 + part, "FIELDS", 1000) ~ fields);
        foreach (_; 0 .. 10)
            c(q("RPUSH", "l") ~ fields);
        c(q("SADD", "s") ~ fields);
        c(q("ZADD", "z") ~ fields.map!(f => [f[1 .. $], f]).join);
        c.many(iota(1000).map!(i => q("XADD", "xc", format("%d-1", part * 1000 + i + 1), "f", "v")).array);
    }
    c("XGROUP", "CREATE", "xc", "g", "0");
    foreach (part; 0 .. 3)
        c.many(iota(1000).map!(i => q("XREADGROUP", "GROUP", "g", format("c%d", i), "COUNT", 5, "STREAMS", "xc", ">")).array);
    string[string] dumped;
    foreach (k; ["h", "l", "xc", "z", "s"])
    {
        immutable at = MonoTime.currTime;
        dumped[k] = c("DUMP", k).s;
        immutable took_ = (MonoTime.currTime - at).total!"msecs";
        if (took_ > 400)
            rep.fail(format("DUMP %s took %d ms", k, took_));
        rep.want("RESTORE " ~ k, c("RESTORE", k ~ "2", 0, dumped[k]).toString, "OK");
    }
    foreach (i; [0, 1, 999, 1000, M - 1])
    {
        rep.want("a field", c("HGET", "h2", format("f%d", i)).s, format("vf%d", i));
        rep.want("and its time", c("HPEXPIRETIME", "h2", "FIELDS", 1, format("f%d", i)).a[0].toString, format(":%d", 9_000_000_000_000 + i / 1000));
    }
    foreach (i; [0, 127, 128, 129, 10 * M - 1])
        rep.want("an element", c("LINDEX", "l2", i).s, c("LINDEX", "l", i).s);
    rep.want("all of them", c("LLEN", "l2").toString, format(":%d", 10 * M));
    rep.want("pending", c("XPENDING", "xc2", "g").a[0 .. 3].map!(x => x.toString).join(" "), ":15000 1-1 15000-1");
    foreach (from; ["-", "77-0", "14990-0"])
        rep.want("whose they are", c("XPENDING", "xc2", "g", from, "+", 20).a.map!(x => x.a[0].s ~ x.a[1].s).join(" "),
                c("XPENDING", "xc", "g", from, "+", 20).a.map!(x => x.a[0].s ~ x.a[1].s).join(" "));

    // SPOP takes any of them, and one after another in time
    immutable t3 = MonoTime.currTime;
    auto popped = c.many(iota(20_000).map!(i => q("SPOP", "s2")).array).map!(x => x.s).array;
    immutable popMs = (MonoTime.currTime - t3).total!"msecs";
    if (popMs >= 700)
        rep.fail(format("20 000 SPOP of %d took %d ms", M, popMs));
    rep.want("SPOP: different ones", popped.dup.sort.uniq.count, 20_000);
    rep.want("SPOP: what is left", c("SCARD", "s2").toString, format(":%d", M - 20_000));
    bool[string] first;
    foreach (_; 0 .. 20)
    {
        c("DEL", "few");
        c(q("SADD", "few") ~ iota(300).map!(i => format("m%d", i)).array);
        first[c("SPOP", "few").s] = true;
    }
    rep.want("SPOP of the same set: not always the same", first.length > 3, true);

    // A few of a long range of a sorted set, and how many there are
    immutable t4 = MonoTime.currTime;
    foreach (i, r; c.many(iota(500).map!(_ => [q("ZRANGEBYSCORE", "z", "-inf", M / 2, "LIMIT", 0, 1), q("ZCOUNT", "z", "(5", "+inf"),
            q("ZREVRANGEBYSCORE", "z", "(20000", 7, "LIMIT", 3, 2), q("ZRANGE", "z", M - 2, -1)]).join))
        rep.want("of a range", r.toString, ["[f0]", format(":%d", M - 6), "[f19996, f19995]", format("[f%d, f%d]", M - 2, M - 1)][i % 4]);
    rep.want("an offset below 0", c("ZRANGEBYSCORE", "z", 1, 9, "LIMIT", -1, 3).toString, "[]");
    immutable rangeMs = (MonoTime.currTime - t4).total!"msecs";
    if (rangeMs >= 200)
        rep.fail(format("2000 commands on a range of %d took %d ms", M, rangeMs));

    // Some of many, by chance: different ones that are there, and not the same each time
    foreach (cmd; [q("SRANDMEMBER", "s"), q("HRANDFIELD", "h"), q("ZRANDMEMBER", "z")])
        foreach (n; [1, 100, M / 8, M / 8 + 1, M - 1])
        {
            auto a = c(cmd ~ n.to!string).a.map!(x => x.s).array.sort.array;
            immutable what = format("%s %d", cmd[0], n);
            rep.want(what, a.length, n);
            rep.want(what ~ ": different ones", a.uniq.count, n);
            rep.want(what ~ ": that are there", a.all!(m => m[0] == 'f' && m[1 .. $].to!int < M), true);
            if (n > 1)
                rep.want(what ~ ": others the next time", c(cmd ~ n.to!string).a.map!(x => x.s).array.sort.array != a, true);
        }
}

int run(Env e) { return eachMode(e, ["1", "4"], 1, &one); }
