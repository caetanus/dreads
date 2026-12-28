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
    rep.want("FULL: all of them", full[5].toString, ":27000");
    rep.want("FULL: no more than asked", full[7].a.length, 3);
    rep.want("nor of a consumer", full[9].a.map!(x => x.a[9].a.length).array, [3UL, 3]);
}

int run(Env e) { return eachMode(e, ["1", "4"], 1, &one); }
