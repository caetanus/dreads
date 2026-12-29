/// SCAN, SSCAN, HSCAN and ZSCAN give all that is there from their start to their end, though what they gave is
/// deleted or more is written meanwhile; and a COUNT of any size does no harm.
module checks.scan;

import lib, raw, state;
import std.path : buildPath;
import std.range : chunks;

private struct Kind
{
    string name;
    string[] add, del; /// "%" is the member
}

private immutable KINDS = [
    Kind("SCAN", ["SET", "%", "1"], ["DEL", "%"]),
    Kind("SSCAN", ["SADD", "k", "%"], ["SREM", "k", "%"]),
    Kind("HSCAN", ["HSET", "k", "%", "1"], ["HDEL", "k", "%"]),
    Kind("ZSCAN", ["ZADD", "k", "1", "%"], ["ZREM", "k", "%"]),
];

private string[] with_(const string[] cmd, string member) { return cmd.map!(a => a == "%" ? member : a).array; }

private void one(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, e.dir.buildPath("scan-" ~ mode), port);
    s.opts = spread(mode);
    scope (exit) s.stop;
    s.start(true).up;
    auto c = new Client(port);
    foreach (ref k; KINDS)
        foreach (n; [100, 3000])
            foreach (during; ["nothing", "deleted", "written", "others deleted"])
            {
                immutable what = format("%s of %d, %s meanwhile", k.name, n, during);
                c("FLUSHALL");
                auto members = iota(n).map!(i => format("m%d", i)).array;
                c.many(members.map!(m => k.add.with_(m)).array);
                auto others = during == "others deleted" ? iota(5 * n).map!(i => format("o%d", i)).array : null;
                if (others)
                    c.many(others.map!(m => k.add.with_(m)).array);
                bool[string] seen;
                string cursor = "0";
                size_t calls, wrote;
                do
                {
                    auto r = c((k.name == "SCAN" ? [k.name] : [k.name, "k"]) ~ [cursor, "COUNT", "10"]);
                    cursor = r.a[0].s;
                    auto got = r.a[1].a.map!(x => x.s).array;
                    if (k.name == "HSCAN" || k.name == "ZSCAN")
                        got = got.chunks(2).map!(p => p[0]).array;
                    foreach (m; got)
                        seen[m] = true;
                    if (cursor == "0")
                        break;
                    if (during == "deleted" && got.length)
                        c.many(got.map!(m => k.del.with_(m)).array);
                    if (during == "written" && wrote < 20 * n)
                        c.many(iota(20).map!(_ => k.add.with_(format("new%d", wrote++))).array);
                    if (others)
                    {
                        immutable away = min(40, others.length);
                        c.many(others[0 .. away].map!(m => k.del.with_(m)).array ~ [k.add.with_("x"), k.del.with_("x")]);
                        others = others[away .. $];
                    }
                }
                while (++calls < 200_000);
                rep.want(what ~ ": it ends", cursor, "0");
                rep.want(what ~ ": missed", members.count!(m => m !in seen), 0);
            }
    c("FLUSHALL");
    c.many([q("SET", "k", "v"), q("SADD", "s", 1, 2, 3), q("HSET", "h", "f", "v"), q("ZADD", "z", 1, "m")]);
    foreach (count; ["9999999999999", "9223372036854775807", "4611686018427387904"])
    {
        string[] all;
        string cursor = "0";
        do
        {
            auto r = c("SCAN", cursor, "COUNT", count);
            cursor = r.a[0].s;
            all ~= r.a[1].a.map!(x => x.s).array;
        }
        while (cursor != "0");
        rep.want("SCAN COUNT " ~ count, all.sort.array, ["h", "k", "s", "z"]);
        rep.want("SSCAN COUNT " ~ count, c("SSCAN", "s", 0, "COUNT", count).a[1].a.length, 3);
        rep.want("HSCAN COUNT " ~ count, c("HSCAN", "h", 0, "COUNT", count).a[1].toString, "[f, v]");
        rep.want("ZSCAN COUNT " ~ count, c("ZSCAN", "z", 0, "COUNT", count).a[1].toString, "[m, 1]");
    }
}

int run(Env e) { return eachMode(e, ["1", "4"], 1, &one); }
