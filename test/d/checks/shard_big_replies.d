/// Every command that collects replies from other shards, with big ones.
///
/// The same commands on 1 and on 4 shards give the same answers (order aside where it is free),
/// pipelined among small ones; and a big reply to a write is only sent once the write is in the
/// log (kill -9 right after).
module checks.shard_big_replies;

import lib;
import std.typecons : Tuple, tuple;

private enum KEYS = 56;
private alias Answers = Tuple!(string, "what", string[], "got")[];

private string val(size_t i)
{
    static immutable sizes = [10, 4090, 4097, 9000, 130_000, 131_072, 600_000];
    return (cast(char)('a' + i % 26)).repeat(sizes[i % $]).array.idup ~ i.to!string;
}

private string k(size_t i) { return format("k%d", i); }

private Answers answers(Env e, string shards, ushort port)
{
    auto s = new Server(e.bin, format("%s/bigreplies-%d", e.dir, port), port, "--shards", shards, "--appendonly", "yes");
    scope (exit) s.stop();
    s.start(true).up;
    auto c = new Client(port, 20.seconds);
    Answers r;
    void add(string what, R[] got) { r ~= typeof(r[0])(what, got.map!(x => x.toString).array); }
    string[][] all(string[] delegate(size_t) f, size_t n = KEYS) { return iota(n).map!f.array; }

    c.many(all(i => q("SET", k(i), val(i))));
    c.many(all(i => q("SET", format("name-%s-%d", "n".repeat(40).join, i), i), 3000));
    add("GETs among small ones", c.many(all(i => i % 3 == 0 ? q("GET", k(i / 3)) : i % 3 == 1 ? q("STRLEN", k(i / 3)) : q("PING"), 3 * KEYS)));
    auto names = c("KEYS", "name-*");
    names.a.sort!((x, y) => x.s < y.s);
    add("KEYS", names.a);
    R[] seen;
    for (string cur = "0";;)
    {
        auto p = c("SCAN", cur, "COUNT", 2000);
        seen ~= p.a[1].a;
        cur = p.a[0].s;
        if (cur == "0")
            break;
    }
    add("SCAN", seen.sort!((x, y) => x.s < y.s).uniq!((x, y) => x.s == y.s).array);
    add("MULTI/EXEC", c.many(q("MULTI"), q("GET", "k6"), q("APPEND", "k6", "z"), q("GET", "k6"), q("EXEC")));
    R[] some;
    foreach (i; 0 .. 28)
        some ~= c("EVAL", "return redis.call('GET',KEYS[1])", 1, k(i));
    add("scripts", some);
    some = null;
    string slot(size_t t, size_t i) { return format("{t%d}%d", t, i); }
    foreach (t; 0 .. 6)
        some ~= c("MSET", iota(9).map!(i => [slot(t, i), val(i)]).join);
    foreach (t; 0 .. 6)
        some ~= c("MGET", iota(9).map!(i => slot(t, i)).array);
    add("MGET, one slot", some);
    add("GETRANGE", c.many(all(i => q("GETRANGE", k(i), 1, -2))));
    c.post(all(i => q("GET", k(i % KEYS)), 400)); // a client that leaves in the middle
    c.close();
    c = new Client(port, 20.seconds);
    // the answers of these writes are big: once read, the write is on disk
    add("GETSET", c.many(all(i => q("GETSET", k(i), format("new%d", i)))));
    s.stop();
    c.close();
    s.start().up;
    c = new Client(port);
    add("GETSET, after kill -9", c.many(all(i => q("GET", k(i)))));
    c.close();
    return r;
}

int run(Env e)
{
    auto rep = new Report;
    auto one = answers(e, "1", e.port), four = answers(e, "4", cast(ushort)(e.port + 1));
    foreach (i, x; one)
    {
        rep.want(x.what ~ ", answers", four[i].got.length, x.got.length);
        foreach (j, a; x.got)
            if (j < four[i].got.length && four[i].got[j] != a)
                rep.fail(format("%s, answer %d: 4 shards %s, 1 shard %s", x.what, j, cut(four[i].got[j])[0 .. min($, 99)], cut(a)[0 .. min($, 99)]));
    }
    rep.want("KEYS, how many", one[1].got.length, 3000);
    rep.want("SCAN, how many", one[2].got.length, 3000 + KEYS);
    foreach (r; [one, four])
        rep.want(r[$ - 1].what, r[$ - 1].got, iota(KEYS).map!(i => format("new%d", i)).array);
    return rep.end("1 and 4 shards");
}
