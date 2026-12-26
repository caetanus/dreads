/// maxmemory holds with several shards too, and what was evicted stays evicted. [SHARDS:POLICY,...]
///
/// Writes 2.5 times the limit: pipelined, in transactions, from scripts. An evicting policy never
/// refuses a write, `noeviction` refuses them and keeps every key it accepted, volatile-* touches
/// only keys with a TTL; the memory stays under the limit, and after a kill -9 the log rebuilds
/// the same keys.
module checks.maxmemory_sharded;

import lib, raw;
import std.range : drop, stride;

private enum MB = 24, N = 60_000; // the limit; keys of 1 KB
private enum BATCH = 500;

private string k(size_t i) { return format("k%d", i); }

private long info(Client c, string field)
{
    return c("INFO").s.findSplitAfter("\r\n" ~ field ~ ":")[1].until('\r').to!string.to!long;
}

/// Which of all the keys are there.
private bool[] present(Client c)
{
    bool[] r;
    foreach (b; iota(0, N, 5000))
        r ~= c.many(iota(b, b + 5000).map!(i => q("EXISTS", k(i))).array).map!(x => x == ":1").array;
    return r;
}

private void one(Env e, string mode, ushort port, Report rep)
{
    immutable shards = mode.findSplit(":")[0], policy = mode.findSplit(":")[2];
    immutable refuses = policy == "noeviction", some = policy.startsWith("volatile");
    auto s = new Server(e.bin, format("%s/maxmem-%d", e.dir, port), port, "--shards", shards, "--maxmemory", format("%dmb", MB),
            "--maxmemory-policy", policy, "--appendonly", "yes");
    scope (exit) s.stop();
    s.start(true).up;
    auto c = new Client(port, 20.seconds);
    immutable v = "x".repeat(1000).join;
    size_t[] accepted;
    long refused, top;
    foreach (b; iota(0, N, BATCH))
    {
        auto ks = iota(b, b + BATCH);
        immutable kind = b / BATCH % 3;
        R[] r;
        if (kind == 0)
            r = c.many(ks.map!(i => q("SET", k(i), v) ~ (some && i % 2 ? ["EX", "1000"] : [])).array);
        else if (kind == 1 || !refuses) // (scripts never evict: they may be refused)
            r = c.many(ks.map!(i => [q("MULTI"), q("SET", k(i), v), q("EXEC")]).join).drop(2).stride(3)
                .map!(x => x.type == '*' && x.a.length ? x.a[0] : x).array;
        else
            r = c.many(ks.map!(i => q("EVAL", "return redis.call('SET',KEYS[1],ARGV[1])", 1, k(i), v)).array);
        foreach (j, x; r)
            if (x == "OK")
                accepted ~= b + j;
            else if (x.err && !x.s.canFind("OOM"))
                throw new Exception("odd error " ~ x.toString);
        refused = b + BATCH - accepted.length;
        top = max(top, info(c, "used_memory"));
    }
    immutable evicted = info(c, "evicted_keys"), size = c("DBSIZE").num;
    immutable told = format("%d refused, %d evicted, %d accepted, %d left", refused, evicted, accepted.length, size);
    note(format("%s: %d MB at most, %s", mode, top >> 20, told));
    if (top > MB * 1.05 * 2 ^^ 20)
        rep.fail(format("%d MB used", top >> 20));
    auto want = present(c);
    immutable alive = accepted.count!(i => want[i]);
    if (refuses)
    {
        if (evicted || !refused || alive != accepted.length || size != accepted.length)
            rep.fail(format("%s, %d of the accepted are there", told, alive));
    }
    else if (some)
    {
        if (!evicted || !refused) // once only lasting keys are left
            rep.fail(told);
        if (want.count(true) != accepted.length - evicted)
            rep.fail(format("%s: some other key is gone", told));
        immutable lasting = accepted.count!(i => !want[i] && !(i / BATCH % 3 == 0 && i % 2));
        rep.want("keys without a TTL that are gone", lasting, 0);
    }
    else if (refused || evicted != N - size)
        rep.fail(told);
    s.stop();
    c.close();
    s.start().up;
    auto got = present(new Client(port, 20.seconds));
    if (got != want)
        rep.fail(format("after the restart: %d keys back, %d missing", iota(N).count!(i => got[i] && !want[i]), iota(N).count!(i => want[i] && !got[i])));
}

int run(Env e)
{
    string[] all;
    foreach (s; ["1", "4"])
        foreach (p; ["allkeys-lru", "allkeys-random", "volatile-lru", "noeviction"])
            all ~= s ~ ":" ~ p;
    return eachMode(e, all, 1, &one);
}
