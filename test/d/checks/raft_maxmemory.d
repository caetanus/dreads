/// maxmemory on a raft group: the memory stays near the limit, the nodes stay equal. [SHARDS:POLICY,...]
///
/// 3 nodes written far past the limit. With an eviction policy no write is refused, every node
/// drops the same keys, and copies made of a key that is being evicted are the same everywhere;
/// with noeviction writes are refused with OOM, DEL still works and makes room.
module checks.raft_maxmemory;

import threads : hasThreads;
import lib;
import std.range : chunks;

private enum LIMIT = 32 << 20;
private enum WRITERS = 4, ROUNDS = 70; // of 200 keys of 1 KB

private long used(Client c)
{
    immutable s = c("INFO").s;
    auto at = s.findSplitAfter("\r\nused_memory:")[1];
    return at.length ? at.until('\r').array.to!long : -1;
}

/// Every key and its value.
private string[string] everything(ushort port)
{
    auto c = new Client(port);
    scope (exit) c.close();
    string[string] r;
    foreach (part; c("KEYS", "*").a.map!(k => k.s).array.chunks(500))
        foreach (i, v; c.many(part.map!(k => q("GET", k)).array))
            r[part[i]] = v.toString;
    return r;
}

private void write(ushort port, int n, ref long refused)
{
    auto c = new Client(port, 20.seconds);
    immutable v = "x".replicate(1000);
    foreach (b; 0 .. ROUNDS)
    {
        // a counter and a copy of an older key: what they find must be the same on all nodes
        immutable old = format("{%d}k%d.%d", b / 2, n, b / 2 * 200);
        auto a = c.many(iota(200).map!(i => q("SET", format("{%d}k%d.%d", b, n, b * 200 + i), format("%d:%s", b, v))).array
                ~ [q("INCR", format("{%d}n%d", b % (ROUNDS * 2 / 3), n)), q("COPY", old, old ~ "c")]);
        refused += a.count!(x => x.err && x.s.startsWith("OOM"));
        foreach (x; a)
            if (x.err && !x.s.startsWith("OOM"))
                throw new Exception("a write: " ~ x.toString);
    }
}

private bool one(Env e, string what, ushort port)
{
    auto rep = new Report;
    immutable policy = what.split(":")[1];
    long[WRITERS] refused;
    long peak, left;
    auto r = new Raft(e, "rmm", port, what.split(":")[0]);
    scope (exit) r.stopAll();
    try
    {
        immutable at = r.nodes[r.leader].port;
        foreach (n; r.nodes)
            rep.want("CONFIG SET", ask(n.port, q("CONFIG", "SET", "maxmemory-policy", policy), q("CONFIG", "SET", "active-eviction", "yes"),
                    q("CONFIG", "SET", "maxmemory", LIMIT))[2].toString, "OK");
        auto eyes = r.nodes.map!(n => new Client(n.port, 20.seconds)).array;
        bool done;
        auto watch = guard(rep, {
            for (; !done; sleep(20.msecs))
                peak = max(peak, eyes.map!used.maxElement);
        });
        together(rep, () => write(at, 0, refused[0]), () => write(at, 1, refused[1]), () => write(at, 2, refused[2]), () => write(at, 3, refused[3]));
        done = true;
        watch.join();

        // until nobody drops keys any more (a mark of `level` could be refused)
        string[string][3] got;
        size_t[2] differ;
        eventually({
            auto sizes = eyes.map!(c => c("DBSIZE").num).array;
            sleep(100.msecs);
            if (sizes[0] != sizes[1] || sizes[0] != sizes[2] || sizes != eyes.map!(c => c("DBSIZE").num).array)
                return false;
            foreach (i, n; r.nodes)
                got[i] = everything(n.port);
            foreach (i; 1 .. 3)
                differ[i - 1] = (got[0].keys ~ got[i].keys.filter!(k => k !in got[0]).array).count!(k => got[0].get(k, "nil") != got[i].get(k, "nil"));
            return differ[0] == 0 && differ[1] == 0;
        }, 12.seconds);
        if (!got[0].length)
            rep.fail(format("the nodes do not come to rest: %s keys", eyes.map!(c => c("DBSIZE").num)));
        if (differ[0] || differ[1])
            rep.fail(format("nodes differ: %s keys, of %s", differ, got[].map!(g => g.length)));
        left = got[0].length;
        auto now = eyes.map!used.array;
        if (max(peak, now.maxElement) > LIMIT * 3L / 2)
            rep.fail(format("limit %d MB: peak %d MB, at the end %s MB", LIMIT >> 20, peak >> 20, now.map!(u => u >> 20)));
        if (policy == "noeviction")
        {
            if (!refused[].sum)
                rep.fail("no write was refused");
            auto c = new Client(at, 20.seconds);
            if (c.many(got[0].keys[0 .. $ / 2].map!(k => q("DEL", k)).array).any!(a => a.err))
                rep.fail("DEL refused");
            if (!eventually(() => c("SET", "room", "x".replicate(1000)) == "OK", 2.seconds))
                rep.fail("still refused after DEL");
        }
        else
        {
            if (refused[].sum)
                rep.fail(format("%d writes refused", refused[].sum));
            if (now.minElement < LIMIT / 2)
                rep.fail(format("too much was evicted: %s MB left", now.map!(u => u >> 20)));
        }
        if (!r.nodes.all!(n => n.running))
            rep.fail("a node died");
    }
    catch (Exception x)
        rep.fail(x.msg);
    return rep.end(format("%s, %d keys sent, %d left, %d refused, peak %d MB of %d", what, WRITERS * ROUNDS * 200, left, refused[].sum,
            peak >> 20, LIMIT >> 20)) == 0;
}

int run(Env e)
{
    bool ok = true;
    foreach (i, s; e.args.length ? e.args[0].split(",") : ["1:allkeys-lru", "4:allkeys-lru", "1:noeviction", "4:noeviction"] ~ (e.bin.hasThreads ? ["T4:allkeys-lru", "T4:noeviction"] : null))
        ok &= one(e, s, cast(ushort)(e.port + 10 * i));
    return !ok;
}
