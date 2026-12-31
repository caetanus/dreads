/// Which keys go when the memory is full: those that the policy names. [SHARDS:POLICY,...]
///
/// Half of the keys are to be kept by what the policy looks at (written last, read more often, that
/// expire later) and the others not; past the limit most of what went must be of the others. Also
/// what OBJECT FREQ/IDLETIME tell, and that CONFIG SET takes all of what it is given or nothing.
module checks.eviction;

import lib, raw, threads;
import std.string : toUpper;

private enum N = 4000; // keys of each half, of 1 KB

private long info(Client c, string field)
{
    return c("INFO").s.findSplitAfter("\r\n" ~ field ~ ":")[1].until('\r').to!string.to!long;
}

private long alive(Client c, string half)
{
    return c.many(iota(N).map!(i => q("EXISTS", half ~ i.to!string)).array).count!(r => r == ":1");
}

private void one(Env e, string mode, ushort port, Report rep)
{
    immutable shards = mode.findSplit(":")[0], policy = mode.findSplit(":")[2];
    auto s = new Server(e.bin, format("%s/evict-%d", e.dir, port), port, ["--dir", "."]
            ~ (shards[0] == 'T' ? ["--threads", shards[1 .. $]] : ["--shards", shards]));
    scope (exit) s.stop();
    s.start(true).up;
    auto c = new Client(port, 20.seconds);
    immutable v = "x".replicate(1000), lfu = policy.endsWith("lfu"), ttl = policy.endsWith("ttl");

    string setting(string name)
    {
        auto r = c("CONFIG", "GET", name);
        return r.a.length == 2 ? r.a[1].s : r.toString;
    }

    // before anything: an object that nobody read is as old as it is
    c("SET", "young", "v");
    c("RPUSH", "ylist", "a");
    foreach (k; ["young", "ylist"])
        if (c("OBJECT", "IDLETIME", k).num > 2)
            rep.fail(k ~ " was just made and is told to be idle for " ~ c("OBJECT", "IDLETIME", k).toString);
    c("DEL", "young");
    c("DEL", "ylist");

    rep.want("the policy in capitals", c("CONFIG", "SET", "maxmemory-policy", policy.toUpper).s, "OK");
    rep.want("the policy", setting("MAXMEMORY-POLICY"), policy);
    void fill(string half, string life)
    {
        foreach (b; iota(0, N, 500))
            c.many(iota(b, b + 500).map!(i => q("SET", half ~ i.to!string, v) ~ (ttl ? ["EX", life] : [])).array);
    }

    // (LRU: `keep` is written last and never read; else `keep` is there first)
    immutable first = lfu || ttl ? "keep" : "lose", second = lfu || ttl ? "lose" : "keep";
    fill(first, "10000");
    if (lfu)
    {
        foreach (_; 0 .. 60)
            foreach (b; iota(0, N, 500))
                c.many(iota(b, b + 500).map!(i => q("GET", "keep" ~ i.to!string)).array);
        immutable f = c("OBJECT", "FREQ", "keep1").num;
        if (f <= 5 || f > 30)
            rep.fail(format("60 reads count as %d", f));
    }
    else
        sleep(2500.msecs);
    fill(second, "1000");
    if (lfu)
        rep.want("the count of a new key", c("OBJECT", "FREQ", "lose1").num, 5);
    immutable size = c("DBSIZE").num;
    rep.want("keys", size, 2 * N);
    // three quarters of it fit (each partition of T mode tells its own)
    c("CONFIG", "SET", "maxmemory-samples", "10");
    c("CONFIG", "SET", "maxmemory", "7mb");
    foreach (_; 0 .. 100) // (writes make room, each shard on its own; the same keys, soon gone)
        c.many(iota(64).map!(i => q("SET", format("w%d", i), "1", "PX", "1")).array);
    immutable kept = alive(c, "keep"), lost = N - alive(c, "lose"), gone = 2 * N - kept - (N - lost);
    note(format("%s: %d of %d kept, %d of the others went", mode, kept, N, lost));
    if (gone < N / 10)
        rep.fail(format("only %d keys went: nothing tested", gone));
    else if (N - kept > gone / 10)
        rep.fail(format("%d keys went, %d of them were to stay", gone, N - kept));

    // CONFIG SET: all or nothing
    c("CONFIG", "SET", "maxmemory", "0");
    foreach (bad; [["maxmemory", "1gb", "nosuch", "1"], ["maxmemory", "1gb", "maxmemory-policy", "foo"],
            ["maxmemory", "1gb", "maxmemory", "2gb"], ["maxmemory", "1gb", "hash-max-listpack-entries", "-1"],
            ["maxmemory", "1gb", "notify-keyspace-events", "?"], ["maxmemory", "1gb", "maxmemory-samples", "0"]])
    {
        if (!c.many(["CONFIG", "SET"] ~ bad)[0].err)
            rep.fail(format("%s was taken", bad));
        rep.want(format("maxmemory after %s", bad), setting("maxmemory"), "0");
    }
}

int run(Env e)
{
    string[] all;
    foreach (s; e.withThreads("1", "4"))
        foreach (p; ["allkeys-lru", "allkeys-lfu", "volatile-ttl"])
            all ~= s ~ ":" ~ p;
    return eachMode(e, all, 1, &one);
}
