/// maxmemory with --threads: the limit is that of the whole keyspace, whatever its keys. [MODE,...]
///
/// Values of very different sizes, all in one slot or in many, written by many clients at once in every
/// way there is; what a transaction or a script wrote is there when it ends. The limit may be changed
/// while they write, and when all is deleted there is room again.
module checks.threads_memory;

import lib, state, threads;

private enum MB = 1 << 20;

private long used(Client c) { return c.info("memory", "used_memory").to!long; }

private void work(ushort port, Report rep, bool aof)
{
    auto c = new Client(port, 20.seconds);
    immutable big = "x".replicate(3 * MB), some = "y".replicate(700);

    // one key may take most of it (a share of a partition would be half a megabyte)
    rep.want("limit", c("CONFIG", "SET", "maxmemory", "32mb", "maxmemory-policy", "noeviction").toString, "OK");
    foreach (i; 0 .. 9)
        rep.want("a big value", c("SET", "{one}" ~ i.to!string, big).toString, "OK");
    size_t n;
    while (n < 20 && !c("SET", "{one}more" ~ n.to!string, big).err)
        n++;
    if (n == 0 || n > 3)
        rep.fail(format("%d more big values fit", n));
    rep.want("refused in EXEC", c.atomic(q("SET", "a", 1)).toString.canFind("OOM"), true);
    rep.want("refused in a script", c("EVAL", "return redis.call('SET','a',1)", 0).toString.canFind("OOM"), true);
    rep.want("refused, a script with flags", c("EVAL", "#!lua\nreturn 1", 0).toString.canFind("OOM"), true);
    rep.want("refused, MSET", c("MSET", "a", 1, "b", 2).toString.canFind("OOM"), true);
    rep.want("a read", c("STRLEN", "{one}1").toString, format(":%d", big.length));
    rep.want("a removal", c("DEL", "{one}1", "{one}2").toString, ":2");
    rep.want("there is room again", c("SET", "a", 1).toString, "OK");
    rep.want("and in a script", c("EVAL", "return redis.call('SET','a',1)", 0).toString, "OK");
    c("FLUSHALL");

    // everybody writes; nobody is refused, and what one step wrote is there at its end
    rep.want("policy", c("CONFIG", "SET", "maxmemory-policy", "allkeys-lru", "maxmemory", "16mb").toString, "OK");
    immutable end = clock + 5;
    long top, wrote;
    void delegate()[] jobs;
    foreach (w; 0 .. 10)
        (int w) {
            jobs ~= {
                auto x = new Client(port, 20.seconds);
                for (int i; clock < end; i++, wrote++)
                {
                    immutable id = format("%d-%d", w, i);
                    string[] ks = iota(8).map!(j => format("k%s-%d", id, j)).array;
                    final switch (w % 5)
                    {
                    case 0:
                        foreach (r; x.many(ks.map!(k => q("SET", k, some)).array))
                            rep.want("SET", r.toString, "OK");
                        break;
                    case 1:
                        rep.want("MSET", x(["MSET"] ~ ks.map!(k => [k, some]).join).toString, "OK");
                        break;
                    case 2:
                        rep.want("a script's own", x("EVAL", "for i,k in ipairs(KEYS) do redis.call('SET',k,ARGV[1]) end return redis.call('EXISTS',unpack(KEYS))",
                                ks.length, ks, some).toString, ":8");
                        break;
                    case 3:
                        auto t = ks.map!(k => "{" ~ id ~ "}" ~ k).array;
                        rep.want("a transaction's own", x.atomic(t.map!(k => q("SET", k, some)).array ~ (["EXISTS"] ~ t)).a[$ - 1].toString, ":8");
                        break;
                    case 4:
                        x("RPUSH", "list" ~ id, some, some, some);
                        x("SET", "big" ~ id, big[0 .. i * 7919 % 400_000]);
                        rep.want("GET", x("GET", "nothing").toString, "nil");
                    }
                }
            };
        }(w);
    jobs ~= {
        auto x = new Client(port, 20.seconds);
        foreach (i; 0 .. 1000)
        {
            if (clock >= end)
                break;
            if (i % 20 == 10)
                x("CONFIG", "SET", "maxmemory", "12mb");
            else if (i % 20 == 0)
                x("CONFIG", "SET", "maxmemory", "16mb");
            // (INFO adds the partitions up one by one: what goes from one and comes to another meanwhile may
            // count twice. What is really too much is there at the next look too.)
            auto now = used(x);
            foreach (_; 0 .. 5)
                if (now > 17 * MB)
                    now = min(now, used(x));
            top = max(top, now);
            sleep(20.msecs);
        }
    };
    together(rep, jobs);
    immutable evicted = c.info("stats", "evicted_keys").to!long;
    note(format("%d steps, %d keys evicted, %.1f MB at most", wrote, evicted, double(top) / MB));
    if (wrote < 500 || evicted < 1000)
        rep.fail("nothing tested");
    if (top > 17 * MB) // (what is being written comes on top)
        rep.fail(format("%.1f MB used of 16", double(top) / MB));

    c("CONFIG", "SET", "maxmemory", "8mb");
    c("SET", "last", 1);
    if (used(c) > 8 * MB)
        rep.fail(format("%.1f MB used of 8", double(used(c)) / MB));
    if (used(c) < 5 * MB)
        rep.fail(format("only %.1f MB used of 8", double(used(c)) / MB));
}

private void one(Env e, string mode, ushort port, Report rep)
{
    foreach (aof; [false, true])
    {
        auto s = new Server(e.bin, format("%s/thrmem-%s-%s", e.dir, mode, aof), port, mode.options
                ~ (aof ? ["--appendonly", "yes", "--maxmemory", "64mb"] : []));
        scope (exit) s.stop;
        s.start(true).up;
        work(port, rep, aof);
        if (!aof)
            continue;
        auto c = new Client(port, 20.seconds);
        immutable was = c("DBSIZE").num;
        s.stop;
        s.opts = mode.options ~ ["--appendonly", "yes", "--maxmemory", "8mb"]; // (as it was set to at last)
        s.start(false).up;
        c = new Client(port, 20.seconds);
        rep.want("keys after a kill -9", c("DBSIZE").num, was);
        rep.want("the last", c("GET", "last").toString, "1");
        c("SET", "more1", "z".replicate(3 * MB)); // (whoever was under the limit may write once)
        rep.want("the limit counts what the log had", c("SET", "more2", "z".replicate(3 * MB)).toString.canFind("OOM"), true);
        c("CONFIG", "SET", "maxmemory-policy", "allkeys-lru");
        rep.want("and room is made", c("SET", "more", "z".replicate(3 * MB)).toString, "OK");
        if (used(c) > 9 * MB + 3 * MB)
            rep.fail(format("%.1f MB used of 8", double(used(c)) / MB));
    }
}

int run(Env e)
{
    bool ok = true;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : e.withThreads("1"))
    {
        auto rep = new Report;
        try
            one(e, mode, cast(ushort)(e.port + i), rep);
        catch (Exception x)
            rep.fail(x.msg);
        Client.closeAll();
        ok &= rep.end(mode) == 0;
    }
    return !ok;
}
