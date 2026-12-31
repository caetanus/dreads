/// A transaction acknowledged by a raft leader is on every node, and survives it. [SHARDS,...]
///
/// 3 nodes: MULTI/EXEC over keys of every shard (reads, writes, GETEX), and the commands that
/// change something without being in the write table, compared on the followers; no node ever
/// shows half of a transaction; clients that WATCH and add while a follower is wiped and comes
/// back from a snapshot, after which all nodes have the same counters, and no increment is
/// lost; then the leader is killed and the new one is asked. 10 ports for each shard count.
module checks.raft_tx;

import threads : hasThreads;
import lib;
import core.atomic;

private enum N = 48;

private string key(string pre, int i, string post = "") { return format("{%s%d}%s", pre, i, post); }

/// Every transaction of the first part, as one node has it.
private string[] state(Client c)
{
    string[][] cmds;
    foreach (i; 0 .. N)
        cmds ~= [q("GET", format("t%d", i)), q("GET", key("t", i, "n")), q("LRANGE", key("t", i, "l"), 0, -1),
            q("TTL", key("t", i, "x")), q("GET", format("p%d", i))];
    auto r = c.many(cmds);
    string[] o;
    foreach (i; 0 .. N)
    {
        auto x = r[i * 5 .. i * 5 + 5];
        o ~= format("%s %s %s %s %s", x[0], x[1], x[2], x[3].num > 0, x[4]);
    }
    return o;
}

/// Both keys are always written together: every node shows them equal.
private void halves(Raft r, int lead, Report rep)
{
    immutable end = clock + 2;
    shared int torn;
    auto seen = new int[r.nodes.length];

    void write(int n)
    {
        auto c = r.client(lead);
        for (int i = 1; clock < end; i++)
            c.atomic(q("SET", "{h}a", format("%d.%d", n, i)), q("SET", "{h}b", format("%d.%d", n, i)));
    }

    void look(int p)
    {
        auto c = r.client(p);
        bool[string] values;
        while (clock < end)
            foreach (x; c.many(iota(10).map!(_ => q("MGET", "{h}a", "{h}b")).array))
            {
                values[x.a[0].toString] = true;
                if (x.a[0] != x.a[1])
                    atomicOp!"+="(torn, 1);
            }
        seen[p] = cast(int) values.length;
    }

    void delegate()[] jobs;
    foreach (n; 0 .. 3)
        (int n) { jobs ~= () => write(n); jobs ~= () => look(n); }(n);
    together(rep, jobs);
    rep.want("half a transaction seen", atomicLoad(torn), 0);
    if (seen.minElement < 5)
        rep.fail(format("values seen by each node: %s", seen));
}

/// Keys all over the shards: transactions run whole and in one order, WATCH covers all its keys.
private void across(Raft r, int lead, Report rep)
{
    auto ks = iota(12).map!(i => format("x%d", i)).array, acc = iota(6).map!(i => format("m%d", i)).array;
    auto c = r.client(lead);
    rep.want("EXEC across shards", c.atomic(acc.map!(k => q("SET", k, 100)).array ~ [q("LPUSH", acc[0], 1),
            q("INCRBY", acc[1], 0), q("STRLEN", acc[2]), q("HGETALL", "none")]).toString,
        "[OK, OK, OK, OK, OK, OK, -WRONGTYPE Operation against a key holding the wrong kind of value, :100, :3, []]");
    c("DEL", "ix");
    c.atomic(q("FT.CREATE", "ix", "SCHEMA", "t", "TAG"), q("SET", "x", 1), q("SET", "y", 1));
    c.many(iota(40).map!(i => q("HSET", format("doc%d", i), "t", "a")).array);
    auto ear = r.client(lead);
    ear("SUBSCRIBE", "done");
    immutable end = clock + 3;
    auto told = new int[3], heard = new int[3], moved = new int[4];

    void write(int n)
    {
        auto x = r.client(lead);
        immutable me = "pqr"[n .. n + 1];
        while (clock < end)
        {
            auto a = x.atomic([q("PUBLISH", "done", me)] ~ ks.map!(k => q("APPEND", k, me)).array ~ [q("ZADD", "rl", 1, me),
                    q("PUBLISH", "done", me), q("ZREMRANGEBYSCORE", "rl", 0, 1), q("GEOADD", "g", 1, 1, me), q("HGETALL", "none")]).a;
            told[n] += 2;
            if (a.length != ks.length + 6 || a[0] != ":1" || a[$ - 4] != ":1" || a[$ - 3] != ":1" || a[$ - 1] != "[]"
                    || a[1 .. $ - 4].any!(y => y.type != ':' || y == ":0"))
                return rep.fail("EXEC with PUBLISH: " ~ a.to!string.cut);
        }
    }

    void move(int n)
    {
        auto x = r.client(lead);
        for (int i = n + 1; clock < end; i++)
        {
            immutable a = acc[i % 6], b = acc[(i * 5 + 1 + n) % 6];
            if (a == b)
                continue;
            auto v = x.many(q("WATCH", a, b), q("GET", a), q("GET", b));
            moved[n] += !x.atomic(q("SET", a, v[1].num - 1), q("SET", b, v[2].num + 1)).nil;
        }
    }

    auto listener = guard(rep, {
        for (;;)
        {
            auto m = ear.read().a[2].s;
            if (m == "end")
                return;
            immutable i = "pqr".countUntil(m);
            if (i < 0)
                rep.fail("heard " ~ m);
            else
                heard[i]++;
        }
    });
    void delegate()[] jobs;
    foreach (n; 0 .. 3)
        (int n) { jobs ~= () => write(n); }(n);
    foreach (n; 0 .. 4)
        (int n) { jobs ~= () => move(n); }(n);
    together(rep, jobs);
    auto x = r.client(lead); // one that does not run says nothing
    x.many(q("WATCH", "x"), q("GET", "x"));
    c("SET", "x", 2);
    rep.want("EXEC after another's SET", x.atomic(q("PUBLISH", "done", "never"), q("SET", "x", 3)).toString, "nil");
    c("PUBLISH", "done", "end");
    listener.join();
    rep.want("PUBLISH in EXEC, heard", heard, told);
    if (moved.minElement == 0)
        rep.fail(format("across shards: moved %s", moved));
    r.level;
    foreach (p; 0 .. 3)
    {
        auto y = r.client(p);
        rep.want(format("node %d: orders of the same writes", p), y.many(ks.map!(k => q("GET", k)).array).map!(v => v.s).array.sort.uniq.walkLength, 1);
        rep.want(format("node %d: sum", p), y.many(acc.map!(k => q("GET", k)).array).map!(v => v.num).sum, 600);
        rep.want(format("node %d: FT.SEARCH", p), y("FT.SEARCH", "ix", "@t:{a}", "LIMIT", 0, 0).toString, "[:40]");
    }
}

/// WATCH, GET, SET + 1, while a follower loses everything and is given a snapshot.
private int adding(Raft r, int lead, Report rep)
{
    auto keys = iota(5).map!(i => format("c%d", i)).array;
    auto done = new shared int[10];
    shared bool enough;
    auto c = r.client(lead);
    foreach (k; keys)
        c("SET", k, 0);

    void work(int n)
    {
        auto x = r.client(lead);
        while (!atomicLoad(enough))
        {
            auto v = x.many(q("WATCH", keys[n % 5]), q("GET", keys[n % 5]))[1];
            if (!x.atomic(q("SET", keys[n % 5], v.num + 1)).nil)
                atomicOp!"+="(done[n], 1);
        }
    }

    Task[] ts;
    foreach (n; 0 .. 10)
        (int n) { ts ~= guard(rep, () => work(n)); }(n);
    scope (exit)
    {
        atomicStore(enough, true);
        foreach (t; ts)
            t.join();
    }
    bool goOn(int more) // each has added `more` again
    {
        auto from = iota(10).map!(i => atomicLoad(done[i])).array;
        return eventually(() => iota(10).all!(i => atomicLoad(done[i]) >= from[i] + more));
    }

    if (!goOn(20))
        rep.fail("some client never adds");
    auto f = r.nodes[lead == 0 ? 1 : 0];
    f.stop();
    if (!goOn(5))
        rep.fail("no progress with a follower gone");
    r.compact(lead);
    f.start(true);
    if (!eventually(() => !ask(f.port, q("GET", "c0"))[0].nil))
        rep.fail("the wiped follower did not come back");
    if (!goOn(20))
        rep.fail("no progress after the follower came back");
    atomicStore(enough, true);
    foreach (t; ts)
        t.join();
    ts = null;
    r.level;
    auto want = iota(5).map!(k => (done[k] + done[k + 5]).to!string).array;
    foreach (p; 0 .. 3)
        rep.want(format("WATCH and add, node %d", p), r.client(p).many(keys.map!(k => q("GET", k)).array).map!(v => v.toString).array, want);
    return iota(10).map!(i => atomicLoad(done[i])).sum;
}

private int one(Env e, string sh, ushort port)
{
    auto rep = new Report;
    int added;
    auto r = new Raft(e, "rtx", port, sh);
    scope (exit) r.stopAll();
    try
    {
        immutable lead = r.leader;
        auto c = r.client(lead);
        foreach (i; 0 .. N)
        {
            rep.want(format("EXEC %d", i), c.atomic(q("SET", format("t%d", i), "v"), q("INCR", key("t", i, "n")), q("GET", key("t", i, "n")),
                    q("RPUSH", key("t", i, "l"), 1, 2, 3), q("SET", key("t", i, "x"), 1), q("GETEX", key("t", i, "x"), "EX", 1000)).toString,
                "[OK, :1, 1, :3, OK, 1]");
            c("SET", format("p%d", i), "v");
        }
        // commands outside the write table that change something all the same
        string[][] taken;
        foreach (i; 0 .. N / 4)
            foreach (how; ["plain", "script"])
            {
                auto k = "shlz".map!(x => key(how, i, x.to!string)).array;
                string[] f(string[] cmd) { return how == "plain" ? cmd : q("EVAL", "return redis.call(unpack(ARGV))", 1, cmd[1]) ~ cmd; }

                c.many(q("SET", k[0], "v"), q("HSET", k[1], "f", "v"), q("RPUSH", k[2], 1, 2, 3, 4), q("ZADD", k[3], 1, "a", 2, "b"));
                c.many(f(q("GETEX", k[0], "EX", 900)), f(q("HGETEX", k[1], "EX", 900, "FIELDS", 1, "f")), f(q("BLPOP", k[2], 1)), f(q("BZPOPMIN", k[3], 1)));
                c("EVAL", "return redis.call('BLMOVE',KEYS[1],KEYS[2],'LEFT','LEFT',1)", 2, k[2], k[2] ~ "d");
                taken ~= k;
            }
        r.level;
        immutable want = format("v 1 [1, 2, 3] true v");
        foreach (p; 0 .. 3)
        {
            auto x = r.client(p);
            foreach (k; taken)
            {
                auto g = x.many(q("TTL", k[0]), q("HTTL", k[1], "FIELDS", 1, "f"), q("LRANGE", k[2], 0, -1), q("LLEN", k[2] ~ "d"), q("ZCARD", k[3]));
                rep.want(format("node %d (leader %d), %s", p, lead, k[0]), format("%s %s %s %s %s", g[0].num > 800,
                        g[1].a.length == 1 && g[1].a[0].num > 800, g[2], g[3], g[4]), "true true [3, 4] :1 :1");
            }
            foreach (i, s; state(x))
                rep.want(format("node %d (leader %d), transaction %d", p, lead, i), s, want);
        }
        halves(r, lead, rep);
        across(r, lead, rep);
        added = adding(r, lead, rep);
        r.nodes[lead].stop();
        rep.want("transactions lost with the leader", state(r.client(r.leader)).count!(s => s != want), 0);
    }
    catch (Exception x)
        rep.fail(x.msg);
    return rep.end(format("%s shard(s), %d added", sh, added));
}

int run(Env e)
{
    auto counts = e.args.length ? e.args[0].split(",") : ["1", "4"] ~ (e.bin.hasThreads ? ["T4"] : null);
    auto rc = new int[counts.length];
    auto rep = new Report;
    void delegate()[] jobs;
    foreach (i, s; counts)
        (size_t i, string s) { jobs ~= { rc[i] = one(e, s, cast(ushort)(e.port + 10 * i)); }; }(i, s);
    together(rep, jobs);
    return rc.sum + (rep.ok ? 0 : rep.end("raft_tx"));
}
