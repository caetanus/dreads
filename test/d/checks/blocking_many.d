/// More clients wait than any fixed list holds, each for its own key: whatever fills a key wakes
/// the one who waits for it, at once, and those that leave are forgotten. [MODE,...]
module checks.blocking_many;

import lib;
import modes, state;

private enum MANY = 1400;

private struct Way
{
    string name;
    string[][] fill; /// K is the key, S another of the same shard
    string[][] waits = [["BLPOP", "K", "0"]]; /// each by a client of its own, in this order
    string[] want = ["x"]; /// is in what each gets; null: nothing yet
}

private Way[] WAYS()
{
    auto list = q("RPUSH", "S", "x"), zset = q("ZADD", "S", 1, "x");
    auto pop = [q("BZPOPMIN", "K", 0)];
    return [
        Way("rpush", [q("RPUSH", "K", "x")]), Way("lmove", [list, q("LMOVE", "S", "K", "LEFT", "RIGHT")]),
        Way("rename", [list, q("RENAME", "S", "K")]), Way("copy", [list, q("COPY", "S", "K")]),
        Way("sort", [list, q("SORT", "S", "ALPHA", "STORE", "K")]), Way("script", [q("EVAL", "redis.call('RPUSH',KEYS[1],'x')", 1, "K")]),
        Way("transaction", [q("MULTI"), q("SET", "S", 1), q("RPUSH", "K", "x"), q("EXEC")]),
        Way("after a string", [q("SET", "K", 1), q("DEL", "K"), q("RPUSH", "K", "x")]),
        Way("two of a key", [q("RPUSH", "K", "x", "y")], [q("BLPOP", "K", 0), q("BLPOP", "K", 0)], ["x", "y"]),
        Way("the second key", [q("RPUSH", "K", "x")], [q("BLPOP", "S", "K", 0)]), Way("blmpop", [q("RPUSH", "K", "x")], [q("BLMPOP", 0, 1, "K", "LEFT")]),
        Way("moved on", [q("RPUSH", "K", "x")], [q("BLMOVE", "K", "S", "LEFT", "LEFT", 0), q("BLPOP", "S", 0)], ["x", "x"]),
        Way("another kind first", [q("RPUSH", "K", "x")], [q("BZPOPMIN", "K", 0), q("BLPOP", "K", 0)], [null, "x"]),
        Way("a list first", [q("ZADD", "K", 1, "x")], [q("BLPOP", "K", 0), q("BZPOPMIN", "K", 0)], [null, "x"]),
        Way("zadd", [q("ZADD", "K", 1, "x")], pop), Way("zrangestore", [zset, q("ZRANGESTORE", "K", "S", 0, -1)], pop),
        Way("zunionstore", [zset, q("ZUNIONSTORE", "K", 1, "S")], pop), Way("geoadd", [q("GEOADD", "K", 1, 1, "x")], pop),
    ];
}

private string[] on(const string[] cmd, string k) { return cmd.map!(x => x == "K" ? k : x == "S" ? "{" ~ k ~ "}s" : x).array; }

private void check(Report rep, string mode, ushort port, Server)
{
    auto a = new Client(port);
    auto ways = WAYS.filter!(w => mode != "T4" || w.name != "script").array; // (threads: no scripts there)
    long blocked()
    {
        auto s = a("INFO", "clients").s.find("blocked_clients:");
        return s.length ? s["blocked_clients:".length .. $].until('\r').to!string.to!long : -1;
    }

    foreach (round; 0 .. 2)
    {
        Client[][] cs;
        size_t n;
        foreach (i; 0 .. MANY)
        {
            cs ~= null;
            foreach (w; ways[i % $].waits)
            {
                auto c = new Client(port, 2.seconds);
                c.post(w.on(format("w%d", i)));
                cs[i] ~= c;
                n++;
                // the first of a key is the first to get something
                if (ways[i % $].waits.length > 1 && !eventually(() => blocked == n, 10.seconds, dur!"usecs"(50))) // (hundreds of times)
                    return rep.fail(format("%d wait, not %d", blocked, n));
            }
        }
        if (!eventually(() => blocked == n))
            return rep.fail(format("%d wait, not %d", blocked, n));
        // a third goes away: what comes for them stays, and nobody else is disturbed
        foreach (i; 0 .. MANY)
            if (i % 3 == round)
                foreach (c; cs[i])
                {
                    c.close();
                    n--;
                }
        if (!eventually(() => blocked == n))
            return rep.fail(format("%d wait, not %d, after some left", blocked, n));
        size_t[string] late;
        string example;
        foreach (i; 0 .. MANY)
        {
            auto w = ways[i % $];
            immutable k = format("w%d", i);
            foreach (x; w.fill)
            {
                auto r = a(x.on(k));
                if (r.err)
                    rep.fail(format("%s: %s", w.name, r));
            }
            if (i % 3 == round)
                continue;
            foreach (j, c; cs[i])
            {
                if (w.want[j] is null)
                    continue;
                string got;
                try
                    got = c.read().toString;
                catch (Exception e)
                    got = "nothing";
                if (!got.canFind(w.want[j]))
                {
                    late[w.name]++;
                    example ~= format("%s%s of %d: %s", example.length ? "; " : "", w.waits[j].on(k), j, got);
                    if (late.byValue.sum > 3)
                        return rep.fail(format("not woken, or not in turn: %s, e.g. %s", late, example));
                }
            }
        }
        if (late.length)
            rep.fail(format("not woken, or not in turn: %s, e.g. %s", late, example));
        a("FLUSHALL");
        foreach (c; cs.join)
            c.close();
        if (!eventually(() => blocked == 0))
            rep.fail(format("%d still wait", blocked));
    }
    elsewhere(rep, mode, port);
}

/// Who waits in another database than the one served is woken by what gets there.
private void elsewhere(Report rep, string mode, ushort port)
{
    auto a = new Client(port), b = new Client(port, 2.seconds);
    scope (exit)
    {
        a.close();
        b.close();
    }
    b("SELECT", 1);
    auto push = q("RPUSH", "l", "v");
    string[][][string] ways = ["MOVE": [push, q("MOVE", "l", 1)],
        "MOVE in a transaction": [push, q("MULTI"), q("MOVE", "l", 1), q("EXEC")],
        "MOVE in a script": [push, q("EVAL", "return redis.call('MOVE', KEYS[1], 1)", 1, "l")],
        "a script that selects": [q("EVAL", "redis.call('SELECT', 1) return redis.call('RPUSH', KEYS[1], 'v')", 1, "l")],
        "a transaction that selects": [q("MULTI"), q("SELECT", 1), push, q("SELECT", 0), q("EXEC")]];
    ways["COPY"] = [push, q("COPY", "l", "l", "DB", 1), q("DEL", "l")];
    if (mode.endsWith("1")) // (with shards it is refused)
        ways["SWAPDB"] = [push, q("SWAPDB", 0, 1)];
    if (mode == "T4") // (no scripts there)
    {
        ways.remove("MOVE in a script");
        ways.remove("a script that selects");
    }
    foreach (name, cmds; ways)
    {
        b.post(q("BLPOP", "l", 0));
        eventually(() => a.info("clients", "blocked_clients") == "1");
        string said;
        foreach (c; cmds)
            said = a.many([c])[0].toString;
        try
            rep.want(name, b.read().toString.canFind("v"), true);
        catch (Exception)
            return rep.fail(format("%s, answered %s, does not wake who waits in the other database", name, said));
    }
}

int run(Env e) { return each(e, "blocking_many", ALL, (r, m, p, s) => check(r, m, p, s)); }
