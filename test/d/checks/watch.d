/// WATCH: EXEC notices every change to a watched key, on whatever shard, and replies come in the
/// order of the commands. One change at a time over keys of every shard, then a race: many
/// clients increment counters with WATCH, and no increment may be lost. [MODE,...]
module checks.watch;

import lib;
import modes;
import std.random : uniform;

private enum N = 24;

private struct Case
{
    string name;
    string[][] before, after; /// WATCH comes between; `after` by another client. K is the key
    bool abort;
}

private Case[] CASES()
{
    auto S = q("SET", "K", "a"), other = q("SET", "{K}b", 1), field = [q("HSET", "K", "f", 1, "g", 2), q("HPEXPIRE", "K", 40, "FIELDS", 1, "f")];
    return [
        Case("untouched", [S], [], false), Case("read", [S], [q("GET", "K")], false),
        Case("other key written", [S], [q("SET", "zz", 1)], false), Case("write that did nothing", [S], [q("DEL", "nokey")], false),
        Case("set", [S], [q("SET", "K", "b")], true), Case("set to the same", [S], [S], true), Case("del", [S], [q("DEL", "K")], true),
        Case("created", [], [S], true), Case("created and deleted", [], [S, q("DEL", "K")], true),
        Case("append", [S], [q("APPEND", "K", "b")], true), Case("incr", [q("SET", "K", 1)], [q("INCR", "K")], true),
        Case("expire", [S], [q("EXPIRE", "K", 100)], true), Case("hset", [], [q("HSET", "K", "f", 1)], true),
        Case("push and pop", [q("RPUSH", "K", 1)], [q("RPUSH", "K", 2), q("RPOP", "K")], true),
        Case("mset", [S], [q("MSET", "K", "b", "{K}b", "c")], true), Case("rename to", [S, other], [q("RENAME", "{K}b", "K")], true),
        Case("rename from", [S], [q("RENAME", "K", "{K}b")], true), Case("copy to", [S, other], [q("COPY", "{K}b", "K", "REPLACE")], true),
        Case("sort store", [S, q("RPUSH", "{K}b", 1)], [q("SORT", "{K}b", "STORE", "K")], true),
        Case("script", [S], [q("EVAL", "return redis.call('SET',KEYS[1],'q')", 1, "K")], true),
        Case("transaction", [S], [q("MULTI"), q("SET", "K", "b"), q("EXEC")], true),
        Case("blocking pop", [q("RPUSH", "K", 1, 2)], [q("BLPOP", "K", 1)], true),
        Case("flushall", [S], [q("FLUSHALL")], true), Case("flushdb", [S], [q("FLUSHDB")], true),
        Case("ran out", [q("SET", "K", "a", "PX", 40)], [], true), Case("ran out: a field", field, [], true),
        Case("ran out: a field, read", field, [q("HGET", "K", "f")], true),
        // (twice in a second: the second time counts too)
        Case("ran out again", [q("SET", "K", "a", "PX", 5), q("sleep"), q("GET", "K"), q("SET", "K", "a", "PX", 40)], [], true),
        Case("ran out again: a field", [q("HSET", "K", "f", 1, "g", 2), q("HPEXPIRE", "K", 5, "FIELDS", 1, "f"), q("sleep"),
                q("HGET", "K", "f"), q("HSET", "K", "f", 1), q("HPEXPIRE", "K", 40, "FIELDS", 1, "f")], [], true),
        Case("ran out: the last field", [q("HSET", "K", "f", 1), q("HPEXPIRE", "K", 40, "FIELDS", 1, "f")], [], true),
    ];
}

/// What EXEC says to a transaction on the watched key `k`, when that is not as it must be.
private string wrong(const Case c, string k, Client a, Client b)
{
    int life = 40; // (ms: what runs out is written "40")
    string[] on(const string[] cmd) { return cmd.map!(x => x == "K" ? k : x == "{K}b" ? "{" ~ k ~ "}b" : x == "40" ? life.to!string : x).array; }

    immutable expires = c.name.startsWith("ran out");
    for (int tries;; tries++)
    {
        a("DEL", k), a("DEL", "{" ~ k ~ "}b");
        auto t0 = clock;
        foreach (x; c.before)
            if (x == ["sleep"])
                sleep(10.msecs), t0 = clock;
            else
                a(on(x));
        if (a("WATCH", k) != "OK")
            return "WATCH refused";
        // what runs out must still be there when WATCH is answered: where the disk takes its time
        // (raft: each write waits for it) it may not be, and then there is nothing to notice
        if (!expires || clock - t0 < life * .00075)
            break;
        a("UNWATCH");
        if (tries == 50)
            return format("machine too slow for this case (%d ms)", life);
        if (tries % 5 == 4 && life < 1000)
            life *= 2;
    }
    if (expires)
        sleep((life + 20).msecs); // (to look whether it is gone would be to read it)
    foreach (x; c.after)
    {
        auto r = b(on(x));
        if (r.err)
            return format("%s -> %s", x[0], r);
    }
    auto r = a.atomic(q("SET", k, "mine"), q("STRLEN", k));
    return r == (c.abort ? "nil" : "[OK, :4]") ? null : r.toString;
}

private void changes(ushort port, string mode, Report rep)
{
    auto a = new Client(port), b = new Client(port);
    auto ks = N.iota.map!(i => format("k%d", i)).array;
    foreach (c; CASES)
    {
        // threads: no scripts there, and it counts per partition: a change to another key may
        // abort too (never the other way round)
        if (mode == "T4" && ["script", "write that did nothing", "other key written"].canFind(c.name))
            continue;
        string[] bad;
        void look(string k, Client a, Client b)
        {
            if (auto w = wrong(c, k, a, b))
                bad ~= w;
        }

        if (c.name.startsWith("ran out")) // (they wait side by side)
        {
            void delegate()[] jobs;
            foreach (k; ks[0 .. 12])
                (string k) { jobs ~= { look(k, new Client(port), new Client(port)); }; }(k);
            together(rep, jobs);
        }
        else
            foreach (k; ks)
                look(k, a, b);
        if (bad.length)
            rep.fail(format("%s: wrong for %d keys, e.g. %s", c.name, bad.length, bad[0]));
    }
    a("FLUSHALL");
    // an old watch counts even when the key is watched again; UNWATCH, DISCARD and EXEC forget it
    foreach (k; ks)
    {
        void changed() { a("WATCH", k); b("SET", k, 1); }
        void exec(string what, string want, string[][] cmds...) { rep.want(what, a.atomic(cmds).toString, want); }
        auto mine = q("SET", k, "mine");

        changed, a("WATCH", k);
        exec("watched twice", "nil", mine);
        exec("after EXEC", "[OK]", mine);
        changed, a("UNWATCH");
        exec("unwatch", "[OK]", mine);
        changed, a("MULTI"), a("DISCARD");
        exec("discard", "[OK]", mine);
        a("WATCH", k), a("SET", k, 2);
        exec("own write", "nil", mine);
        a("WATCH", k);
        exec("empty transaction", "[]");
        changed;
        exec("empty transaction, changed", "nil");
        changed;
        exec("eval inside", "nil", q("EVAL", "return 1", 1, k));
    }
    // keys of several shards at once: a change to any of them counts
    foreach (k; ks)
    {
        a(q("WATCH") ~ ks), b("SET", k, 5);
        rep.want("many keys", a.atomic(q("SET", ks[0], "mine")).toString, "nil");
    }
    a(q("WATCH") ~ ks);
    rep.want("many keys, untouched", a.atomic(q("SET", ks[0], "mine")).toString, "[OK]");
    // another database
    a("SELECT", 3), b("SELECT", 3);
    foreach (k; ks)
    {
        a("WATCH", k), b("SET", k, 5);
        rep.want("db 3", a.atomic(q("SET", k, "mine")).toString, "nil");
    }
    a("SELECT", 0), b("SELECT", 0);
    // pipelined behind writes of its own
    foreach (k; ks)
        rep.want("pipelined", a.many(q("SET", k, 1), q("WATCH", k), q("GET", k), q("MULTI"), q("INCR", k), q("EXEC"), q("GET", k)).to!string,
                "[OK, OK, 1, OK, QUEUED, [:2], 2]");
}

/// What is answered at once waits for the replies of the commands before it.
private void order(ushort port, Report rep)
{
    auto c = new Client(port);
    foreach (cmds; [[q("MULTI"), q("DISCARD")], [q("WATCH", "x")], [q("UNWATCH")], [q("SELECT", 0)], [q("ACL", "WHOAMI")], [q("PUBLISH", "c", "m")],
            [q("DISCARD")], [q("EXEC")], [q("RESET")], [q("PING")], [q("NOSUCH")], [q("GET")], [q("DBSIZE")], [q("MGET", "a", "b")], [q("CLIENT", "ID")]])
        foreach (i; 0 .. 12)
        {
            auto k = format("o%d", i), v = format("v%d", i);
            c("SET", k, v);
            rep.want(format("GET then %s: the first reply", cmds[0][0]), c.many([q("GET", k)] ~ cmds)[0].toString, v);
        }
    // a refused command too
    c("ACL", "SETUSER", "u", "on", ">p", "~*", "+@all", "-dbsize");
    auto u = new Client(port);
    u("AUTH", "u", "p");
    foreach (i; 0 .. 12)
    {
        auto get = q("GET", format("o%d", i));
        auto r = u.many(get, q("DBSIZE"), get);
        if (r[0] != format("v%d", i) || r[2] != r[0] || !r[1].toString.startsWith("-NOPERM"))
            rep.fail(format("GET then a refused command: %s", r));
    }
    // a user limited to some keys gets whole transactions too
    c("ACL", "SETUSER", "u", "resetkeys", "~k*");
    foreach (i; 0 .. N)
    {
        auto k = format("k%d", i);
        u("WATCH", k), c("SET", k, 1);
        rep.want("limited user, changed", u.atomic(q("SET", k, 2)).toString, "nil");
        rep.want("limited user", u.atomic(q("SET", k, 2), q("GET", k)).toString, "[OK, 2]");
    }
}

/// No increment may be lost, and everyone gets through.
private string race(ushort port, Report rep)
{
    enum KEYS = 6, CLIENTS = 12;
    auto c = new Client(port);
    foreach (i; 0 .. KEYS)
        c("SET", format("r%d", i), 0);
    long[CLIENTS] done, tries;
    int working = CLIENTS;
    immutable end = clock + 2;
    void work(int n)
    {
        scope (exit) working--;
        auto c = new Client(port);
        auto k = format("r%d", n % KEYS);
        while (clock < end)
        {
            immutable v = c.many(q("WATCH", k), q("GET", k))[1].num;
            tries[n]++;
            if (!c.atomic(q("SET", k, v + 1)).nil)
                done[n]++;
            else // in one event loop two can go in step, one losing for ever (against Valkey too)
                sleep(dur!"usecs"(uniform(0, 500)));
        }
    }

    void others() // writes to other keys all the time: they must not starve anyone
    {
        auto c = new Client(port);
        for (int i; working; i += 20)
            c.many(20.iota.map!(j => q("SET", format("n%d", (i + j) % 1000), 1)).array);
    }

    void delegate()[] jobs = [&others];
    foreach (n; 0 .. CLIENTS)
        (int n) { jobs ~= { work(n); }; }(n);
    together(rep, jobs);
    rep.want("race: what the counters say", KEYS.iota.map!(i => c("GET", format("r%d", i)).num).sum, done[].sum);
    if (done[].minElement == 0)
        rep.fail(format("race: a client never got through: %s of %s tries", done, tries));
    return format("race: %d EXECs done of %d", done[].sum, tries[].sum);
}

/// With raft a transaction is some time under way. Who begins to watch its key meanwhile would
/// be refused for sure, and whoever sent it is back first: of two clients after one key, the
/// same one could win each time. So few are refused, and both get through.
private string turns(ushort port, Report rep)
{
    enum PAIRS = 5;
    int[2][PAIRS] won;
    int tries;
    immutable end = clock + 1.5;
    void work(int pair, int who)
    {
        auto c = new Client(port);
        auto k = format("turn%d", pair);
        while (clock < end)
        {
            auto v = c.many(q("WATCH", k), q("GET", k))[1];
            tries++;
            won[pair][who] += !c.atomic(q("SET", k, v.nil ? 1 : v.num + 1)).nil;
        }
    }

    void delegate()[] jobs;
    foreach (i; 0 .. PAIRS * 2)
        (int i) { jobs ~= { work(i / 2, i % 2); }; }(i);
    together(rep, jobs);
    immutable all = won[].map!(w => w[].sum).sum;
    if (won[].any!(w => w[].minElement == 0))
        rep.fail(format("turns: of two clients after one key, one never gets through: %s", won));
    if (tries > all * 5 / 2) // (one in two is refused when both begin together)
        rep.fail(format("turns: %d of %d transactions refused", tries - all, tries));
    return format("turns: %s, %d tries", won, tries);
}

int run(Env e)
{
    return each(e, "watch", ALL, (rep, mode, port, srv) {
        changes(port, mode, rep);
        order(port, rep);
        note(race(port, rep));
        if (mode.startsWith("raft"))
            note(turns(port, rep));
        if (srv is null)
            return;
        // what a transaction wrote is there after a kill
        auto c = new Client(port);
        foreach (i; 0 .. N)
            c.atomic(q("SET", format("d%d", i), "kept"));
        srv.stop();
        srv.start();
        writable(port);
        immutable lost = ask(port, N.iota.map!(i => q("GET", format("d%d", i))).array).count!(r => r != "kept");
        rep.want("transactions lost by kill -9", lost, 0);
    }, "--appendonly", "yes");
}
