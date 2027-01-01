/// A script whose keys live in several partitions, with threads (or in one shard). [MODE,...]
///
/// Nobody sees half of what it did: neither MGET, nor a transaction, nor the log after a kill -9;
/// and it never sees half of an MSET. What it takes in an order of its own does not lock up with
/// those that take them in another. PUBLISH, blocked clients, WATCH, client-side caching and
/// FLUSHALL from a script are as from a client.
module checks.script_parts;

import lib, state, threads;

private enum MOVE = `for i=#KEYS,1,-1 do redis.call('SET',KEYS[i],ARGV[1]) end return redis.call('GET',KEYS[1])`;
private enum LOOK = `local v=redis.call('GET',KEYS[1]) for i=2,#KEYS do if redis.call('GET',KEYS[i])~=v then return 1 end end return 0`;

private string[] eval(A...)(string script, const string[] keys, A args) { return q("EVAL", script, keys.length, keys, args); }

private void whole(ushort port, Report rep)
{
    immutable ks = iota(8).map!(i => format("w%d", i)).array;
    auto c = new Client(port, 20.seconds);
    c(["MSET"] ~ ks.map!(k => [k, "0"]).join);
    immutable end = clock + 2.5;
    void delegate()[] jobs;
    long[string] done;
    void again(string name, void delegate(Client) one)
    {
        jobs ~= {
            auto x = new Client(port, 20.seconds);
            while (clock < end)
            {
                one(x);
                done[name] = done.get(name, 0) + 1;
            }
        };
    }

    void same(string who, R r)
    {
        if (r.a.length != ks.length || r.a.any!(v => v != r.a[0]))
            rep.fail(format("%s saw %s", who, r));
    }

    foreach (w; 0 .. 3)
    {
        (int w) {
            int n, m;
            again("scripts that write", (x) { rep.want("a script reads its own", x(eval(MOVE, ks, format("s%d-%d", w, ++n))).toString, format("s%d-%d", w, n)); });
            again("MSET", (x) { immutable v = format("m%d-%d", w, ++m); x(["MSET"] ~ ks.map!(k => [k, v]).join); });
        }(w);
        again("MGET", (x) { same("MGET", x(["MGET"] ~ ks)); });
        again("scripts that look", (x) { rep.want("a script that saw half", x(eval(LOOK, ks)).toString, ":0"); });
        again("DEL and SET of others", (x) { x("DEL", "o1", "o2", "o3"); x("SET", "o2", 1); });
    }
    together(rep, jobs);
    foreach (name; ["scripts that write", "MSET", "MGET", "scripts that look"])
        if (done.get(name, 0) < 50)
            rep.fail(format("only %d of: %s", done.get(name, 0), name));
}

private void seen(ushort port, Report rep)
{
    auto c = new Client(port, 10.seconds);
    // on whatever threads they are
    auto subs = iota(9).map!(_ => new Client(port, 5.seconds)).array;
    foreach (s; subs)
        s("SUBSCRIBE", "ch");
    rep.want("PUBLISH from a script", c(eval("return redis.call('PUBLISH','ch',ARGV[1])", [], "hi")).toString, ":9");
    foreach (s; subs)
        rep.want("what a subscriber reads", s.read.toString, "[message, ch, hi]");
    rep.want("PUBSUB NUMSUB from a script", c(eval("return redis.call('PUBSUB','NUMSUB','ch')", [])).toString, "[ch, :9]");
    foreach (s; subs)
        s.close;

    foreach (i; 0 .. 12) // who waits for a key a script pushes to, last of all its calls
    {
        auto b = new Client(port, 5.seconds);
        immutable k = format("bl%d", i);
        b.post(q("BLPOP", k, 0));
        if (!eventually(() => c.info("clients", "blocked_clients") == "1"))
            rep.fail("nobody waits");
        c(eval("redis.call('RPUSH',KEYS[1],'v') return redis.call('SET',KEYS[2],1)", [k, "other"]));
        rep.want("BLPOP woken by a script", b.read.toString, format("[%s, v]", k));
        b.close;
    }
    auto w = new Client(port, 5.seconds);
    foreach (i; 0 .. 8)
    {
        immutable k = format("wa%d", i);
        w("WATCH", k);
        c(eval("return redis.call('SET',KEYS[1],1)", [k]));
        rep.want("EXEC after a script wrote", w.atomic(q("PING")).toString, "nil");
        w("WATCH", k);
        c(eval("return redis.call('GET',KEYS[1])", [k]));
        rep.want("EXEC after a script read", w.atomic(q("PING")).toString, "[PONG]");
    }
    // client-side caching
    auto t = new Client(port, 5.seconds);
    t("HELLO", 3);
    t("CLIENT", "TRACKING", "ON");
    foreach (i; 0 .. 6)
    {
        immutable k = format("tr%d", i);
        t("GET", k);
        c(eval("return redis.call('SET',KEYS[1],1)", [k]));
        rep.want("told of a script's write", t.read.toString.canFind(k), true);
        t(eval("return redis.call('GET',KEYS[1])", [k]));
        c("SET", k, 2);
        rep.want("told of what its script had read", t.read.toString.canFind(k), true);
    }
    t.close;
}

private void logged(Env e, string mode, ushort port, Report rep)
{
    auto s = new Server(e.bin, format("%s/scrparts-%s", e.dir, mode), port, mode.options ~ ["--appendonly", "yes"]);
    scope (exit) s.stop();
    s.start(true).up;
    whole(port, rep);
    seen(port, rep);

    // FLUSHALL between a script's own writes, and those of others before it
    auto c = new Client(port, 10.seconds);
    c.many(iota(100).map!(i => q("SET", format("f%d", i), "old")).array);
    immutable script = `for i=0,9 do redis.call('SET','f'..i,'mid') end redis.call('FLUSHALL')
for i=5,14 do redis.call('SET','f'..i,'new') end return redis.call('DBSIZE')`;
    rep.want("a script with a FLUSHALL inside", c(eval(script, [])).toString, ":10");
    s.stop();
    s.start(false).up;
    c = new Client(port, 10.seconds);
    rep.want("after a kill -9", c.many(iota(16).map!(i => q("GET", format("f%d", i))).array).map!(r => r.toString).array,
            iota(16).map!(i => i >= 5 && i < 15 ? "new" : "nil").array);
    rep.want("DBSIZE after it", c("DBSIZE").toString, ":10");

    // killed amid scripts: each is there whole or not at all, and those that were answered are
    immutable ks = iota(6).map!(i => format("k%d", i)).array;
    foreach (round; 0 .. 3)
    {
        long[4] told;
        void delegate()[] jobs;
        foreach (w; 0 .. 4)
            (int w) {
                jobs ~= {
                    auto x = new Client(port, 5.seconds);
                    immutable mine = ks.map!(k => format("%s-%d", k, w)).array;
                    try
                        for (long n = round * 1_000_000L + 1;; n++)
                        {
                            x(eval(MOVE, mine, n));
                            told[w] = n;
                        }
                    catch (Exception)
                    {
                    }
                };
            }(w);
        jobs ~= { sleep(400.msecs); s.stop(); };
        together(rep, jobs);
        Client.closeAll();
        s.start(false).up;
        c = new Client(port, 10.seconds);
        foreach (w; 0 .. 4)
        {
            auto r = c(["MGET"] ~ ks.map!(k => format("%s-%d", k, w)).array);
            if (told[w] == 0 || r.a.any!(v => v != r.a[0]) || r.a[0].s.to!long < told[w])
                rep.fail(format("killed amid scripts: %s, the last answer was %d", r, told[w]));
        }
    }
}

int run(Env e)
{
    bool ok = true;
    foreach (i, mode; e.args.length ? e.args[0].split(",") : e.withThreads("1"))
    {
        auto rep = new Report;
        try
            logged(e, mode, cast(ushort)(e.port + i), rep);
        catch (Exception x)
            rep.fail(x.msg);
        Client.closeAll();
        ok &= rep.end(mode) == 0;
    }
    return !ok;
}
