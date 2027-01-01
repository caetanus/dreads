/// CLIENT TRACKING: a client that keeps copies is told of every change to what it read, whoever
/// makes it, however, and on whatever shard; never before the reply that carried the old value.
/// [MODE,...] (another MODE: the server already at the port)
module checks.tracking;

import lib;
import modes;
import std.random : Random, uniform;

private enum N = 12, MARKS = 32;

/// A connection in RESP3 that keeps what it is told.
private final class Reader
{
    Client c;
    R[] pushes; /// invalidations, but those of the marks
    private size_t marks;
    private bool optin;

    this(ushort port, string[] how...)
    {
        c = new Client(port);
        many(q("HELLO", 3));
        optin = how == ["OPTIN"];
        many(q("CLIENT", "TRACKING", "ON") ~ how);
    }

    /// Whether `r` came by itself; it is noted.
    bool heard(R r)
    {
        if (!r.push)
            return false;
        if (r.a[0] == "invalidate")
        {
            if (!r.a[1].nil && r.a[1].a.length && r.a[1].a[0].s.startsWith("u:mark"))
                marks += r.a[1].a.length;
            else
                pushes ~= r.a[1];
        }
        return true;
    }

    R[] many(string[][] cmds...)
    {
        c.post(cmds);
        R[] r;
        while (r.length < cmds.length)
        {
            auto x = c.read;
            if (!heard(x))
                r ~= x;
        }
        return r;
    }

    R opCall(A...)(A args) { return many(q(args))[0]; }

    /// The keys it was told of, sorted ("nil" for all), and forget them.
    string[] names()
    {
        string[] r;
        foreach (p; pushes)
            r ~= p.nil ? ["nil"] : p.a.map!(x => x.s).array;
        pushes = null;
        return r.sort.release;
    }

    /// Wait until everything done so far was told: marks on every shard, read here and then
    /// written by `b`, come behind it.
    void settle(Client b)
    {
        string[][] get, set;
        foreach (i; 0 .. MARKS)
        {
            if (optin)
                get ~= q("CLIENT", "CACHING", "YES");
            get ~= q("GET", format("u:mark%d", i));
            set ~= q("SET", format("u:mark%d", i), 1);
        }
        marks = 0;
        many(get);
        b.many(set);
        if (!eventually({ many(q("PING")); return marks >= MARKS; }, 2.seconds, 1.msecs))
            throw new Exception(format("only %d of %d marks were told", marks, MARKS));
    }

    /// What it was told by now.
    string[] told(Client b)
    {
        settle(b);
        return names;
    }
}

private struct Way
{
    string name;
    string kind; /// what the key is before
    void delegate(Client c, string k) change;
}

private Way[] ways()
{
    return [
        Way("SET", "s", (c, k) { c("SET", k, 2); }),
        Way("SET, pipelined", "s", (c, k) { c.many(q("SET", k, 2), q("GET", k), q("GET", "x")); }),
        Way("DEL", "s", (c, k) { c("DEL", k); }),
        Way("INCR", "s", (c, k) { c("INCR", k); }),
        Way("EXPIRE", "s", (c, k) { c("EXPIRE", k, 100); }),
        Way("transaction", "s", (c, k) { c.atomic(q("SET", k, 2)); }),
        Way("script", "s", (c, k) { c("EVAL", "return redis.call('SET',KEYS[1],'2')", 1, k); }),
        Way("RENAME to", "s", (c, k) { c("SET", "{" ~ k ~ "}b", 1); c("RENAME", "{" ~ k ~ "}b", k); }),
        Way("ran out", "p", (c, k) { eventually(() => c("GET", k).nil); }),
        Way("RPUSH", "l", (c, k) { c("RPUSH", k, 2); }),
    ];
}

private void cases(ushort port, string mode, Report rep)
{
    auto b = new Client(port);
    auto keys = N.iota.map!(i => format("k%d", i)).array.sort.release;

    void prep(string kind)
    {
        b("FLUSHALL");
        b.many(keys.map!(k => kind == "l" ? q("RPUSH", k, 1) : q("SET", k, 1) ~ (kind == "p" ? q("PX", 500) : [])).array);
    }

    void readAll(Reader a, string kind = "s")
    {
        foreach (k; keys)
            kind == "l" ? a("LRANGE", k, 0, -1) : a("GET", k);
    }

    void write(int v)
    {
        foreach (k; keys)
            b("SET", k, v);
    }

    foreach (w; ways)
    {
        prep(w.kind);
        auto a = new Reader(port);
        readAll(a, w.kind);
        rep.want(w.name ~ ", told too soon", a.told(b), string[].init);
        foreach (k; keys)
            w.change(b, k);
        rep.want(w.name, a.told(b), keys);
        write(3); // one-shot: not read again, not told again
        rep.want(w.name ~ ", again without a read", a.told(b), string[].init);
        a.c.close();
    }
    // its own writes, with and without NOLOOP; read and written in one pipeline
    foreach (noloop; [false, true])
    {
        immutable how = noloop ? ", NOLOOP" : "";
        prep("s");
        auto a = noloop ? new Reader(port, "NOLOOP") : new Reader(port);
        a.many(keys.map!(k => [q("GET", k), q("SET", k, 5)]).join);
        rep.want("own writes" ~ how, a.told(b), noloop ? [] : keys);
        a.many(keys.map!(k => q("GET", k)).array);
        write(6);
        rep.want("after own writes" ~ how, a.told(b), keys);
        a.c.close();
    }
    // MGET, transactions and scripts that read
    prep("s");
    auto a = new Reader(port);
    auto others = keys.map!(k => "{" ~ k ~ "}c").array;
    foreach (i, k; keys)
        a("MGET", k, others[i]);
    foreach (k; others)
        b("SET", k, 1);
    rep.want("MGET", a.told(b), others.dup.sort.release);
    a.many(keys.map!(k => [q("MULTI"), q("GET", k), q("EXEC")]).join);
    write(7);
    rep.want("read in a transaction", a.told(b), keys);
    {
        // several connections: with threads each may be another thread's
        auto readers = 8.iota.map!(_ => new Reader(port)).array ~ a;
        foreach (r; readers)
            foreach (k; keys)
                r("EVAL", "return redis.call('GET',KEYS[1])", 1, k);
        foreach (r; readers)
            rep.want("read by a script, told too soon", r.told(b), string[].init);
        write(7);
        foreach (r; readers)
            rep.want("read by a script", r.told(b), keys);
        if (!mode.endsWith("4") || mode.endsWith("T4")) // (between shards: CROSSSLOT)
        {
            foreach (r; readers)
                rep.want("a script's MGET", r("EVAL", "return #redis.call('MGET',unpack(KEYS))", N, keys).toString, format(":%d", N));
            write(8);
            foreach (r; readers)
                rep.want("read by a script's MGET", r.told(b), keys);
        }
        foreach (r; readers[0 .. $ - 1])
            r.c.close();
        a("CLIENT", "TRACKING", "ON", "NOLOOP");
        readAll(a);
        foreach (k; keys)
            a("EVAL", "return redis.call('SET',KEYS[1],'2')", 1, k);
        rep.want("own script, NOLOOP", a.told(b), string[].init);
    }
    a("CLIENT", "TRACKING", "ON");
    if (mode == "1" || mode == "4")
    {
        // a transaction tells once
        auto three = 3.iota.map!(i => format("{k1}%d", i)).array;
        a.told(b);
        a(q("MGET") ~ three);
        b.atomic(three.map!(k => q("SET", k, 1)).array);
        a.settle(b);
        if (mode == "1" && a.pushes.map!(p => p.a.length).array != [3])
            rep.fail("a transaction, not one message: " ~ a.pushes.to!string);
        rep.want("a transaction", a.names, three);
    }
    foreach (how; ["FLUSHALL", "FLUSHDB"])
    {
        prep("s");
        a.told(b);
        readAll(a);
        b(how);
        auto t = a.told(b);
        if (!t.canFind("nil"))
            rep.fail(format("%s: %s", how, t));
    }
    a.c.close();
    // what goes back to RESP2 is told nothing, and its answers stay in their places
    {
        auto c = new Client(port, 2.seconds);
        c("HELLO", 3);
        c("CLIENT", "TRACKING", "ON");
        c("HELLO", 2);
        foreach (k; keys)
            c("GET", k);
        foreach (k; keys)
            b("SET", k, 9);
        b("FLUSHALL");
        sleep(20.msecs);
        rep.want("RESP2 after RESP3", c("ECHO", "x").toString, "x");
        c.close();
    }
    // no message inside the reply of EXEC, also with a command in it that would wait, for a key of any shard
    {
        auto c = new Client(port, 5.seconds);
        c("HELLO", 3);
        c("CLIENT", "TRACKING", "ON");
        foreach (round; 0 .. 60)
        {
            string[][] all = [q("MULTI")];
            foreach (i; 0 .. 12)
            {
                auto k = format("in%d:%d", round, i);
                all ~= [q("GET", k), q("SET", k, 1), q("BZPOPMIN", "none" ~ k, "0.01"), q("ECHO", i)];
            }
            c.post(all ~ q("EXEC"));
            R r;
            for (size_t n; n < all.length + 1;)
            {
                r = c.read;
                if (!r.push)
                    n++;
            }
            rep.want("answers in EXEC", r.a.length, 48);
            if (r.a.length != 48)
                break;
            foreach (i; 0 .. 12)
                rep.want("in its place", r.a[i * 4 + 3].toString, i.to!string);
        }
        c.close();
    }
    // OPTIN: only what it asks for
    prep("s");
    a = new Reader(port, "OPTIN");
    readAll(a);
    foreach (k; keys[0 .. 6])
        a.many(q("CLIENT", "CACHING", "YES"), q("GET", k));
    write(8);
    rep.want("OPTIN", a.told(b), keys[0 .. 6]);
    a.c.close();
    // BCAST with prefixes: also what it never read
    a = new Reader(port, "BCAST", "PREFIX", "k1", "PREFIX", "u");
    auto unread = 8.iota.map!(i => format("u:%d", i)).array;
    foreach (k; keys ~ unread ~ "other")
        b("SET", k, 9);
    rep.want("BCAST", a.told(b), keys.filter!(k => k.startsWith("k1")).array ~ unread);
    // prefixes add up, and must not overlap
    rep.want("a second PREFIX", a("CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "v").toString, "OK");
    foreach (x; [["PREFIX", "vv"], ["PREFIX", "w", "PREFIX", "ww"], ["PREFIX", ""]])
        if (!a(q("CLIENT", "TRACKING", "ON", "BCAST") ~ x).toString.startsWith("-ERR Prefix"))
            rep.fail(format("overlapping prefixes taken: %s", x));
    if (!a("CLIENT", "TRACKING", "ON").toString.startsWith("-ERR"))
        rep.fail("BCAST switched off without OFF");
    foreach (k; ["k1", "v1", "w1"])
        b("SET", k, 9);
    rep.want("BCAST, after a second PREFIX", a.told(b), ["k1", "v1"]);
    a.c.close();
    // REDIRECT to a RESP2 connection, on any thread
    foreach (_; 0 .. 6)
    {
        prep("s");
        auto to = new Client(port, 2.seconds), from = new Client(port);
        immutable id = to("CLIENT", "ID").s;
        to("SUBSCRIBE", "__redis__:invalidate");
        from("CLIENT", "TRACKING", "ON", "REDIRECT", id);
        foreach (k; keys)
            from("GET", k);
        write(10);
        rep.want("REDIRECT", comes(to, r => r.a[2]), keys);
        to.close();
        from.close();
    }
    // active expiry: nobody sends anything, and it is told all the same. (Keys that did not
    // run out before: under raft one that does so twice within a second stays, see reapAsked.)
    b("CONFIG", "SET", "active-expire", "yes");
    b("FLUSHALL");
    auto silent = new Client(port, 3.seconds);
    silent("HELLO", 3);
    silent("CLIENT", "TRACKING", "ON");
    auto brief = keys.map!(k => "e" ~ k).array;
    b.many(brief.map!(k => q("SET", k, 1, "PX", 400)).array);
    foreach (k; brief)
        rep.want("what will run out, " ~ k, silent("GET", k).toString, "1");
    auto got = comes(silent, r => r.a[1]);
    if (mode.ours)
        rep.want("ran out, nobody reads", got, brief);
    silent.close();
    b("CLIENT", "TRACKING", "OFF");
}

/// The keys of the messages that come until there are N, sorted; what came if there are not.
private string[] comes(Client c, R delegate(R) keys)
{
    string[] got;
    try
        while (got.length < N)
            got ~= keys(c.read).a.map!(x => x.s).array;
    catch (Exception) // no more in time
    {
    }
    return got.sort.release;
}

/// tracking-table-max-keys: what is forgotten is told, what is not is still known.
private void limit(ushort port, string mode, Report rep)
{
    auto b = new Client(port);
    auto keys = 400.iota.map!(i => format("lim%d", i)).array;

    long info(string field)
    {
        foreach (l; b("INFO").s.splitter("\r\n"))
            if (l.startsWith(field ~ ":"))
                return l[field.length + 1 .. $].to!long;
        throw new Exception("INFO has no " ~ field);
    }

    void allow(int n) { b("CONFIG", "SET", "tracking-table-max-keys", n); }

    b("FLUSHALL");
    b.many(keys.map!(k => q("SET", k, 1)).array);
    auto a = mode.ours ? new Reader(port, "NOLOOP") : new Reader(port); // (Valkey does not tell then)
    foreach (lowered; [false, true])
    {
        immutable how = lowered ? "limit lowered" : "limit";
        allow(lowered ? 4000 : 40); // (each thread or shard has its part)
        a.many(keys.map!(k => q("GET", k)).array);
        if (lowered)
        {
            rep.want("known, under the limit", info("tracking_total_keys"), 400);
            allow(40);
            a("GET", keys[0]);
        }
        bool[string] got;
        long left;
        // (all told or known)
        eventually({
            a("PING");
            foreach (k; a.names)
                got[k] = true;
            left = info("tracking_total_keys");
            return left <= 40 && got.length + left >= 400;
        }, 3.seconds);
        if (left > 40 || left == 0 || got.length < 360 || info("tracking_total_items") != left)
            rep.fail(format("%s: %d keys known, %d told", how, left, got.length));
        b.many(keys.map!(k => q("SET", k, 2)).array);
        auto rest = a.told(b);
        if (rest.length != left || !keys.all!(k => k in got || rest.canFind(k)))
            rep.fail(format("%s: %d known, then %d told", how, left, rest.length));
    }
    allow(1_000_000);
    if (!mode.ours)
        return;
    // readers that left do not pile up on a key nobody writes
    foreach (_; 0 .. 300)
    {
        auto x = new Client(port);
        x.many(q("HELLO", 3), q("CLIENT", "TRACKING", "ON"), q("GET", keys[0]));
        x.close();
    }
    if (!eventually(() => info("tracking_total_items") <= 150, 2.seconds))
        rep.fail(format("%d readers known, all but one gone", info("tracking_total_items")));
}

/// A copy kept by the rules of the protocol is never older than the last change.
private int race(ushort port, Report rep)
{
    enum KEYS = 6;
    immutable end = clock + 2;
    int total, writing = 3;

    void write(uint seed)
    {
        scope (exit) writing--;
        auto c = new Client(port);
        auto r = Random(seed);
        while (clock < end)
        {
            c.many([1, 1, 4][uniform(0, 3, r)].iota.map!(_ => q("INCR", format("r%d", uniform(0, KEYS, r)))).array);
            sleep(uniform(0, 2000, r).dur!"usecs");
        }
    }

    void cache(uint seed)
    {
        auto a = new Reader(port);
        auto r = Random(seed), now = new Client(port);
        string[string] copy;
        // what it is told is applied where it comes among the replies
        void apply()
        {
            foreach (k; a.names)
                copy.remove(k);
        }

        while (clock < end)
        {
            auto ks = [1, 2, 5][uniform(0, 3, r)].iota.map!(_ => format("r%d", uniform(0, KEYS, r))).array;
            a.c.post(ks.map!(k => q("GET", k)).array);
            foreach (k; ks)
            {
                R x;
                while (a.heard(x = a.c.read))
                    apply();
                copy[k] = x.toString;
            }
            total++;
        }
        eventually(() => writing == 0);
        a.settle(now);
        apply();
        foreach (k, v; copy)
            rep.want("race: a copy of " ~ k, v, now("GET", k).toString);
    }

    void delegate()[] jobs;
    foreach (uint i; 0 .. 11)
        (uint i) { jobs ~= i < 3 ? { write(i); } : { cache(i + 6); }; }(i);
    together(rep, jobs);
    return total;
}

int run(Env e)
{
    return each(e, "tracking", ALL, (rep, mode, port, srv) {
        cases(port, mode, rep);
        limit(port, mode, rep);
        note(format("%d rounds of reads", race(port, rep)));
    }, "--appendonly", "no");
}
