/// A search index while many clients write its documents and others run commands that touch none:
/// nobody dies of it, and at the end the index has every document as it is. Then an index comes and
/// goes while others ask of it: each is answered from it, or told that there is none. [MODE,...]
///
/// Who ran a command tells its events, and a server whose index is brought up to date at that
/// moment must not do so to a part of the index that another thread is at.
module checks.ft_beside;

import lib;
import modes;

private enum WRITERS = 6, OTHERS = 6, DOCS = 40, LOAD = 2.0;

private void beside(Report rep, ushort port)
{
    auto c = new Client(port);
    rep.want("FT.CREATE", c("FT.CREATE", "ix", "PREFIX", 1, "d:", "SCHEMA", "t", "TAG", "n", "NUMERIC").toString, "OK");
    immutable end = clock + LOAD;
    auto last = new int[WRITERS], ran = new int[OTHERS];

    void write(int w)
    {
        auto x = new Client(port);
        for (int i = 1; clock < end; i++)
        {
            foreach (a; x.many(iota(DOCS).map!(d => q("HSET", format("d:%d:%d", w, d), "t", format("w%d", w), "n", i)).array))
                if (a.err)
                    return rep.fail("HSET: " ~ a.toString);
            last[w] = i;
        }
    }

    void other(int n)
    {
        auto x = new Client(port);
        while (clock < end)
        {
            x.many(q("CLIENT", "ID"), q("ECHO", "x"), q("EVAL", "return 1", 0), q("CLIENT", "GETNAME"));
            x.atomic(q("PING"));
            ran[n]++;
        }
    }

    void delegate()[] jobs;
    foreach (n; 0 .. WRITERS)
        (int n) { jobs ~= () => write(n); }(n);
    foreach (n; 0 .. OTHERS)
        (int n) { jobs ~= () => other(n); }(n);
    together(rep, jobs);
    if (last.minElement < 5 || ran.minElement < 5)
        rep.fail(format("too little was done: %s, %s", last, ran));
    foreach (w; 0 .. WRITERS)
    {
        rep.want(format("documents of writer %d", w), c("FT.SEARCH", "ix", format("@t:{w%d}", w), "LIMIT", 0, 0).toString, format("[:%d]", DOCS));
        rep.want(format("... as they are, %d", w), c("FT.SEARCH", "ix", format("@t:{w%d} @n:[%d %d]", w, last[w], last[w]), "LIMIT", 0, 0).toString,
            format("[:%d]", DOCS));
    }
}

private void comesAndGoes(Report rep, ushort port)
{
    auto c = new Client(port);
    c.many(iota(DOCS).map!(d => q("HSET", format("e:%d", d), "t", "some words here", "n", d)).array);
    c("ACL", "SETUSER", "some", "on", "nopass", "+@all", "~e:*");
    immutable end = clock + LOAD;
    int turns;
    auto from = new int[OTHERS], none = new int[OTHERS];

    void change()
    {
        auto x = new Client(port);
        for (; clock < end; turns++)
        {
            auto a = x("FT.CREATE", "iy", "PREFIX", 1, "e:", "SCHEMA", "t", "TEXT", "n", "NUMERIC");
            auto b = x("FT.ALTER", "iy", "SCHEMA", "ADD", "m", "TAG");
            auto d = x("FT.DROPINDEX", "iy");
            if (a.err || b.err || d.err)
                return rep.fail(format("create, alter, drop: %s, %s, %s", a, b, d));
        }
    }

    void look(int n)
    {
        auto x = new Client(port);
        if (n % 2) // its commands on an index are looked into first
            x("AUTH", "some", "x");
        while (clock < end)
            foreach (a; x.many(q("FT.PROFILE", "iy", "SEARCH", "QUERY", "words"), q("ACL", "DRYRUN", "some", "FT.INFO", "iy"), q("FT.SEARCH", "iy", "words", "LIMIT", 0, 3), q("FT.INFO", "iy"),
                    q("FT.AGGREGATE", "iy", "words", "GROUPBY", 1, "@n", "REDUCE", "COUNT", 0)))
                if (!a.err)
                    from[n]++;
                else if (a.toString.canFind("Index not found") || a.toString.canFind("no permissions") || a.toString.canFind("NOPERM"))
                    none[n]++;
                else
                    return rep.fail("asked of it: " ~ a.toString);
    }

    void delegate()[] jobs = [&change];
    foreach (n; 0 .. OTHERS)
        (int n) { jobs ~= () => look(n); }(n);
    together(rep, jobs);
    if (turns < 5 || from.sum == 0)
        rep.fail(format("too little was done: %d times, answered %s, without it %s", turns, from, none));
}

int run(Env e)
{
    import std.file : exists, rmdirRecurse;

    // (raft's writes wait for the disk; what is looked at here does not)
    if ("/dev/shm".exists)
        e.dir = format("/dev/shm/dreads-ftbeside-%d", e.port);
    scope (exit)
        if (e.dir.startsWith("/dev/shm/") && e.dir.exists)
            e.dir.rmdirRecurse;
    return each(e, "ftbeside", ALL, (Report r, string mode, ushort port, Server srv) { beside(r, port); comesAndGoes(r, port); });
}
