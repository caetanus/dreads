/// A search index while many clients write its documents and others run commands that touch none:
/// nobody dies of it, and at the end the index has every document as it is. [MODE,...]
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

int run(Env e)
{
    return each(e, "ftbeside", ALL, (Report r, string mode, ushort port, Server srv) { beside(r, port); });
}
