/// FT.HYBRID fuses a text and a vector search as redis:8 does.
///
/// Random documents and queries: SEARCH (scorers, yields), VSIM (KNN, RANGE, FILTER, yields),
/// COMBINE (RRF, LINEAR, WINDOW), LOAD, APPLY, SORTBY, GROUPBY, FILTER, LIMIT, EXPLAINSCORE, FORMAT,
/// and the errors, in RESP2 and RESP3. Groups are compared as a set: redis:8 has them in no
/// order. Options: see ftdiff.d.
module checks.ft_hybrid_diff;

import ftdiff;

private enum WORDS = ["red", "blue", "green", "shoe", "shoes", "apple", "fast", "car", "cars"];

private string vec(ref Rnd r) { return blob(iota(4).map!(_ => r.between(-1000, 1000) / 1000f).array); }

/// (FLAT: an HNSW finds what its own graph leads to)
private string[] field(string name, string metric) { return q(name, "VECTOR", "FLAT", 6, "TYPE", "FLOAT32", "DIM", 4, "DISTANCE_METRIC", metric); }

private string[] document(ref Rnd r, int i)
{
    auto d = q("HSET", format("y:%d", i), "n", i % 13, "g", r.one("a", "b", "c", "d")); // (n: from 16 values on redis:8 explains a range otherwise)
    if (r.chance(0.9))
        d ~= ["t", r.words(WORDS, 1, 5)];
    if (r.chance(0.7))
        d ~= q("m", r.between(0, 9));
    if (r.chance(0.92))
        d ~= ["v", vec(r)];
    if (r.chance(0.9))
        d ~= ["w", vec(r)];
    return d;
}

private string text(ref Rnd r)
{
    string w() { return r.one(WORDS); }
    immutable tag = r.one("a", "b", "c", "d");
    return r.one(w, w ~ " " ~ w, w ~ "|" ~ w, "*", "@g:{" ~ tag ~ "}", format("@n:[%d %d]", r.between(0, 6), r.between(6, 12)), "nothinghere",
            "@t:" ~ w ~ " -@g:{a}", "@g:{$tg}");
}

private string[] query(ref Rnd r)
{
    immutable s = text(r);
    auto a = q("hy", "SEARCH", s);
    if (r.chance(0.2))
        a ~= q("SCORER", r.one("TFIDF", "BM25", "BM25STD", "DISMAX", "TFIDF.DOCNORM", "BM25STD.NORM", "BM25STD.TANH"));
    if (r.chance(0.3))
        a ~= ["YIELD_SCORE_AS", "ts"];
    a ~= q("VSIM", r.one("@v", "@w"), "$qv");
    auto p = r.part;
    if (p < 0.5)
        a ~= q("KNN", 2, "K", r.between(1, 30));
    else if (p < 0.65)
        a ~= q("RANGE", 2, "RADIUS", r.one(0.3, 0.8, 1.5, 3));
    if (r.chance(0.3))
        a ~= ["YIELD_SCORE_AS", "vs"];
    if (r.chance(0.25))
    {
        immutable f = r.one("@g:{a|b}", "@n:[0 8]", "@n>5", "-@g:{c}");
        a ~= "FILTER" ~ r.one([f], ["1", f], ["3", f, "POLICY", "ADHOC"]);
    }
    p = r.part;
    if (p < 0.3)
    {
        string[] kv;
        if (r.chance(0.5))
            kv ~= q("CONSTANT", r.one("1", "10", "60", "2.5"));
        if (r.chance(0.5))
            kv ~= q("WINDOW", r.between(1, 30));
        a ~= q("COMBINE", "RRF", kv.length, kv);
        if (r.chance(0.3))
            a ~= ["YIELD_SCORE_AS", "hs"];
    }
    else if (p < 0.6)
    {
        string[] kv;
        if (r.chance(0.6))
        {
            immutable alpha = r.between(0, 100);
            kv ~= q("ALPHA", alpha / 100.0, "BETA", (100 - alpha) / 100.0);
        }
        if (r.chance(0.5))
            kv ~= q("WINDOW", r.between(1, 30));
        if (r.chance(0.3))
            kv ~= ["YIELD_SCORE_AS", "hs"];
        a ~= q("COMBINE", "LINEAR", kv.length, kv);
    }
    p = r.part;
    if (p < 0.25)
    {
        auto f = r.some(["@t", "@g", "@n", "@m", "@__key", "@__score"], r.between(1, 3));
        a ~= q("LOAD", f.length, f);
        if (r.chance(0.3) && f.canFind("@n"))
            a ~= ["APPLY", "@n*2", "AS", "n2"];
        if (r.chance(0.3) && f.canFind("@m"))
            a ~= ["FILTER", "exists(@m) && @m>=4"];
    }
    else if (p < 0.35)
        a ~= ["LOAD", "*"];
    if (r.chance(0.15))
        a ~= ["APPLY", "@__score*100", "AS", "sc"];
    immutable grouped = r.chance(0.1);
    if (grouped)
        a ~= q("GROUPBY", 1, "@g", "REDUCE", "COUNT", 0, "AS", "c");
    else if (r.chance(0.25))
        a ~= q("SORTBY", 2, r.one("@n", "@__key", "@__score"), r.one("ASC", "DESC"));
    if (!grouped && r.chance(0.3))
        a ~= "EXPLAINSCORE";
    if (r.chance(0.6)) // (all of the groups: a page of them would be some of them)
        a ~= grouped ? q("LIMIT", 0, 20) : q("LIMIT", r.between(0, 5), r.between(1, 15));
    if (r.chance(0.1))
        a ~= ["FORMAT", "EXPAND"];
    return a ~ (s.canFind("$tg") ? q("PARAMS", 4, "qv", vec(r), "tg", r.one("a", "b", "c", "d")) : q("PARAMS", 2, "qv", vec(r)));
}

private string[][] errors(ref Rnd r)
{
    string[][] c;
    immutable v = vec(r);
    foreach (x; [q("KNN", 2, "K", 0), q("KNN", 1, "K"), q("BOGUS"), q("DIALECT", 2), q("EXPLAINSCORE", "GROUPBY", 1, "@g"),
            q("COMBINE", "LINEAR", 2, "ALPHA", 0.5), q("SORTBY", 3, "@n", "MAX", 4), q("FORMAT", "X"), q("APPLY", "@n*2", "AS", "x"),
            q("KNN", 4, "K", 3, "EF_RUNTIME", 0), q("KNN", 2, "K", "x"), q("RANGE", 2, "RADIUS", "x"), q("RANGE", 2, "RADIUS", -1),
            q("KNN", 2, "K", 3, "FILTER", 0), q("COMBINE", "RRF", 2, "WINDOW", 0), q("COMBINE", "RRF", 2, "CONSTANT", "x"),
            q("COMBINE", "FOO", 0), q("COMBINE", "RRF", 3, "WINDOW", 3), q("LOAD", 1, "@t", "FILTER", "@n>1", "FILTER", "@n>2")])
        c ~= q("hy", "SEARCH", "red", "VSIM", "@v", "$qv", x, "PARAMS", 2, "qv", v);
    foreach (x; [["@n", "$qv"], ["v", "$qv"], ["@v", "qv"]])
        c ~= q("hy", "SEARCH", "red", "VSIM", x, "PARAMS", 2, "qv", v);
    return c ~ [q("hy", "SEARCH", "red"), q("hy", "SEARCH", "red", "VSIM", "@v", "$qv", "PARAMS", 2, "qv", "abc"),
        q("hy", "SEARCH", "red", "VSIM", "@v", "$qv"), q("hy", "SEARCH", "red", "SCORER", "NOPE", "VSIM", "@v", "$qv", "PARAMS", 2, "qv", v),
        q("nope", "SEARCH", "red", "VSIM", "@v", "$qv", "PARAMS", 2, "qv", v), q("hy", "VSIM", "@v", "$qv", "PARAMS", 2, "qv", v, "x", "y")];
}

private string fused(const V v, const string[] cmd)
{
    if (!v.t.among('*', '%'))
        return v.toString;
    // after an error in a row, redis:8's total is how far it had come
    auto warnings = "warnings" in v;
    immutable stopped = warnings && warnings.a.length;
    string[] o;
    foreach (p; v.pairs)
    {
        if (p[0].s == "execution_time" || stopped && p[0].s == "total_results")
            continue;
        if (p[0].s != "results")
        {
            o ~= p[0].s ~ " " ~ p[1].toString;
            continue;
        }
        // LOAD *: the fields are in the order in which the branches met them
        auto rows = p[1].a.map!(x => cmd.canFind("*") ? x.pairs.map!(f => f[0].toString ~ " " ~ f[1].toString).array.sort.join(" ") : x.toString).array;
        o ~= "results " ~ (cmd.canFind("GROUPBY") ? rows.sort.array : rows).join(" | ");
    }
    return o.sort.join(" ");
}

int run(Env e)
{
    return differ(e, "ft_hybrid_diff", 500, (d) {
        d.index(q("hy", "ON", "HASH", "PREFIX", 1, "y:", "SCHEMA", "t", "TEXT", "g", "TAG", "n", "NUMERIC", "SORTABLE", "m", "NUMERIC",
                field("v", "L2"), field("w", "COSINE")));
        d.put(iota(60).map!(i => document(d.rnd, i)).array);
        auto ask = (iota(d.n).map!(_ => query(d.rnd)).array ~ errors(d.rnd)).map!(a => "FT.HYBRID" ~ a).array;
        foreach (p; [2, 3])
        {
            d.proto = p;
            d.same(ask, (v, c) => fused(v, c));
        }
    });
}
