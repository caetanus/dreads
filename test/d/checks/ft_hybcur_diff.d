/// FT.HYBRID ... WITHCURSOR gives the two cursors (SEARCH, VSIM) that redis:8 gives, to their end.
///
/// redis:8 orders equal scores as it comes, so of each cursor the pages' totals and sizes are
/// compared, and all its rows as a set. Options: see ftdiff.d.
module checks.ft_hybcur_diff;

import ftdiff;

private enum WORDS = "alpha beta gamma delta epsilon zeta eta theta iota kappa".split;

private string vec(ref Rnd r) { return blob(r.between(-500, 500) / 100f, r.between(-500, 500) / 100f); }

private string[] query(ref Rnd r)
{
    auto a = q("SEARCH", r.chance(0.8) ? r.some(WORDS, r.between(1, 2)).join(" ") : r.words(WORDS, 2, 2, "|"));
    if (r.chance(0.4))
        a ~= ["YIELD_SCORE_AS", "ts"];
    a ~= ["VSIM", "@v", "$q"];
    immutable p = r.part;
    if (p < 0.3)
        a ~= q("KNN", 2, "K", r.between(1, 30));
    else if (p < 0.45)
        a ~= q("RANGE", 2, "RADIUS", r.one(5, 20, 60));
    if (r.chance(0.4))
        a ~= ["YIELD_SCORE_AS", "vs"];
    if (r.chance(0.3))
        a ~= q("COMBINE", "RRF", 2, "WINDOW", r.between(1, 30));
    if (r.chance(0.4))
        a ~= "LOAD" ~ r.one(["1", "@n"], ["2", "@t", "@n"], ["1", "@__key"], ["*"]);
    a ~= q("PARAMS", 2, "q", vec(r), "WITHCURSOR");
    if (r.chance(0.7))
        a ~= q("COUNT", r.between(1, 12));
    return a;
}

/// Read a cursor of one server to its end.
private string drain(Diff d, size_t server, string id)
{
    string pages;
    string[] rows;
    while (id != "0")
    {
        auto v = d.only(server, q("FT.CURSOR", "READ", "hc", id));
        if (v.t != '*')
            return pages ~ v.toString;
        auto page = v.a[0].a;
        pages ~= format("%s:%d ", page[0].s, page.length - 1);
        rows ~= page[1 .. $].map!(x => x.toString).array;
        id = v.a[1].s;
    }
    return pages ~ rows.sort.join(" ");
}

int run(Env e)
{
    return differ(e, "ft_hybcur_diff", 250, (d) {
        d.index(q("hc", "PREFIX", 1, "hc:", "SCHEMA", "t", "TEXT", "n", "NUMERIC", "v", "VECTOR", "FLAT", 6, "TYPE", "FLOAT32", "DIM", 2,
                "DISTANCE_METRIC", "L2"));
        d.put(iota(60).map!(i => q("HSET", format("hc:%d", i), "t", d.rnd.words(WORDS, 1, 8), "n", i, "v", vec(d.rnd))).array);
        size_t read;
        foreach (_; 0 .. d.n)
        {
            auto c = q("FT.HYBRID", "hc", query(d.rnd));
            auto v = d.both(c);
            string shape(V x) { return x.t == '*' ? x.pairs.map!(p => p[0].toString).join(" ") : x.toString; }
            foreach (i; 1 .. v.length)
                d.want(c.join(" "), i, shape(v[0]), shape(v[i]));
            if (v.any!(x => shape(x) != shape(v[0])) || v[0].t != '*')
                continue;
            foreach (which; ["SEARCH", "VSIM"])
            {
                auto got = iota(v.length).map!(i => drain(d, i, (which in v[i]).s)).array;
                read++;
                foreach (i; 1 .. v.length)
                    d.want(which ~ " of " ~ c.join(" "), i, got[0], got[i]);
            }
        }
        if (read < d.n)
            d.rep.fail(format("only %d cursors", read));
    });
}
