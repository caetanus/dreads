/// GEOSHAPE fields hold and find the shapes that redis:8 does.
///
/// POINT and POLYGON (concave, with holes, either way round), FLAT and SPHERICAL; WITHIN, CONTAINS,
/// INTERSECTS and DISJOINT between random shapes and between ones that only just touch; what is no
/// shape; EXPLAIN, INFO, other fields beside, RESP2 and RESP3. Options: see ftdiff.d.
module checks.ft_shape_diff;

import ftdiff;
import std.math : cos, PI, sin;

private string num(double x)
{
    auto s = format("%.4f", x).stripRight('0').stripRight('.');
    return s == "-0" ? "0" : s;
}

/// A ring around a place: simple, as no two of its corners are too far apart in angle.
private string ring(ref Rnd r, double cx, double cy, double size, int corners, double least)
{
    double[] angles;
    do
        angles = iota(corners).map!(_ => r.real_(0, 2 * PI)).array.sort.array;
    while (iota(corners).any!(i => (i + 1 < corners ? angles[i + 1] : angles[0] + 2 * PI) - angles[i] >= PI * 0.7));
    auto p = angles.map!((a) {
        immutable far = size * r.real_(least, 1);
        return num(cx + far * cos(a)) ~ " " ~ num(cy + far * sin(a));
    }).array;
    if (r.chance(0.5))
        p.reverse;
    return "(" ~ (p ~ p[0]).join(", ") ~ ")";
}

private string polygon(ref Rnd r, double cx, double cy, double size)
{
    auto rings = [ring(r, cx, cy, size, r.between(4, 9), 0.6)];
    if (r.chance(0.3))
        rings ~= ring(r, cx, cy, size * 0.25, r.between(4, 6), 0.5);
    return "POLYGON (" ~ rings.join(", ") ~ ")";
}

private string shape(ref Rnd r, double cx, double cy, double span)
{
    immutable x = cx + r.real_(-span, span), y = cy + r.real_(-span, span);
    return r.chance(0.45) ? format("POINT (%s %s)", num(x), num(y)) : polygon(r, x, y, r.real_(span * 0.1, span * 0.8));
}

/// (POINT EMPTY is not here: redis:8 answers what was in its memory)
private enum CRAFTED = [
        "POINT (0 0)", "POINT (2 0)", "POINT (1 1)", "POINT (1)", "POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))", "POLYGON ((0 0, 0 2, 2 2, 2 0, 0 0))",
        "POLYGON ((0 0, 4 0, 4 4, 0 4, 0 0), (1 1, 2 1, 2 2, 1 2, 1 1))", "POLYGON ((1 1, 2 1, 2 2, 1 2, 1 1))",
        "POLYGON ((2 0, 4 0, 4 2, 2 2, 2 0))", "POLYGON ((0 0, 2 0, 2 2, 0 2, 1 1, 0 0))", "POLYGON ((-60 60, 60 60, 60 70, -60 70, -60 60))",
        "POINT (0 65)", "POINT (0 76)", "POINT (200 100)"
    ];

private enum BAD = [
        "LINESTRING (0 0, 1 1)", "bad", "point (1 1)", "", "MULTIPOINT ((1 1))", "POINT (1 1 1)", "POINT (1,1)", "POINT (a b)", "POINT (inf 1)",
        "POLYGON ((0 0, 0 2))", "POLYGON EMPTY", "POLYGON ((0 0, 2 2, 0 2, 2 0, 0 0))", "POLYGON ((0 0, 2 0, 2 2, 2 3, 2 2, 0 2, 0 0))",
        "POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0), (5 5, 6 5, 6 6, 5 5))", "POLYGON ((0 0, 2 0, 1 0, 0 0))", "POINT (1 1) x", "  POINT (1 1)",
        "POINT Z (1 1 1)", "POLYGON ((0 0, 0 0, 0 0, 0 0))", "POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0)", "POLYGON (0 0, 2 0, 2 2, 0 2, 0 0)",
        "POINT (1e400 1)", "POLYGON ((1 1, 0 0, 0 2, 2 2, 2 0, 0 0, 1 1))"
    ];

/// Asked of every index in every way: they touch the crafted ones, or just do not.
private enum TOUCHING = [
        "POINT (1 1)", "POINT (0 0)", "POINT (2 1)", "POINT (1 0)", "POINT (1.5 1.5)", "POINT (3 3)", "POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))",
        "POLYGON ((1 1, 2 1, 2 2, 1 2, 1 1))", "POLYGON ((-1 -1, 5 -1, 5 5, -1 5, -1 -1))",
        "POLYGON ((-1 -1, 5 -1, 5 5, -1 5, -1 -1), (0.5 0.5, 3 0.5, 3 3, 0.5 3, 0.5 0.5))", "POLYGON ((2.5 2.5, 3 2.5, 3 3, 2.5 2.5))",
        "POLYGON ((2 1, 3 1, 3 3, 2 1))", "POLYGON ((-60 60, 60 60, 60 70, -60 70, -60 60))", "POLYGON ((-60 70, 60 70, 60 80, -60 80, -60 70))"
    ];

private enum GRAMMAR = [
        "@g:[WITHIN $p]", "@g:[within $p]", "@g:[FOO $p]", "@g:[WITHIN]", "@g:[WITHIN $z]", "@g:[WITHIN 'POINT (1 1)']", "@t:[WITHIN $p]",
        "@n:[WITHIN $p]", "@g:[ WITHIN $p ]", "@g:[WITHIN $p] => {$weight: 2}", "-@g:[WITHIN $p]", "@g:[WITHIN $p] | ismissing(@g)",
        "ismissing(@g)", "@g:[WITHIN $p", "@g:[WITHIN $p $p]"
    ];

private enum REFUSED = [
        "bad", "POLYGON ((0 0, 1 1, 0 1, 1 0, 0 0))", "POLYGON ((0 0, 1 0))", "POINT (a b)", "POINT (inf 1)", "LINESTRING (0 0, 1 1)",
        "POINT (1 1) x", "POLYGON ((0 0, 2 0, 1 0, 0 0))"
    ];

private enum INDEXES = [
        q("sf", "ON", "HASH", "PREFIX", 1, "sd:", "SCHEMA", "g", "GEOSHAPE", "FLAT", "INDEXMISSING", "t", "TAG", "n", "NUMERIC"),
        q("ss", "ON", "HASH", "PREFIX", 1, "sd:", "SCHEMA", "g", "GEOSHAPE", "SPHERICAL", "t", "TAG"),
        q("sn", "ON", "HASH", "PREFIX", 1, "sd:", "SCHEMA", "g", "GEOSHAPE", "NOINDEX")
    ];

private enum HOW = ["WITHIN", "CONTAINS", "INTERSECTS", "DISJOINT"];
private enum BOX = "POLYGON ((-1 -1, 5 -1, 5 5, -1 5, -1 -1))", WIDE = "POLYGON ((-9 -9, 9 -9, 9 9, -9 9, -9 -9))";

/// Far north, where the side of a polygon is an arc.
private string north(ref Rnd r) { return shape(r, r.real_(-40, 40), r.real_(50, 70), 14); }

private string[][] documents(ref Rnd r)
{
    string[][] d;
    foreach (i; 0 .. 140)
        d ~= q("HSET", format("sd:%03d", i), "g", shape(r, 0, 0, 10), "t", r.one("a", "b"), "n", i % 7);
    foreach (i; 0 .. 60)
        d ~= q("HSET", format("sd:h%02d", i), "g", north(r), "t", "h", "n", i % 5);
    foreach (i, w; CRAFTED)
        d ~= q("HSET", format("sd:c%02d", i), "g", w, "t", "c", "n", i);
    foreach (i, w; BAD)
        d ~= q("HSET", format("sd:b%02d", i), "g", w, "t", "x", "n", 0);
    foreach (i; 0 .. 4)
        d ~= q("HSET", format("sd:m%d", i), "t", "m", "n", i);
    return d;
}

private string[][] searches(ref Rnd r, int n)
{
    string[][] c;
    void s(string ix, string query, string p, string[] more...) { c ~= q("FT.SEARCH", ix, query, "PARAMS", 2, "p", p, more, "NOCONTENT", "LIMIT", 0, 1000); }

    foreach (_; 0 .. n)
    {
        immutable ix = r.one("sf", "ss"), how = r.one(HOW);
        immutable w = ix == "ss" && r.chance(0.5) ? north(r) : r.chance(0.5) ? shape(r, 0, 0, 12)
            : polygon(r, r.real_(-5, 5), r.real_(-5, 5), r.real_(4, 14));
        s(ix, format("@g:[%s $p]", how) ~ (how == "DISJOINT" && r.chance(0.7) ? " @t:{a|b|h}" : r.one("", " @t:{a}", " -@t:{b}", " | @t:{c}")), w,
                "DIALECT", r.one("2", "3"));
    }
    foreach (w; TOUCHING)
        foreach (how; HOW)
            foreach (ix; ["sf", "ss"])
                s(ix, format("@g:[%s $p]", how), w, "DIALECT", "3");
    foreach (g; GRAMMAR)
        foreach (dialect; ["1", "2", "3"])
            s("sf", g, BOX, "DIALECT", dialect);
    foreach (w; REFUSED)
        s("sf", "@g:[WITHIN $p]", w, "DIALECT", "3");
    s("sn", "@g:[INTERSECTS $p]", WIDE, "DIALECT", "3");
    foreach (scorer; ["BM25STD", "TFIDF", "BM25", "DISMAX"])
        s("sf", "@g:[INTERSECTS $p] @n:[1 3]", WIDE, "WITHSCORES", "SCORER", scorer, "DIALECT", "3");
    return c ~ [q("FT.SEARCH", "sf", "*", "SORTBY", "g", "NOCONTENT", "LIMIT", 0, 1000),
        q("FT.SEARCH", "sf", "@g:[WITHIN $p]", "PARAMS", 2, "p", BOX, "RETURN", 1, "g", "LIMIT", 0, 1000, "DIALECT", 3)];
}

/// On the sphere redis:8 now and then has a polygon within another whose sides cross it
/// (FT-PLAN.md, F3); we do not. So there may be more of them there, never fewer.
private bool generous(const V reference, const V got, const string[] cmd)
{
    if (cmd[0 .. 2] != ["FT.SEARCH", "ss"] || !cmd[2].canFind("WITHIN") && !cmd[2].canFind("CONTAINS"))
        return false;
    static const(string)[] ids(const V v)
    {
        return v.t == '%' ? ("results" in v).a.map!(d => ("id" in d).s).array : v.a[1 .. $].map!(x => x.s).array;
    }

    auto theirs = ids(reference), ours = ids(got);
    return theirs.length <= ours.length + 4 && ours.all!(x => theirs.canFind(x));
}

int run(Env e)
{
    return differ(e, "ft_shape_diff", 300, (d) {
        d.info = ["index_name", "index_options", "index_definition", "attributes", "num_docs", "hash_indexing_failures", "indexing", "percent_indexed"];
        foreach (ix; INDEXES)
            d.index(ix);
        d.put(documents(d.rnd));
        auto ask = searches(d.rnd, d.n);
        foreach (x; ["@g:[WITHIN $p]", "@g:[CONTAINS $p]", "@g:[INTERSECTS $p]", "@g:[DISJOINT $p] @t:{a}", "@g:[DISJOINT $p]=>{$weight:2}"])
            foreach (c; ["FT.EXPLAIN", "FT.EXPLAINCLI"])
                ask ~= q(c, "sf", x, "PARAMS", 2, "p", "POLYGON ((0 0, 1 0, 1 1, 0 0))", "DIALECT", 3);
        foreach (p; [2, 3])
        {
            d.proto = p;
            d.same(ask ~ INDEXES.map!(i => q("FT.INFO", i[0])).array, null, (i, r, g, cmd) => generous(r, g, cmd));
        }
        if (d.known * 100 > d.checks)
            d.rep.fail("too much is left out");
    });
}
