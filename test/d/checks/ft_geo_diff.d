/// GEO fields answer as redis:8 does, to the centimetre.
///
/// Points on the rim of the circles that are asked for, inside and outside; what is and is not a
/// position; radius queries in every unit, with parameters, NOT, OR and other fields, GEOFILTER,
/// ismissing(), SORTBY, scores, EXPLAIN, AGGREGATE, INFO, the errors, RESP2 and RESP3; then writes
/// under a live index. Options: see ftdiff.d.
module checks.ft_geo_diff;

import ftdiff;
import std.math : asin, atan2, cos, PI, sin, fmod;
import std.typecons : Tuple, tuple;

private enum EARTH = 6_372_797.560856;
private alias Circle = Tuple!(string, "lon", string, "lat", double, "r", string, "unit");

/// A coordinate, to the centimetre.
private string deg(double x) { return format("%.7f", x).stripRight('0').stripRight('.'); }

private double metres(string unit) { return ["m": 1.0, "km": 1000.0, "mi": 1609.34, "ft": 0.3048][unit]; }

private Circle[] circles(ref Rnd r)
{
    Circle[] c;
    foreach (i; 0 .. 16)
    {
        immutable u = ["m", "km", "mi", "ft"][i % 4];
        auto size = ["m": [50, 500, 2000], "km": [1, 30, 400], "mi": [1, 20, 300], "ft": [300, 5000, 90_000]][u];
        c ~= Circle(format("%.5f", r.real_(-179, 179)), format("%.5f", r.real_(-80, 80)), r.one(size), u);
    }
    // across the antimeridian, near the last latitude, and one that much is asked of
    return c ~ [Circle("179.99", "10", 5, "km"), Circle("-0.5", "84.9", 50, "km"), Circle("2.35", "48.85", 1000, "km")];
}

/// A place so many metres from the middle of the circle.
private string near(ref Rnd r, Circle c, double metres)
{
    immutable d = metres / EARTH, way = r.real_(0, 2 * PI), la = c.lat.to!double * PI / 180, lo = c.lon.to!double * PI / 180;
    immutable la2 = asin(sin(la) * cos(d) + cos(la) * sin(d) * cos(way));
    immutable lo2 = lo + atan2(sin(way) * sin(d) * cos(la), cos(d) - sin(la) * sin(la2));
    immutable lat = la2 * 180 / PI;
    return lat > 85.05 || lat < -85.05 ? null : deg(fmod(lo2 * 180 / PI + 540, 360) - 180) ~ "," ~ deg(lat);
}

/// Ways to write a position; most are none.
private enum SPELLINGS = [
        "2.35,48.85", "2.35 48.85", "1e1,2e1", "+2.35,+48.85", "2.35, 48.85", "2.35  48.85", "\t2.35,48.85", "2.35,48.85 ", ".5,5.",
        "-180,-85.05112878", "180,85.05112878", "-0,-0", "1E2,1", "bad", "200,10", "10,89", " 2.35 , 48.85 ", "2.35,48.85,3", "", "0x10,5",
        "2.35 ,48.85", "2.35,", ",", "2.35", "inf,1", "nan,1", "x,inf", "1.5.5,1", "1_0,1", "2.35\t48.85", "1,2,", "180.0000001,0", "1,85.06",
        "1e,1", "2.35,1e400", "INF,1"
    ];

private enum INDEXES = [
        q("gx", "ON", "HASH", "PREFIX", 1, "gd:", "SCHEMA", "loc", "GEO", "SORTABLE", "t", "TAG", "n", "NUMERIC", "x", "TEXT", "l2", "GEO",
                "INDEXMISSING", "SORTABLE", "UNF"),
        q("gy", "ON", "HASH", "PREFIX", 1, "gd:", "SCHEMA", "loc", "GEO", "NOINDEX", "t", "TAG"),
        q("gz", "ON", "HASH", "PREFIX", 1, "gd:", "SCHEMA", "loc", "GEO", "INDEXMISSING", "n", "NUMERIC")
    ];

private enum GRAMMAR = [
        "@loc:[2.35 48.85 500km]", "@loc:[2.35 48.85 5 km 7]", "@loc:[2.35 48.85 5 km", "@loc:[+2.35 48.85 500 km]", "@loc:[2.35 48.85 5]",
        "@loc:[2.35 48.85]", "@loc:[2.35,48.85 500 km]", "@loc:[ 2.35 48.85 500 km ]", "@loc:[(2.35 48.85 500 km]", "@loc:[2.35 48.85 0 km]",
        "@loc:[2.35 48.85 -5 km]", "@loc:[2.35 48.85 inf km]", "@loc:[2.35 48.85 1e3 km]", "@loc:[200 48.85 5 km]", "@loc:[2.35 90.1 5 km]",
        "@loc:[2.35 86 10000 km]", "@loc:[2.35 90 10000 km]", "@loc:[2.35 48.85 500 xx]", "@loc:[200 48 -5 xx]", "@loc:[200 48 -5 km]",
        "@loc:[1 2 3 4]", "@loc:[1 2 3 k.m]", "@loc:[1 2 3 km_]", `@loc:[1 2 3 "km"]`, "@loc:[nan 48.85 5 km]", "@loc:[2 48.85 nan km]",
        "@loc:{a}", "@loc:hello", "@loc:[1 5]", "@t:[1 2 3 km]", "@n:[1 2 3 km]", "@x:[1 2 3 km]", "@nope:[1 2 3 km]",
        "hello @t:[1 2 3 km]", "hello @nope:[1 2 3 km]", "hello @loc:[1 5]", "hello @loc:{a}", "@loc|t:[1 2 3 km]",
        "@loc:[2.35 48.85 5 km] => {$weight: 3}", "@loc:[2.35 48.85 5 $u]", "ismissing(@l2)", "ismissing(@loc)", "ismissing(@nope)",
        "ISMISSING(@l2)", "ismissing( @l2 )", "ismissing(l2)", "ismissing(@l2", "hello ismissing", "ismissing", "@x:ismissing(@l2)"
    ];

private enum FILTERS = [
        q("loc", 1, 2), q("loc"), q(), q("loc", 1, 2, 3, "km", 5), q("loc", "x", 2, 3, "km"), q("loc", 1, "x", 3, "km"),
        q("loc", 1, 2, "x", "km"), q("loc", 1, 2, "inf", "km"), q("loc", "inf", 2, 3, "km"), q("loc", 1, 2, -3, "km"),
        q("loc", 1, 2, 0, "km"), q("loc", 1, 2, 3, "xx"), q("loc", 1, 200, 3, "km"), q("loc", 1, 2, "nan", "km"), q("loc", 1, 2, "", "km"),
        q("loc", 1, 2, " 3", "km"), q("loc", 1, 2, "3 ", "km"), q("loc", 1, 2, "0x3", "km"), q("loc", 1, 2, "1e400", "km"),
        q("loc", "nan", 2, 3, "km"), q("loc", 1, 2, 3, "KM"), q("loc", 100, 1, 3_000_000, "M")
    ];

/// The parameters lon, lat, radius.
private enum PARAMS = [
        ["abc", "48", "5"], ["2", "abc", "5"], ["2", "48", "abc"], ["nan", "48", "5"], ["2", "48", "nan"], ["2", "48", "-inf"],
        ["2", "48", "0x10"], ["2", "91", "5"], ["2", "1e1", "9000"]
    ];

private enum EXPLAINS = [
        "@loc:[2.35 48.85 500 km]", "@loc:[2.35 48.85 500 KM]", "@loc:[-2.35 -48.85 1e10 Km]", "@loc:[2.123456789 48.85 0.0000001 m]",
        "@loc:[2.35 48.85 inf km]", "@loc:[2.35 48.85 500 km] -@loc:[1 2 3 m]", "@loc:[2.35 48.85 5 km] => {$weight: 3}",
        "@loc:[2.35 48.85 500 mi] | @t:{a}", "ismissing(@l2) -ismissing(@l2)", "@n:[1 2]", "@t:{a}", "*", "hello world"
    ];

private enum AGGREGATES = [
        q("@loc:[2.35 48.85 1000 km]", "LOAD", 1, "@loc", "SORTBY", 2, "@loc", "ASC", "LIMIT", 0, 1000),
        q("*", "LOAD", 2, "@loc", "@l2", "FILTER", "exists(@l2)", "APPLY", "geodistance(@loc, @l2)", "AS", "d", "SORTBY", 2, "@d", "ASC"),
        q("@loc:[2.35 48.85 1000 km]", "APPLY", "geodistance(@loc, 2.35, 48.85)", "AS", "d", "SORTBY", 2, "@d", "DESC", "LIMIT", 0, 5),
        q("@loc:[2.35 48.85 1000 km]", "GROUPBY", 1, "@t", "REDUCE", "COUNT", 0, "AS", "c", "SORTBY", 2, "@t", "ASC"),
        q("*", "SORTBY", 2, "@l2", "DESC", "LIMIT", 0, 4), q("*", "GEOFILTER", "loc", 1, 2, 3, "km")
    ];

private enum CREATES = [
        q("INDEXEMPTY"), q("UNF"), q("CASESENSITIVE"), q("SEPARATOR", ","), q("NOSTEM"), q("WITHSUFFIXTRIE"),
        q("SORTABLE", "UNF", "NOINDEX", "INDEXMISSING")
    ];

private string[][] documents(ref Rnd r, Circle[] circles)
{
    string[][] d;
    foreach (c; circles)
        foreach (k; 0 .. 10)
        {
            // on the rim (centimetres on either side), inside, outside
            immutable m = c.r * metres(c.unit), at = m + [-0.3, -0.05, 0.05, 0.3, -m * 0.5, m * 0.2, 0][k < 7 ? k : r.between(0, 6)];
            if (auto s = near(r, c, at > 0 ? at : m * 0.1))
                d ~= q("HSET", format("gd:%03d", d.length), "loc", s, "t", r.one("a", "b", "c"), "n", r.between(0, 9), "x",
                        r.one("hello world", "hello", "world there", "foo"));
        }
    foreach (k, s; SPELLINGS)
        d ~= q("HSET", format("gd:s%02d", k), "loc", s, "t", "s", "n", k);
    foreach (k; 0 .. 5)
        d ~= q("HSET", format("gd:m%d", k), "t", "m", "n", k, "x", "missing loc");
    string any() { return deg(r.real_(-10, 10)) ~ "," ~ deg(r.real_(-10, 10)); }
    foreach (k; 0 .. 6)
        d ~= q("HSET", format("gd:l%d", k), "loc", any, "l2", any, "t", "l", "n", k);
    return d;
}

private string[][] searches(ref Rnd r, Circle[] circles)
{
    string[][] c;
    auto all = q("NOCONTENT", "LIMIT", 0, 1000);
    void s(A...)(A a) { c ~= q("FT.SEARCH", a); }

    foreach (o; circles)
    {
        immutable g = format("@loc:[%s %s %s %s]", o.lon, o.lat, o.r, o.unit);
        s("gx", r.chance(0.5) ? g : format("@loc:[%s %s %s %s]", o.lon, o.lat, o.r, o.unit.map!(c => cast(char)(c - 32))), all);
        s("gx", g, all, "DIALECT", 2);
        s("gx", "-" ~ g, all);
        s("gx", g ~ " @t:{a|b}", all);
        s("gx", g ~ " | @n:[3 4]", all);
        s("gx", g ~ " hello", "WITHSCORES", all);
        s("gx", "*", "GEOFILTER", "loc", o.lon, o.lat, o.r, o.unit, all);
        s("gx", "@t:{a}", "GEOFILTER", "loc", o.lon, o.lat, o.r * 2, o.unit, all);
        s("gx", "@loc:[$lo $la $r $u]", "PARAMS", 8, "lo", o.lon, "la", o.lat, "r", o.r, "u", o.unit, all, "DIALECT", 2);
        s("gx", g, "SORTBY", "loc", "LIMIT", 0, 5, "RETURN", 2, "loc", "t");
        s("gx", g, "SORTBY", "loc", "DESC", "WITHSORTKEYS", "NOCONTENT", "LIMIT", 0, 5);
        s("gz", g, all);
        s("gy", g, all);
        s("gx", g, "RETURN", 1, "loc", "LIMIT", 0, 1000);
    }
    foreach (scorer; ["TFIDF", "BM25", "DISMAX", "DOCSCORE", "TFIDF.DOCNORM", "BM25STD.NORM", "HAMMING", "BM25STD"])
    {
        s("gx", "@loc:[2.35 48.85 1000 km]", "WITHSCORES", all, "SCORER", scorer);
        s("gz", "@loc:[2.35 48.85 1000 km]", "WITHSCORES", all, "SCORER", scorer);
        s("gx", "@loc:[2.35 48.85 1000 km]=>{$weight: 2}", "WITHSCORES", all, "SCORER", scorer);
    }
    s("gx", "*", "SORTBY", "loc", "WITHSORTKEYS", all);
    s("gx", "*", "SORTBY", "l2", "WITHSORTKEYS", all);
    s("gy", "*", "SORTBY", "loc", all);
    s("gx", "*", "GEOFILTER", "loc", 2.35, 48.85, 1000, "km", "GEOFILTER", "l2", 0, 0, 2000, "km", all);
    s("gx", "*", "GEOFILTER", "t", 2.35, 48.85, 1000, "km", "NOCONTENT");
    s("gx", "*", "GEOFILTER", "nope", 2.35, 48.85, 1000, "km", "NOCONTENT");
    s("gx", "*", "GEOFILTER", "loc", 2.35, 48.85, 1000, "km", "FILTER", "n", 2, 6, all);
    s("gx", "ismissing(@l2)", all, "DIALECT", 2);
    s("gx", "-ismissing(@l2)", all, "DIALECT", 2);
    s("gz", "ismissing(@loc) @n:[0 3]", all, "DIALECT", 2);
    s("gz", "ismissing(@loc)", "WITHSCORES", all, "DIALECT", 2, "SCORER", "TFIDF");
    foreach (g; GRAMMAR)
        foreach (dialect; [1, 2])
            s("gx", g, all, "DIALECT", dialect, "PARAMS", 2, "u", "km");
    foreach (p; PARAMS)
        s("gx", "@loc:[$a $b $c km]", "PARAMS", 6, "a", p[0], "b", p[1], "c", p[2], "NOCONTENT", "DIALECT", 2);
    s("gx", "@loc:[$a $b $c km]", "PARAMS", 4, "a", 1, "b", 2, "NOCONTENT", "DIALECT", 2);
    s("gx", "@loc:[$a 48.85 $c]", "PARAMS", 4, "a", 1, "c", 2, "NOCONTENT", "DIALECT", 2);
    s("gx", "@loc:[2 48 5 $u]", "PARAMS", 2, "u", "xx", "NOCONTENT", "DIALECT", 2);
    foreach (f; FILTERS)
        s("gx", "*", "NOCONTENT", "GEOFILTER", f);
    s("gx", "foo(", "NOCONTENT", "GEOFILTER", "loc", 1, 2, -3, "km");
    s("gx", "*", "NOCONTENT", "GEOFILTER", "loc", 1, 2, -3, "km", "LIMIT", "x", "y");
    s("gx", "*", "NOCONTENT", "GEOFILTER", "loc", 1, 2, 3, "km", "GEOFILTER", "loc", 1, 2, 3, "xx");
    return c;
}

int run(Env e)
{
    return differ(e, "ft_geo_diff", 0, (d) {
        d.info = INFO.filter!(k => k != "num_terms").array ~ "field statistics";
        foreach (ix; INDEXES)
            d.index(ix);
        auto at = circles(d.rnd);
        d.put(documents(d.rnd, at));
        auto ask = searches(d.rnd, at);
        foreach (x; EXPLAINS)
            foreach (dialect; [1, 2])
                ask ~= [q("FT.EXPLAIN", "gx", x, "DIALECT", dialect), q("FT.EXPLAINCLI", "gx", x, "DIALECT", dialect)];
        foreach (p; [2, 3])
        {
            d.proto = p;
            d.same(ask);
            d.same(AGGREGATES.map!(a => q("FT.AGGREGATE", "gx", a)).array, (v, _) => rows(v));
            d.same(INDEXES.map!(i => q("FT.INFO", i[0])).array);
            foreach (o; CREATES)
                d.same([q("FT.CREATE", "gb", "SCHEMA", "loc", "GEO", o), q("FT.INFO", "gb"), q("FT.DROPINDEX", "gb")]);
        }

        d.proto = 2;
        foreach (w; [q("HSET", "gd:{w}1", "loc", "2.36,48.86", "t", "a"), q("HSET", "gd:{w}1", "loc", "bad"),
                q("HSET", "gd:{w}1", "loc", "2.37,48.87"), q("HSET", "gd:{w}2", "loc", "2.35,48.85", "l2", "1,1"), q("HDEL", "gd:{w}2", "l2"),
                q("HDEL", "gd:{w}1", "loc"), q("RENAME", "gd:{w}2", "gd:{w}3"), q("DEL", "gd:{w}3")])
        {
            d.same([w]);
            d.same([q("FT.SEARCH", "gx", "@loc:[2.35 48.85 50 km]", "NOCONTENT", "LIMIT", 0, 1000),
                q("FT.SEARCH", "gx", "ismissing(@l2)", "NOCONTENT", "LIMIT", 0, 1000, "DIALECT", 2),
                q("FT.SEARCH", "gz", "ismissing(@loc)", "NOCONTENT", "LIMIT", 0, 1000, "DIALECT", 2),
                q("FT.SEARCH", "gx", "*", "SORTBY", "loc", "LIMIT", 0, 3, "RETURN", 1, "loc")]);
        }
        d.same([q("FT.INFO", "gx")]);
    });
}

/// An aggregate's rows, as a set.
private string rows(const V v)
{
    if (v.t == '*')
        return v.a[0].toString ~ " " ~ v.a[1 .. $].map!(x => x.toString).array.sort.join(" ");
    return v.t == '%' ? ("total_results" in v).toString ~ " " ~ ("results" in v).a.map!(x => x.toString).array.sort.join(" ") : v.toString;
}
