/// TEXT fields: FT.SEARCH finds, scores and orders as redis:8 does, and FT.EXPLAIN reads a query so.
///
/// A random corpus under three definitions (weights, NOSTEM, stopwords of its own), fixed and
/// random queries in dialects 1 and 2 with every scorer: the scores to the digit, the order, the
/// EXPLAIN byte for byte. Queries that have something known to differ in them are asked too, and
/// only few of those may. Then all again after documents were changed and deleted: redis:8 counts
/// a deleted document until its collector ran, so that is run by hand. Options: see ftdiff.d.
module checks.ft_text_diff;

import ftdiff;
import std.typecons : tuple;
import std.ascii : isDigit;
import std.string : toLower, toUpper;

private enum WORDS = ("hello world running runs run runner dogs dog cat cats the a of and is quick quickly brown fox jumps jumped over lazy "
        ~ "generously generous communication café École straße 3.14 -3 42 x2y foo bar baz apple apples applied applying nation national "
        ~ "nationality").split;
private enum NDOCS = 80;

private enum INDEXES = [
        q("tx", "PREFIX", 1, "tx:", "SCHEMA", "t", "TEXT", "u", "TEXT", "WEIGHT", 2, "g", "TAG", "n", "NUMERIC", "SORTABLE"),
        q("ty", "PREFIX", 1, "tx:", "SCHEMA", "u", "TEXT", "NOSTEM", "t", "TEXT", "WEIGHT", 0.5, "n", "NUMERIC"),
        q("tz", "PREFIX", 1, "tx:", "STOPWORDS", 2, "foo", "bar", "SCHEMA", "t", "TEXT", "SORTABLE", "u", "TEXT")
    ];

private enum FIXED = [
        "*", "hello", "hello world", "running", "@t:hello", "@u:dogs", "hello|world", "-hello", "~hello", `"quick brown"`, "run*", "%helo%",
        "*ing", "@g:{red}", "@n:[1 5]", "hello @n:[1 10]", "café", "ÉCOLE", "3.14", "-3", "the", "foo bar", "hello=>{$weight:2}",
        "(hello world)=>{$weight:3}"
    ];

private string sentence(ref Rnd r, int n)
{
    string s;
    foreach (i; 0 .. n)
    {
        immutable w = r.one(WORDS);
        s ~= (i ? r.one(" ", " ", " ", ", ", ". ", "-", " ") : "") ~ (r.chance(0.08) ? w.toUpper : w);
    }
    return s;
}

private string[] document(ref Rnd r, int i)
{
    string[][] f; // in any order: a hash keeps it
    if (r.chance(0.9))
        f ~= ["t", sentence(r, r.between(1, 9))];
    if (r.chance(0.6))
        f ~= ["u", sentence(r, r.between(1, 5))];
    if (r.chance(0.5))
        f ~= ["g", r.one("red", "blue", "green", "red,blue")];
    if (r.chance(0.6))
        f ~= q("n", r.between(0, 12)); // (from 16 values on redis:8 splits a range in a way of its own)
    if (r.chance(0.3))
        f ~= ["x", "extra"];
    if (!f.length)
        f ~= ["n", "1"];
    return q("HSET", format("tx:%d", i)) ~ r.some(f, f.length).join;
}

/// Random queries. `wide`: with what is known to differ too (FT-PLAN.md, F2), see `random`.
private struct Queries
{
    Rnd* r;
    bool wide;

    private string term()
    {
        auto w = r.one(WORDS ~ ["xyzzy", "hel", "run"]);
        if (r.chance(0.1))
            w = w.toUpper;
        immutable p = r.part, n = w.walkLength;
        return p < 0.08 && n >= 2 ? w.to!dstring[0 .. r.between(2, cast(int) n)].to!string ~ "*" : p < 0.12 ? "%" ~ w ~ "%"
            : p < 0.14 ? "%%" ~ w ~ "%%" : p < 0.17 && n > 3 && (wide || w[0] > '9') ? "*" ~ w.to!dstring[1 .. $].to!string : w;
    }

    private string atom(int depth, bool again = true)
    {
        enum PLAIN = WORDS.filter!(w => !["the", "a", "of", "and", "is"].canFind(w) && !"-3".canFind(w[0])).array;
        immutable p = r.part, d = depth + 1;
        if (p < 0.45 || depth > 2)
            return term;
        if (p < 0.55)
            return `"` ~ (wide ? r.words(PLAIN, 1, 3) : r.some(PLAIN, r.between(1, 3)).join(" ")) ~ `"`;
        if (p < 0.65)
            return "@" ~ r.one("t", "u", "t|u") ~ ":" ~ (wide ? atom(d) : term);
        if (p < 0.72)
            return "@g:{" ~ r.one("red", "blue", "red|green", "bl*") ~ "}";
        if (p < 0.78)
        {
            auto a = [r.between(0, 14), r.between(0, 14)].sort;
            return format("@n:[%d %d]", a[0], a[1]);
        }
        if (p < 0.86)
            return "(" ~ (wide ? expr(d) : r.some(PLAIN, r.between(1, 3)).join(r.one(" ", "|"))) ~ ")";
        if (p < 0.95 && (wide || again))
            return (p < 0.91 ? "-" : "~") ~ atom(d, false);
        return term ~ "=>{$weight:" ~ r.one("2", "0.5", "3") ~ "}";
    }

    string expr(int depth = 0)
    {
        auto s = atom(depth);
        foreach (_; 0 .. r.between(0, 2))
        {
            auto a = atom(depth);
            // (redis:8 puts a number or a pattern into the group before it, and the like)
            if (!wide && (s.endsWith(")") && a.any!(c => c.among('*', '%')) || s.any!(c => c.among(')', '@')) && a.any!isDigit || s.endsWith("}") && a[0] == '('))
                a = r.one("hello", "foxes", "dogs");
            s ~= (!wide && (s ~ a).any!(c => `@-~("`.canFind(c)) ? " " : r.one(" ", " ", " | ", "|")) ~ a;
        }
        return s;
    }

    string[] options(string s)
    {
        immutable words = wide || !s.any!(c => `@~-"=*%(|`.canFind(c));
        // (redis:8 asks for another place of a word that is said twice, even as another form of it)
        immutable once = wide || words && s.toLower.split.map!(w => w[0 .. min(3, $)]).array.sort.uniq.walkLength == s.split.length;
        auto o = q("DIALECT", r.one(1, 2, 2));
        if (r.chance(0.15))
            o ~= "VERBATIM";
        if (r.chance(0.1) && once)
            o ~= q("SLOP", wide ? r.between(0, 2) : 100);
        if (r.chance(0.1) && once)
            o ~= "INORDER";
        if (r.chance(0.08))
            o ~= q("INFIELDS", 1, r.one("t", "u"));
        if (r.chance(0.25))
            o ~= q("SCORER", r.one(["BM25STD", "BM25STD.NORM", "BM25STD.TANH", "DOCSCORE"]
                    ~ (wide || words && s.split.length < 3 ? ["TFIDF", "TFIDF.DOCNORM", "BM25", "DISMAX"] : [])));
        return o;
    }
}

/// A reply as it is, a document's fields in any order (it depends on what else there is, and is
/// looked at apart). But of several words that a pattern stands for redis:8 scores one that we
/// cannot tell: then the documents, in no order and without their scores.
private string exact(const V v, const string[] cmd)
{
    if (v.t != '*')
        return v.toString;
    immutable any = cmd[2] != "*" && cmd[2].any!(x => x.among('*', '%'));
    auto docs = v.a[1 .. $].chunks(2).map!(d => d[0].toString ~ " " ~ (d[1].t == '*' ? d[1].pairs.map!(p => p[0].s ~ " " ~ p[1].s).array.sort.join(" ")
            : any ? "" : d[1].toString)).array;
    return v.a[0].toString ~ " " ~ (any ? docs.sort.array : docs).join(" ");
}

/// The same documents with the same scores but for the last digit: that comes of the order in which
/// the parts are added, which is that of how many each finds, in a shard not as in the whole.
private bool close(const V a, const V b)
{
    import std.math : isClose;

    static double[string] scores(const V v) { return assocArray(v.a[1 .. $].chunks(2).map!(d => tuple(d[0].s, d[1].s.to!double))); }
    if (a.t != '*' || b.t != '*' || a.a.length != b.a.length)
        return false;
    auto x = scores(a), y = scores(b);
    return x.byKeyValue.all!(k => k.key in y && isClose(k.value, y[k.key], 1e-14));
}

private void random(Diff d, string ix, int n)
{
    foreach (wide; [false, true])
    {
        auto r = Queries(&d.rnd, wide);
        string[][] c;
        foreach (_; 0 .. wide ? n / 3 : n)
        {
            immutable s = r.expr;
            auto o = r.options(s);
            c ~= [q("FT.EXPLAIN", ix, s, o), q("FT.SEARCH", ix, s, "NOCONTENT", "WITHSCORES", "LIMIT", 0, 1000, o)];
        }
        if (wide)
            d.nearly(c, 0.05, (v, _) => v.toString);
        else
            d.same(c, (v, cmd) => exact(v, cmd), (i, r, g, cmd) => close(r, g));
    }
}

private void fixed(Diff d)
{
    foreach (ix; INDEXES.map!(x => x[0]))
    {
        string[][] c;
        foreach (dialect; 1 .. 3)
            foreach (s; FIXED)
                c ~= [q("FT.EXPLAIN", ix, s, "DIALECT", dialect),
                    q("FT.SEARCH", ix, s, "NOCONTENT", "WITHSCORES", "DIALECT", dialect, "LIMIT", 0, 1000),
                    q("FT.SEARCH", ix, s, "DIALECT", dialect, "LIMIT", 0, 1000)];
        d.same(c, (v, cmd) => exact(v, cmd));
        d.nearly(c.filter!(x => !x.canFind("NOCONTENT") && x[0] == "FT.SEARCH" && !x[2].endsWith("*") && !x[2].any!(y => y.among('*', '%'))).array,
                0.25, (v, _) => v.toString); // (with the order of the fields, which redis:8 itself does not always keep)
        d.proto = 3;
        d.same([q("FT.SEARCH", ix, "hello", "WITHSCORES")], (v, _) => unordered(v));
        d.proto = 2;
        auto v = d.both(q("FT.INFO", ix));
        foreach (i; 1 .. v.length)
        {
            // (with shards the terms are counted in each, so more than once)
            auto keys = ["attributes", "num_docs", "num_records", "index_definition", "index_options"] ~ (d.names[i].startsWith("1 ") ? ["num_terms"] : []);
            d.want("FT.INFO " ~ ix, i, informed(v[0], keys), informed(v[i], keys));
        }
    }
}

int run(Env e)
{
    return differ(e, "ft_text_diff", 1500, (d) {
        foreach (ix; INDEXES)
            d.index(ix);
        d.put(iota(NDOCS).map!(i => document(d.rnd, i)).array);
        fixed(d);
        random(d, "tx", d.n / 2);
        random(d, "ty", d.n / 4);
        random(d, "tz", d.n / 4);

        auto ids = iota(NDOCS).array;
        d.put(d.rnd.some(ids, 15).map!(i => q("DEL", format("tx:%d", i))).array);
        d.put(d.rnd.some(ids, 15).map!(i => document(d.rnd, i)).array);
        foreach (ix; INDEXES)
            if (d.only(0, q("_FT.DEBUG", "GC_FORCEINVOKE", ix[0])).s != "DONE")
                d.rep.fail("the reference does not collect what was deleted");
        fixed(d);
        random(d, "tx", d.n / 4);
    });
}
